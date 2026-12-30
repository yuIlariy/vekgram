#  Pyrogram - Telegram MTProto API Client Library for Python
#  Copyright (C) 2017-present Dan <https://github.com/delivrance>
#
#  This file is part of Pyrogram.
#
#  Pyrogram is free software: you can redistribute it and/or modify
#  it under the terms of the GNU Lesser General Public License as published
#  by the Free Software Foundation, either version 3 of the License, or
#  (at your option) any later version.
#
#  Pyrogram is distributed in the hope that it will be useful,
#  but WITHOUT ANY WARRANTY; without even the implied warranty of
#  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
#  GNU Lesser General Public License for more details.
#
#  You should have received a copy of the GNU Lesser General Public License
#  along with Pyrogram.  If not, see <http://www.gnu.org/licenses/>.

import os
import time
from hashlib import sha1, sha256
from io import BytesIO

import pytest

from pyrogram import raw
from pyrogram.crypto import aes, prime, rsa
from pyrogram.errors import SecurityCheckMismatch
from pyrogram.raw.core import TLObject
from pyrogram.raw.core.primitives import Bytes
from pyrogram.session.auth import Auth

MAIN_KEY = 0xd09d1d85de64fd85 - (1 << 64)
TEST_KEY = 0xb25898df208d2603 - (1 << 64)


def unpad(block: bytes) -> bytes:
    """What the server does to a block of RSA_PAD once RSA is undone"""
    temp_key = aes.xor(block[:32], sha256(block[32:]).digest())
    data_with_hash = aes.ige256_decrypt(block[32:], temp_key, bytes(32))
    data_with_padding = data_with_hash[:192][::-1]

    assert data_with_hash[192:] == sha256(temp_key + data_with_padding).digest()

    return data_with_padding


@pytest.fixture
def plain_rsa(monkeypatch):
    """Leaves out the RSA step, which only the holder of the private key can undo"""
    monkeypatch.setattr(rsa, "encrypt", lambda block, fingerprint: block)


@pytest.mark.parametrize("fingerprint", rsa.server_public_keys)
def test_every_server_key_matches_its_fingerprint(fingerprint):
    key = rsa.server_public_keys[fingerprint]
    serialized = b"".join(
        Bytes(number.to_bytes((number.bit_length() + 7) // 8, "big")) for number in (key.m, key.e)
    )

    assert int.from_bytes(sha1(serialized).digest()[-8:], "little", signed=True) == fingerprint


@pytest.mark.parametrize("size", [0, 1, 143, 144])
def test_rsa_pad_can_be_undone(plain_rsa, size):
    data = os.urandom(size)
    block = rsa.rsa_pad(data, MAIN_KEY)

    assert len(block) == 256
    assert unpad(block)[:size] == data


def test_rsa_pad_refuses_more_than_it_can_hold():
    with pytest.raises(ValueError):
        rsa.rsa_pad(bytes(145), MAIN_KEY)


def test_rsa_pad_stays_below_the_modulus(monkeypatch, plain_rsa):
    modulus = 1 << 2045  # one block in eight fits
    monkeypatch.setitem(rsa.server_public_keys, MAIN_KEY, rsa.PublicKey(modulus, 65537))

    for _ in range(20):
        assert int.from_bytes(rsa.rsa_pad(b"data", MAIN_KEY), "big") < modulus


class Server:
    """The server side of a key exchange, tampering with one answer when told to"""

    def __init__(self, tamper=None, fingerprints=(MAIN_KEY,)):
        self.tamper = tamper
        self.fingerprints = list(fingerprints)
        self.server_nonce = int.from_bytes(os.urandom(16), "little", signed=True)
        self.a = int.from_bytes(os.urandom(256), "big")
        self.inner = None
        self.auth_key = None

    def __call__(self, *args, **kwargs):
        return self  # stands in for connection_factory

    async def connect(self):
        pass

    async def close(self):
        pass

    async def send(self, packet):
        query = TLObject.read(BytesIO(packet[20:]))
        body = getattr(self, type(query).__name__)(query).write()
        self.answer = bytes(16) + len(body).to_bytes(4, "little") + body

    async def recv(self):
        return self.answer

    def temporary_aes(self):
        new_nonce = self.inner.new_nonce.to_bytes(32, "little", signed=True)
        server_nonce = self.server_nonce.to_bytes(16, "little", signed=True)
        mixed = sha1(server_nonce + new_nonce).digest()

        return (
            sha1(new_nonce + server_nonce).digest() + mixed[:12],
            mixed[12:] + sha1(new_nonce + new_nonce).digest() + new_nonce[:4]
        )

    def ReqPqMulti(self, query):
        return raw.types.ResPQ(
            nonce=query.nonce, server_nonce=self.server_nonce,
            pq=(1229739323 * 1402015859).to_bytes(8, "big"),
            server_public_key_fingerprints=self.fingerprints
        )

    def ReqDHParams(self, query):
        self.inner = TLObject.read(BytesIO(unpad(query.encrypted_data)))
        answer = raw.types.ServerDHInnerData(
            nonce=query.nonce,
            server_nonce=self.server_nonce ^ (self.tamper == "inner_nonce"),
            g=3,
            dh_prime=prime.CURRENT_DH_PRIME.to_bytes(256, "big"),
            g_a=pow(3, self.a, prime.CURRENT_DH_PRIME).to_bytes(256, "big"),
            server_time=int(time.time())
        ).write()
        answer = sha1(answer).digest() + answer

        return raw.types.ServerDHParamsOk(
            nonce=query.nonce, server_nonce=self.server_nonce,
            encrypted_answer=aes.ige256_encrypt(answer + bytes(-len(answer) % 16), *self.temporary_aes())
        )

    def SetClientDHParams(self, query):
        data = aes.ige256_decrypt(query.encrypted_data, *self.temporary_aes())
        g_b = int.from_bytes(TLObject.read(BytesIO(data[20:])).g_b, "big")
        self.auth_key = pow(g_b, self.a, prime.CURRENT_DH_PRIME).to_bytes(256, "big")

        new_nonce = self.inner.new_nonce.to_bytes(32, "little", signed=True)
        new_nonce_hash = sha1(new_nonce + b"\x01" + sha1(self.auth_key).digest()[:8]).digest()[4:]

        return raw.types.DhGenOk(
            nonce=query.nonce, server_nonce=self.server_nonce,
            new_nonce_hash1=int.from_bytes(new_nonce_hash, "little", signed=True)
            ^ (self.tamper == "new_nonce_hash")
        )


def make_auth(monkeypatch, server, dc_id=2, test_mode=False):
    client = type("Client", (), {
        "ipv6": False, "proxy": None, "protocol_factory": None, "connection_factory": server
    })()
    monkeypatch.setattr(Auth, "MAX_RETRIES", 0)

    return Auth(client, dc_id, test_mode)


@pytest.mark.parametrize("test_mode, fingerprint, dc", [(False, MAIN_KEY, 2), (True, TEST_KEY, 10002)])
async def test_both_sides_agree_on_the_key(monkeypatch, plain_rsa, test_mode, fingerprint, dc):
    server = Server(fingerprints=[1, fingerprint])

    auth_key = await make_auth(monkeypatch, server, test_mode=test_mode).create()

    assert auth_key == server.auth_key
    assert isinstance(server.inner, raw.types.PQInnerDataDc)
    assert server.inner.dc == dc


@pytest.mark.parametrize("tamper", ["inner_nonce", "new_nonce_hash"])
async def test_a_tampered_answer_yields_no_key(monkeypatch, plain_rsa, tamper):
    with pytest.raises(SecurityCheckMismatch, match=tamper.replace("inner_nonce", "server_dh_inner_data")):
        await make_auth(monkeypatch, Server(tamper)).create()
