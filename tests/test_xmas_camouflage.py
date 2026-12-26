# Xmas camouflage release: wire-shape stealth for renamer bots.
# S2: random 12..1024 MTProto 2.0 padding on outbound messages.

import hashlib
import os
import struct

import pytest

from pyrogram.crypto import mtproto
from pyrogram.crypto.backend import warpcrypto
from pyrogram.session import session as session_mod
from pyrogram.session.session import Session


def _keys():
    auth_key = os.urandom(256)
    return auth_key, os.urandom(8), os.urandom(8)


def _unpack_outgoing(pkt, auth_key, session_id):
    """Decrypt an outgoing packet the way the server does (x=0)."""
    assert pkt[:8]  # auth_key_id
    msg_key = pkt[8:24]
    key, iv = warpcrypto.kdf(auth_key, msg_key, True)
    pt = warpcrypto.ige256_decrypt(pkt[24:], key, iv)
    assert hashlib.sha256(auth_key[88:120] + pt).digest()[8:24] == msg_key, "msg_key must cover the padded plaintext"
    return pt


def test_random_pad_len_stays_in_12_1024_and_16_byte_aligned():
    for body_len in (0, 1, 64, 100, 1000, 100000, 1048576):
        for _ in range(200):
            pad = mtproto.random_pad_len(body_len)
            assert 12 <= pad <= 1024
            assert (32 + body_len + pad) % 16 == 0


def test_random_pad_len_varies_like_an_official_client():
    pads = {mtproto.random_pad_len(100) for _ in range(300)}
    # a uniform draw over ~63 aligned values must produce many distinct lengths
    assert len(pads) >= 40


def test_pack_message_padded_layout_and_msg_key():
    auth_key, auth_key_id, sid = _keys()
    body = os.urandom(100)
    pkt = mtproto.pack_message_padded(7525000000000000001, 3, body, 0, sid, auth_key, auth_key_id)

    assert pkt[:8] == auth_key_id
    pt = _unpack_outgoing(pkt, auth_key, sid)
    assert struct.unpack("<q", pt[0:8])[0] == 0                      # salt
    assert pt[8:16] == sid                                            # session_id
    assert struct.unpack("<q", pt[16:24])[0] == 7525000000000000001   # msg_id
    assert struct.unpack("<i", pt[24:28])[0] == 3                     # seq_no
    assert struct.unpack("<i", pt[28:32])[0] == len(body)             # declared body length
    assert pt[32:32 + len(body)] == body                              # body intact
    pad = len(pt) - 32 - len(body)
    assert 12 <= pad <= 1024 and (32 + len(body) + pad) % 16 == 0


def test_pack_message_padded_pad_length_and_content_are_random():
    auth_key, auth_key_id, sid = _keys()
    pads, tails = set(), set()

    for i in range(200):
        body = os.urandom(64)
        pkt = mtproto.pack_message_padded(7525000000000000001 + 2 * i, i, body, 0, sid, auth_key, auth_key_id)
        pt = _unpack_outgoing(pkt, auth_key, sid)
        pad = len(pt) - 32 - len(body)
        pads.add(pad)
        tails.add(pt[32 + len(body):])

    assert len(pads) >= 40, "pad length must be drawn broadly, not pinned to the alignment minimum"
    assert len(tails) == 200, "pad content must be random bytes, not zeros"


def test_session_send_pads_outgoing_messages_by_default(monkeypatch):
    calls = {"padded": 0, "plain": 0}
    monkeypatch.setattr(mtproto, "pack_message_padded", lambda *a: calls.__setitem__("padded", calls["padded"] + 1) or b"p")
    monkeypatch.setattr(warpcrypto, "pack_message", lambda *a: calls.__setitem__("plain", calls["plain"] + 1) or b"p")
    monkeypatch.setattr(Session, "MSG_PADDING", True)

    assert session_mod._pack_message(1, 0, b"x" * 50, 0, b"s" * 8, b"k" * 256, b"i" * 8) == b"p"
    assert calls == {"padded": 1, "plain": 0}


def test_session_send_falls_back_to_backend_pack_when_padding_disabled(monkeypatch):
    calls = {"padded": 0, "plain": 0}
    monkeypatch.setattr(mtproto, "pack_message_padded", lambda *a: calls.__setitem__("padded", calls["padded"] + 1) or b"p")
    monkeypatch.setattr(warpcrypto, "pack_message", lambda *a: calls.__setitem__("plain", calls["plain"] + 1) or b"p")
    monkeypatch.setattr(Session, "MSG_PADDING", False)

    assert session_mod._pack_message(1, 0, b"x" * 50, 0, b"s" * 8, b"k" * 256, b"i" * 8) == b"p"
    assert calls == {"padded": 0, "plain": 1}


def test_msg_padding_env_flag_parsing(monkeypatch):
    from pyrogram import utils

    monkeypatch.delenv("VEKGRAM_MSG_PADDING", raising=False)
    assert utils.env_flag("VEKGRAM_MSG_PADDING", True) is True
    monkeypatch.setenv("VEKGRAM_MSG_PADDING", "0")
    assert utils.env_flag("VEKGRAM_MSG_PADDING", True) is False
    monkeypatch.setenv("VEKGRAM_MSG_PADDING", "yes")
    assert utils.env_flag("VEKGRAM_MSG_PADDING", False) is True
    monkeypatch.setenv("VEKGRAM_MSG_PADDING", "maybe")
    with pytest.raises(ValueError, match="VEKGRAM_MSG_PADDING"):
        utils.env_flag("VEKGRAM_MSG_PADDING", True)
