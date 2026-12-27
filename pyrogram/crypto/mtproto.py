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

import hashlib
import os
import random
import struct
from io import BytesIO

from pyrogram.crypto.backend import warpcrypto

kdf = warpcrypto.kdf

# MTProto 2.0: every message carries 12..1024 bytes of random padding, with the
# total plaintext length divisible by 16 (core.telegram.org/mtproto/description).
PAD_MIN = 12
PAD_MAX = 1024


def random_pad_len(body_len: int, pad_min: int = PAD_MIN, pad_max: int = PAD_MAX) -> int:
    """A random padding length in [pad_min, pad_max] keeping (32 + body_len + pad) % 16 == 0."""
    residue = (-(32 + body_len)) % 16
    lo = pad_min + ((residue - pad_min) % 16)
    hi = pad_max - ((pad_max - residue) % 16)

    if hi < lo:  # cannot happen for 12..1024, but never return an invalid pad
        return residue

    # only lengths ≡ residue (mod 16) keep the plaintext 16-byte aligned
    return lo + 16 * random.randint(0, (hi - lo) // 16)


def pack_message_padded(
    msg_id: int,
    seq_no: int,
    body: bytes,
    salt: int,
    session_id: bytes,
    auth_key: bytes,
    auth_key_id: bytes,
) -> bytes:
    """Pack one MTProto 2.0 message with random padding in [12, 1024] bytes.

    Same layout as the backend's pack_message (auth_key_id + msg_key + IGE
    ciphertext of salt|session_id|msg_id|seq_no|len|body|padding), but the pad
    length is drawn uniformly from the spec range instead of being the minimum
    alignment tail, so outbound packet lengths look like an official client's
    and carry no plaintext-size signal. msg_key = sha256(auth_key[88:120] +
    plaintext)[8:24] (x=0, outgoing), kdf + IGE from the C backend, so this is
    as fast as the backend's own pack.
    """
    pad = random_pad_len(len(body))
    plaintext = (
        struct.pack("<q", salt)
        + session_id
        + struct.pack("<q", msg_id)
        + struct.pack("<i", seq_no)
        + struct.pack("<i", len(body))
        + body
        + os.urandom(pad)
    )
    msg_key = hashlib.sha256(auth_key[88:120] + plaintext).digest()[8:24]
    key, iv = warpcrypto.kdf(auth_key, msg_key, True)
    return auth_key_id + msg_key + warpcrypto.ige256_encrypt(plaintext, key, iv)

from pyrogram.errors import SecurityCheckMismatch
from pyrogram.raw.core import Message


def pack(message: Message, salt: int, session_id: bytes, auth_key: bytes, auth_key_id: bytes) -> bytes:
    data = message.write()
    msg_id = int.from_bytes(data[0:8], "little", signed=True)
    seq_no = int.from_bytes(data[8:12], "little", signed=False)
    body = data[16:]
    return warpcrypto.pack_message(msg_id, seq_no, body, salt, session_id, auth_key, auth_key_id)


def unpack(
    b: BytesIO,
    session_id: bytes,
    auth_key: bytes,
    auth_key_id: bytes
) -> Message:
    packed = b.read()
    msg_id, seq_no, length, body_bytes, total_len = warpcrypto.unpack_message(
        packed, session_id, auth_key, auth_key_id
    )

    padding = total_len - 16 - length
    SecurityCheckMismatch.check(12 <= padding <= 1024, "12 <= len(padding) <= 1024")
    SecurityCheckMismatch.check(total_len % 4 == 0, "len(data) % 4 == 0")

    buf = BytesIO(body_bytes)

    try:
        message = Message.read(buf)
    except KeyError as e:
        if e.args[0] == 0:
            raise ConnectionError(f"Received empty data. Check your internet connection.")

        left = body_bytes.hex()
        left = [left[i:i + 64] for i in range(0, len(left), 64)]
        left = [[left[i:i + 8] for i in range(0, len(left), 8)] for left in left]
        left = "\n".join(" ".join(x for x in left) for left in left)

        raise ValueError(f"The server sent an unknown constructor: {hex(e.args[0])}\n{left}")

    SecurityCheckMismatch.check(message.msg_id % 2 != 0, "message.msg_id % 2 != 0")

    return message
