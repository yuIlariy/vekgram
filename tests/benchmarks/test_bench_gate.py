"""Benchmark gate for CI (run only in the ``benchmarks`` job).

    uv run pytest tests/benchmarks/test_bench_gate.py --no-header -q

The main test matrix ignores this directory; this gate runs on a single
ubuntu runner. Assertions are invariant-based — correctness equalities plus
throughput floors set an order of magnitude below a quiet developer machine —
so a real regression trips them while runner noise does not.
"""

import os
import time
from io import BytesIO
from unittest.mock import Mock

from pyrogram import enums, raw, types
from pyrogram.crypto import aes
from pyrogram.parser import Parser


# ---------------------------------------------------------------- crypto


def _sizes(chunks):
    sizes = bytearray()
    for c in chunks:
        sizes += len(c).to_bytes(4, "little")
    return sizes


def test_ctr_batch_output_matches_individual_calls():
    key = os.urandom(32)
    chunks = [os.urandom(100 * 1024) for _ in range(10)]
    sizes = _sizes(chunks)
    data_flat = b"".join(chunks)

    # the batch call advances the ivs in place, so keep pristine copies
    ivs0 = bytearray(os.urandom(16 * 10))

    batched = aes.ctr256_encrypt_batch(data_flat, sizes, key, bytearray(ivs0), bytearray(10))

    individual = b"".join(
        aes.ctr256_encrypt(c, key, bytearray(ivs0[16 * i:16 * (i + 1)]), bytearray(1))
        for i, c in enumerate(chunks)
    )

    assert batched == individual


def test_ctr_batch_round_trips():
    key = os.urandom(32)
    chunks = [os.urandom(100 * 1024) for _ in range(10)]
    sizes = _sizes(chunks)
    data_flat = b"".join(chunks)
    ivs0 = bytearray(os.urandom(16 * 10))

    enc = aes.ctr256_encrypt_batch(data_flat, sizes, key, bytearray(ivs0), bytearray(10))
    dec = aes.ctr256_decrypt_batch(enc, sizes, key, bytearray(ivs0), bytearray(10))

    assert dec == data_flat


def test_ctr_batch_is_not_slower_than_individual_calls():
    key = os.urandom(32)
    chunks = [os.urandom(100 * 1024) for _ in range(10)]
    sizes = _sizes(chunks)
    data_flat = b"".join(chunks)

    def batch():
        ivs = bytearray(os.urandom(16 * 10))
        states = bytearray(10)
        return aes.ctr256_encrypt_batch(data_flat, sizes, key, ivs, states)

    def individual():
        out = []
        for c in chunks:
            out.append(aes.ctr256_encrypt(c, key, bytearray(os.urandom(16)), bytearray(1)))
        return b"".join(out)

    batch()
    individual()

    t0 = time.perf_counter()
    for _ in range(50):
        batch()
    batch_s = time.perf_counter() - t0

    t0 = time.perf_counter()
    for _ in range(50):
        individual()
    ind_s = time.perf_counter() - t0

    # the batch call exists to amortize per-call overhead; it must not be
    # dramatically slower than the loop it replaces (generous 2x slack for
    # noisy shared runners)
    assert batch_s <= ind_s * 2, f"batch {batch_s:.3f}s vs individual {ind_s:.3f}s"


def test_ige_round_trip():
    key = os.urandom(32)
    iv = os.urandom(32)
    data = os.urandom(1024 * 16)

    assert aes.ige256_decrypt(aes.ige256_encrypt(data, key, iv), key, iv) == data


# ---------------------------------------------------------------- parser


async def test_plain_text_parse_matches_the_full_scan_result():
    parser = Parser(None)
    text = "renamed_file_2024_final_v2.mkv"

    for mode in (None, enums.ParseMode.MARKDOWN, enums.ParseMode.HTML):
        fast = await parser.parse(text, mode)
        assert fast == {"message": text, "entities": None}


async def test_plain_text_parse_throughput_floor():
    parser = Parser(None)
    text = "a plain caption without any markup at all"

    await parser.parse(text)

    n = 5000
    t0 = time.perf_counter()
    for _ in range(n):
        await parser.parse(text)
    elapsed = time.perf_counter() - t0

    rate = n / elapsed
    # the fast path is a marker scan + dict build: hundreds of thousands of
    # ops/s on a quiet machine; 20k/s leaves an order of magnitude of slack
    assert rate > 20_000, f"plain parse {rate:.0f} ops/s"


async def test_markup_parse_throughput_floor():
    parser = Parser(None)
    text = "**bold** and _italic_ and `code` and [a link](https://example.com)"

    r = await parser.parse(text)
    assert r["entities"], "markup text must still produce entities"

    n = 2000
    t0 = time.perf_counter()
    for _ in range(n):
        await parser.parse(text)
    elapsed = time.perf_counter() - t0

    rate = n / elapsed
    assert rate > 2_000, f"markup parse {rate:.0f} ops/s"


# ---------------------------------------------------------------- message parse


def _bench_message():
    user = raw.types.User(
        id=1,
        first_name="Ann",
        username="ann",
        access_hash=1,
        bot=False,
        usernames=[],
        restriction_reason=[],
    )
    channel = raw.types.Channel(
        id=100,
        title="Chan",
        access_hash=1,
        photo=None,
        date=1700000000,
        usernames=[],
        restriction_reason=[],
    )
    message = raw.types.Message(
        id=1,
        peer_id=raw.types.PeerChannel(channel_id=100),
        from_id=raw.types.PeerUser(user_id=1),
        date=1700000000,
        restriction_reason=[],
        message="hello world " * 4,
        entities=[
            raw.types.MessageEntityBold(offset=0, length=5),
            raw.types.MessageEntityMention(offset=6, length=5),
        ],
    )

    client = Mock()
    client.me = Mock(id=999, is_bot=True, is_premium=False)
    client.message_cache = {}
    client.parse_mode = None

    return client, message, {1: user}, {100: channel}


async def test_message_parse_correctness_and_throughput_floor():
    client, message, users, chats = _bench_message()
    blob = message.write()

    parsed = await types.Message._parse(client, message, users, chats, replies=0)
    assert parsed.text == message.message
    assert len(parsed.entities) == 2
    assert raw.core.TLObject.read(BytesIO(blob)).message == message.message

    n = 500
    t0 = time.perf_counter()
    for _ in range(n):
        await types.Message._parse(client, message, users, chats, replies=0)
    elapsed = time.perf_counter() - t0

    rate = n / elapsed
    # full message parse is thousands of ops/s even on a loaded runner;
    # 500/s is the regression floor, an order of magnitude below baseline
    assert rate > 500, f"message parse {rate:.0f} ops/s"
