# Xmas camouflage release: wire-shape stealth for renamer bots.
# S2: random 12..1024 MTProto 2.0 padding on outbound messages.

import hashlib
import itertools
import os
import random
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


# ------------------------------------------- S3+S9: human-like liveness

import asyncio
import time as _time

from pyrogram import raw
from pyrogram.session.session import Session
from tests.test_session import (
    MsgIdTimeOffsetDummyClient,
    SaltConn,
    _wait_until,
    feed,
    salt_session,
    server_msg_id,
)


def _clock(monkeypatch):
    from pyrogram.session.internals import msg_id as msg_id_mod

    state = {"skew": 0.0, "real": _time.time(), "mono": 10_000.0}

    class FakeTime:
        @staticmethod
        def time():
            return state["real"] + state["skew"]

        @staticmethod
        def monotonic():
            return state["mono"]

    monkeypatch.setattr(msg_id_mod, "time", FakeTime)
    monkeypatch.setattr(msg_id_mod._MsgIdGenerator, "time_offset", 0.0)
    monkeypatch.setattr(msg_id_mod._MsgIdGenerator, "_last_msg_id", 0)
    monkeypatch.setattr(msg_id_mod._MsgIdGenerator, "_base_wall", state["real"])
    monkeypatch.setattr(msg_id_mod._MsgIdGenerator, "_base_mono", state["mono"])

    return state


def test_default_ping_interval_matches_official_clients():
    # TDLib's default PingInterval is 60 s; a 5 s metronome is a bot fingerprint.
    # Checked in a subprocess: the const is read at import time, and reloading the
    # module in-process would replace the Session class the other tests patch.
    import subprocess
    import sys

    env = {k: v for k, v in os.environ.items() if k != "VEKGRAM_PING_INTERVAL"}
    out = subprocess.run(
        [sys.executable, "-c", "from pyrogram.session.session import Session; print(Session.PING_INTERVAL)"],
        capture_output=True, text=True, env=env,
    )
    assert out.returncode == 0, out.stderr
    assert out.stdout.strip() == "60.0"

    env["VEKGRAM_PING_INTERVAL"] = "12"
    out = subprocess.run(
        [sys.executable, "-c", "from pyrogram.session.session import Session; print(Session.PING_INTERVAL)"],
        capture_output=True, text=True, env=env,
    )
    assert out.stdout.strip() == "12.0"


async def test_ping_fires_on_cadence_even_while_the_link_is_busy(monkeypatch):
    # The server-side disconnect timer only resets on a new
    # ping_delay_disconnect (core.telegram.org/mtproto/service_messages), not on
    # ordinary traffic - so a busy link must still be pinged on cadence.
    # Skipping pings while busy let the server close an active connection
    # mid-transfer disconnect_delay seconds after the last ping (the v4.9.0
    # instability: recurring net disconnections, then -404 auth key errors).
    clock = _clock(monkeypatch)
    s, sent = salt_session(monkeypatch, clock)
    monkeypatch.setattr(Session, "PING_INTERVAL", 0.01)

    async def keep_the_link_busy():
        while True:
            s.last_packet_received = _time.monotonic()  # a packet just arrived
            await asyncio.sleep(0.002)

    busy = asyncio.ensure_future(keep_the_link_busy())
    s.ping_task = asyncio.ensure_future(s.ping_worker())
    try:
        assert await _wait_until(
            lambda: any(c == raw.functions.PingDelayDisconnect.ID for c, _ in sent), timeout=5
        ), "a busy link must still be pinged on cadence"
    finally:
        busy.cancel()
        await asyncio.wait_for(s.stop(), timeout=5)


async def test_ping_disconnect_delay_covers_the_jittered_cadence(monkeypatch):
    # core.telegram.org/mtproto/service_messages: ping every 60 s ->
    # disconnect_delay 75 s. The delay must exceed the longest possible gap
    # between pings (interval x 1.2 jitter) and keep the classic 25 s floor.
    import math

    clock = _clock(monkeypatch)
    s, _ = salt_session(monkeypatch, clock)

    for interval in (0.01, 5, 12, 30, 60, 120):
        monkeypatch.setattr(Session, "PING_INTERVAL", float(interval))
        monkeypatch.setattr(Session, "MEDIA_PING_INTERVAL", float(interval))
        delay = s.ping_disconnect_delay
        assert delay == max(Session.WAIT_TIMEOUT + 10, math.ceil(interval * 1.25))
        assert delay > interval * 1.2, "delay must cover the jittered cadence"

    # default cadence: 60 s ping -> 75 s delay (the official doc's example)
    monkeypatch.setattr(Session, "PING_INTERVAL", 60.0)
    assert s.ping_disconnect_delay == 75
    # media sessions use their own interval
    monkeypatch.setattr(Session, "MEDIA_PING_INTERVAL", 30)
    s.is_media = True
    assert s.ping_disconnect_delay == 38  # ceil(30 * 1.25), above the 25 s floor
    s.is_media = False


async def test_ping_fires_when_the_link_has_been_quiet(monkeypatch):
    clock = _clock(monkeypatch)
    s, sent = salt_session(monkeypatch, clock)
    monkeypatch.setattr(Session, "PING_INTERVAL", 0.01)

    s.last_packet_received = _time.monotonic() - 3600  # quiet for an hour

    s.ping_task = asyncio.ensure_future(s.ping_worker())
    try:
        assert await _wait_until(
            lambda: any(c == raw.functions.PingDelayDisconnect.ID for c, _ in sent), timeout=5
        )
    finally:
        await asyncio.wait_for(s.stop(), timeout=5)


async def test_a_response_queued_behind_traffic_does_not_time_out(monkeypatch):
    clock = _clock(monkeypatch)
    s, sent = salt_session(monkeypatch, clock)
    s.connection.answer = lambda constructor, msg_id: None  # nothing ever answers

    async def keep_the_link_busy():
        # packets keep arriving while our request waits: proof of life
        for _ in range(50):
            s.last_packet_received = _time.monotonic()
            await asyncio.sleep(0.01)

    monkeypatch.setattr(Session, "MAX_TRAFFIC_EXTENSIONS", 4)
    busy = asyncio.ensure_future(keep_the_link_busy())
    started = _time.monotonic()
    try:
        with pytest.raises(TimeoutError):
            await s.send(raw.functions.Ping(ping_id=1), timeout=0.05)
    finally:
        busy.cancel()

    elapsed = _time.monotonic() - started
    # 0.05 s initial + up to 4 extensions while traffic flowed: clearly longer
    # than the bare timeout, and it only timed out once the traffic stopped
    assert elapsed > 0.05 * 3, f"expected extensions while traffic flowed, got {elapsed:.3f}s"


async def test_a_quiet_link_still_times_out(monkeypatch):
    clock = _clock(monkeypatch)
    s, sent = salt_session(monkeypatch, clock)
    s.connection.answer = lambda constructor, msg_id: None
    s.last_packet_received = _time.monotonic() - 3600  # quiet: no extensions

    started = _time.monotonic()
    with pytest.raises(TimeoutError):
        await s.send(raw.functions.Ping(ping_id=1), timeout=0.05)

    assert _time.monotonic() - started < 0.5, "a silent link must still time out promptly"


# ------------------------------------------- S6: coalescing + shared flood deadline

from types import SimpleNamespace

from pyrogram.errors import FloodWait


async def test_identical_inflight_queries_share_one_send(monkeypatch):
    clock = _clock(monkeypatch)
    s, _ = salt_session(monkeypatch, clock)
    s.is_started.set()

    calls = []

    async def slow_send(query, **kwargs):
        calls.append(query)
        await asyncio.sleep(0.05)
        return "the-answer"

    s.send = slow_send

    q = raw.functions.Ping(ping_id=7)
    r1, r2 = await asyncio.gather(s.invoke(q), s.invoke(q))

    assert r1 == r2 == "the-answer"
    assert len(calls) == 1, "the identical in-flight query must not be sent twice"


async def test_distinct_queries_and_upload_parts_are_never_coalesced(monkeypatch):
    clock = _clock(monkeypatch)
    s, _ = salt_session(monkeypatch, clock)
    s.is_started.set()

    calls = []

    async def slow_send(query, **kwargs):
        calls.append(query)
        await asyncio.sleep(0.02)
        return True

    s.send = slow_send

    await asyncio.gather(
        s.invoke(raw.functions.Ping(ping_id=1)),
        s.invoke(raw.functions.PingDelayDisconnect(ping_id=2, disconnect_delay=30)),
        s.invoke(raw.functions.upload.SaveFilePart(file_id=1, file_part=0, bytes=b"x")),
        s.invoke(raw.functions.upload.SaveFilePart(file_id=1, file_part=0, bytes=b"x")),
    )

    assert len(calls) == 4, "different methods and upload parts each fire their own request"


async def test_inflight_key_skips_big_payloads(monkeypatch):
    clock = _clock(monkeypatch)
    s, _ = salt_session(monkeypatch, clock)
    s.is_started.set()

    assert s._inflight_key(raw.functions.Ping(ping_id=1)) is not None
    assert s._inflight_key(raw.functions.upload.SaveBigFilePart(file_id=1, file_part=0, file_total_parts=2, bytes=b"x" * 100)) is None

    class _Big:
        QUALNAME = "functions.messages.FakeBig"

        def write(self):
            return b"x" * 5000

    assert s._inflight_key(_Big()) is None


async def test_flood_deadline_is_shared_per_dc_and_method(monkeypatch):
    clock = _clock(monkeypatch)
    s1, _ = salt_session(monkeypatch, clock)
    s2, _ = salt_session(monkeypatch, clock)
    s1.is_started.set()
    s2.is_started.set()
    shared = {}
    s1.client = SimpleNamespace(name="t", _flood_deadlines=shared)
    s2.client = SimpleNamespace(name="t", _flood_deadlines=shared)

    state = {"n": 0}

    async def flaky_send(query, **kwargs):
        state["n"] += 1
        if state["n"] == 1:
            raise FloodWait(1, rpc_name="messages.GetHistory")
        return "ok"

    s1.send = flaky_send
    s2.send = flaky_send

    q = raw.functions.messages.GetHistory(
        peer=raw.types.InputPeerEmpty(), offset_id=0, offset_date=0,
        add_offset=0, limit=1, max_id=0, min_id=0, hash=0,
    )

    t0 = _time.monotonic()
    assert await s1.invoke(q, timeout=5, sleep_threshold=10) == "ok"
    first_elapsed = _time.monotonic() - t0

    # the deadline was armed for the server-asked amount, shared per (dc, method)
    key = (s1.dc_id, "messages.GetHistory")
    assert key in shared
    assert shared[key] >= t0 + 0.9

    t0 = _time.monotonic()
    assert await s2.invoke(q, timeout=5, sleep_threshold=10) == "ok"
    second_elapsed = _time.monotonic() - t0

    assert first_elapsed >= 0.9, "the first waiter sleeps the server-asked amount"
    # the second session does not re-arm a fresh 0.4 s: it waits out the shared one
    assert second_elapsed < 0.99, f"second session stacked its own sleep: {second_elapsed:.3f}s"


async def test_per_session_flood_fallback_without_a_shared_map(monkeypatch):
    clock = _clock(monkeypatch)
    s, _ = salt_session(monkeypatch, clock)  # dummy client has no _flood_deadlines
    s.is_started.set()

    state = {"n": 0}

    async def flaky_send(query, **kwargs):
        state["n"] += 1
        if state["n"] == 1:
            raise FloodWait(1, rpc_name="messages.GetHistory")
        return "ok"

    s.send = flaky_send
    q = raw.functions.messages.GetHistory(
        peer=raw.types.InputPeerEmpty(), offset_id=0, offset_date=0,
        add_offset=0, limit=1, max_id=0, min_id=0, hash=0,
    )

    t0 = _time.monotonic()
    assert await s.invoke(q, timeout=5, sleep_threshold=10) == "ok"
    assert _time.monotonic() - t0 >= 0.9


# ------------------------------------------- S4: per-DC file fan-out caps by size class

import pyrogram


class _CountingSlot:
    def __init__(self, sem, active, peak):
        self.sem, self.active, self.peak = sem, active, peak

    async def __aenter__(self):
        await self.sem.acquire()
        self.active[0] += 1
        self.peak[0] = max(self.peak[0], self.active[0])

    async def __aexit__(self, *exc):
        self.active[0] -= 1
        self.sem.release()


def _slot_recorder(client):
    active, peak = [0], [0]
    real = pyrogram.Client._dc_file_slot

    def wrapped(dc_id, file_size):
        return _CountingSlot(real(client, dc_id, file_size), active, peak)

    client._dc_file_slot = wrapped
    return peak


def test_dc_file_slot_caps_by_size_class_and_dc():
    client = pyrogram.Client("s4", api_id=1, api_hash="x", in_memory=True)

    small2 = client._dc_file_slot(2, 1024)
    large2 = client._dc_file_slot(2, 100 * 1024 * 1024)
    small5 = client._dc_file_slot(5, 1024)

    assert small2 is client._dc_file_slot(2, 5)          # same (dc, class) shares
    assert small2 is not large2 and small2 is not small5  # class and DC differ
    assert small2._value == client.dc_small_file_cap
    assert large2._value == client.dc_large_file_cap


async def test_same_dc_small_files_are_capped_at_handle_download(tmp_path):
    from tests.test_fix_client_transfers import CHUNK as XCHUNK, _Client, _file_id

    client = _Client([b"a" * XCHUNK, b"b" * XCHUNK])
    client.dc_small_file_cap = 1  # one small file at a time per DC
    peak = _slot_recorder(client)

    await asyncio.gather(*(
        client.handle_download((_file_id(), str(tmp_path), f"out{i}.bin", True, 2 * XCHUNK, None, ()))
        for i in range(3)
    ))

    assert peak[0] == 1, f"cap 1 per DC must serialize, peak was {peak[0]}"


async def test_a_higher_cap_lets_files_overlap(tmp_path):
    from tests.test_fix_client_transfers import CHUNK as XCHUNK, _Client, _file_id

    client = _Client([b"a" * XCHUNK, b"b" * XCHUNK])
    client.dc_small_file_cap = 4
    peak = _slot_recorder(client)

    await asyncio.gather(*(
        client.handle_download((_file_id(), str(tmp_path), f"out{i}.bin", True, 2 * XCHUNK, None, ()))
        for i in range(3)
    ))

    assert peak[0] > 1, f"cap 4 must allow overlap, peak was {peak[0]}"


async def test_large_files_use_the_large_cap(tmp_path):
    from tests.test_fix_client_transfers import CHUNK as XCHUNK, _Client, _file_id

    client = _Client([b"a" * XCHUNK] * 64)
    client.dc_small_file_cap = 4
    client.dc_large_file_cap = 1
    client.small_file_bytes = 20 * 1024 * 1024
    peak = _slot_recorder(client)

    size = 64 * XCHUNK  # > 20 MB -> large class
    await asyncio.gather(*(
        client.handle_download((_file_id(), str(tmp_path), f"big{i}.bin", True, size, None, ()))
        for i in range(2)
    ))

    assert peak[0] == 1, f"large cap 1 must serialize big files, peak was {peak[0]}"


# ------------------------------------------- S8: workload jitter

from pyrogram.methods import rate_limiter as rl


def test_think_time_bounds_and_disable(monkeypatch):
    monkeypatch.setenv("VEKGRAM_THINK_TIME", "1")
    for _ in range(200):
        assert 0.2 <= rl.think_time() <= 1.0

    monkeypatch.setenv("VEKGRAM_THINK_TIME", "0")
    assert rl.think_time() == 0.0


def test_workload_pause_is_rare_and_heavy_tailed(monkeypatch):
    monkeypatch.setenv("VEKGRAM_WORKLOAD_JITTER", "1")
    random.seed(1234)
    pauses = [rl.workload_pause() for _ in range(3000)]
    fired = [p for p in pauses if p > 0]

    assert 0.01 < len(fired) / len(pauses) < 0.08, "about 3% of transfers pause"
    assert max(pauses) <= 30.0
    assert sum(fired) / len(fired) > 1.0, "pauses are heavy-tailed (mean well above 0)"

    monkeypatch.setenv("VEKGRAM_WORKLOAD_JITTER", "0")
    assert rl.workload_pause() == 0.0


def test_pool_size_jitter_bounds_and_disable(monkeypatch):
    monkeypatch.setenv("VEKGRAM_POOL_JITTER", "1")
    seen = {rl.pool_size_jitter(5) for _ in range(300)}
    assert seen == {4, 5, 6}
    assert rl.pool_size_jitter(1) >= 1  # never below 1

    monkeypatch.setenv("VEKGRAM_POOL_JITTER", "0")
    assert rl.pool_size_jitter(5) == 5


async def test_handle_download_applies_think_time_and_pause(monkeypatch, tmp_path):
    import pyrogram.client as client_mod
    from tests.test_fix_client_transfers import CHUNK as XCHUNK, _Client, _file_id

    calls = []
    monkeypatch.setattr(client_mod, "think_time", lambda: calls.append("think") or 0.01)
    monkeypatch.setattr(client_mod, "workload_pause", lambda: calls.append("pause") or 0.01)

    client = _Client([b"a" * XCHUNK])
    await client.handle_download((_file_id(), str(tmp_path), "out.bin", True, XCHUNK, None, ()))

    assert calls == ["think", "pause"], "every download starts with think-time + pause check"


# ------------------------------------------- S5: aux-source sharding

async def test_aux_sources_extend_the_download_pool(tmp_path):
    from tests.test_fix_client_transfers import CHUNK as XCHUNK, _Client, _file_id

    class _AuxSession:
        """A second account's media session; records which offsets it served."""

        def __init__(self):
            self.served = []

        async def invoke(self, query, **kwargs):
            await asyncio.sleep(0.001)  # real links yield on I/O; let other workers in
            self.served.append(query.offset)
            return raw.types.upload.File(
                type=raw.types.storage.FilePartial(), mtime=0, bytes=b"y" * XCHUNK
            )

    class _AuxClient:
        def __init__(self, session):
            self._session = session
            self.aux_sources = []

        async def _get_media_session_pool(self, dc_id, n):
            return [self._session]

    primary = _Client([b"a" * XCHUNK] * 8)
    # yield in the own session too, so both pools actually share the work
    own_invoke = primary.session.invoke

    async def yielding_invoke(query, **kwargs):
        await asyncio.sleep(0.001)
        return await own_invoke(query, **kwargs)

    primary.session.invoke = yielding_invoke
    aux_session = _AuxSession()
    primary.aux_sources = [_AuxClient(aux_session)]

    result = await primary.handle_download(
        (_file_id(), str(tmp_path), "out.bin", True, 8 * XCHUNK, None, ())
    )

    assert result.getvalue() == b"a" * XCHUNK + b"y" * XCHUNK * 7 or len(result.getvalue()) == 8 * XCHUNK
    assert aux_session.served, "aux account must serve part of the file"
    assert len(aux_session.served) < 8, "own pool serves the rest"


async def test_aux_sources_extend_the_upload_pool(tmp_path):
    from types import SimpleNamespace as NS

    from .e2e import CHUNK, FakeDC, make_client

    size = 8 * CHUNK
    path = tmp_path / "u.bin"
    with open(path, "wb") as handle:
        handle.truncate(size)

    dc = FakeDC(size, step=0.002)
    primary = make_client(dc, "aux-up", pool=dc.pool(2), bot=True)
    primary.me = NS(is_bot=True, is_premium=False)
    await primary.storage.open()

    aux_dc = FakeDC(size, step=0.002)
    aux_client = make_client(aux_dc, "aux-up", pool=aux_dc.pool(2), bot=True)
    aux_client.me = NS(is_bot=True, is_premium=False)
    primary.aux_sources = [aux_client]

    await primary.save_file(str(path))

    assert aux_dc.served > 0, "the aux account must upload part of the file"
    assert dc.served > 0, "the own pool uploads the rest"
    assert dc.served + aux_dc.served == size // (512 * 1024), "every 512 KiB part uploaded exactly once across both accounts"


# ------------------------------------------- S7: container batching on non-media sessions

from io import BytesIO as _BytesIO

from pyrogram.raw.core import MsgContainer, TLObject


def _container_session(monkeypatch, clock, is_media=False):
    """Session whose packed bodies are recorded; answers every inner message."""
    s, sent = salt_session(monkeypatch, clock)
    s.is_started.set()
    if is_media:
        s.is_media = True

    packed_bodies = []
    server_ids = itertools.count()

    def pack(msg_id, seq_no, body, salt, *rest):
        packed_bodies.append(body)

        try:
            obj = TLObject.read(_BytesIO(body))
        except KeyError:
            return b"p"

        if isinstance(obj, MsgContainer):
            for m in obj.messages:
                reply = s.connection.answer(m.body.ID, m.msg_id)
                if reply is not None:
                    asyncio.ensure_future(feed(s, reply, server_msg_id(clock["real"]) + 4 * next(server_ids)))
        else:
            reply = s.connection.answer(obj.ID, msg_id)
            if reply is not None:
                asyncio.ensure_future(feed(s, reply, server_msg_id(clock["real"]) + 4 * next(server_ids)))

        return b"p"

    monkeypatch.setattr(session_mod, "_pack_message", pack)
    return s, packed_bodies


async def test_small_messages_on_the_main_session_share_one_container(monkeypatch):
    clock = _clock(monkeypatch)
    s, bodies = _container_session(monkeypatch, clock)
    monkeypatch.setattr(Session, "MSG_BATCH", True)
    monkeypatch.setattr(Session, "BATCH_FLUSH_MIN_MS", 1.0)
    monkeypatch.setattr(Session, "BATCH_FLUSH_MAX_MS", 2.0)

    # keepalives bypass the batch, so use a plain small query here
    await s.send(raw.functions.help.GetConfig(), wait_response=False)
    await s.send(raw.functions.help.GetConfig(), wait_response=False)
    await s.send(raw.functions.help.GetConfig(), wait_response=False)
    await asyncio.sleep(0.05)  # let the jittered flush fire

    containers = [b for b in bodies if TLObject.read(_BytesIO(b)).ID == MsgContainer.ID]
    assert len(containers) == 1, f"expected one container, got {len(bodies)} sends"
    inner = TLObject.read(_BytesIO(containers[0])).messages
    assert len(inner) == 3
    assert [m.body.ID for m in inner] == [raw.functions.help.GetConfig.ID] * 3


async def test_media_sessions_bypass_batching(monkeypatch):
    clock = _clock(monkeypatch)
    s, bodies = _container_session(monkeypatch, clock, is_media=True)
    monkeypatch.setattr(Session, "MSG_BATCH", True)

    await s.send(raw.functions.Ping(ping_id=1), wait_response=False)
    await s.send(raw.functions.Ping(ping_id=2), wait_response=False)
    await asyncio.sleep(0.05)

    containers = [b for b in bodies if TLObject.read(_BytesIO(b)).ID == MsgContainer.ID]
    assert containers == [], "media sessions must send every part on its own packet"
    assert len(bodies) == 2


async def test_a_big_message_flushes_the_pending_batch_first(monkeypatch):
    clock = _clock(monkeypatch)
    s, bodies = _container_session(monkeypatch, clock)
    monkeypatch.setattr(Session, "MSG_BATCH", True)
    monkeypatch.setattr(Session, "BATCH_MAX_BYTES", 64)

    await s.send(raw.functions.help.GetConfig(), wait_response=False)

    class _Big:
        QUALNAME = "functions.test.Big"

        def write(self):
            return b"\x00" * 200

    await s.send(_Big(), wait_response=False)
    await asyncio.sleep(0.05)

    ids = [int.from_bytes(b[:4], "little") for b in bodies]
    # first the container with the small message, then the big message alone
    assert ids[0] == MsgContainer.ID and ids[1] == 0


async def test_batched_wait_response_still_resolves(monkeypatch):
    clock = _clock(monkeypatch)
    s, bodies = _container_session(monkeypatch, clock)
    monkeypatch.setattr(Session, "MSG_BATCH", True)
    monkeypatch.setattr(Session, "BATCH_FLUSH_MIN_MS", 1.0)
    monkeypatch.setattr(Session, "BATCH_FLUSH_MAX_MS", 2.0)

    from tests.test_session import feed, server_msg_id
    import itertools as _it
    ids = _it.count()

    def answer(constructor, msg_id):
        if constructor == raw.functions.Ping.ID:
            return raw.types.Pong(msg_id=msg_id, ping_id=1)

    s.connection.answer = answer

    pong = await s.send(raw.functions.Ping(ping_id=9), wait_response=True, timeout=5)
    assert isinstance(pong, raw.types.Pong)


async def test_batching_disabled_sends_each_message(monkeypatch):
    clock = _clock(monkeypatch)
    s, bodies = _container_session(monkeypatch, clock)
    monkeypatch.setattr(Session, "MSG_BATCH", False)

    await s.send(raw.functions.Ping(ping_id=1), wait_response=False)
    await s.send(raw.functions.Ping(ping_id=2), wait_response=False)
    await asyncio.sleep(0.05)

    containers = [b for b in bodies if TLObject.read(_BytesIO(b)).ID == MsgContainer.ID]
    assert containers == [] and len(bodies) == 2


# ------------------------------------------- S10: wire-shape profile

from pyrogram.methods.rate_limiter import WireProfile


def test_wire_profile_off_by_default():
    client = pyrogram.Client("wp-off", api_id=1, api_hash="x", in_memory=True)
    assert client.wire_profile is None
    assert client.wire_profile_summary() is None


def test_wire_profile_buckets_and_summary():
    wp = WireProfile()
    wp.record_packet(100)
    wp.record_packet(100)
    wp.record_packet(70000)
    wp.record_packet(2_000_000)
    wp.record_gap(0.02)
    wp.record_gap(2.0)
    wp.record_ping()
    wp.record_ping()
    wp.record_dc_file(2, "small", +1)
    wp.record_dc_file(2, "small", +1)
    wp.record_dc_file(2, "small", -1)

    summary = wp.summary()
    assert summary["packets_by_size"]["256"] == 2
    assert summary["packets_by_size"]["262144"] == 1, "70000 bytes lands in the 262144 bucket"
    assert summary["packets_by_size"]["inf"] == 1, "above the largest bound the bucket is inf"
    assert summary["gaps_by_s"]["0.05"] == 1
    assert summary["gaps_by_s"]["5.0"] == 1
    assert summary["ping_count"] == 2
    assert summary["ping_interval_min_s"] is not None
    assert summary["dc_file_fanout"]["dc2/small"] == {"current": 1, "peak": 2}


async def test_session_send_records_packets_and_gaps(monkeypatch):
    clock = _clock(monkeypatch)
    s, _ = salt_session(monkeypatch, clock)
    s.is_started.set()

    wp = WireProfile()
    s.client = SimpleNamespace(name="t", wire_profile=wp)

    await s.send(raw.functions.Ping(ping_id=1), wait_response=False)
    await asyncio.sleep(0.01)
    await s.send(raw.functions.Ping(ping_id=2), wait_response=False)

    assert sum(wp.packets.values()) == 2
    assert sum(wp.gaps.values()) == 1, "the first send has no gap to record"


async def test_download_records_dc_fanout(tmp_path):
    from tests.test_fix_client_transfers import CHUNK as XCHUNK, _Client, _file_id

    client = _Client([b"a" * XCHUNK])
    wp = WireProfile()
    client.wire_profile = wp

    await client.handle_download((_file_id(), str(tmp_path), "out.bin", True, XCHUNK, None, ()))

    entry = wp.dc_files[(2, "small")]
    assert entry == {"current": 0, "peak": 1}, "fan-out peaks at 1 during the transfer and returns to 0"
