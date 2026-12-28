# v5.0.0 stability pass (wzgram comparison):
#  F1 ping_delay_disconnect must be sent on every cadence (the server-side
#     disconnect timer only resets on a new ping, not on ordinary traffic) and
#     its disconnect_delay must stay above the jittered ping cadence - otherwise
#     the server closes active connections, which showed up as recurring net
#     disconnections followed by -404 auth key errors.
#  F2 a flushed msg_container must list inner messages in msg_id order (a lower
#     msg_id after a higher one is bad_msg_notification 16).
#  F3 the in-flight coalescing map must only drop its own task.
#  F4 the main session must be rebuilt with a fresh auth key when the DC
#     refuses the old one (-404 x KEY_REJECTIONS), instead of looping forever.

import asyncio
import math
import time as _time
from io import BytesIO

import pytest

from pyrogram import raw
from pyrogram.raw.core import TLObject, Message, MsgContainer
from pyrogram.session import session as session_mod
from pyrogram.session.session import Session
from tests.test_session import (
    MsgIdTimeOffsetDummyClient,
    SaltConn,
    _wait_until,
    salt_session,
)


def _pack_recorder(monkeypatch, s, captured):
    def pack(msg_id, seq_no, body, salt, *rest):
        captured.append(bytes(body))
        return b"p"

    monkeypatch.setattr(session_mod, "_pack_message", pack)


# ------------------------------------------------------------- F1: ping liveness

async def test_ping_fires_while_the_link_is_busy_and_carries_a_safe_delay(monkeypatch):
    from tests.test_xmas_camouflage import _clock

    clock = _clock(monkeypatch)
    s = Session(MsgIdTimeOffsetDummyClient(), 2, b"\x00" * 256, False, crypto_executor=None)
    s.connection = SaltConn()
    pings = []

    def pack(msg_id, seq_no, body, salt, *rest):
        ctor = int.from_bytes(bytes(body[:4]), "little")
        if ctor == raw.functions.PingDelayDisconnect.ID:
            pings.append(raw.functions.PingDelayDisconnect.read(BytesIO(bytes(body[4:]))))
        return b"p"

    monkeypatch.setattr(session_mod, "_pack_message", pack)
    monkeypatch.setattr(Session, "PING_INTERVAL", 0.01)

    async def keep_the_link_busy():
        while True:
            s.last_packet_received = _time.monotonic()
            await asyncio.sleep(0.002)

    busy = asyncio.ensure_future(keep_the_link_busy())
    s.ping_task = asyncio.ensure_future(s.ping_worker())
    try:
        assert await _wait_until(lambda: len(pings) >= 1, timeout=5), (
            "the server only resets its disconnect timer on a new "
            "ping_delay_disconnect - a busy link must still be pinged"
        )
    finally:
        busy.cancel()
        await asyncio.wait_for(s.stop(), timeout=5)

    for p in pings:
        # the delay must cover the longest possible gap between pings
        # (interval x 1.2 jitter) and keep the classic 25 s floor
        assert p.disconnect_delay == max(Session.WAIT_TIMEOUT + 10, math.ceil(0.01 * 1.25))
        assert p.disconnect_delay > 1.2 * Session.PING_INTERVAL


async def test_ping_disconnect_delay_scales_with_the_interval(monkeypatch):
    from tests.test_xmas_camouflage import _clock

    clock = _clock(monkeypatch)
    s, _ = salt_session(monkeypatch, clock)

    # the official doc's example: 60 s pings -> 75 s disconnect_delay
    monkeypatch.setattr(Session, "PING_INTERVAL", 60.0)
    assert s.ping_disconnect_delay == 75

    monkeypatch.setattr(Session, "PING_INTERVAL", 5.0)
    assert s.ping_disconnect_delay == Session.WAIT_TIMEOUT + 10  # wzgram's 25 s floor

    monkeypatch.setattr(Session, "MEDIA_PING_INTERVAL", 30)
    s.is_media = True
    assert s.ping_disconnect_delay == 38  # ceil(30 * 1.25) > 30 * 1.2 jitter
    s.is_media = False

    for interval in (0.01, 1, 12, 45, 90, 300):
        monkeypatch.setattr(Session, "PING_INTERVAL", float(interval))
        assert s.ping_disconnect_delay > interval * 1.2


async def test_keepalives_never_wait_in_a_container_batch(monkeypatch):
    # a ping inside a msg_container might not reset the server's disconnect
    # timer on its own, and a failed flush would drop it: keepalives go direct
    from tests.test_xmas_camouflage import _clock

    clock = _clock(monkeypatch)
    s = Session(MsgIdTimeOffsetDummyClient(), 2, b"\x00" * 256, False, crypto_executor=None)
    s.connection = SaltConn()
    captured = []
    _pack_recorder(monkeypatch, s, captured)
    monkeypatch.setattr(Session, "MSG_BATCH", True)

    await s.send(raw.functions.PingDelayDisconnect(ping_id=0, disconnect_delay=75), wait_response=False)

    assert len(captured) == 1
    ctor = int.from_bytes(captured[0][:4], "little")
    assert ctor == raw.functions.PingDelayDisconnect.ID, "keepalives must bypass the batch"
    assert s._batch_buf == []


# ------------------------------------------------- F2: container message ordering

async def test_flush_batch_lists_container_messages_in_msg_id_order(monkeypatch):
    s = Session(MsgIdTimeOffsetDummyClient(), 2, b"\x00" * 256, False, crypto_executor=None)
    s.connection = SaltConn()
    captured = []
    _pack_recorder(monkeypatch, s, captured)

    # msg_id is assigned before the batch lock is taken, so two concurrent
    # senders can buffer out of order; the container must be sorted by msg_id
    # or the server flags the lower one as bad_msg_notification 16
    m_high = Message(raw.functions.Ping(ping_id=1), 1002, 1, 12)
    m_low = Message(raw.functions.Ping(ping_id=2), 1001, 1, 12)
    s._batch_buf = [(m_high, m_high.write()), (m_low, m_low.write())]

    await s._flush_batch()

    assert len(captured) == 1
    container = TLObject.read(BytesIO(captured[0]))
    assert isinstance(container, MsgContainer)
    assert [m.msg_id for m in container.messages] == [1001, 1002]


# ------------------------------------------------------- F3: coalescing bookkeeping

async def test_inflight_pop_only_drops_its_own_entry():
    s = Session(MsgIdTimeOffsetDummyClient(), 2, b"\x00" * 256, False, crypto_executor=None)
    task_a = asyncio.get_running_loop().create_future()
    task_b = asyncio.get_running_loop().create_future()

    s._inflight["k"] = task_a
    s._inflight_pop("k", task_b)  # a newer task was stored under the same key
    assert s._inflight["k"] is task_a

    s._inflight_pop("k", task_a)  # our own entry goes away
    assert "k" not in s._inflight


# ------------------------------------------ F4: main-session -404 (auth key) recovery

async def test_main_session_is_rebuilt_with_a_fresh_key_when_refused(monkeypatch):
    import pyrogram.client as client_mod
    from tests.test_methods import FakeAuth, FakeSession, TerminateSessionsFakeClient

    monkeypatch.setattr(client_mod, "Session", FakeSession)
    monkeypatch.setattr(client_mod, "Auth", FakeAuth)

    client = TerminateSessionsFakeClient()
    client.loop = asyncio.get_running_loop()
    client._recreate_main_session = client_mod.Client._recreate_main_session.__get__(client)

    saved = {}

    class Storage:
        async def save(self):
            pass

        async def test_mode(self):
            return False

        async def dc_id(self):
            return 1

        async def server_address(self):
            return "10.0.0.1"

        async def port(self):
            return 443

        async def auth_key(self, value=object):
            if value is not object:
                saved["key"] = value
                return None
            return b"home-key"

    client.storage = Storage()

    old = client.session
    old.auth_key_rejected = True  # the DC answered -404 three times in a row

    fresh = await client.get_session(1)
    await asyncio.sleep(0.05)  # let the background stop() of the old session run

    assert fresh is not old
    assert fresh.auth_key == b"fresh-key"
    assert client.session is fresh
    assert saved.get("key") == b"fresh-key", "the new key must be persisted"
    assert old.stopped
    assert fresh.is_started.is_set()

    # a second call hands out the rebuilt session, no further rebuild
    again = await client.get_session(1)
    assert again is fresh


async def test_healthy_main_session_is_returned_untouched(monkeypatch):
    import pyrogram.client as client_mod
    from tests.test_methods import FakeAuth, FakeSession, TerminateSessionsFakeClient

    monkeypatch.setattr(client_mod, "Session", FakeSession)
    monkeypatch.setattr(client_mod, "Auth", FakeAuth)

    client = TerminateSessionsFakeClient()
    client.loop = asyncio.get_running_loop()

    main = client.session
    assert await client.get_session(1) is main
    assert not main.stopped
