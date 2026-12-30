import ast
import asyncio
import itertools

from pyrogram.raw.core import FutureSalt, FutureSalts

SERVER_NOW = 1_700_000_000
STALE_SALT = 111
CURRENT_SALT = 222
NEXT_SALT = 333
NEW_SALT = 999
import sys
import time
from pathlib import Path

import pytest

import pyrogram
import pyrogram.session.session as session_mod
from pyrogram import raw
from pyrogram.connection import Connection
from pyrogram.connection.transport import TCPAbridged
from pyrogram.errors import (
    AuthKeyUnregistered, BadRequest, FloodWait, PersistentTimestampOutdated, RPCError, ServiceUnavailable
)
from pyrogram.session.internals import msg_id as msg_id_mod, MsgId
from pyrogram.session.session import Session, _serialize_file_part


class DummyClient:
    name = "regress"
    app_version = "1.0"
    device_model = "Test"
    system_version = "Linux"
    lang_code = "en"
    loop = None
    is_media = False
    proxy = None
    ipv6 = False
    protocol_factory = TCPAbridged
    connection_factory = Connection
    init_connection_params = None
    dc_id = 2
    session = None
    connect_handler = None
    disconnect_handler = None

    class storage:
        conn = object()

        @staticmethod
        async def api_id():
            return 1

        @staticmethod
        async def open():
            pass


class _AuthFailThenUnreg:
    kills_with_unregistered_on = 0
    attempts = 0

    def __init__(self, *args, **kwargs):
        _AuthFailThenUnreg.attempts += 1

    async def connect(self):
        if self.attempts == 1:
            raise OSError("transient socket failure")
        raise AuthKeyUnregistered(401, "AUTH_KEY_UNREGISTERED")

    async def close(self):
        pass


class _AlwaysFails:
    attempts = 0

    def __init__(self, *args, **kwargs):
        _AlwaysFails.attempts += 1

    async def connect(self):
        raise OSError("persistent outage")

    async def close(self):
        pass


@pytest.fixture
def session_factory():
    return lambda: Session(
        DummyClient(),
        1,
        b"\x00" * 256,
        False,
        is_media=False,
        crypto_executor=None,
    )


async def test_fatal_auth_after_transient_retry_propagates(monkeypatch, session_factory):
    _AuthFailThenUnreg.attempts = 0
    monkeypatch.setattr(DummyClient, "connection_factory", _AuthFailThenUnreg)

    started = asyncio.get_event_loop().time()
    with pytest.raises(AuthKeyUnregistered):
        await asyncio.wait_for(session_factory().start(), timeout=5)

    elapsed = asyncio.get_event_loop().time() - started
    assert _AuthFailThenUnreg.attempts == 2, (
        f"expected transient OSError then fatal auth, got {_AuthFailThenUnreg.attempts} attempts"
    )
    assert elapsed < 4, f"fatal error should propagate fast, took {elapsed:.1f}s"


async def test_bounded_start_raises_instead_of_looping(monkeypatch, session_factory):
    _AlwaysFails.attempts = 0
    monkeypatch.setattr(DummyClient, "connection_factory", _AlwaysFails)

    started = asyncio.get_event_loop().time()
    with pytest.raises(OSError):
        await asyncio.wait_for(session_factory().start(max_attempts=2), timeout=5)

    elapsed = asyncio.get_event_loop().time() - started
    assert _AlwaysFails.attempts == 2, (
        f"expected start to stop after max_attempts, got {_AlwaysFails.attempts} attempts"
    )
    assert elapsed < 4, f"max_attempts should cap retries, took {elapsed:.1f}s"


class _BlackHoleThenHealthy:
    attempts = 0

    def __init__(self, *args, **kwargs):
        _BlackHoleThenHealthy.attempts += 1
        self.attempt = _BlackHoleThenHealthy.attempts
        self.protocol = type("P", (), {"crypto_executor": None})()
        self.queue = asyncio.Queue()

    async def connect(self):
        pass

    async def close(self):
        pass

    async def send(self, payload):
        if self.attempt >= 2:
            self.queue.put_nowait(b"reply")

    async def recv(self):
        return await self.queue.get()


async def test_start_retry_still_dispatches_packets(monkeypatch, session_factory):
    _BlackHoleThenHealthy.attempts = 0
    monkeypatch.setattr(DummyClient, "connection_factory", _BlackHoleThenHealthy)

    s = session_factory()
    s.is_media = True
    s.is_cdn = True
    handled = []

    async def fake_handle_packet(packet):
        handled.append(packet)
        for result in list(s.results.values()):
            result.value = object()
            result.event.set()

    monkeypatch.setattr(s, "handle_packet", fake_handle_packet)
    monkeypatch.setattr(s.loop, "run_in_executor", lambda ex, fn, *a: _packed())

    await asyncio.wait_for(s.start(max_attempts=4), timeout=30)

    assert _BlackHoleThenHealthy.attempts == 2, (
        f"a healthy second attempt must succeed, took {_BlackHoleThenHealthy.attempts}"
    )
    assert handled, "packets on a retried attempt must reach handle_packet"
    assert not s._stopping, "_stopping must be cleared for each start attempt"

    await s.stop()


async def _packed():
    return b"packed"


class _AlwaysReplies:
    def __init__(self, *args, **kwargs):
        self.protocol = type("P", (), {"crypto_executor": None})()
        self.queue = asyncio.Queue()
        self.lock = asyncio.Lock()

    async def connect(self):
        pass

    async def close(self):
        pass

    async def send(self, payload):
        self.queue.put_nowait(b"reply")

    async def recv(self):
        return await self.queue.get()


async def test_concurrent_flooded_starts_retry_staggered(monkeypatch, session_factory):
    monkeypatch.setattr(DummyClient, "connection_factory", _AlwaysReplies)

    slept = []
    real_sleep = asyncio.sleep

    async def fake_sleep(delay, *args):
        slept.append(delay)
        await real_sleep(0)

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)

    sessions = [session_factory() for _ in range(2)]

    for s in sessions:
        state = {"flooded": False}

        async def fake_handle_packet(packet, s=s, state=state):
            for result in list(s.results.values()):
                if not state["flooded"]:
                    state["flooded"] = True
                    result.value = raw.types.RpcError(error_code=420, error_message="FLOOD_WAIT_1")
                else:
                    result.value = object()
                result.event.set()

        monkeypatch.setattr(s, "handle_packet", fake_handle_packet)
        monkeypatch.setattr(s.loop, "run_in_executor", lambda ex, fn, *a: _packed())

    await asyncio.gather(*(s.start(max_attempts=4) for s in sessions))

    flood_sleeps = [d for d in slept if 1 <= d < 2]
    assert len(flood_sleeps) == 2, f"expected one flood backoff per session, got {slept}"
    assert flood_sleeps[0] != flood_sleeps[1], (
        f"both flooded starts slept the identical backoff {flood_sleeps}; jitter should stagger them"
    )

    for s in sessions:
        await s.stop()


async def test_send_timeout_normalises_error_and_frees_result(monkeypatch, session_factory):
    s = session_factory()

    async def never_completes(payload):
        await asyncio.sleep(30)

    s.connection = type("C", (), {
        "protocol": type("P", (), {"crypto_executor": None})(),
        "send": staticmethod(never_completes),
    })()
    monkeypatch.setattr(s.loop, "run_in_executor", lambda ex, fn, *a: _packed())

    with pytest.raises(TimeoutError, match="send timed out"):
        await s.send(raw.functions.Ping(ping_id=0), timeout=0.05)

    assert not s.results, f"a timed-out send must release its result slot, got {s.results}"


class _OutageConn:
    outage = False

    def __init__(self, *args, **kwargs):
        self.protocol = type("P", (), {"crypto_executor": None})()
        self.queue = asyncio.Queue()

    async def connect(self):
        if _OutageConn.outage:
            raise OSError("no route to host")

    async def close(self):
        pass

    async def send(self, payload):
        if _OutageConn.outage:
            raise OSError("broken pipe")
        self.queue.put_nowait(b"reply")

    async def recv(self):
        while True:
            if _OutageConn.outage:
                return None
            try:
                return self.queue.get_nowait()
            except asyncio.QueueEmpty:
                await asyncio.sleep(0.01)


async def _wait_until(predicate, timeout=10):
    for _ in range(int(timeout / 0.05)):
        if predicate():
            return True
        await asyncio.sleep(0.05)
    return predicate()


async def test_dead_session_rearms_when_network_returns(monkeypatch):
    monkeypatch.setattr(DummyClient, "connection_factory", _OutageConn)
    monkeypatch.setattr(Session, "MAX_RETRIES", 2)
    monkeypatch.setattr(_OutageConn, "outage", False)

    s = Session(DummyClient(), 1, b"\x00" * 256, False, is_media=True, crypto_executor=None)
    s.is_cdn = True

    async def fake_handle_packet(packet):
        for result in list(s.results.values()):
            result.value = object()
            result.event.set()

    monkeypatch.setattr(s, "handle_packet", fake_handle_packet)
    monkeypatch.setattr(s.loop, "run_in_executor", lambda ex, fn, *a: _packed())

    await s.start(max_attempts=2)
    assert s.is_started.is_set()

    _OutageConn.outage = True
    assert await _wait_until(lambda: not s.is_started.is_set() and not s.is_restarting)
    assert isinstance(s._start_exc, OSError), (
        f"a restart driven by recv_worker must record why it failed, got {s._start_exc!r}"
    )

    _OutageConn.outage = False
    await asyncio.wait_for(
        s.invoke(raw.functions.Ping(ping_id=0), retries=3, timeout=1), timeout=15
    )
    assert s.is_started.is_set(), "invoke must re-arm a session nothing else will restart"

    await s.stop()


async def test_invoke_surfaces_real_start_failure(monkeypatch, session_factory):
    _AuthFailThenUnreg.attempts = 1
    monkeypatch.setattr(DummyClient, "connection_factory", _AuthFailThenUnreg)

    s = session_factory()

    started = asyncio.get_event_loop().time()
    with pytest.raises(AuthKeyUnregistered):
        await asyncio.wait_for(s.invoke(raw.functions.Ping(ping_id=0)), timeout=10)

    elapsed = asyncio.get_event_loop().time() - started
    assert elapsed < 4, f"a fatal start error must not be retried, took {elapsed:.1f}s"


async def test_invoke_waits_out_active_start_then_proceeds(monkeypatch, session_factory):
    s = session_factory()
    s._start_active = True
    s._start_completed.clear()
    assert not s.is_started.is_set()

    async def _finish_start():
        await asyncio.sleep(0.05)
        s.is_started.set()
        s._start_completed.set()

    task = asyncio.ensure_future(_finish_start())
    try:
        with pytest.raises(OSError, match="Connection is not established"):
            await asyncio.wait_for(
                s.invoke(raw.functions.Ping(ping_id=0), retries=1, timeout=1),
                timeout=2,
            )
    finally:
        await task


async def test_invoke_raises_bounded_start_error_after_active_finishes(monkeypatch, session_factory):
    _AlwaysFails.attempts = 0
    monkeypatch.setattr(DummyClient, "connection_factory", _AlwaysFails)
    monkeypatch.setattr(Session, "MAX_RETRIES", 2)

    s = session_factory()
    s._start_active = True
    s._start_completed.clear()

    async def _fail_start():
        await asyncio.sleep(0.05)
        s._start_active = False
        s._start_completed.set()

    task = asyncio.ensure_future(_fail_start())
    try:
        with pytest.raises(OSError, match="persistent outage"):
            await asyncio.wait_for(
                s.invoke(raw.functions.Ping(ping_id=0), retries=2, timeout=1), timeout=15
            )
    finally:
        await task


async def test_restart_tolerates_storage_without_conn(monkeypatch, session_factory):
    class NoConnStorage:
        @staticmethod
        async def api_id():
            return 1

        @staticmethod
        async def open():
            raise AssertionError("open must not be called for a storage without conn")

    monkeypatch.setattr(DummyClient, "connection_factory", _AlwaysFails)
    monkeypatch.setattr(DummyClient, "storage", NoConnStorage)
    monkeypatch.setattr(Session, "MAX_RETRIES", 1)

    with pytest.raises(OSError):
        await asyncio.wait_for(session_factory().restart(), timeout=5)
UPLOAD_PART_SIZES = [0, 1, 3, 4, 252, 253, 254, 255, 256, 1024, 512 * 1024, 512 * 1024 + 3]


def _upload_parts(payload):
    return [
        raw.functions.upload.SaveBigFilePart(
            file_id=7, file_part=1, file_total_parts=64, bytes=payload
        ),
        raw.functions.upload.SaveFilePart(file_id=7, file_part=1, bytes=payload),
    ]


@pytest.mark.parametrize("size", UPLOAD_PART_SIZES)
def test_hand_packed_upload_part_matches_the_generated_writer(size):
    payload = bytes(range(256)) * (size // 256) + bytes(range(size % 256))

    for part in _upload_parts(payload):
        assert _serialize_file_part(part) == part.write(), (
            f"{type(part).__name__} of {size} B serialises differently by hand"
        )


def test_only_upload_parts_take_the_hand_packed_path():
    assert _serialize_file_part(raw.functions.Ping(ping_id=0)) is None


async def test_send_hand_packs_upload_parts_and_declares_their_real_length(
    monkeypatch, session_factory
):
    s = session_factory()
    part = _upload_parts(bytes([0x11]) * (512 * 1024))[0]

    s.connection = type("C", (), {
        "protocol": type("P", (), {"crypto_executor": None})(),
        "send": staticmethod(lambda payload: _packed()),
    })()

    packed = []
    monkeypatch.setattr(
        "pyrogram.session.session._pack_message",
        lambda msg_id, seq_no, serialized, *rest: packed.append(bytes(serialized)) or b"p",
    )

    declared = []
    real_factory = s.msg_factory
    s.msg_factory = lambda data, length: declared.append(length) or real_factory(data, length)

    await s.send(part, wait_response=False)

    assert packed[0] == part.write(), "the wire bytes must match the generated writer"
    assert declared == [len(packed[0])], (
        f"declared {declared} but put {len(packed[0])} B on the wire"
    )


class FakeQuery:
    QUALNAME = "functions.test.Fake"


class FakeSession:
    MAX_RETRIES = Session.MAX_RETRIES
    WAIT_TIMEOUT = Session.WAIT_TIMEOUT

    def __init__(self, fail_times=0):
        self.sent = 0
        self.fail_times = fail_times
        self.is_started = asyncio.Event()
        self.is_started.set()
        self.last_packet_received = 0
        self._backoff_until = 0.0
        self._backoff_gate = asyncio.Lock()
        self._backoff_warned = False
        self.client = type("C", (), {"name": "fake"})()

    async def send(self, query, timeout):
        self.sent += 1
        if self.sent <= self.fail_times:
            raise OSError("boom")
        return "answer"

    async def restart(self):
        pass


async def test_a_caller_that_asks_for_no_retries_still_gets_one_attempt():
    session = FakeSession()

    result = await Session._invoke(session, FakeQuery(), 0, 1, 1)

    assert session.sent == 1
    assert result == "answer"


async def test_a_single_attempt_surfaces_the_real_error():
    session = FakeSession(fail_times=1)

    with pytest.raises(OSError):
        await Session._invoke(session, FakeQuery(), 0, 1, 1)

    assert session.sent == 1


async def test_retries_still_retry():
    session = FakeSession(fail_times=2)

    result = await Session._invoke(session, FakeQuery(), 3, 1, 1)

    assert session.sent == 3
    assert result == "answer"


class FloodSession:
    MAX_RETRIES = Session.MAX_RETRIES
    WAIT_TIMEOUT = Session.WAIT_TIMEOUT

    def __init__(self, flood_times=0, amount=1.0):
        self.sent = 0
        self.flood_times = flood_times
        self.amount = amount
        self.send_times = []
        self.is_started = asyncio.Event()
        self.is_started.set()
        self.last_packet_received = time.monotonic()
        self.client = type("C", (), {"name": "fake"})()
        self._flood_gate = asyncio.Lock()
        self._flood_until = 0.0
        self._flood_warned = False

    async def send(self, query, timeout):
        self.sent += 1
        self.send_times.append(time.monotonic())
        if self.sent <= self.flood_times:
            raise FloodWait(value=self.amount, rpc_name="test.Fake")
        return "answer"

    async def restart(self):
        pass


async def test_concurrent_flood_waits_retry_staggered_not_in_lockstep():
    session = FloodSession(flood_times=5, amount=1.0)

    results = await asyncio.gather(*(
        Session._invoke(session, FakeQuery(), 3, 1, 10) for _ in range(5)
    ))

    assert results == ["answer"] * 5
    assert session.sent == 10
    assert session._flood_until > 0, "the flood gate was never armed"

    retries = session.send_times[5:]
    spread = max(retries) - min(retries)
    assert spread > 0.02, (
        f"the 5 retries fired within {spread:.4f}s of each other; "
        "the flood gate should spread them out"
    )


async def test_a_flood_wait_above_the_threshold_still_raises_at_once():
    session = FloodSession(flood_times=1, amount=30)

    with pytest.raises(FloodWait):
        await Session._invoke(session, FakeQuery(), 3, 1, 10)

    assert session.sent == 1


class BadGateway(RPCError):
    CODE = 502
    ID = "BAD_GATEWAY"


class ErrorSession:
    """Session whose send raises a chosen error for the first `fail_times` calls."""

    MAX_RETRIES = Session.MAX_RETRIES
    WAIT_TIMEOUT = Session.WAIT_TIMEOUT

    def __init__(self, error, fail_times=0):
        self.error = error
        self.fail_times = fail_times
        self.sent = 0
        self.send_times = []
        self.is_started = asyncio.Event()
        self.is_started.set()
        self.last_packet_received = time.monotonic()
        self.client = type("C", (), {"name": "fake"})()
        self._flood_gate = asyncio.Lock()
        self._flood_until = 0.0
        self._flood_warned = False
        self._backoff_gate = asyncio.Lock()
        self._backoff_until = 0.0
        self._backoff_warned = False

    async def send(self, query, timeout):
        self.sent += 1
        self.send_times.append(time.monotonic())
        if self.sent <= self.fail_times:
            raise self.error
        return "answer"

    async def restart(self):
        pass


async def test_any_5xx_is_retried_not_only_500_and_503():
    # 502/504 have no dedicated exception class; they must still be retried
    # through the backoff gate instead of surfacing on the first attempt
    session = ErrorSession(BadGateway("oops"), fail_times=2)

    result = await Session._invoke(session, FakeQuery(), 3, 1, 1)

    assert result == "answer"
    assert session.sent == 3
    assert session._backoff_until > 0, "the backoff gate was never armed"


async def test_media_sessions_share_transient_server_error_backoff():
    class SharedGate:
        def __init__(self):
            self.armed = []
            self.waited = []

        async def arm(self, amount):
            self.armed.append(amount)
            return len(self.armed) == 1

        async def wait(self, amount):
            self.waited.append(amount)

    gate = SharedGate()

    class ClientWithGate:
        name = "fake"

        def _transfer_server_error_gate(self, dc_id):
            assert dc_id == 4
            return gate

    sessions = [ErrorSession(BadGateway("timeout"), fail_times=1) for _ in range(2)]
    for session in sessions:
        session.client = ClientWithGate()
        session.dc_id = 4

    results = await asyncio.gather(*(
        Session._invoke(session, FakeQuery(), 3, 1, 1)
        for session in sessions
    ))

    assert results == ["answer", "answer"]
    assert gate.armed == [1, 1]
    assert gate.waited == [1, 1]


async def test_a_4xx_rpc_error_is_never_retried():
    session = ErrorSession(BadRequest("nope"), fail_times=99)

    with pytest.raises(BadRequest):
        await Session._invoke(session, FakeQuery(), 5, 1, 1)

    assert session.sent == 1


async def test_concurrent_flood_waits_warn_once_per_episode(caplog):
    import logging
    session = FloodSession(flood_times=5, amount=1)

    with caplog.at_level(logging.WARNING, logger="pyrogram.session.session"):
        results = await asyncio.gather(*(
            Session._invoke(session, FakeQuery(), 3, 1, 10) for _ in range(5)
        ))

    assert results == ["answer"] * 5
    assert session.sent == 10
    assert caplog.text.count("Waiting for") == 1, (
        f"5 flooded waiters must produce one warning, not five:\n{caplog.text}"
    )


async def test_concurrent_connection_resets_retry_staggered_not_in_lockstep():
    session = ErrorSession(ConnectionResetError("reset"), fail_times=5)

    results = await asyncio.gather(*(
        Session._invoke(session, FakeQuery(), 3, 1, 1) for _ in range(5)
    ))

    assert results == ["answer"] * 5
    assert session.sent == 10
    assert session._backoff_until > 0, "the backoff gate was never armed"

    # the lockstep property: no retry may fire before the armed 0.1s deadline
    # (sleep jitter spreads them further, but the deadline is the invariant)
    first_round = session.send_times[:5]
    retries = session.send_times[5:]
    assert min(retries) >= min(first_round) + 0.1 - 0.02, (
        f"a retry fired at {min(retries) - min(first_round):.4f}s after the first "
        "reset, before the armed 0.1s backoff deadline - lockstep re-fire"
    )
METHODS = Path(__file__).resolve().parents[1] / "pyrogram" / "methods"


def _handler_names(handler):
    node = handler.type

    if node is None:
        return []

    parts = node.elts if isinstance(node, ast.Tuple) else [node]

    return [p.id if isinstance(p, ast.Name) else getattr(p, "attr", "") for p in parts]


def _retry_loops():
    for path in sorted(METHODS.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))

        for node in ast.walk(tree):
            if not isinstance(node, ast.While):
                continue

            if not (isinstance(node.test, ast.Constant) and node.test.value is True):
                continue

            for child in ast.walk(node):
                if not isinstance(child, ast.Try) or not child.orelse:
                    continue

                if any("FilePartMissing" in _handler_names(h) for h in child.handlers):
                    yield path, child


def _cases():
    return [pytest.param(p, t, id=f"{p.parent.name}/{p.stem}:{t.lineno}") for p, t in _retry_loops()]


def test_the_retry_loops_are_still_there():
    assert len(_cases()) >= 10, (
        "this file guards the upload-retry loops; if they are gone the guard is "
        "checking nothing"
    )


@pytest.mark.parametrize("path,try_node", [(p.values[0], p.values[1]) for p in _cases()],
                         ids=[p.id for p in _cases()])
def test_a_successful_send_is_never_retried(path, try_node):
    # `while True` is there to re-send after FilePartMissing and nothing else. If
    # the success branch can fall off the end - the server answered with an
    # Updates carrying none of the update types the method looks for, which is
    # what a business connection or a suggested post does - the loop sends the
    # very same media again, and again, for as long as that keeps happening.
    last = try_node.orelse[-1]

    assert isinstance(last, (ast.Return, ast.Raise, ast.Break)), (
        f"{path.name}: the success branch of the retry loop ends in "
        f"{type(last).__name__}, so an answer it does not recognise re-sends the "
        "message forever"
    )


class DummyStorage:
    conn = object()

    @staticmethod
    async def api_id():
        return 1

    @staticmethod
    async def open():
        pass


class MsgIdTimeOffsetDummyClient:
    name = "skew"
    app_version = "1.0"
    device_model = "T"
    system_version = "L"
    lang_code = "en"
    proxy = None
    ipv6 = False
    session = None
    disconnect_handler = None
    storage = DummyStorage()


class FakeConn:
    def __init__(self):
        self.protocol = type("P", (), {"crypto_executor": None})()
        self.closed = False

    async def close(self):
        self.closed = True


@pytest.fixture
def clock(monkeypatch):
    state = {"skew": 0.0, "real": time.time(), "mono": 10_000.0}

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


@pytest.fixture(autouse=True)
def restore_decrypt():
    original = session_mod.warpcrypto.unpack_message
    yield
    session_mod.warpcrypto.unpack_message = original


def server_msg_id(unixtime):
    return (int(unixtime) << 32) | 1


async def feed(session, body, msg_id):
    blob = body.write()
    payload = (msg_id, 1, len(blob), blob, 32 + len(blob))

    session_mod.warpcrypto.unpack_message = lambda *a, **kw: payload
    await session.handle_packet(b"packet")


def make_session():
    s = Session(MsgIdTimeOffsetDummyClient(), 2, b"\x00" * 256, False, crypto_executor=None)
    s.connection = FakeConn()
    return s


async def test_an_outdated_timestamp_is_not_waited_out():
    class Fails(FakeSession):
        async def send(self, query, timeout):
            self.sent += 1
            raise PersistentTimestampOutdated()

    session = Fails(fail_times=10)

    with pytest.raises(PersistentTimestampOutdated):
        await asyncio.wait_for(Session._invoke(session, FakeQuery(), 10, 1, 1), timeout=1)

    assert session.sent == 1


@pytest.mark.parametrize("is_main", [True, False])
async def test_only_the_main_session_reports_a_new_server_session(clock, is_main):
    s = make_session()
    reports = []
    s.client.session = s if is_main else None
    s.client._catch_up_after_new_session = lambda: reports.append(1)

    await feed(
        s,
        raw.types.NewSessionCreated(first_msg_id=1, unique_id=2, server_salt=3),
        server_msg_id(clock["real"])
    )

    assert s.salt == 3
    assert len(reports) == is_main


async def test_clock_behind_does_not_kill_own_connection(clock):
    clock["skew"] = -60.0
    s = make_session()

    await feed(s, raw.types.Pong(msg_id=1, ping_id=0), server_msg_id(clock["real"]))
    assert abs(MsgId.time_offset - 60.0) < 2, (
        f"first server packet must set the time offset, got {MsgId.time_offset}"
    )

    await feed(s, raw.types.Pong(msg_id=2, ping_id=0), server_msg_id(clock["real"] + 1))
    assert not s.connection.closed, "a merely skewed clock must not close the connection"
    assert len(s.stored_msg_ids) == 2, "both packets must be accepted"


async def test_outgoing_msg_id_follows_server_clock(clock):
    clock["skew"] = -60.0
    s = make_session()

    await feed(s, raw.types.Pong(msg_id=1, ping_id=0), server_msg_id(clock["real"]))

    sent = s.msg_factory(raw.functions.Ping(ping_id=0)).msg_id
    assert abs((sent >> 32) - int(clock["real"])) <= 1, (
        "outgoing msg_id must track server time, not the wrong local clock"
    )


async def test_bad_msg_notification_frees_the_msg_id_floor(clock):
    clock["skew"] = 400.0
    s = make_session()
    s.stored_msg_ids.append(server_msg_id(clock["real"] - 1))

    too_high = s.msg_factory(raw.functions.Ping(ping_id=0)).msg_id

    await feed(
        s,
        raw.types.BadMsgNotification(bad_msg_id=too_high, bad_msg_seqno=0, error_code=17),
        server_msg_id(clock["real"]),
    )

    assert not s.connection.closed, "the message carrying the fix must not be discarded"
    assert abs(MsgId.time_offset + 400.0) < 2, (
        f"error_code 17 must resync the clock, got {MsgId.time_offset}"
    )

    resent = s.msg_factory(raw.functions.Ping(ping_id=0)).msg_id
    assert resent < too_high, (
        "the resend must drop back below the msg_ids the server rejected"
    )
    assert abs((resent >> 32) - int(clock["real"])) <= 1


class _AnswerConn:
    """Connection whose send() immediately answers pending results via handle_packet."""

    code = None  # BadMsgNotification code to answer with, or None for a Pong
    answers = None

    def __init__(self, *args, **kwargs):
        self.protocol = type("P", (), {"crypto_executor": None})()
        self.closed = False

    async def send(self, payload):
        await self.session.handle_packet(b"reply")

    async def close(self):
        self.closed = True


async def _send_with_bad_msg(monkeypatch, code):
    from pyrogram.errors import BadMsgNotification

    s = make_session()
    conn = _AnswerConn()
    conn.session = s
    s.connection = conn
    answers = []

    async def fake_handle_packet(packet):
        for result in list(s.results.values()):
            if _AnswerConn.code is not None and len(answers) < _AnswerConn.max_answers:
                answers.append(_AnswerConn.code)
                result.value = raw.types.BadMsgNotification(
                    bad_msg_id=0, bad_msg_seqno=0, error_code=_AnswerConn.code
                )
            else:
                result.value = raw.types.Pong(msg_id=0, ping_id=0)
            result.event.set()

    monkeypatch.setattr(s, "handle_packet", fake_handle_packet)
    monkeypatch.setattr(s.loop, "run_in_executor", lambda ex, fn, *a: _packed())
    return s, answers


async def test_send_resends_resendable_bad_msg_notification(monkeypatch):
    # wrong msg_id/msg_seqno (16/17/32/33) is safe to resend under a new identity
    # (kurigram #577, tdlib SessionConnection.cpp)
    _AnswerConn.code = 32
    _AnswerConn.max_answers = 2
    try:
        s, answers = await _send_with_bad_msg(monkeypatch, 32)
        result = await s.send(raw.functions.Ping(ping_id=0), timeout=1)
    finally:
        _AnswerConn.code = None

    assert isinstance(result, raw.types.Pong)
    assert answers == [32, 32], f"resendable code 32 must resend within the retry budget: {answers}"


async def test_send_raises_non_resendable_bad_msg_notification_without_resending(monkeypatch):
    from pyrogram.errors import BadMsgNotification

    for code in (18, 19, 20, 34, 35, 48, 64):
        _AnswerConn.code = code
        _AnswerConn.max_answers = 99
        try:
            s, answers = await _send_with_bad_msg(monkeypatch, code)
            with pytest.raises(BadMsgNotification) as exc:
                await s.send(raw.functions.Ping(ping_id=0), timeout=1)
        finally:
            _AnswerConn.code = None

        assert exc.value.code == code, "the exception must carry the server error code"
        assert answers == [code], (
            f"code {code} is not resendable; the query must not be resent, got {answers}"
        )


class _BadMsgStartConn:
    attempts = 0
    code = 64  # non-resendable by default

    def __init__(self, *args, **kwargs):
        _BadMsgStartConn.attempts += 1
        self.attempt = _BadMsgStartConn.attempts
        self.protocol = type("P", (), {"crypto_executor": None})()
        self.queue = asyncio.Queue()

    async def connect(self):
        pass

    async def close(self):
        pass

    async def send(self, payload):
        self.queue.put_nowait(b"reply")

    async def recv(self):
        return await self.queue.get()


async def test_start_raises_fast_on_non_resendable_bad_msg_notification(monkeypatch, session_factory):
    from pyrogram.errors import BadMsgNotification

    _BadMsgStartConn.attempts = 0
    _BadMsgStartConn.code = 64
    monkeypatch.setattr(DummyClient, "connection_factory", _BadMsgStartConn)

    s = session_factory()

    async def fake_handle_packet(packet):
        for result in list(s.results.values()):
            result.value = raw.types.BadMsgNotification(
                bad_msg_id=0, bad_msg_seqno=0, error_code=_BadMsgStartConn.code
            )
            result.event.set()

    monkeypatch.setattr(s, "handle_packet", fake_handle_packet)
    monkeypatch.setattr(s.loop, "run_in_executor", lambda ex, fn, *a: _packed())

    started = asyncio.get_event_loop().time()
    with pytest.raises(BadMsgNotification) as exc:
        await asyncio.wait_for(s.start(max_attempts=4), timeout=5)

    assert exc.value.code == 64
    assert _BadMsgStartConn.attempts == 1, (
        f"a non-resendable bad-msg notification is protocol-fatal: stop after 1 "
        f"attempt, got {_BadMsgStartConn.attempts}"
    )
    assert asyncio.get_event_loop().time() - started < 4
    await s.stop()


async def test_start_restarts_on_resendable_bad_msg_notification(monkeypatch, session_factory):
    _BadMsgStartConn.attempts = 0
    _BadMsgStartConn.code = 32  # resendable: first attempt gets seqno-too-low
    monkeypatch.setattr(DummyClient, "connection_factory", _BadMsgStartConn)

    s = session_factory()

    async def fake_handle_packet(packet):
        for result in list(s.results.values()):
            if _BadMsgStartConn.attempts == 1:
                result.value = raw.types.BadMsgNotification(
                    bad_msg_id=0, bad_msg_seqno=1, error_code=32
                )
            else:
                result.value = raw.types.Pong(msg_id=0, ping_id=0)
            result.event.set()

    monkeypatch.setattr(s, "handle_packet", fake_handle_packet)
    monkeypatch.setattr(s.loop, "run_in_executor", lambda ex, fn, *a: _packed())

    slept = []
    real_sleep = asyncio.sleep

    async def fake_sleep(delay, *args):
        slept.append(delay)
        await real_sleep(0)

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)

    await asyncio.wait_for(s.start(max_attempts=4), timeout=5)

    assert _BadMsgStartConn.attempts == 2, (
        f"a resendable bad-msg notification must restart the session, got "
        f"{_BadMsgStartConn.attempts} attempts"
    )
    await s.stop()


async def test_stop_clears_stored_msg_ids_after_draining_packets(clock):
    s = make_session()
    s.stored_msg_ids.append(server_msg_id(clock["real"]))

    async def slow_teardown():
        await asyncio.sleep(0.05)

    async def late_packet():
        await asyncio.sleep(0.01)
        s.stored_msg_ids.append(server_msg_id(clock["real"]) + 2)

    s.ping_task = asyncio.ensure_future(slow_teardown())
    s._packet_tasks.add(asyncio.ensure_future(late_packet()))

    await s.stop()

    assert not s.stored_msg_ids, (
        "a leftover packet must not leave state that skips the next connection's time sync"
    )


async def test_a_lone_stale_packet_is_dropped_without_resyncing(clock):
    s = make_session()
    s.stored_msg_ids.append(server_msg_id(clock["real"] - 7200))
    stale = server_msg_id(clock["real"] - 3600)

    await feed(s, raw.types.Pong(msg_id=1, ping_id=0), stale)

    assert not s.connection.closed, "one stale packet must not cost a reconnect"
    assert stale not in s.stored_msg_ids, "replay protection must still drop it"
    assert MsgId.time_offset == 0.0, (
        "a single out-of-window message must never be allowed to move the clock, "
        "or a replay could drag the whole session out of step"
    )


async def test_a_wall_clock_step_does_not_move_mtproto_time(clock):
    before = MsgId.now()

    clock["skew"] = 900.0

    assert abs(MsgId.now() - before) < 1, (
        "MTProto time must ride the monotonic clock, so an NTP step cannot "
        "invalidate a time offset that was correct a moment earlier"
    )

    clock["mono"] += 5

    assert abs(MsgId.now() - before - 5) < 1, "it must still advance in real time"


async def test_a_clock_step_mid_connection_does_not_reconnect(clock):
    s = make_session()

    await feed(s, raw.types.Pong(msg_id=1, ping_id=0), server_msg_id(clock["real"]))
    await feed(s, raw.types.Pong(msg_id=2, ping_id=0), server_msg_id(clock["real"] + 1))

    clock["skew"] = -600.0

    accepted = server_msg_id(clock["real"] + 2)
    await feed(s, raw.types.Pong(msg_id=3, ping_id=0), accepted)

    assert not s.connection.closed, (
        "the host clock stepping under a live session must not tear it down"
    )
    assert accepted in s.stored_msg_ids, "traffic must keep flowing across the step"


async def test_a_stalled_monotonic_clock_resyncs_after_repeated_breaches(clock):
    s = make_session()

    await feed(s, raw.types.Pong(msg_id=1, ping_id=0), server_msg_id(clock["real"]))

    resumed = clock["real"] + 3600

    for i in range(Session.MAX_SKEW_BREACHES):
        await feed(s, raw.types.Pong(msg_id=2 + i, ping_id=0), server_msg_id(resumed + i))

    assert not s.connection.closed, (
        "a suspended host leaves CLOCK_MONOTONIC behind; that must resync, not reconnect"
    )
    assert abs(MsgId.time_offset - 3600) < 5, (
        f"consecutive breaches must resync the offset, got {MsgId.time_offset}"
    )

    recovered = server_msg_id(resumed + 10)
    await feed(s, raw.types.Pong(msg_id=9, ping_id=0), recovered)

    assert recovered in s.stored_msg_ids, (
        "traffic must be accepted again once the offset has been resynced"
    )


def test_msg_id_shape(clock):
    ids = [MsgId() for _ in range(50)]

    assert all(i % 4 == 0 for i in ids), "client msg_ids must be divisible by 4"
    assert all(i & 0xFFFFFFFF for i in ids), "the low 32 bits must not be empty"
    assert all(b > a for a, b in zip(ids, ids[1:])), "msg_ids must increase monotonically"


@pytest.fixture
def client():
    return pyrogram.Client("auto_no_updates", api_id=1, api_hash="a", in_memory=True)


@pytest.mark.parametrize("query", [
    raw.functions.updates.GetState(),
    raw.functions.updates.GetDifference(pts=1, date=1, qts=1),
    raw.functions.updates.GetChannelDifference(
        channel=raw.types.InputChannelEmpty(),
        filter=raw.types.ChannelMessagesFilterEmpty(),
        pts=1,
        limit=1,
    ),
])
def test_updates_queries_are_never_sent_without_updates(client, query):
    assert client._auto_needs_updates(query) is True


@pytest.mark.parametrize("query", [
    raw.functions.messages.GetHistory(
        peer=raw.types.InputPeerEmpty(), offset_id=0, offset_date=0,
        add_offset=0, limit=1, max_id=0, min_id=0, hash=0,
    ),
    raw.functions.upload.GetFile(
        location=raw.types.InputFileLocation(
            volume_id=0, local_id=0, secret=0, file_reference=b"",
        ),
        offset=0,
        limit=1,
    ),
])
def test_read_only_queries_still_skip_updates(client, query):
    assert client._auto_needs_updates(query) is False


def test_sends_still_need_updates(client):
    query = raw.functions.messages.SendMessage(
        peer=raw.types.InputPeerEmpty(), message="x", random_id=1,
    )

    assert client._auto_needs_updates(query) is True


async def test_a_5xx_waits_longer_each_time():
    class Fails(FakeSession):
        async def send(self, query, timeout):
            self.sent += 1
            if self.sent <= self.fail_times:
                raise ServiceUnavailable(rpc_name="upload.GetFile")
            return "answer"

    slept = []

    async def sleep(delay, *args):
        slept.append(delay)

    session = Fails(fail_times=5)
    real_sleep = asyncio.sleep
    asyncio.sleep = sleep
    try:
        result = await Session._invoke(session, FakeQuery(), 10, 1, 1)
    finally:
        asyncio.sleep = real_sleep

    assert result == "answer"
    bases = [1, 2, 4, 8, 16]
    assert len(slept) == len(bases), f"slept {slept}"
    for got, base in zip(slept, bases):
        # the session-wide backoff gate plus jitter: each wait lands on the
        # armed exponential deadline (+- clock epsilon) plus up to 1s jitter
        assert base - 0.5 <= got <= base + 1.0, (
            f"slept {slept}; a DC that keeps answering 5xx needs room to recover"
        )


async def test_5xx_retries_warn_once_per_backoff_episode(caplog, monkeypatch):
    import logging

    real_sleep = asyncio.sleep
    monkeypatch.setattr(asyncio, "sleep", lambda d, *a: real_sleep(0))

    session = ErrorSession(BadGateway("overloaded"), fail_times=8)

    with caplog.at_level(logging.WARNING, logger="pyrogram.session.session"):
        result = await Session._invoke(session, FakeQuery(), 10, 1, 1)

    assert result == "answer"
    assert session.sent == 9
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING and "Retrying" in r.getMessage()]
    assert len(warnings) == 1, (
        f"8 retried attempts in one episode must produce one warning, got {len(warnings)}:\n{caplog.text}"
    )


async def test_a_success_ends_the_backoff_episode(caplog, monkeypatch):
    import logging

    real_sleep = asyncio.sleep
    monkeypatch.setattr(asyncio, "sleep", lambda d, *a: real_sleep(0))

    session = ErrorSession(BadGateway("overloaded"), fail_times=3)

    with caplog.at_level(logging.WARNING, logger="pyrogram.session.session"):
        assert await Session._invoke(session, FakeQuery(), 10, 1, 1) == "answer"
        caplog.clear()
        # a later independent failure after the success is a new episode: warns again
        session.fail_times = session.sent + 2
        assert await Session._invoke(session, FakeQuery(), 10, 1, 1) == "answer"

    warnings = [r for r in caplog.records if r.levelno == logging.WARNING and "Retrying" in r.getMessage()]
    assert len(warnings) == 1, f"the second episode must warn again, exactly once:\n{caplog.text}"


async def test_flood_premium_wait_is_capped_for_non_premium(monkeypatch):
    from pyrogram.errors import FloodPremiumWait

    class PremiumFloodSession(FloodSession):
        async def send(self, query, timeout):
            self.sent += 1
            if self.sent == 1:
                raise FloodPremiumWait(value=50, rpc_name="test.Fake")
            return "answer"

    slept = []
    real_sleep = asyncio.sleep

    async def sleep(delay, *args):
        slept.append(delay)
        await real_sleep(0)

    monkeypatch.setattr(asyncio, "sleep", sleep)

    session = PremiumFloodSession(flood_times=1, amount=50)
    result = await Session._invoke(session, FakeQuery(), 3, 1, 60)

    assert result == "answer"
    assert len(slept) == 1 and slept[0] <= 31, (
        f"a non-premium account must not park for the whole premium wait: slept {slept}"
    )


async def test_flood_premium_wait_is_not_capped_for_premium(monkeypatch):
    from pyrogram.errors import FloodPremiumWait
    from types import SimpleNamespace

    class PremiumFloodSession(FloodSession):
        async def send(self, query, timeout):
            self.sent += 1
            if self.sent == 1:
                raise FloodPremiumWait(value=5, rpc_name="test.Fake")
            return "answer"

    slept = []
    real_sleep = asyncio.sleep

    async def sleep(delay, *args):
        slept.append(delay)
        await real_sleep(0)

    monkeypatch.setattr(asyncio, "sleep", sleep)

    session = PremiumFloodSession(flood_times=1, amount=5)
    session.client = SimpleNamespace(name="fake", me=SimpleNamespace(is_premium=True))

    result = await Session._invoke(session, FakeQuery(), 3, 1, 60)

    assert result == "answer"
    assert len(slept) == 1 and 4 <= slept[0] <= 6, (
        f"a premium account waits the full (small) premium wait: slept {slept}"
    )


def test_transfer_flood_sleep_is_never_shorter_than_the_server_asked():
    # the stealth jitter only adds a tail: amount + flood_wait_jitter(amount)
    # must stay >= amount for every FLOOD_WAIT value, so a retry never fires
    # earlier than the server asked
    from pyrogram.session.session import flood_wait_jitter

    for amount in (1, 2, 5, 8, 17, 30, 60, 300):
        for _ in range(200):
            waited = amount + flood_wait_jitter(amount)
            assert waited >= amount, (amount, waited)
            assert waited <= amount + min(1.0, amount * 0.2 + 0.1) + 1e-9, (amount, waited)


async def test_an_unexpected_close_waits_a_jittered_moment_before_reconnecting(monkeypatch):
    s = make_session()
    s.is_started.set()

    class ClosedConn(FakeConn):
        async def recv(self):
            return b""  # the server closed the connection

    s.connection = ClosedConn()

    sleeps = []
    real_sleep = asyncio.sleep

    async def fake_sleep(delay, *args):
        sleeps.append(delay)
        await real_sleep(0)

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)

    restarts = []

    async def record_restart():
        # snapshot the sleeps seen so far: the delay must precede the restart
        restarts.append(list(sleeps))

    monkeypatch.setattr(s, "_safe_restart", record_restart)

    await s.recv_worker()

    assert restarts, "a live session that lost its connection must restart"
    assert len(sleeps) == 1 and 0.5 <= sleeps[0] <= 2.0, (
        f"exactly one jittered reconnect delay in [0.5, 2.0] before the restart, "
        f"got {sleeps}"
    )
    assert restarts[0] and 0.5 <= restarts[0][0] <= 2.0, (
        "the reconnect delay must happen BEFORE the restart, not after"
    )


async def test_a_deliberate_stop_adds_no_reconnect_delay(monkeypatch):
    s = make_session()
    s.is_started.set()
    s._stopping = True

    class ClosedConn(FakeConn):
        async def recv(self):
            return b""

    s.connection = ClosedConn()

    sleeps = []
    real_sleep = asyncio.sleep

    async def fake_sleep(delay, *args):
        sleeps.append(delay)
        await real_sleep(0)

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)

    async def noop_restart():
        pass

    monkeypatch.setattr(s, "_safe_restart", noop_restart)

    await s.recv_worker()

    assert not sleeps, f"a deliberate teardown must not wait before exiting, got {sleeps}"


async def test_transport_404_marks_the_auth_key_rejected_after_key_rejections(monkeypatch):
    # transport error -404 = the DC forgot the auth key; after KEY_REJECTIONS
    # in a row the session must report auth_key_rejected so get_session drops it
    s = make_session()
    s.is_started.set()

    packet404 = (-404).to_bytes(4, "little", signed=True)

    class RefusingConn(FakeConn):
        def __init__(self):
            self.n = 0

        async def recv(self):
            self.n += 1
            return packet404 if self.n <= s.KEY_REJECTIONS + 1 else b"\x00" * 64

    conn = RefusingConn()
    s.connection = conn
    monkeypatch.setattr(s, "_safe_restart", lambda: asyncio.sleep(0))
    real_sleep = asyncio.sleep

    async def no_wait(delay, *a):
        await real_sleep(0)

    monkeypatch.setattr(asyncio, "sleep", no_wait)

    assert not s.auth_key_rejected
    for expected in range(1, s.KEY_REJECTIONS + 1):
        await s.recv_worker()
        assert s._key_rejections == expected
        assert s.auth_key_rejected == (expected >= s.KEY_REJECTIONS)


@pytest.fixture
def mono(monkeypatch):
    state = {"t": 50_000.0}

    monkeypatch.setattr(
        session_mod, "time",
        stdtypes.SimpleNamespace(monotonic=lambda: state["t"], time=time.time),
    )

    return state


class SaltConn:
    def __init__(self):
        self.protocol = type("P", (), {"crypto_executor": None})()
        self.closed = False
        # (constructor ID, msg_id) -> body the server answers with, or None
        self.answer = lambda constructor, msg_id: None

    async def send(self, payload):
        pass

    async def close(self):
        self.closed = True


def salt_session(monkeypatch, clock):
    """A session whose every outgoing message is recorded as (constructor ID, salt)"""
    s = Session(MsgIdTimeOffsetDummyClient(), 2, b"\x00" * 256, False, crypto_executor=None)
    s.connection = SaltConn()
    sent = []
    server_ids = itertools.count()

    def pack(msg_id, seq_no, body, salt, *rest):
        constructor = int.from_bytes(bytes(body[:4]), "little")
        sent.append((constructor, salt))

        reply = s.connection.answer(constructor, msg_id)

        if reply is not None:
            asyncio.ensure_future(
                feed(s, reply, server_msg_id(clock["real"]) + 4 * next(server_ids))
            )

        return b"p"

    monkeypatch.setattr(session_mod, "_pack_message", pack)

    return s, sent


def future_salts(req_msg_id, current_left):
    """The salt in use with `current_left` seconds to go, and the one after it"""
    return FutureSalts(
        req_msg_id=req_msg_id,
        now=SERVER_NOW,
        salts=[
            FutureSalt(SERVER_NOW + current_left, SERVER_NOW + current_left + 1800, NEXT_SALT),
            FutureSalt(SERVER_NOW - 1800, SERVER_NOW + current_left, CURRENT_SALT),
        ],
    )


def answers_future_salts(current_left):
    def answer(constructor, msg_id):
        if constructor == raw.functions.GetFutureSalts.ID:
            return future_salts(msg_id, current_left)

    return answer


def salts_of(sent, constructor):
    return [salt for c, salt in sent if c == constructor]


async def run_ping_worker(s, monkeypatch, until):
    monkeypatch.setattr(Session, "PING_INTERVAL", 0.005)

    s.ping_task = asyncio.ensure_future(s.ping_worker())

    try:
        assert await _wait_until(until, timeout=5)
    finally:
        await asyncio.wait_for(s.stop(), timeout=5)

    assert s.ping_task.done()


def recorded_future_salts_requests(s, mono, current_left):
    requests = []

    async def send(data, wait_response=True, timeout=Session.WAIT_TIMEOUT):
        requests.append(data)
        # one second of round trip, which the pool must not count against the salts
        mono["t"] += 1
        return future_salts(0, current_left)

    s.send = send

    return requests



async def test_the_salt_moves_on_before_the_server_rejects_it(monkeypatch, clock, mono):
    s, sent = salt_session(monkeypatch, clock)
    s.salt = STALE_SALT
    s.connection.answer = answers_future_salts(current_left=30)

    await run_ping_worker(s, monkeypatch, lambda: s.salt == CURRENT_SALT)

    s.connection = SaltConn()
    ping = raw.functions.Ping.ID

    await s.send(raw.functions.Ping(ping_id=0), wait_response=False)

    # Neither the host clock nor the MTProto time offset is what the pool runs on.
    clock["skew"] = 7200.0
    msg_id_mod._MsgIdGenerator.time_offset = -7200.0
    mono["t"] += 29

    await s.send(raw.functions.Ping(ping_id=0), wait_response=False)

    mono["t"] += 2

    await s.send(raw.functions.Ping(ping_id=0), wait_response=False)

    assert salts_of(sent, ping) == [CURRENT_SALT, CURRENT_SALT, NEXT_SALT], (
        "the session must switch to the next salt when it becomes due, "
        "not wait for a BadServerSalt"
    )


async def test_future_salts_are_not_asked_for_on_every_ping(monkeypatch, clock, mono):
    s, sent = salt_session(monkeypatch, clock)
    s.connection.answer = answers_future_salts(current_left=3600)
    ping = raw.functions.PingDelayDisconnect.ID

    # the link must look quiet for a full interval at every step, otherwise the
    # keepalive is skipped (a busy link is provably alive) and no ping is sent
    monkeypatch.setattr(Session, "PING_INTERVAL", 0.005)
    s.ping_task = asyncio.ensure_future(s.ping_worker())

    try:
        for _ in range(5000):
            mono["t"] += 0.05  # the link has been quiet for a full interval
            if len(salts_of(sent, ping)) >= 10:
                break
            await asyncio.sleep(0.01)  # real time, so the worker's timer fires

        assert len(salts_of(sent, ping)) >= 10
    finally:
        await asyncio.wait_for(s.stop(), timeout=5)

    assert s.ping_task.done()
    assert len(salts_of(sent, raw.functions.GetFutureSalts.ID)) == 1

    # Even well past the interval, a pool with an hour left is not asked for again.
    mono["t"] += Session.FUTURE_SALTS_INTERVAL * 10
    await s._update_future_salts()

    assert len(salts_of(sent, raw.functions.GetFutureSalts.ID)) == 1


async def test_future_salts_are_not_asked_for_twice_within_the_minute(clock, mono):
    s = make_session()
    requests = recorded_future_salts_requests(s, mono, current_left=30)

    await s._update_future_salts()
    await s._update_future_salts()

    assert len(requests) == 1
    assert isinstance(requests[0], raw.functions.GetFutureSalts)


async def test_future_salts_are_asked_for_before_the_current_salt_expires(clock, mono):
    s = make_session()
    requests = recorded_future_salts_requests(
        s, mono, current_left=Session.FUTURE_SALTS_INTERVAL + 30
    )

    await s._update_future_salts()

    mono["t"] += Session.FUTURE_SALTS_INTERVAL + 1

    await s._update_future_salts()

    assert len(requests) == 2
    assert s._current_salt() == CURRENT_SALT
    assert s._salt_valid_until > mono["t"] + Session.FUTURE_SALTS_THRESHOLD


async def test_a_bad_server_salt_overrides_the_pool(monkeypatch, clock, mono):
    s, sent = salt_session(monkeypatch, clock)
    requests = recorded_future_salts_requests(s, mono, current_left=30)
    send = Session.send.__get__(s)

    await s._update_future_salts()

    await feed(
        s,
        raw.types.BadServerSalt(
            bad_msg_id=4, bad_msg_seqno=0, error_code=48, new_server_salt=NEW_SALT
        ),
        server_msg_id(clock["real"]),
    )

    assert s.salt == NEW_SALT

    mono["t"] += 60
    await send(raw.functions.Ping(ping_id=0), wait_response=False)

    assert salts_of(sent, raw.functions.Ping.ID) == [NEW_SALT], (
        "a pool the server has just contradicted must not override its salt"
    )

    await s._update_future_salts()

    assert len(requests) == 2, "the dropped pool must be asked for again"


async def test_a_bad_server_salt_nobody_awaits_still_updates_the_salt(clock):
    s = make_session()
    s.salt = STALE_SALT

    await feed(
        s,
        raw.types.BadServerSalt(
            bad_msg_id=4, bad_msg_seqno=0, error_code=48, new_server_salt=NEW_SALT
        ),
        server_msg_id(clock["real"]),
    )

    assert s.salt == NEW_SALT


async def test_a_bad_server_salt_still_resends_the_call_with_the_new_salt(
    monkeypatch, clock, mono
):
    s, sent = salt_session(monkeypatch, clock)
    s.salt = STALE_SALT
    rejected = []

    def answer(constructor, msg_id):
        if constructor != raw.functions.Ping.ID:
            return None

        if not rejected:
            rejected.append(msg_id)
            return raw.types.BadServerSalt(
                bad_msg_id=msg_id, bad_msg_seqno=0, error_code=48, new_server_salt=NEW_SALT
            )

        return raw.types.Pong(msg_id=msg_id, ping_id=7)

    s.connection.answer = answer

    result = await s.send(raw.functions.Ping(ping_id=7), timeout=5)

    assert isinstance(result, raw.types.Pong)
    assert salts_of(sent, raw.functions.Ping.ID) == [STALE_SALT, NEW_SALT]


async def test_an_unanswered_future_salts_request_does_not_stall_the_session(
    monkeypatch, clock, mono
):
    monkeypatch.setattr(Session, "START_TIMEOUT", 0.05)

    s, sent = salt_session(monkeypatch, clock)
    s.salt = CURRENT_SALT
    ping = raw.functions.PingDelayDisconnect.ID

    await run_ping_worker(s, monkeypatch, lambda: len(salts_of(sent, ping)) >= 5)

    assert len(salts_of(sent, raw.functions.GetFutureSalts.ID)) == 1, (
        "a lost answer is asked for again a minute later, not on every ping"
    )
    assert salts_of(sent, ping) == [CURRENT_SALT] * len(salts_of(sent, ping))
    assert not s.results, "the unanswered request must not leave its slot behind"

import types as stdtypes
