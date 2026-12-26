import asyncio
import time
from types import SimpleNamespace

import pytest

import pyrogram
import pyrogram.client as client_mod
import pyrogram.session.session as session_mod
from pyrogram import raw
from pyrogram.dispatcher import Dispatcher
from pyrogram.errors import FloodWait
from pyrogram.methods.rate_limiter import FloodWaitGate, RateLimiter
from pyrogram.methods.utilities.start import enable_default_bot_rate_limiter
from pyrogram.session.session import Session
from tests.e2e import FakeDC, document, make_client as make_e2e_client
from tests.test_transfers import CHUNK, SIZE, CdnDC


class Asyncio:
    """asyncio stand-in that records sleep delays without advancing the clock."""

    def __init__(self, slept):
        self.slept = slept

    def __getattr__(self, name):
        return getattr(asyncio, name)

    async def sleep(self, delay, *args):
        if delay:
            self.slept.append(delay)
        await asyncio.sleep(0)


# ---------------------------------------------------------------- priority


async def test_priority_semaphore_serves_highest_priority_first():
    sem = client_mod.PrioritySemaphore(1)

    sem.acquire(0)  # hold the only slot (free slot: taken synchronously)
    assert sem.locked()

    order = []

    async def waiter(p, name):
        async with sem.acquire(p):
            order.append(name)
            await asyncio.sleep(0)

    tasks = [
        asyncio.ensure_future(waiter(0, "low")),
        asyncio.ensure_future(waiter(5, "high")),
        asyncio.ensure_future(waiter(1, "mid")),
    ]
    await asyncio.sleep(0)  # let all three enqueue
    await asyncio.sleep(0)

    for _ in range(3):
        sem.release()
        await asyncio.sleep(0)

    await asyncio.gather(*tasks)
    assert order == ["high", "mid", "low"], f"wake order {order}"


async def test_priority_semaphore_async_with_and_value():
    sem = client_mod.PrioritySemaphore(2)
    assert sem.value == 2 and not sem.locked()
    async with sem:
        assert sem.value == 1
    assert sem.value == 2


# ------------------------------------------------------- concurrency limits


def test_transfer_limits_are_shared_and_env_tunable(monkeypatch):
    monkeypatch.setenv("VEKGRAM_MAX_CONCURRENT_DOWNLOADS", "3")
    monkeypatch.setenv("VEKGRAM_MAX_CONCURRENT_UPLOADS", "5")
    loop = asyncio.new_event_loop()
    try:
        c = pyrogram.Client("limits", api_id=1, api_hash="x", in_memory=True, loop=loop)
        assert c.get_file_semaphore.value == 3
        assert c.save_file_semaphore.value == 5
        assert c.max_concurrent_transmissions == 16

        monkeypatch.delenv("VEKGRAM_MAX_CONCURRENT_DOWNLOADS")
        monkeypatch.delenv("VEKGRAM_MAX_CONCURRENT_UPLOADS")
        c2 = pyrogram.Client("limits2", api_id=1, api_hash="x", in_memory=True, loop=loop)
        assert c2.get_file_semaphore is c.get_file_semaphore
        assert c2.save_file_semaphore is c.save_file_semaphore
        assert c2.get_file_semaphore.value == 3
        assert c2.save_file_semaphore.value == 5
    finally:
        loop.close()


async def test_transfer_pacers_and_flood_gates_are_fresh_per_transfer_not_shared():
    # one file's or DC's flood/pacing state must never leak into another
    # transfer: the shared per-account pacer/flood-gate registries are gone,
    # each get_file/save_file builds its own (pinned behaviorally in
    # test_e2e_load). What stays shared is deliberate: the per-loop transfer
    # semaphores (a process-wide concurrency/memory bound) and the per-DC
    # 5xx server-error backoff gate (a DC-wide problem backs off that DC only).
    assert not hasattr(client_mod, "transfer_pacer"), (
        "transfer pacers must be fresh per file, not a shared per-account registry"
    )
    assert not hasattr(client_mod, "transfer_flood_gate"), (
        "transfer flood gates must be fresh per file, not a shared per-account registry"
    )

    first = pyrogram.Client("account-a1", api_id=1, api_hash="x", in_memory=True)
    second = pyrogram.Client("account-a2", api_id=1, api_hash="x", in_memory=True)
    other = pyrogram.Client("account-b", api_id=1, api_hash="x", in_memory=True)
    first.me = SimpleNamespace(id=42)
    second.me = SimpleNamespace(id=42)
    other.me = SimpleNamespace(id=43)

    assert client_mod.transfer_server_error_gate(first, 4) is (
        client_mod.transfer_server_error_gate(second, 4)
    )
    assert client_mod.transfer_server_error_gate(first, 4) is not (
        client_mod.transfer_server_error_gate(first, 2)
    )
    assert client_mod.transfer_server_error_gate(first, 4) is not (
        client_mod.transfer_server_error_gate(other, 4)
    )


async def test_flood_wait_gate_honors_latest_deadline_and_adds_jitter():
    class Clock:
        def __init__(self):
            self.now = 0.0
            self.sleeps = []

        def monotonic(self):
            return self.now

        async def sleep(self, delay):
            self.sleeps.append(delay)
            self.now += delay
            await asyncio.sleep(0)

    clock = Clock()
    gate = FloodWaitGate(clock=clock.monotonic, sleep=clock.sleep)
    assert await gate.arm(10) is True
    assert await gate.arm(20) is False
    await gate.wait(10)

    assert clock.now >= 20
    assert 20 in clock.sleeps
    assert 0 < clock.sleeps[-1] <= 1
    assert await gate.arm(1) is True


async def test_read_ahead_budget_is_shared_per_loop():
    c = pyrogram.Client("ra", api_id=1, api_hash="x", in_memory=True)
    assert c.read_ahead_slots is c.read_ahead_slots
    assert c.read_ahead_slots is client_mod.transfer_budget(
        client_mod.Client.MAX_READ_AHEAD_CHUNKS, "read_ahead"
    )
    assert c.read_ahead_slots is not c.disk_write_slots, (
        "the read-ahead and disk-write budgets must stay independent even when "
        "they are sized alike, or write-mode downloads would drain the "
        "streaming budget"
    )


# ------------------------------------------------------------------- ping


async def test_media_sessions_ping_slower_than_main_session():
    class C:
        name = "t"

    main = Session(C(), 1, b"\x00" * 256, False)
    media = Session(C(), 1, b"\x00" * 256, False, is_media=True)
    cdn = Session(C(), 1, b"\x00" * 256, False, is_cdn=True)

    assert main.ping_interval == Session.PING_INTERVAL == 60
    assert media.ping_interval == Session.MEDIA_PING_INTERVAL == 30
    assert cdn.ping_interval == Session.MEDIA_PING_INTERVAL == 30


# -------------------------------------------------------------- dispatcher


def test_dispatcher_queue_size_from_env():
    import os
    old = os.environ.get("VEKGRAM_UPDATE_QUEUE")
    os.environ["VEKGRAM_UPDATE_QUEUE"] = "7"
    try:
        d = Dispatcher(SimpleNamespace())
        assert d.updates_queue.maxsize == 7
    finally:
        if old is None:
            os.environ.pop("VEKGRAM_UPDATE_QUEUE", None)
        else:
            os.environ["VEKGRAM_UPDATE_QUEUE"] = old


async def test_dropped_updates_are_counted():
    d = Dispatcher(SimpleNamespace())
    d.updates_queue = asyncio.Queue(maxsize=1)
    d.updates_queue.put_nowait(("u", {}, {}))

    # no workers running -> immediate drop
    assert await d.enqueue_update("u2", {}, {}) is False
    assert d.dropped_updates == 1

    # "workers exist" but the queue stays full -> ENQUEUE_TIMEOUT drop
    d.handler_worker_tasks = [object()]
    d.starting = True
    d.ENQUEUE_TIMEOUT = 0.05
    assert await d.enqueue_update("u3", {}, {}) is False
    assert d.dropped_updates == 2


async def test_repeated_drops_warn_once_per_overload_episode(caplog):
    import logging

    d = Dispatcher(SimpleNamespace())
    d.handler_worker_tasks = [object()]
    d.starting = True
    d.ENQUEUE_TIMEOUT = 0.05

    for _ in range(d.updates_queue.maxsize):
        d.updates_queue.put_nowait(("filler", {}, {}))

    with caplog.at_level(logging.WARNING, logger="pyrogram.dispatcher"):
        results = await asyncio.gather(*(
            d.enqueue_update("late", {}, {}) for _ in range(3)
        ))

    assert results == [False, False, False]
    assert d.dropped_updates == 3, "every drop is still counted"
    assert caplog.text.count("cannot keep up") == 1, (
        f"3 drops in one episode must produce one warning:\n{caplog.text}"
    )

    # the queue drains -> the next overload is a new episode and warns again
    while True:
        try:
            d.updates_queue.get_nowait()
        except asyncio.QueueEmpty:
            break
    assert await d.enqueue_update("ok", {}, {}) is True

    while True:
        try:
            d.updates_queue.get_nowait()
        except asyncio.QueueEmpty:
            break

    for _ in range(d.updates_queue.maxsize):
        d.updates_queue.put_nowait(("filler", {}, {}))

    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="pyrogram.dispatcher"):
        assert await d.enqueue_update("late2", {}, {}) is False

    assert caplog.text.count("cannot keep up") == 1, (
        f"the second episode must warn again, exactly once:\n{caplog.text}"
    )
    assert d.dropped_updates == 4


# ------------------------------------------------------------ rate limiter


def test_bots_get_default_rate_limiter_users_do_not():
    bot = SimpleNamespace(rate_limiter=None, me=SimpleNamespace(is_bot=True))
    enable_default_bot_rate_limiter(bot)
    assert isinstance(bot.rate_limiter, RateLimiter)
    assert bot.rate_limiter._buckets["message"].rate == 20.0

    user = SimpleNamespace(rate_limiter=None, me=SimpleNamespace(is_bot=False))
    enable_default_bot_rate_limiter(user)
    assert user.rate_limiter is None

    preset = SimpleNamespace(rate_limiter=RateLimiter(), me=SimpleNamespace(is_bot=True))
    before = preset.rate_limiter
    enable_default_bot_rate_limiter(preset)
    assert preset.rate_limiter is before


# ------------------------------------------------------- download flood gate


class FloodDC(FakeDC):
    """FakeDC that answers the first `floods` GetFile calls with FLOOD_WAIT."""

    def __init__(self, file_size, floods, wait=5, **kw):
        super().__init__(file_size, **kw)
        self.floods = floods
        self.wait = wait
        self.getfile_calls = 0

    def _answer(self, query):
        inner = getattr(query, "query", query)
        if isinstance(inner, raw.functions.upload.GetFile):
            self.getfile_calls += 1
            if self.getfile_calls <= self.floods:
                raise FloodWait(value=self.wait, rpc_name="upload.GetFile")
        return super()._answer(query)


async def test_download_flood_waits_sleep_the_plain_server_amount(monkeypatch, caplog):
    import logging

    slept = []
    # record the sleeps without really waiting: wzgram sleeps exactly the
    # server-asked amount on transfer floods; the gate only warns once
    monkeypatch.setattr(client_mod, "asyncio", Asyncio(slept))
    monkeypatch.setattr(session_mod, "asyncio", Asyncio(slept))

    dc = FloodDC(SIZE, floods=3, step=0)
    client = make_e2e_client(dc, sessions=4, premium=True)  # premium: no pacer sleeps

    async def stop():
        pass

    for session in await client._get_media_session_pool(2, 4):
        session.stop = stop

    with caplog.at_level(logging.WARNING):
        total = 0
        async for chunk in client.get_file(document(), SIZE):
            total += len(chunk)

    assert total == SIZE
    metrics = client.transfer_metrics.snapshot()
    assert metrics["download_bytes"] == SIZE
    assert metrics["flood_waits"] == 3
    assert metrics["flood_wait_seconds"] == 15
    assert metrics["retries"] == 3
    assert dc.getfile_calls == SIZE // CHUNK + 3  # every chunk served, 3 of them flooded first
    flood_sleeps = [s for s in slept if 4 <= s <= 6]
    assert len(flood_sleeps) == 3, (
        f"slept {slept}; each of the 3 flooded GetFile calls must wait the "
        "server-asked ~5s (wzgram sleeps the plain amount; the pacer paces "
        "the re-fire)"
    )
    assert all(4 <= s <= 6 for s in slept), slept

    def warnings(logger):
        return sum(
            1 for r in caplog.records
            if r.name == logger and 'required by "upload.GetFile"' in r.getMessage()
        )

    # one account-wide gate warns once per episode, not once per waiter
    assert warnings("pyrogram.session.session") <= 1
    assert warnings("pyrogram.client") == 1, (
        f"flooded workers must produce one warning per episode:\n{caplog.text}"
    )


async def test_download_honors_flood_waits_over_30_seconds(monkeypatch):
    slept = []
    # record sleeps instead of really waiting 42s: wzgram sleeps exactly the
    # server-asked amount on transfer floods (the gate only warns once)
    monkeypatch.setattr(client_mod, "asyncio", Asyncio(slept))
    dc = FloodDC(SIZE, floods=1, wait=42, step=0)
    client = make_e2e_client(dc, "long-flood", sessions=4, premium=True)

    total = 0
    async for chunk in client.get_file(document(), SIZE):
        total += len(chunk)

    assert total == SIZE
    # the server-asked 42s plus a small random stealth tail - never shorter
    assert len(slept) == 1 and 42 <= slept[0] <= 42 + 1.0, slept
    metrics = client.transfer_metrics.snapshot()
    assert metrics["flood_wait_seconds"] == 42
    assert metrics["errors"] == 0


# ------------------------------------------------------------- cdn floods


class FloodCdnDC(CdnDC):
    """CdnDC that answers the first `floods` GetCdnFile calls with FLOOD_WAIT."""

    def __init__(self, size, hash_span, floods, **kw):
        super().__init__(size, hash_span, **kw)
        self.floods = floods
        self.cdn_calls = 0

    def _answer(self, query):
        inner = getattr(query, "query", query)
        if isinstance(inner, raw.functions.upload.GetCdnFile):
            self.cdn_calls += 1
            if self.cdn_calls <= self.floods:
                raise FloodWait(value=5, rpc_name="upload.GetCdnFile")
        return super()._answer(query)


async def test_cdn_flood_waits_sleep_the_plain_server_amount(monkeypatch, caplog):
    import logging

    slept = []
    monkeypatch.setattr(client_mod, "asyncio", Asyncio(slept))
    monkeypatch.setattr(session_mod, "asyncio", Asyncio(slept))

    dc = FloodCdnDC(SIZE, SIZE, floods=3, seed_hashes=True)
    client = make_e2e_client(dc, sessions=4, premium=True)

    async def stop():
        pass

    for session in await client._get_media_session_pool(2, 4):
        session.stop = stop

    with caplog.at_level(logging.WARNING):
        total = 0
        async for chunk in client.get_file(document(), SIZE):
            total += len(chunk)

    assert total == SIZE
    assert dc.cdn_calls == SIZE // CHUNK + 3, (
        f"{dc.cdn_calls} GetCdnFile calls; every chunk served, 3 of them flooded first"
    )
    assert len(slept) == 3 and all(4 <= s <= 6 for s in slept), (
        f"slept {slept}; each flooded GetCdnFile must wait the server-asked ~5s "
        "(wzgram sleeps the plain amount; the pacer paces the re-fire)"
    )
    cdn_warnings = sum(
        1 for r in caplog.records
        if r.name == "pyrogram.client" and 'required by "upload.GetCdnFile"' in r.getMessage()
    )
    assert cdn_warnings == 1, (
        f"3 flooded CDN workers must produce one warning per episode:\n{caplog.text}"
    )


# ------------------------------------------------- dispatcher snapshot


async def test_handler_group_edits_swap_the_lock_free_snapshot():
    from pyrogram.handlers import MessageHandler

    d = Dispatcher(SimpleNamespace())
    handler = MessageHandler(lambda c, m: None, None)

    assert d._groups_snapshot == ()

    d.add_handler(handler, 0)
    for _ in range(5):
        await asyncio.sleep(0)

    assert d._groups_snapshot == ((0, [handler]),), (
        "workers must see the new handler through the snapshot, no lock needed"
    )

    d.remove_handler(handler, 0)
    for _ in range(5):
        await asyncio.sleep(0)

    assert d._groups_snapshot == ()


async def test_gap_recovery_runs_once_after_a_dropped_updates_episode():
    calls = []

    async def recover():
        calls.append(1)

    client = SimpleNamespace(
        loop=asyncio.get_running_loop(), recover_gaps=recover, skip_updates=False
    )
    d = Dispatcher(client)
    d.updates_queue = asyncio.Queue(maxsize=1)
    d.handler_worker_tasks = [object()]
    d.starting = True
    d.ENQUEUE_TIMEOUT = 0.05

    d.updates_queue.put_nowait(("filler", {}, {}))
    assert await d.enqueue_update("lost", {}, {}) is False
    assert d.dropped_updates == 1 and d._drops_pending

    # the queue drains -> the next successful enqueue ends the episode
    d.updates_queue.get_nowait()
    assert await d.enqueue_update("ok", {}, {}) is True

    for _ in range(5):
        await asyncio.sleep(0)

    assert calls == [1], f"recover_gaps must run exactly once after the episode: {calls}"
    assert not d._drops_pending


async def test_no_gap_recovery_when_nothing_was_dropped():
    calls = []

    async def recover():
        calls.append(1)

    client = SimpleNamespace(
        loop=asyncio.get_running_loop(), recover_gaps=recover, skip_updates=False
    )
    d = Dispatcher(client)

    assert await d.enqueue_update("fine", {}, {}) is True

    for _ in range(5):
        await asyncio.sleep(0)

    assert calls == []


def test_fast_extra_bundles_warpcrypto_and_uvloop():
    # plain text, not tomllib: the suite also runs on 3.10
    import re

    text = open("pyproject.toml", encoding="utf-8").read()
    fast_block = re.search(r'^fast = \[(.*?)^\]', text, re.M | re.S).group(1)

    assert '"warpcrypto' in fast_block
    assert '"uvloop' in fast_block
    deps = re.search(r'^dependencies = \[(.*?)^\]', text, re.M | re.S).group(1)
    assert '"warpcrypto' not in deps, "warpcrypto must not be core: vekgram[swift] would install it too"
