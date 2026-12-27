# Transfer-tail release (T1-T10): smooth finishes, balanced parallel files,
# no stuck-at-99%, loud truncation, DC migration, CDN self-heal, warm pools.
#
# The conftest autouse fixture turns the new tail knobs OFF for determinism;
# each test here opts in explicitly via monkeypatch.setenv (the helpers in
# pyrogram.methods.rate_limiter read the env at call time).

import asyncio
import io
import time
from types import SimpleNamespace

import pytest

from pyrogram.errors import IncompleteDownload
from pyrogram.methods.rate_limiter import AdaptiveWindow

from tests.e2e import CHUNK, UPLOAD_PART, FakeDC, document, make_client, stream_all

SIZE = 6 * CHUNK


def fast_client(dc, **kwargs):
    # premium => unpaced path, deterministic worker counts
    return make_client(dc, premium=True, **kwargs)


# ---------------------------------------------------------------- T1: speculation


async def test_a_slow_part_is_reissued_on_another_session_and_wins(monkeypatch):
    monkeypatch.setenv("VEKGRAM_PART_SLOW_S", "0.2")
    dc = FakeDC(SIZE, step=0.001)
    dc.slow_offsets = {3 * CHUNK: 5.0}  # first request for this part stalls 5s...
    dc.slow_once.add(3 * CHUNK)         # ...the speculative re-issue succeeds fast
    client = fast_client(dc, sessions=3)

    started = time.monotonic()
    total = await asyncio.wait_for(stream_all(client, SIZE), timeout=30)
    wall = time.monotonic() - started

    assert total == SIZE
    assert wall < 4.0, f"the stalled chunk must not block the file for its full 5s (wall={wall:.2f}s)"

    off3 = [(key, off) for key, off in dc.requests if off == 3 * CHUNK]
    assert len(off3) >= 2, "the slow offset must have been requested twice (speculative re-issue)"
    assert len({key for key, _ in off3}) >= 2, "the re-issue must go to another session"


async def test_speculation_disabled_means_one_request_per_offset(monkeypatch):
    monkeypatch.setenv("VEKGRAM_PART_SLOW_S", "0")
    dc = FakeDC(SIZE, step=0.001)
    dc.slow_offsets = {3 * CHUNK: 0.3}
    client = fast_client(dc, sessions=3)

    total = await asyncio.wait_for(stream_all(client, SIZE), timeout=30)

    assert total == SIZE
    off3 = [off for _, off in dc.requests if off == 3 * CHUNK]
    assert off3 == [3 * CHUNK], "with speculation off the offset is requested exactly once"


# ---------------------------------------------------------------- T2: tail-first


async def test_the_last_chunks_are_requested_first_for_small_files(monkeypatch):
    monkeypatch.setenv("VEKGRAM_TAIL_FIRST", "1")
    dc = FakeDC(SIZE, step=0.001)
    client = fast_client(dc, sessions=3)

    total = await asyncio.wait_for(stream_all(client, SIZE), timeout=30)

    assert total == SIZE
    requested_offsets = [off for _, off in dc.requests]
    # offset 0 is the first chunk (always fetched alone); among the pooled
    # chunks the tail (5*CHUNK) must be requested before the first pooled one (CHUNK)
    assert requested_offsets.index(5 * CHUNK) < requested_offsets.index(CHUNK), (
        f"tail-first: the last chunk must be requested before the head, got {requested_offsets}"
    )


async def test_tail_first_off_keeps_fifo_order(monkeypatch):
    monkeypatch.setenv("VEKGRAM_TAIL_FIRST", "0")
    dc = FakeDC(SIZE, step=0.001)
    client = fast_client(dc, sessions=3)

    await asyncio.wait_for(stream_all(client, SIZE), timeout=30)

    requested_offsets = [off for _, off in dc.requests]
    assert requested_offsets[:2] == [0, CHUNK], "FIFO order preserved when tail-first is off"


# ---------------------------------------------------------------- T3: fair share


async def test_parallel_files_on_one_dc_share_the_worker_budget(monkeypatch):
    monkeypatch.setenv("VEKGRAM_DL_FAIR_SHARE", "1")
    monkeypatch.setenv("VEKGRAM_DL_ADAPTIVE_WINDOW", "0")
    dc = FakeDC(SIZE, step=0.001)
    client = make_client(dc, bot=True, sessions=5)  # bot => paced, base workers 5*3=15

    async def one():
        return await stream_all(client, SIZE)

    totals = await asyncio.wait_for(asyncio.gather(one(), one(), one()), timeout=60)

    assert totals == [SIZE, SIZE, SIZE]
    assert client._transfer_shared.get(("dl_active", 2), 0) == 0, (
        "the active-file counter must be back to 0 after the files finish"
    )


async def test_a_single_file_gets_the_full_worker_budget(monkeypatch):
    monkeypatch.setenv("VEKGRAM_DL_FAIR_SHARE", "1")
    monkeypatch.setenv("VEKGRAM_DL_ADAPTIVE_WINDOW", "0")
    dc = FakeDC(SIZE, step=0.001)
    client = make_client(dc, bot=True, sessions=5)

    assert await asyncio.wait_for(stream_all(client, SIZE), timeout=30) == SIZE
    assert dc.peak_inflight >= 6, "one file alone may use all workers at once"


# ---------------------------------------------------------------- T4: adaptive window


async def test_adaptive_window_grows_on_success_and_halves_on_flood():
    win = AdaptiveWindow(base=4, maximum=24)

    for _ in range(4):
        await win.acquire()

    assert win.value == 4
    await win.on_success()
    assert win.value == 5, "grows on success"

    await win.on_flood()
    assert win.value == 4, "halves back to base on flood"
    await win.release()


async def test_download_uses_the_adaptive_window_per_dc(monkeypatch):
    monkeypatch.setenv("VEKGRAM_DL_ADAPTIVE_WINDOW", "1")
    monkeypatch.setenv("VEKGRAM_DL_FAIR_SHARE", "0")
    dc = FakeDC(SIZE, step=0.001)
    client = make_client(dc, bot=True, sessions=5)

    assert await asyncio.wait_for(stream_all(client, SIZE), timeout=30) == SIZE
    win = client._transfer_shared.get(("download_window", 2))
    assert isinstance(win, AdaptiveWindow)
    assert win.value >= 15, "the window starts at pool*workers (15) and may only grow"


# ---------------------------------------------------------------- T5: short reads


async def test_a_transient_short_read_is_retried_and_the_file_completes(monkeypatch):
    dc = FakeDC(SIZE, step=0.001)
    dc.short_offsets = {2 * CHUNK: 100}  # short read once...
    dc.short_once.add(2 * CHUNK)         # ...then the full chunk
    client = fast_client(dc, sessions=3)

    total = await asyncio.wait_for(stream_all(client, SIZE, verify=True), timeout=30)

    assert total == SIZE
    off2 = [off for _, off in dc.requests if off == 2 * CHUNK]
    assert len(off2) >= 2, "the short-read chunk must have been re-requested"


async def test_a_permanent_short_read_fails_loudly_in_stream_mode(monkeypatch):
    dc = FakeDC(SIZE, step=0.001)
    dc.short_offsets = {2 * CHUNK: 100}  # short forever, mid-file
    client = fast_client(dc, sessions=3)

    with pytest.raises(IncompleteDownload):
        await asyncio.wait_for(stream_all(client, SIZE), timeout=30)


# ---------------------------------------------------------------- T6: tail deadline


async def test_the_last_chunk_uses_the_short_tail_deadline(monkeypatch):
    monkeypatch.setenv("VEKGRAM_TAIL_TIMEOUT", "1")
    monkeypatch.setenv("VEKGRAM_PART_SLOW_S", "0")
    dc = FakeDC(SIZE, step=0.001)
    dc.slow_offsets = {5 * CHUNK: 30.0}  # the last chunk stalls 30s, deadline 1s
    client = fast_client(dc, sessions=3)

    started = time.monotonic()
    with pytest.raises((TimeoutError, OSError)):
        await asyncio.wait_for(stream_all(client, SIZE), timeout=60)
    wall = time.monotonic() - started

    assert wall < 25, f"the tail deadline must fire long before the 30s stall (wall={wall:.1f}s)"
    assert dc.timeouts >= 1


async def test_an_upload_tail_part_is_resent_on_another_session(monkeypatch, tmp_path):
    monkeypatch.setenv("VEKGRAM_TAIL_TIMEOUT", "0.3")
    parts = 5
    dc = FakeDC(parts * UPLOAD_PART, step=0.001)
    dc.slow_parts = {parts - 1: 30.0}      # the last part stalls...
    dc.slow_parts_once.add(parts - 1)      # ...only on its first attempt
    sessions = dc.pool(3)
    client = fast_client(dc, pool=sessions)
    await client.storage.open()

    async def sized_pool(dc_id, n):
        return sessions[:n]

    client._get_media_session_pool = sized_pool

    path = tmp_path / "up.bin"
    path.write_bytes(b"x" * (parts * UPLOAD_PART))

    result = await asyncio.wait_for(client.save_file(str(path)), timeout=30)

    assert result is not None
    last = [(key, p) for key, p in dc.part_requests if p == parts - 1]
    assert len(last) >= 2, "the stalled tail part must have been attempted more than once"
    assert len({key for key, _ in last}) >= 2, "the retry must go to another pooled session"


# ---------------------------------------------------------------- T7: migration


async def test_a_file_migrate_continues_on_the_new_dc(monkeypatch):
    dc2 = FakeDC(SIZE, step=0.001)
    dc2.migrate_to = 5  # every GetFile on DC 2 answers FILE_MIGRATE_5
    dc5 = FakeDC(SIZE, step=0.001)

    client = make_client(
        dc2, premium=True, sessions=3,
        pools={2: dc2.pool(3), 5: dc5.pool(3)},
    )

    total = await asyncio.wait_for(stream_all(client, SIZE), timeout=30)

    assert total == SIZE
    assert dc5.served == SIZE // CHUNK, "after migration every chunk is served by the new DC"
    assert dc2.served == 0


# ---------------------------------------------------------------- T8: CDN self-heal
# covered in tests/test_transfers.py:
#   test_cdn_download_recovers_a_corrupted_chunk_from_the_master_dc
#   test_cdn_download_still_rejects_a_chunk_corrupted_everywhere


# ---------------------------------------------------------------- T9: warm pools


async def test_reaper_keeps_sessions_used_within_the_warm_grace(monkeypatch):
    monkeypatch.setenv("VEKGRAM_MEDIA_WARM_GRACE", "60")
    dc = FakeDC(SIZE, step=0.001)
    client = fast_client(dc, sessions=2)

    pool = await client._get_media_session_pool(2, 2)
    client.media_session_pools[2] = pool  # register like the real _media_pool does

    async def stop():
        raise AssertionError("must not be stopped")

    for s in pool:
        s.stop = stop

    # idle_timeout=0 would reap instantly, but the warm grace keeps them
    reaped = await client._reap_session_pool(
        client.media_session_pools, client._media_sessions_locks, 2, time.monotonic(), 0
    )
    assert reaped == 0

    # once they are older than the grace, they go
    for s in pool:
        s.last_used = time.monotonic() - 3600

    async def stop2():
        pass

    for s in pool:
        s.stop = stop2

    reaped = await client._reap_session_pool(
        client.media_session_pools, client._media_sessions_locks, 2, time.monotonic(), 0
    )
    assert reaped == 2


async def test_back_to_back_downloads_reuse_the_same_pool_sessions():
    dc = FakeDC(SIZE, step=0.001)
    client = fast_client(dc, sessions=3)

    await asyncio.wait_for(stream_all(client, SIZE), timeout=30)
    first_run = list(dc.requests)
    first_keys = {key for key, _ in first_run}

    await asyncio.wait_for(stream_all(client, SIZE), timeout=30)
    second_keys = {key for key, _ in dc.requests[len(first_run):]}

    assert second_keys, "the second download made requests"
    assert second_keys <= first_keys, "no new sessions dialed for the second file (warm pool)"


# ---------------------------------------------------------------- T10: stall watchdog


async def test_a_dead_transfer_fails_on_zero_progress(monkeypatch):
    monkeypatch.setenv("VEKGRAM_STALL_S", "2")
    monkeypatch.setenv("VEKGRAM_PART_SLOW_S", "0")
    monkeypatch.setenv("VEKGRAM_TAIL_TIMEOUT", "60")  # keep the tail deadline out of it
    dc = FakeDC(SIZE, step=0.001)
    # the last chunk stalls 30s (under the 60s deadline, so no part timeout);
    # the other chunks land fast, then progress stops -> watchdog fires at 2s
    dc.slow_offsets = {5 * CHUNK: 30.0}
    client = fast_client(dc, sessions=3)

    started = time.monotonic()
    with pytest.raises(TimeoutError, match="stalled"):
        await asyncio.wait_for(stream_all(client, SIZE), timeout=60)
    assert time.monotonic() - started < 20, "the watchdog must fire long before the 30s stall ends"


async def test_progress_resets_the_stall_watchdog(monkeypatch):
    monkeypatch.setenv("VEKGRAM_STALL_S", "3")
    monkeypatch.setenv("VEKGRAM_PART_SLOW_S", "0")
    dc = FakeDC(SIZE, step=0.05)  # steady progress on every part
    client = fast_client(dc, sessions=3)

    total = await asyncio.wait_for(stream_all(client, SIZE), timeout=30)
    assert total == SIZE, "steady progress must never trip the stall watchdog"
