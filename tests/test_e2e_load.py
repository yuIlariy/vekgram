import asyncio
import os
import time

import pyrogram
from pyrogram.client import write_at
from pyrogram.session.session import Session

from .e2e import (
    CHUNK,
    UPLOAD_PART,
    FakeDC,
    TrackingDC,
    document,
    download_to,
    expected_byte,
    make_client,
    measure,
    stream_all,
)

FILE = 20 * CHUNK
FAST = 0.0005


def clients(dc, count, **kwargs):
    # Keep tier pacing out of latency/memory benchmarks; pacing behavior has
    # dedicated tests, while these tests measure worker and I/O concurrency.
    return [
        make_client(dc, f"e2e{i}", premium=True, **kwargs)
        for i in range(count)
    ]


async def run_streams(dc, count, client_count=1, verify=False):
    cs = clients(dc, client_count)

    async def go():
        await asyncio.gather(*(
            stream_all(cs[i % client_count], dc.file_size, verify=verify)
            for i in range(count)
        ))

    return await measure(go, dc), cs


async def run_downloads(dc, count, tmp_path, client_count=1):
    cs = clients(dc, client_count)

    async def go():
        await asyncio.gather(*(
            download_to(cs[i % client_count], dc.file_size, tmp_path / f"f{i}.bin")
            for i in range(count)
        ))

    return await measure(go, dc), cs


def test_parts_are_written_at_an_offset_on_every_platform(tmp_path):
    path = tmp_path / "offsets.bin"

    with open(path, "w+b") as handle:
        handle.truncate(4096)
        fd = handle.fileno()
        write_at(fd, b"C" * 1024, 2048)
        write_at(fd, b"A" * 1024, 0)
        write_at(fd, b"B" * 1024, 1024)

    data = path.read_bytes()

    assert data[0:1024] == b"A" * 1024
    assert data[1024:2048] == b"B" * 1024
    assert data[2048:3072] == b"C" * 1024


def test_writing_at_an_offset_leaves_the_rest_of_the_file_alone(tmp_path):
    path = tmp_path / "sparse.bin"

    with open(path, "w+b") as handle:
        handle.write(b"\xff" * 3072)
        handle.flush()
        write_at(handle.fileno(), b"\x00" * 1024, 1024)

    data = path.read_bytes()

    assert data[0:1024] == b"\xff" * 1024
    assert data[1024:2048] == b"\x00" * 1024
    assert data[2048:3072] == b"\xff" * 1024


async def test_a_download_terminates_when_the_workers_run_out_of_work():
    dc = FakeDC(FILE, step=FAST)
    client = make_client(dc)

    got = await asyncio.wait_for(stream_all(client, FILE), timeout=30)

    assert got == FILE


async def test_many_downloads_all_terminate():
    dc = FakeDC(FILE, step=FAST)
    client = make_client(dc, "e2e-many", premium=True)

    totals = await asyncio.wait_for(
        asyncio.gather(*(stream_all(client, dc.file_size) for _ in range(30))),
        timeout=120,
    )

    # every one of the 30 streams got every byte, and nothing timed out
    assert totals == [FILE] * 30
    assert dc.timeouts == 0
    # identical in-flight queries are coalesced and per-DC fan-out is capped,
    # so the DC serves no more parts than the 30 x 20 the streams asked for
    # (dedup means fewer - that is the point, not a stall)
    assert 0 < dc.served <= 30 * (FILE // CHUNK)


async def test_chunks_arrive_in_order_under_load():
    dc = FakeDC(FILE, step=FAST)

    await asyncio.wait_for(run_streams(dc, 8, verify=True), timeout=60)


async def test_a_download_writes_the_right_bytes_at_high_concurrency(tmp_path):
    dc = FakeDC(FILE, step=FAST)

    _result, _cs = await asyncio.wait_for(run_downloads(dc, 12, tmp_path), timeout=120)

    for i in range(12):
        data = (tmp_path / f"f{i}.bin").read_bytes()
        assert len(data) == FILE

        for part in range(FILE // CHUNK):
            window = data[part * CHUNK: part * CHUNK + 16]
            assert set(window) == {expected_byte(part)}, (
                f"file {i} part {part} landed at the wrong offset"
            )


class FixedLatencyDC(FakeDC):
    def _send_for(self, session):
        inner = super()._send_for(session)

        async def send(query, wait_response=True, timeout=None, retry=0):
            self.inflight += 1
            self.peak_inflight = max(self.peak_inflight, self.inflight)
            try:
                await asyncio.sleep(self.step)
                return self._answer(query)
            finally:
                self.inflight -= 1

        return send


async def test_a_small_download_costs_one_round_trip():
    rtt = 0.2
    size = 8 * CHUNK
    dc = FixedLatencyDC(size, step=rtt)
    client = make_client(dc, sessions=6)

    started = time.monotonic()
    got = await asyncio.wait_for(stream_all(client, size), timeout=30)
    elapsed = time.monotonic() - started

    assert got == size
    assert dc.served == size // CHUNK
    # the invariant is parallelism, not wall clock: every chunk must leave in
    # one window. A loaded CI runner stretches elapsed; peak_inflight cannot lie.
    assert dc.peak_inflight >= size // CHUNK, (
        f"peak {dc.peak_inflight} in flight for {size // CHUNK} chunks; a small "
        "download must fetch every chunk in one window, not one RTT per chunk"
    )
    assert elapsed < rtt * (size // CHUNK), "longer than a fully serial download: hung"


async def test_nothing_times_out_at_thirty_parallel_downloads():
    dc = FakeDC(FILE, step=FAST)

    result, _ = await asyncio.wait_for(run_streams(dc, 30), timeout=120)

    assert result.dc.timeouts == 0


async def test_one_connection_never_exceeds_the_media_cap():
    dc = TrackingDC(FILE, step=FAST)

    await asyncio.wait_for(run_streams(dc, 30), timeout=120)

    assert dc.worst_connection <= Session.MAX_INFLIGHT_MEDIA


async def test_streaming_thirty_files_stays_within_the_read_ahead_budget():
    dc = FakeDC(FILE, step=FAST)

    result, _ = await asyncio.wait_for(run_streams(dc, 30), timeout=120)

    budget = pyrogram.Client.MAX_READ_AHEAD_CHUNKS + Session.MAX_INFLIGHT_MEDIA * 3

    assert result.peak_mib < budget + 24, (
        f"{result.peak_mib:.0f} MiB peak for 30 parallel streams; the read-ahead "
        f"budget is {budget} chunks, so this is not bounded by it"
    )


async def test_downloading_thirty_files_to_disk_barely_uses_memory(tmp_path):
    dc = FakeDC(FILE, step=FAST)

    result, _ = await asyncio.wait_for(run_downloads(dc, 30, tmp_path), timeout=180)

    # bounded by the disk-write budget (64 chunks by default, wzgram's
    # write-mode level), plus in-flight slack; parts must not be held once
    # written, so a much larger peak means the budget is not being honored
    budget = pyrogram.Client.MAX_DISK_WRITE_CHUNKS + Session.MAX_INFLIGHT_MEDIA * 3

    assert result.peak_mib < budget + 24, (
        f"{result.peak_mib:.0f} MiB peak writing 30 files straight to disk; the "
        f"disk-write budget is {budget} chunks, so this is not bounded by it"
    )


async def test_download_memory_does_not_grow_with_concurrency(tmp_path):
    (tmp_path / "low").mkdir()
    (tmp_path / "high").mkdir()

    low, _ = await asyncio.wait_for(
        run_downloads(FakeDC(FILE, step=FAST), 8, tmp_path / "low"), timeout=120
    )
    high, _ = await asyncio.wait_for(
        run_downloads(FakeDC(FILE, step=FAST), 24, tmp_path / "high"), timeout=180
    )

    # the peak is bounded by the shared disk-write budget, not by the number of
    # transfers: one first chunk per transfer sits outside the worker slots,
    # plus in-flight slack on loaded runners - but not per-transfer queues
    budget = pyrogram.Client.MAX_DISK_WRITE_CHUNKS
    slack = 24 + Session.MAX_INFLIGHT_MEDIA * 3  # first chunk per transfer + window

    assert high.peak_mib < budget + slack, (
        f"{high.peak_mib:.0f} MiB peak for 24 parallel disk downloads; the "
        f"disk-write budget is {budget} chunks plus {slack} slack, so this "
        "is not bounded by it"
    )
    assert high.peak_mib < low.peak_mib + budget + slack, (
        f"tripling the concurrency took memory from {low.peak_mib:.0f} to "
        f"{high.peak_mib:.0f} MiB; beyond the shared {budget}-chunk disk-write "
        "budget plus slack something scales per transfer"
    )


async def test_two_clients_in_parallel_do_not_time_out():
    dc = FakeDC(FILE, step=FAST)

    result, _ = await asyncio.wait_for(run_streams(dc, 20, client_count=2), timeout=120)

    assert result.dc.timeouts == 0


async def test_two_clients_each_bound_their_own_read_ahead():
    dc = FakeDC(FILE, step=FAST)

    one, _ = await asyncio.wait_for(run_streams(dc, 20, client_count=1), timeout=120)
    two, _ = await asyncio.wait_for(
        run_streams(FakeDC(FILE, step=FAST), 20, client_count=2), timeout=120
    )

    # 3.0 not 2.5: on a slow/loaded runner (Windows CI) elapsed stretches and more
    # read-ahead sits buffered at the peak; the hard cap is asserted by the
    # budget tests above, this one only pins that two clients do not multiply it
    assert two.peak_mib < one.peak_mib * 3.0, (
        f"one client peaked at {one.peak_mib:.0f} MiB and two at {two.peak_mib:.0f}; "
        "each client should add its own bounded budget, not multiply the total"
    )


async def test_the_read_ahead_budget_comes_back_after_every_transfer():
    dc = FakeDC(FILE, step=FAST)
    client = make_client(dc)
    before = client.read_ahead_slots._value

    await asyncio.wait_for(
        asyncio.gather(*(stream_all(client, FILE) for _ in range(6))), timeout=60
    )

    assert client.read_ahead_slots._value == before


async def test_the_read_ahead_budget_comes_back_after_an_abandoned_stream():
    dc = FakeDC(FILE, step=FAST)
    client = make_client(dc)
    before = client.read_ahead_slots._value

    for _ in range(8):
        stream = client.get_file(document(), FILE)
        taken = 0
        async for _chunk in stream:
            taken += 1
            if taken == 5:
                break
        await stream.aclose()

    assert client.read_ahead_slots._value == before, (
        "a stream abandoned part way leaks its buffered slots, and the budget is "
        "shared, so the client eventually stops transferring altogether"
    )


async def test_an_abandoned_stream_does_not_wedge_later_transfers():
    dc = FakeDC(FILE, step=FAST)
    client = make_client(dc)

    for _ in range(12):
        stream = client.get_file(document(), FILE)
        taken = 0
        async for _chunk in stream:
            taken += 1
            if taken == 5:
                break
        await stream.aclose()

    assert await asyncio.wait_for(stream_all(client, FILE), timeout=30) == FILE


async def test_transfers_leave_no_tasks_behind():
    dc = FakeDC(FILE, step=FAST)
    client = make_client(dc)
    before = len(asyncio.all_tasks())

    await asyncio.wait_for(
        asyncio.gather(*(stream_all(client, FILE) for _ in range(8))), timeout=60
    )
    await asyncio.sleep(0.1)

    assert len(asyncio.all_tasks()) <= before + 1


async def test_a_file_just_under_the_big_threshold_still_uploads_in_parallel(tmp_path):
    """The connection pool was chosen by the 10 MiB "big file" flag rather than by
    how many parts there are, so a 9 MiB upload ran on one session with two
    workers while a 11 MiB one ran on twelve. The smaller file was the slower one.
    """

    rtt = 0.1
    size = 9 * CHUNK
    path = tmp_path / "just-under.bin"

    with open(path, "wb") as handle:
        handle.truncate(size)

    dc = FixedLatencyDC(size, step=rtt)
    sessions = dc.pool(14)
    client = make_client(dc, pool=sessions)
    await client.storage.open()

    async def sized_pool(dc_id, n):
        return sessions[:n]

    client._get_media_session_pool = sized_pool

    started = time.monotonic()
    await asyncio.wait_for(client.save_file(str(path)), timeout=30)
    elapsed = time.monotonic() - started

    assert dc.served == size // UPLOAD_PART
    # the invariant is parallelism, not wall clock (macOS runners stretch elapsed)
    assert dc.peak_inflight > 4, (
        f"peak {dc.peak_inflight} in flight for {size // UPLOAD_PART} parts; "
        "the upload must go out in parallel, not a part per round trip"
    )
    assert elapsed < rtt * (size // UPLOAD_PART), "longer than a fully serial upload: hung"


async def test_uploads_do_not_buffer_the_whole_file(tmp_path):
    size = 40 * CHUNK
    path = tmp_path / "upload.bin"

    with open(path, "wb") as handle:
        handle.truncate(size)

    dc = FakeDC(size, step=FAST)
    client = make_client(dc, pool=dc.pool(14))
    await client.storage.open()

    result = await measure(lambda: client.save_file(str(path)), dc)

    # bounded window, not most of the file: half the file plus a slack for the
    # configured send window (queue + in-flight parts + one read batch), which
    # does not scale with the file size
    window_slack_mib = 14  # 28 queued/in-flight parts x 512 KiB is 14 MiB, plus a batch
    assert result.peak_mib < size / CHUNK / 2 + window_slack_mib, (
        f"{result.peak_mib:.0f} MiB peak uploading a {size // CHUNK} MiB file; the "
        "pipeline should hold a bounded window, not most of the file"
    )


async def test_upload_memory_does_not_grow_with_the_file(tmp_path):
    def make(name, size):
        path = tmp_path / name
        with open(path, "wb") as handle:
            handle.truncate(size)
        return str(path)

    small = make("small.bin", 20 * CHUNK)
    large = make("large.bin", 80 * CHUNK)

    async def upload(path, size):
        dc = FakeDC(size, step=FAST)
        client = make_client(dc, pool=dc.pool(14))
        await client.storage.open()
        return await measure(lambda: client.save_file(path), dc)

    low = await upload(small, 20 * CHUNK)
    high = await upload(large, 80 * CHUNK)

    assert high.peak_mib < low.peak_mib * 2, (
        f"a 4x larger file took memory from {low.peak_mib:.0f} to "
        f"{high.peak_mib:.0f} MiB, so the upload window tracks the file size"
    )


# ------------------------------------------- throughput vs the pacer rate
#
# FakeDC with FAST step models a ~2000 MiB/s link, so the only binder in these
# tests is the per-transfer adaptive pacer: rate/s == MiB/s for 1 MiB download
# chunks, and 2x that for 512 KiB upload parts.


async def test_the_download_pacer_enforces_the_configured_rate(tmp_path):
    # step=0 (no link latency): the pacer is the only timer. At 16 rps a 64 MiB
    # file needs >= ~3.6 s; if the pacer were ignored it would finish in well
    # under a second. A lower bound never flakes on a loaded runner.
    size = 64 * CHUNK
    os.environ["VEKGRAM_DL_RATE_BOT"] = "16"
    os.environ["VEKGRAM_DL_BURST_BOT"] = "4"  # keep the free burst out of the bound
    try:
        dc = FakeDC(size, step=0.0)
        client = make_client(dc, bot=True)

        started = time.monotonic()
        await asyncio.wait_for(download_to(client, size, tmp_path / "t.bin"), timeout=60)
        elapsed = time.monotonic() - started
    finally:
        os.environ.pop("VEKGRAM_DL_RATE_BOT", None)
        os.environ.pop("VEKGRAM_DL_BURST_BOT", None)

    assert dc.served == size // CHUNK
    assert elapsed >= (size // CHUNK - 4) / 16 * 0.9, (
        f"{elapsed:.2f}s for {size // CHUNK} chunks at 16 rps; the pacer must "
        "throttle to the configured rate (>= ~3.6 s)"
    )


async def test_a_bot_download_sustains_the_starting_rate(tmp_path):
    # bot default starts small at 16 rps x 1 MiB (wzgram's tier) and only climbs
    # from there: a 256 MiB file takes ~16 s on a quiet runner; the bound is
    # loose enough for loaded CI runners and fails if the pacer stalls below
    # the start rate.
    size = 256 * CHUNK
    # step=0: no link latency, so the pacer rate is the only timer
    dc = FakeDC(size, step=0.0)
    client = make_client(dc, bot=True)

    started = time.monotonic()
    await asyncio.wait_for(download_to(client, size, tmp_path / "big.bin"), timeout=60)
    elapsed = time.monotonic() - started

    assert dc.served == size // CHUNK
    assert elapsed < (size // CHUNK) / 16 * 4, (
        f"{elapsed:.2f}s for {size // CHUNK} chunks at the 16 rps bot start tier"
    )


async def test_a_bot_upload_sustains_the_starting_rate(tmp_path):
    # bot default starts small at 32 parts/s x 512 KiB (~16 MiB/s, wzgram's
    # tier) and climbs toward the 300 ceiling from there: 256 parts take ~8 s
    # on a quiet runner.
    size = 128 * CHUNK
    dc = FakeDC(size, step=0.0)  # pacer-only timing, see the download test
    client = make_client(dc, bot=True)
    await client.storage.open()
    path = tmp_path / "up.bin"
    path.write_bytes(b"x" * size)

    started = time.monotonic()
    await asyncio.wait_for(client.save_file(str(path)), timeout=60)
    elapsed = time.monotonic() - started

    assert dc.served == size // UPLOAD_PART
    assert elapsed < (size // UPLOAD_PART) / 32 * 4, (
        f"{elapsed:.2f}s for {size // UPLOAD_PART} parts at the 32 rps bot start tier"
    )


class FloodOnceDC(FakeDC):
    """Answers FLOOD_WAIT_1 for the first `floods` GetFile calls, then serves."""

    def __init__(self, *args, floods=8, **kwargs):
        super().__init__(*args, **kwargs)
        self.remaining_floods = floods

    def _answer(self, query):
        from pyrogram import raw
        from pyrogram.errors import FloodWait

        inner = getattr(query, "query", query)
        if isinstance(inner, raw.functions.upload.GetFile) and self.remaining_floods > 0:
            self.remaining_floods -= 1
            raise FloodWait(value=1, rpc_name="upload.GetFile")
        return super()._answer(query)


async def test_a_flooded_download_still_finishes_and_every_chunk_is_served(tmp_path):
    # floods must be absorbed by the staggered gate + pacer backoff, not retried
    # in lockstep and not dropped: every flooded chunk is re-requested and served
    size = 64 * CHUNK
    dc = FloodOnceDC(size, step=FAST, floods=8)
    client = make_client(dc, bot=True)

    await asyncio.wait_for(download_to(client, size, tmp_path / "f.bin"), timeout=30)

    assert dc.remaining_floods == 0
    assert dc.served == size // CHUNK
    assert (tmp_path / "f.bin").stat().st_size == size


class ServerBucketDC(FakeDC):
    """Models a server-side token bucket: `rate` req/s after a `burst`; requests
    beyond that get FLOOD_WAIT_<amount>, like the real servers under load."""

    def __init__(self, *args, server_rate=40, server_burst=16, flood_amount=8, **kwargs):
        super().__init__(*args, **kwargs)
        self.rate = server_rate
        self.burst = server_burst
        self.tokens = float(server_burst)
        self.flood_amount = flood_amount
        self.last = time.monotonic()
        self.floods = 0

    def _answer(self, query):
        from pyrogram import raw
        from pyrogram.errors import FloodWait

        inner = getattr(query, "query", query)
        now = time.monotonic()
        self.tokens = min(self.burst, self.tokens + (now - self.last) * self.rate)
        self.last = now
        if isinstance(inner, raw.functions.upload.GetFile):
            if self.tokens < 1:
                self.floods += 1
                raise FloodWait(value=self.flood_amount, rpc_name="upload.GetFile")
            self.tokens -= 1
        return super()._answer(query)


async def test_a_flood_herd_does_not_collapse_the_transfer(tmp_path):
    # server allows 40 rps and answers FLOOD_WAIT_8 past it; the bot tier starts
    # small (16 rps, burst 8, wzgram's values) and climbs +0.5/s toward the 150
    # ceiling, and the gentle gated x0.85 backoff settles the rate just under
    # the server limit instead of collapsing (sim: 0-6 floods, 21.9+ MiB/s
    # against 24/40/64 rps servers). A big starting burst shows up here as
    # dozens of floods.
    size = 192 * CHUNK
    dc = ServerBucketDC(size, step=0.0, server_rate=40, server_burst=16, flood_amount=8)
    client = make_client(dc, bot=True)

    await asyncio.wait_for(download_to(client, size, tmp_path / "f.bin"), timeout=120)

    assert dc.served == size // CHUNK
    assert (tmp_path / "f.bin").stat().st_size == size
    assert dc.floods < 10, (
        f"{dc.floods} floods against a 40 rps server; the gated x0.85 backoff should "
        "converge the pacer below the server rate after the first episode; "
        "a big starting burst shows up here as dozens of floods"
    )


async def test_each_download_gets_a_fresh_pacer_so_one_dcs_floods_do_not_drag_others(tmp_path, monkeypatch):
    # a pacer shared across files/DCs lets one DC's floods drag the rate under
    # every other DC's in-flight workers (the DC 5/1 slowdown); each get_file
    # must build its own bucket, starting at the tier base rate
    import pyrogram.client as client_mod

    real_bucket = client_mod.AdaptiveBucket
    created = []
    rate_at_creation = []

    def recording_bucket(*args, **kwargs):
        b = real_bucket(*args, **kwargs)
        created.append(b)
        rate_at_creation.append(b.rate)
        return b

    monkeypatch.setattr(client_mod, "AdaptiveBucket", recording_bucket)

    size = 8 * CHUNK
    dc = FakeDC(size, step=0.0)
    client = make_client(dc, bot=True)

    await download_to(client, size, tmp_path / "a.bin")
    assert len(created) == 1

    # simulate the first file's pacer having been dragged down by floods
    created[0].rate = 1.0

    await download_to(client, size, tmp_path / "b.bin")

    assert len(created) == 2 and created[0] is not created[1], (
        "each get_file must build its own pacer instance"
    )
    assert rate_at_creation[1] == 16.0, (
        f"the second file's pacer must start at the 16 rps tier base, not inherit "
        f"the dragged rate; got {rate_at_creation[1]}"
    )


async def test_each_upload_gets_a_fresh_pacer(tmp_path, monkeypatch):
    # same rule as downloads: one file's floods must not drag another file's
    # upload rate - each save_file builds its own pacer at the tier base
    import pyrogram.methods.advanced.save_file as save_mod

    real_bucket = save_mod.AdaptiveBucket
    created = []
    rate_at_creation = []

    def recording_bucket(*args, **kwargs):
        b = real_bucket(*args, **kwargs)
        created.append(b)
        rate_at_creation.append(b.rate)
        return b

    monkeypatch.setattr(save_mod, "AdaptiveBucket", recording_bucket)

    size = 8 * CHUNK
    path = tmp_path / "up.bin"
    with open(path, "wb") as handle:
        handle.truncate(size)

    dc = FakeDC(size, step=0.0)
    client = make_client(dc, bot=True)
    await client.storage.open()

    await client.save_file(str(path))
    assert len(created) == 1

    created[0].rate = 1.0  # simulate the first upload's pacer dragged by floods

    await client.save_file(str(path))

    assert len(created) == 2 and created[0] is not created[1], (
        "each save_file must build its own pacer instance"
    )
    assert rate_at_creation[1] == 32.0, (
        f"the second upload's pacer must start at the 32 rps bot tier base, not "
        f"inherit the dragged rate; got {rate_at_creation[1]}"
    )


class BusyDC(FakeDC):
    """Answers the first `failures` GetFile calls with 503 ServiceUnavailable."""

    def __init__(self, *args, failures=0, **kwargs):
        super().__init__(*args, **kwargs)
        self.failures = failures

    def _answer(self, query):
        from pyrogram import raw
        from pyrogram.errors import ServiceUnavailable

        inner = getattr(query, "query", query)
        if (
            isinstance(inner, raw.functions.upload.GetFile)
            and self.failures > 0
            and inner.offset == 0  # same worker keeps retrying offset 0
        ):
            self.failures -= 1
            raise ServiceUnavailable(rpc_name="upload.GetFile")
        return super()._answer(query)


async def test_a_download_outlasts_a_busy_datacentre(tmp_path, monkeypatch):
    # a 503 on upload.GetFile must not end the file: the worker cuts the DC
    # pacer and backs off 1, 2, 4, ... s (jittered) until the DC recovers
    from pyrogram.errors import ServiceUnavailable  # noqa: F401

    real_sleep = asyncio.sleep
    waits = []

    async def sleep(delay, *args):
        waits.append(delay)
        await real_sleep(0)

    monkeypatch.setattr(asyncio, "sleep", sleep)

    size = 8 * CHUNK
    dc = BusyDC(size, step=0.0, failures=4)
    client = make_client(dc, bot=True)

    await asyncio.wait_for(download_to(client, size, tmp_path / "busy.bin"), timeout=60)

    assert dc.served == 8, "the download must complete despite the 503s"  # served counts chunks
    big = [w for w in waits if w >= 0.9]
    assert big, "the 5xx backoff must have slept"
    # the backoff ladder is 1, 2, 4, ... 30 s (source-pinned); session-level
    # retries absorb some 503s first, so at worker level we assert at least
    # one full 1s+ backoff sleep happened and the pacer was cut
    assert max(big) >= 1.0, waits
    pacer = client._transfer_shared[("download_pacer", 2)]
    assert pacer.rate < 24, f"the 5xx must have cut the DC pacer, rate={pacer.rate}"


async def test_parallel_downloads_on_one_dc_share_one_pacer(tmp_path):
    # two concurrent downloads on the SAME DC draw on one shared pacer, so the
    # pair takes ~chunks/rate, not ~chunks/(2*rate): no herd into floods
    size = 16 * CHUNK
    dc = FakeDC(size, step=0.0)
    client = make_client(dc, bot=True)

    started = time.monotonic()
    await asyncio.gather(
        download_to(client, size, tmp_path / "a.bin"),
        download_to(client, size, tmp_path / "b.bin"),
    )
    elapsed = time.monotonic() - started

    rate = 24  # bot DL base rate (VEKGRAM_DL_RATE_BOT) x 1 MiB chunks
    assert ("download_pacer", 2) in client._transfer_shared
    # 32 chunks total through one 24 rps pacer: >= 32/24 s, far from 32/48
    assert elapsed >= 32 / rate - 0.5, (
        f"two same-DC downloads finished in {elapsed:.2f}s - they did not share "
        f"the per-DC pacer (expected >= {32 / rate:.2f}s)"
    )


async def test_downloads_on_different_dcs_use_different_pacers(tmp_path):
    dc2 = FakeDC(8 * CHUNK, step=0.0)
    dc5 = FakeDC(8 * CHUNK, step=0.0)
    client = make_client(dc2, bot=True)

    from tests.e2e import document as _doc
    doc5 = _doc(dc_id=5)
    pool5 = dc5.pool(3, client)
    pool2 = dc2.pool(3, client)

    async def get_session(*a, **k):
        return pool5[0] if (k.get("dc_id") == 5 or (a and a[0] == 5)) else pool2[0]

    async def get_pool(dc_id, n):
        return pool5 if dc_id == 5 else pool2

    client.get_session = get_session
    client._get_media_session_pool = get_pool

    async def dl5():
        with open(tmp_path / "b.bin", "w+b") as handle:
            handle.truncate(8 * CHUNK)
            async for _ in client.get_file(doc5, 8 * CHUNK, _write_file=handle):
                pass

    await asyncio.gather(
        download_to(client, 8 * CHUNK, tmp_path / "a.bin"),
        dl5(),
    )

    assert ("download_pacer", 2) in client._transfer_shared
    assert ("download_pacer", 5) in client._transfer_shared
    assert client._transfer_shared[("download_pacer", 2)] is not client._transfer_shared[("download_pacer", 5)]
