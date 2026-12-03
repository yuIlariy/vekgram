"""Compare transfer worker counts on a deterministic fixed-latency DC.

Run from the repository root with:

    uv run python -m tests.benchmarks.bench_transfer_workers
"""

import asyncio
import os
import statistics
import tempfile
import time
from pathlib import Path

import pyrogram.methods.advanced.save_file as save_file_mod
from pyrogram.client import get_handler_executor
from tests.e2e import CHUNK, make_client, stream_all
from tests.test_e2e_load import FixedLatencyDC


async def benchmark_download(pool_size, workers, size, rtt, repeat=3):
    os.environ["VEKGRAM_DL_POOL_PREMIUM"] = str(pool_size)
    os.environ["VEKGRAM_DL_WORKERS_PREMIUM"] = str(workers)
    measurements = []
    peaks = []
    served = []
    timeouts = []
    for index in range(repeat):
        dc = FixedLatencyDC(size, step=rtt)
        client = make_client(
            dc, f"download-{pool_size}-{workers}-{index}",
            sessions=pool_size, premium=True,
        )
        started = time.perf_counter()
        await stream_all(client, size)
        measurements.append(time.perf_counter() - started)
        peaks.append(dc.peak_inflight)
        served.append(dc.served)
        timeouts.append(dc.timeouts)
        if dc.timeouts:
            raise AssertionError(f"download had {dc.timeouts} timed-out requests")
    return statistics.median(measurements), max(peaks), max(served), max(timeouts)


async def benchmark_upload(pool_size, workers, size, rtt, repeat=3):
    save_file_mod.UPLOAD_WORKERS_PER_SESSION = workers
    measurements = []
    peaks = []
    acknowledged = []
    timeouts = []
    for index in range(repeat):
        dc = FixedLatencyDC(size, step=rtt)
        client = make_client(
            dc, f"upload-{pool_size}-{workers}-{index}",
            pool=dc.pool(pool_size), premium=True,
        )
        await client.storage.open()
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "transfer.bin"
            with path.open("wb") as file:
                file.truncate(size)
            started = time.perf_counter()
            result = await client.save_file(str(path))
            measurements.append(time.perf_counter() - started)
        if result is None or dc.served != result.parts:
            raise AssertionError("upload did not acknowledge every file part")
        peaks.append(dc.peak_inflight)
        acknowledged.append(dc.served)
        timeouts.append(dc.timeouts)
        if dc.timeouts:
            raise AssertionError(f"upload had {dc.timeouts} timed-out requests")
        await client.storage.close()
    return statistics.median(measurements), max(peaks), max(acknowledged), max(timeouts)


async def main():
    print("Fixed-latency benchmark (synthetic MTProto DC; no Telegram account used)")
    for size, rtt in ((48 * CHUNK, 0.1), (192 * CHUNK, 0.2)):
        print(f"\nDownload: {size // CHUNK} MiB, RTT {rtt * 1000:.0f} ms")
        for pool_size, workers in ((5, 3), (6, 4), (6, 6)):
            elapsed, peak, served, timeouts = await benchmark_download(
                pool_size, workers, size, rtt
            )
            mib_s = size / CHUNK / elapsed
            print(
                f"  sessions={pool_size} workers/session={workers}: "
                f"{mib_s:.1f} MiB/s, {elapsed:.3f}s, peak requests={peak}, "
                f"chunks={served}, timeouts={timeouts}"
            )

    print("\nUpload: 128 MiB, RTT 200 ms")
    for pool_size, workers in ((8, 2), (8, 4), (8, 6)):
        elapsed, peak, acknowledged, timeouts = await benchmark_upload(
            pool_size, workers, 128 * CHUNK, 0.2
        )
        mib_s = 128 / elapsed
        print(
            f"  sessions={pool_size} workers/session={workers}: "
            f"{mib_s:.1f} MiB/s, {elapsed:.3f}s, peak requests={peak}, "
            f"parts={acknowledged}, timeouts={timeouts}"
        )


if __name__ == "__main__":
    asyncio.run(main())
    get_handler_executor().shutdown(wait=True)
