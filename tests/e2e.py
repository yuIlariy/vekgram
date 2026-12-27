import asyncio
import time
from types import SimpleNamespace

import pytest

try:
    import tracemalloc
except ImportError:
    tracemalloc = None

import pyrogram
from pyrogram import raw
from pyrogram.file_id import FileId, FileType
from pyrogram.session.session import Session

CHUNK = 1024 * 1024
UPLOAD_PART = 512 * 1024


def payload_for(offset, size):
    return bytes([(offset // CHUNK) & 0xFF]) * size


def expected_byte(index):
    return index & 0xFF


class SessionOwner:
    name = "e2e"
    app_version = "1.0"
    device_model = "Test"
    system_version = "Linux"
    lang_code = "en"
    loop = None
    is_media = False
    proxy = None
    ipv6 = False
    dc_id = 2
    session = None
    disconnect_handler = None

    class storage:
        conn = object()

        @staticmethod
        async def api_id():
            return 1

        @staticmethod
        async def open():
            pass

    async def handle_updates(self, body):
        pass


class FakeDC:
    def __init__(self, file_size, step=0.002):
        self.file_size = file_size
        self.step = step

        self.inflight = 0
        self.peak_inflight = 0
        self.peak_per_session = {}
        self.served = 0
        self.timeouts = 0

        # fault-injection hooks for the transfer-tail tests
        self.requests = []        # (session_key, offset) of every GetFile
        self.part_requests = []   # (session_key, file_part) of every upload part
        self.slow_offsets = {}    # GetFile offset -> seconds that part stalls
        self.slow_once = set()    # offsets that stall only the first request (then succeed)
        self.slow_parts = {}      # upload part -> seconds it stalls
        self.slow_parts_once = set()  # parts that stall only the first attempt
        self.short_offsets = {}   # offset -> byte count returned (short read)
        self.short_once = set()   # offsets that return short only the first time
        self.migrate_to = None    # dc_id to FILE_MIGRATE every GetFile to (once per offset)
        self._migrated = set()

    def session(self, client=None, is_media=True, dc_id=2):
        session = Session(
            client or SessionOwner(), dc_id, b"\x00" * 256, False,
            is_media=is_media, crypto_executor=None
        )
        session.is_started.set()
        session.send = self._send_for(session)
        return session

    def pool(self, size=3, client=None):
        return [self.session(client) for _ in range(size)]

    def _send_for(self, session):
        key = id(session)
        self.peak_per_session.setdefault(key, 0)

        async def send(query, wait_response=True, timeout=None, retry=0):
            self.inflight += 1
            self.peak_per_session[key] += 1
            self.peak_inflight = max(self.peak_inflight, self.inflight)
            session.last_packet_received = time.monotonic()

            try:
                inner = getattr(query, "query", query)

                if isinstance(inner, raw.functions.upload.GetFile):
                    self.requests.append((key, inner.offset))

                    if self.migrate_to and inner.offset not in self._migrated:
                        self._migrated.add(inner.offset)
                        from pyrogram.errors import FileMigrate303
                        raise FileMigrate303(value=self.migrate_to, rpc_name="upload.GetFile")

                    if inner.offset in self.slow_offsets:
                        stall = self.slow_offsets[inner.offset]

                        if inner.offset in self.slow_once:
                            # one-shot stall, consumed at request start so the
                            # speculative re-issue on another session succeeds fast
                            self.slow_once.discard(inner.offset)
                            self.slow_offsets.pop(inner.offset, None)

                        if timeout is not None and stall > timeout:
                            # a part that overruns its deadline times out
                            self.timeouts += 1
                            await asyncio.sleep(timeout)
                            raise TimeoutError("Request timed out")

                        await asyncio.sleep(stall)

                if isinstance(inner, (raw.functions.upload.SaveFilePart, raw.functions.upload.SaveBigFilePart)):
                    part = getattr(inner, "file_part", 0)
                    self.part_requests.append((key, part))

                    if part in self.slow_parts:
                        stall = self.slow_parts[part]

                        if part in self.slow_parts_once:
                            self.slow_parts_once.discard(part)
                            self.slow_parts.pop(part, None)

                        if timeout is not None and stall > timeout:
                            self.timeouts += 1
                            await asyncio.sleep(timeout)
                            raise TimeoutError("Request timed out")

                        await asyncio.sleep(stall)

                needed = self.step * self.inflight
                await asyncio.sleep(min(needed, timeout) if timeout else needed)
                session.last_packet_received = time.monotonic()

                if timeout is not None and needed > timeout:
                    self.timeouts += 1
                    raise TimeoutError("Request timed out")

                return self._answer(query)
            finally:
                self.inflight -= 1
                self.peak_per_session[key] -= 1

        return send

    def peak_on_one_connection(self):
        return max(self._peaks) if self._peaks else 0

    def _answer(self, query):
        inner = getattr(query, "query", query)

        if isinstance(inner, raw.functions.upload.GetFile):
            self.served += 1
            remaining = max(0, self.file_size - inner.offset)
            size = min(CHUNK, remaining)

            if inner.offset in self.short_offsets:
                size = min(size, self.short_offsets[inner.offset])

                if inner.offset in self.short_once:
                    # transient short read: only this once, then the full chunk
                    self.short_once.discard(inner.offset)
                    self.short_offsets.pop(inner.offset, None)

            return raw.types.upload.File(
                type=raw.types.storage.FilePartial(),
                mtime=0,
                bytes=payload_for(inner.offset, size),
            )

        if isinstance(
            inner,
            (raw.functions.upload.SaveBigFilePart, raw.functions.upload.SaveFilePart),
        ):
            self.served += 1
            return True

        return True


class TrackingDC(FakeDC):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.high_water = {}

    def _send_for(self, session):
        key = id(session)
        self.high_water.setdefault(key, 0)
        live = {"n": 0}
        inner_send = super()._send_for(session)

        async def send(query, **kwargs):
            live["n"] += 1
            self.high_water[key] = max(self.high_water[key], live["n"])
            try:
                return await inner_send(query, **kwargs)
            finally:
                live["n"] -= 1

        return send

    @property
    def worst_connection(self):
        return max(self.high_water.values()) if self.high_water else 0


def make_client(dc, name="e2e", pool=None, sessions=3, premium=False, bot=False, pools=None):
    client = pyrogram.Client(name, api_id=1, api_hash="x", in_memory=True)
    client.me = SimpleNamespace(is_bot=bot, is_premium=premium)

    if pools is not None:
        # multi-DC routing: dc_id -> pool (used by the FILE_MIGRATE tests)
        async def get_session(dc_id=None, **kwargs):
            return pools.get(dc_id, pool or pools[list(pools)[0]])[0]

        async def get_pool(dc_id, n):
            return pools.get(dc_id, pool or pools[list(pools)[0]])

        client.get_session = get_session
        client._get_media_session_pool = get_pool
        return client

    pool = pool if pool is not None else dc.pool(sessions, client)

    async def get_session(*args, **kwargs):
        return pool[0]

    async def get_pool(dc_id, n):
        return pool

    client.get_session = get_session
    client._get_media_session_pool = get_pool
    return client


def document(dc_id=2):
    return FileId(file_type=FileType.DOCUMENT, dc_id=dc_id, media_id=1, access_hash=1)


class Measured:
    __slots__ = ("peak_bytes", "wall", "dc")

    def __init__(self, peak_bytes, wall, dc):
        self.peak_bytes = peak_bytes
        self.wall = wall
        self.dc = dc

    @property
    def peak_mib(self):
        return self.peak_bytes / CHUNK

    def __repr__(self):
        return (
            f"peak={self.peak_mib:.1f} MiB wall={self.wall:.2f}s "
            f"inflight<={self.dc.peak_inflight} timeouts={self.dc.timeouts} "
            f"parts={self.dc.served}"
        )


async def measure(coro_factory, dc):
    if tracemalloc is None:
        pytest.skip("this interpreter has no tracemalloc, so peak memory cannot be measured")
    tracemalloc.start()
    tracemalloc.reset_peak()
    started = time.monotonic()
    try:
        await coro_factory()
    finally:
        _current, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()
    return Measured(peak, time.monotonic() - started, dc)


async def stream_all(client, file_size, verify=False):
    index = 0
    total = 0
    async for chunk in client.get_file(document(), file_size):
        if verify and chunk:
            assert set(chunk) == {expected_byte(index)}, (
                f"chunk {index} arrived out of order or corrupted"
            )
        index += 1
        total += len(chunk)
    return total


async def download_to(client, file_size, path):
    with open(path, "w+b") as handle:
        handle.truncate(file_size)
        async for _ in client.get_file(document(), file_size, _write_file=handle):
            pass
    return path
