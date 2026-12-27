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

import asyncio
import inspect
import io
import os
import pathlib
import tempfile
import threading
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from types import SimpleNamespace

import pytest

import pyrogram
from pyrogram import raw, enums, types, Client, utils
from pyrogram.crypto import aes
from pyrogram.errors import CDNFileHashMismatch, IncompleteDownload, ServiceUnavailable
from pyrogram.file_id import FileType, FileId
from pyrogram.client import TransferMetrics
from tests.e2e import FakeDC, document, make_client as make_e2e_client


CHUNK = 1024 * 1024


class FakeSession:
    def __init__(self, chunks):
        self.chunks = list(chunks)

    async def invoke(self, query, **kwargs):
        offset = query.offset
        index = offset // CHUNK
        data = self.chunks[index] if index < len(self.chunks) else b""
        return raw.types.upload.File(
            type=raw.types.storage.FileUnknown(),
            mtime=0,
            bytes=data,
        )


class FakeClient:
    get_file = pyrogram.Client.get_file
    handle_download = pyrogram.Client.handle_download
    read_ahead_slots = pyrogram.Client.read_ahead_slots
    disk_write_slots = pyrogram.Client.disk_write_slots
    MAX_READ_AHEAD_CHUNKS = pyrogram.Client.MAX_READ_AHEAD_CHUNKS
    MAX_DISK_WRITE_CHUNKS = pyrogram.Client.MAX_DISK_WRITE_CHUNKS
    MEDIA_POOL_CAP = pyrogram.Client.MEDIA_POOL_CAP
    _media_pool = pyrogram.Client._media_pool
    executor = None
    _dc_file_slot = pyrogram.Client._dc_file_slot
    wire_profile = None
    dc_small_file_cap = 4
    dc_large_file_cap = 2
    small_file_bytes = 20 * 1024 * 1024

    def __init__(self, chunks):
        self.name = "fake"
        self.get_file_semaphore = asyncio.Semaphore(1)
        self._media_pool_demand = {}
        self._media_pool_users = {}
        self._transfer_shared = {}
        self._dc_file_slots = {}
        self.me = SimpleNamespace(is_bot=True, is_premium=False)
        self.transfer_metrics = TransferMetrics()
        self.session = FakeSession(chunks)
        try:
            self.loop = asyncio.get_running_loop()
        except RuntimeError:
            self.loop = None
        self.executor = ThreadPoolExecutor(4, thread_name_prefix="FakeIO")

    async def get_session(self, dc_id, is_media=False):
        return self.session

    async def _get_media_session_pool(self, dc_id, size):
        return [self.session]


def file_id():
    return SimpleNamespace(
        file_type=FileType.DOCUMENT,
        media_id=1,
        access_hash=1,
        file_reference=b"",
        thumbnail_size="",
        dc_id=2,
    )


async def download(tmp_path, chunks, file_size):
    client = FakeClient(chunks)
    path = await client.handle_download(
        (file_id(), str(tmp_path), "out.bin", False, file_size, None, ())
    )
    with open(path, "rb") as f:
        return f.read()


@pytest.mark.parametrize(
    "chunks",
    [
        [b"x" * 2048],                        # single short chunk
        [b"a" * CHUNK, b"b" * 4096],          # spills into the sequential loop
    ],
)
async def test_unknown_size_download_is_written(tmp_path, chunks):
    # Telegram reports file_size 0 for some media; the bytes must still land on disk.
    assert await download(tmp_path, chunks, 0) == b"".join(chunks)


async def test_known_size_download_is_written(tmp_path):
    data = b"x" * 2048
    assert await download(tmp_path, [data], len(data)) == data


async def test_download_chunk_writes_leave_the_event_loop_thread(tmp_path, monkeypatch):
    # a blocking 1 MiB pwrite on the loop stalls every other session on a slow
    # disk; chunk writes must run on the IO executor instead
    import pyrogram.client as client_mod

    loop_thread = threading.get_ident()
    write_threads = set()
    real_write_at = client_mod.write_at

    def spy_write_at(fd, data, offset):
        write_threads.add(threading.get_ident())
        return real_write_at(fd, data, offset)

    monkeypatch.setattr(client_mod, "write_at", spy_write_at)

    data = b"y" * CHUNK + b"z" * 512
    content = await download(tmp_path, [b"y" * CHUNK, b"z" * 512], len(data))

    assert content == data
    assert write_threads, "no chunk write was recorded"
    assert write_threads != {loop_thread}, "chunk writes ran on the event-loop thread"


async def test_get_file_records_a_resume_offset_only_after_its_write(tmp_path, monkeypatch):
    # the resume sidecar may only claim an offset once its bytes are on disk
    import pyrogram.client as client_mod

    events = []
    real_write_at = client_mod.write_at

    def spy_write_at(fd, data, offset):
        events.append(("write", offset))
        try:
            return real_write_at(fd, data, offset)
        finally:
            events.append(("written", offset))

    monkeypatch.setattr(client_mod, "write_at", spy_write_at)

    def spy_record(offset):
        events.append(("record", offset))

    client = FakeClient([b"a" * CHUNK, b"b" * 100])
    target = tmp_path / "out.bin"
    with open(target, "w+b") as f:
        f.truncate(CHUNK + 100)
        async for _ in client.get_file(
            file_id(), CHUNK + 100, 0, 0, _write_file=f, _record=spy_record
        ):
            pass

    writes = sorted(o for kind, o in events if kind == "write")
    written = sorted(o for kind, o in events if kind == "written")
    records = [o for kind, o in events if kind == "record"]
    assert writes == written == [0, CHUNK]
    assert records == [CHUNK]
    assert events.index(("written", CHUNK)) < events.index(("record", CHUNK))


async def test_write_mode_draws_the_tighter_disk_budget_not_the_read_ahead_one(tmp_path, monkeypatch):
    # chunks bound for disk stay resident until their offloaded pwrite ends, so
    # in-flight disk writes must be capped well below the 64-chunk read-ahead
    import pyrogram.client as client_mod

    monkeypatch.setattr(FakeClient, "MAX_DISK_WRITE_CHUNKS", 2)

    inflight = 0
    peak = 0
    real_write_at = client_mod.write_at

    def spy_write_at(fd, data, offset):
        nonlocal inflight, peak
        inflight += 1
        peak = max(peak, inflight)
        try:
            return real_write_at(fd, data, offset)
        finally:
            inflight -= 1

    monkeypatch.setattr(client_mod, "write_at", spy_write_at)

    data = b"".join([b"c" * CHUNK] * 8)
    content = await download(tmp_path, [b"c" * CHUNK] * 8, len(data))

    assert content == data
    # 2 disk slots, plus the very first chunk which is written without a slot
    assert peak <= 3, f"{peak} disk writes in flight at once; the disk budget is 2"


def test_write_at_serializes_the_lseek_write_fallback(monkeypatch, tmp_path):
    # without os.pwrite (Windows) the seek+write pair shares the fd offset;
    # parallel executor writes must hold the fallback lock or they interleave
    import pyrogram.client as client_mod

    monkeypatch.setattr(client_mod, "_pwrite", None)
    fd = os.open(str(tmp_path / "f.bin"), os.O_WRONLY | os.O_CREAT, 0o600)
    try:
        held = []
        real_write = os.write

        def spy_write(write_fd, view):
            if write_fd == fd:
                held.append(client_mod._write_fallback_lock.locked())
            return real_write(write_fd, view)

        monkeypatch.setattr(os, "write", spy_write)

        threads = [
            threading.Thread(target=client_mod.write_at, args=(fd, bytes([i]) * 4096, i * 4096))
            for i in range(4)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert held and all(held), "lseek+write fallback ran without holding the lock"
        with open(str(tmp_path / "f.bin"), "rb") as f:
            content = f.read()
        assert len(content) == 4 * 4096
        for i in range(4):
            assert content[i * 4096:(i + 1) * 4096] == bytes([i]) * 4096
    finally:
        os.close(fd)


class ShortAfterFirstSession(FakeSession):
    """A datacentre that answers every part after the first with a short one."""

    def __init__(self):
        self.served = 0

    async def invoke(self, query, **kwargs):
        self.served += 1
        return raw.types.upload.File(
            type=raw.types.storage.FileUnknown(),
            mtime=0,
            bytes=b"x" * (CHUNK if query.offset == 0 else CHUNK // 2),
        )


async def test_a_download_ends_when_its_workers_do(tmp_path):
    # every parallel worker retires on its first short part, so offsets are left
    # unclaimed and the completion count never reaches the chunk count; the
    # download must still end, and as a failure since bytes are missing
    client = FakeClient([])
    client.session = ShortAfterFirstSession()

    with pytest.raises(IncompleteDownload):
        await asyncio.wait_for(
            client.handle_download(
                (file_id(), str(tmp_path), "out.bin", False, 20 * CHUNK, None, ())
            ),
            timeout=10,
        )
FILE_ID = FileId(
    file_type=FileType.DOCUMENT, dc_id=2, media_id=1, access_hash=1
).encode()
STRIPPED = bytes([0x01, 0x20, 0x20]) + bytes(range(64)) * 3
MEDIA_ATTRIBUTES = (
    "audio", "document", "photo", "sticker", "animation", "video", "voice",
    "video_note", "new_chat_photo", "paid_media", "story", "reply_to_story",
    "media",
)


def blank(cls):
    obj = object.__new__(cls)

    for name in MEDIA_ATTRIBUTES:
        try:
            setattr(obj, name, None)
        except Exception:
            pass

    return obj


def fake_media(file_name):
    return SimpleNamespace(
        file_id=FILE_ID,
        file_name=file_name,
        file_size=10,
        mime_type="application/octet-stream",
        date=None,
    )


@pytest.fixture
def client():
    workdir = tempfile.mkdtemp()
    app = pyrogram.Client(
        "dlkinds", api_id=1, api_hash="x", in_memory=True, workdir=workdir
    )
    app.me = SimpleNamespace(is_bot=False, is_premium=False, id=1)

    async def handle_download(packet):
        return os.path.join(str(packet[1]), packet[2])

    app.handle_download = handle_download
    app.test_workdir = workdir

    return app


async def test_a_paid_media_message_downloads_every_item(client):
    message = blank(types.Message)
    message.paid_media = types.PaidMediaInfo(
        stars_amount=5, media=[fake_media("one.bin"), fake_media("two.bin")]
    )

    result = await client.download_media(message)

    assert [os.path.basename(path) for path in result] == ["one.bin", "two.bin"]


async def test_a_paid_media_info_object_downloads_every_item(client):
    info = types.PaidMediaInfo(
        stars_amount=5, media=[fake_media("one.bin"), fake_media("two.bin")]
    )

    result = await client.download_media(info)

    assert [os.path.basename(path) for path in result] == ["one.bin", "two.bin"]


async def test_a_named_paid_media_download_does_not_overwrite_itself(client):
    info = types.PaidMediaInfo(
        stars_amount=5, media=[fake_media("one.bin"), fake_media("two.bin")]
    )

    result = await client.download_media(info, file_name="shot.jpg")

    assert [os.path.basename(path) for path in result] == ["shot_1.jpg", "shot_2.jpg"]


async def test_a_single_named_paid_media_download_keeps_the_name(client):
    info = types.PaidMediaInfo(stars_amount=5, media=[fake_media("one.bin")])

    result = await client.download_media(info, file_name="shot.jpg")

    assert [os.path.basename(path) for path in result] == ["shot.jpg"]


async def test_paid_media_that_was_not_bought_is_not_downloadable(client):
    preview = types.PaidMediaPreview(width=1, height=1, duration=None, thumbnail=None)
    message = blank(types.Message)
    message.paid_media = types.PaidMediaInfo(stars_amount=5, media=[preview])

    with pytest.raises(ValueError):
        await client.download_media(message)


async def test_a_story_message_downloads_the_story_media(client):
    story = blank(types.Story)
    story.photo = fake_media("story.jpg")
    story.media = enums.MessageMediaType.PHOTO

    message = blank(types.Message)
    message.story = story

    result = await client.download_media(message)

    assert os.path.basename(result) == "story.jpg"


async def test_a_replied_story_downloads_the_story_media(client):
    story = blank(types.Story)
    story.photo = fake_media("story.jpg")
    story.media = enums.MessageMediaType.PHOTO

    message = blank(types.Message)
    message.reply_to_story = story

    result = await client.download_media(message)

    assert os.path.basename(result) == "story.jpg"


async def test_a_story_object_downloads_directly(client):
    story = blank(types.Story)
    story.video = fake_media("story.mp4")
    story.media = enums.MessageMediaType.VIDEO

    result = await client.download_media(story)

    assert os.path.basename(result) == "story.mp4"


async def test_a_story_without_a_media_type_still_finds_its_media(client):
    story = blank(types.Story)
    story.video = fake_media("story.mp4")
    story.media = None

    result = await client.download_media(story)

    assert os.path.basename(result) == "story.mp4"


async def test_an_empty_story_is_not_downloadable(client):
    story = blank(types.Story)
    story.media = enums.MessageMediaType.PHOTO

    with pytest.raises(ValueError):
        await client.download_media(story)


async def test_a_stripped_thumbnail_expands_to_a_jpeg_in_memory(client):
    thumbnail = types.StrippedThumbnail(client=client, data=STRIPPED)

    result = await client.download_media(thumbnail, in_memory=True)

    assert bytes(result.getbuffer())[:2] == b"\xff\xd8"
    assert result.name.endswith(".jpg")


async def test_a_stripped_thumbnail_writes_a_jpeg_to_disk(client):
    thumbnail = types.StrippedThumbnail(client=client, data=STRIPPED)

    result = await client.download_media(thumbnail, file_name="thumb.jpg")

    assert os.path.basename(result) == "thumb.jpg"

    with open(result, "rb") as handle:
        assert handle.read(2) == b"\xff\xd8"


async def test_a_paid_media_preview_downloads_its_thumbnail(client):
    preview = types.PaidMediaPreview(
        width=1,
        height=1,
        duration=None,
        thumbnail=types.StrippedThumbnail(client=client, data=STRIPPED),
    )

    result = await client.download_media(preview, in_memory=True)

    assert bytes(result.getbuffer())[:2] == b"\xff\xd8"


async def test_a_preview_without_a_thumbnail_is_not_downloadable(client):
    preview = types.PaidMediaPreview(width=1, height=1, duration=None, thumbnail=None)

    with pytest.raises(ValueError):
        await client.download_media(preview, in_memory=True)


async def test_a_thumbnail_lands_inside_the_download_directory(client):
    thumbnail = types.StrippedThumbnail(client=client, data=STRIPPED)

    result = await client.download_media(thumbnail)

    assert os.path.abspath(result).startswith(os.path.abspath(client.test_workdir))


@pytest.mark.parametrize(
    "given, expected",
    [
        ("../../evil.jpg", "evil.jpg"),
        ("..\\..\\evil.jpg", "evil.jpg"),
        ("/etc/passwd", "passwd"),
        ("evil\x00.jpg", "evil.jpg"),
        ("..", ""),
        (".", ""),
        ("", ""),
        (None, ""),
        ("plain.jpg", "plain.jpg"),
    ],
)
def test_safe_file_name_strips_every_path_component(given, expected):
    from pyrogram.methods.messages.download_media import safe_file_name

    assert safe_file_name(given) == expected


async def test_a_chat_photo_downloads_the_big_file(client):
    photo = types.ChatPhoto(
        client=client,
        small_file_id=FILE_ID,
        small_photo_unique_id="s",
        big_file_id=FILE_ID,
        big_photo_unique_id="b",
        has_animation=False,
        is_personal=False,
    )

    result = await client.download_media(photo)

    assert os.path.basename(result).startswith("document_")


async def test_a_message_without_media_is_still_a_value_error(client):
    with pytest.raises(ValueError):
        await client.download_media(blank(types.Message))


async def test_a_file_name_from_the_server_cannot_escape_the_directory(client):
    result = await client.download_media(fake_media("../../evil.bin"))

    assert os.path.basename(result) == "evil.bin"
SIZE = 8 * CHUNK
HASH_LIMIT = 128 * 1024
KEY = bytes(range(32))
IV = bytes(range(16))


def plain(offset, length):
    return bytes([(offset // CHUNK) & 0xFF]) * length


def iv_for(offset):
    return bytearray(IV[:-4] + (offset // 16).to_bytes(4, "big"))


def window(offset, length):
    out = bytearray()
    at = offset

    while at < offset + length:
        chunk_end = (at // CHUNK + 1) * CHUNK
        take = min(chunk_end, offset + length) - at
        out += plain(at, take)
        at += take

    return bytes(out)


class CdnDC(FakeDC):
    def __init__(self, size, hash_span, seed_hashes=False, corrupt_at=None, corrupt_master_at=None):
        super().__init__(size)

        self.hash_span = hash_span
        self.seed_hashes = seed_hashes
        self.corrupt_at = corrupt_at
        self.corrupt_master_at = corrupt_master_at  # master-DC copy also bad (T8 gives up)
        self.master_refetches = 0
        self.hash_requests = 0
        self.hash_offsets = []

    def hashes_from(self, start):
        out = []
        at = start

        while at < min(start + self.hash_span, self.file_size):
            length = min(HASH_LIMIT, self.file_size - at)
            out.append(
                raw.types.FileHash(
                    offset=at, limit=HASH_LIMIT, hash=sha256(window(at, length)).digest()
                )
            )
            at += HASH_LIMIT

        return out

    def _send_for(self, session):
        async def send(query, wait_response=True, timeout=None, retry=0):
            await asyncio.sleep(0)
            return self._answer(query)

        return send

    def _answer(self, query):
        inner = getattr(query, "query", query)

        if isinstance(inner, raw.functions.upload.GetFile):
            if not inner.cdn_supported:
                # the master-DC re-fetch used when a CDN chunk fails its hash (T8)
                self.master_refetches += 1
                length = min(CHUNK, max(0, self.file_size - inner.offset))
                data = bytearray(plain(inner.offset, length))

                if length and inner.offset == self.corrupt_master_at:
                    data[0] ^= 0xFF

                return raw.types.upload.File(
                    type=raw.types.storage.FilePartial(),
                    mtime=0,
                    bytes=bytes(data),
                )

            return raw.types.upload.FileCdnRedirect(
                dc_id=203,
                file_token=b"token",
                encryption_key=KEY,
                encryption_iv=IV,
                file_hashes=self.hashes_from(0) if self.seed_hashes else [],
            )

        if isinstance(inner, raw.functions.upload.GetCdnFile):
            length = min(CHUNK, max(0, self.file_size - inner.offset))
            data = bytearray(plain(inner.offset, length))

            if length and inner.offset == self.corrupt_at:
                data[0] ^= 0xFF

            return raw.types.upload.CdnFile(
                bytes=aes.ctr256_encrypt(bytes(data), KEY, iv_for(inner.offset))
            )

        if isinstance(inner, raw.functions.upload.GetCdnFileHashes):
            self.hash_requests += 1
            self.hash_offsets.append(inner.offset)
            return self.hashes_from(inner.offset)

        return super()._answer(inner)


async def download_cdn_download(dc):
    client = make_e2e_client(dc, sessions=4)

    async def stop():
        pass

    for session in await client._get_media_session_pool(2, 4):
        session.stop = stop

    total = 0

    async for chunk in client.get_file(document(), SIZE):
        total += len(chunk)

    return total


@pytest.mark.parametrize("hash_span", [CHUNK, 2 * CHUNK, SIZE])
async def test_cdn_download_accepts_hashes_reaching_past_the_chunk(hash_span):
    assert await download_cdn_download(CdnDC(SIZE, hash_span)) == SIZE


async def test_cdn_download_reuses_hashes_it_already_holds():
    per_chunk = CdnDC(SIZE, CHUNK)
    ahead = CdnDC(SIZE, SIZE)
    seeded = CdnDC(SIZE, SIZE, seed_hashes=True)

    assert await download_cdn_download(per_chunk) == SIZE
    assert await download_cdn_download(ahead) == SIZE
    assert await download_cdn_download(seeded) == SIZE

    assert per_chunk.hash_requests == SIZE // CHUNK
    # With a whole-file hash span, whichever worker misses first fetches a span
    # covering [its_offset, SIZE); workers holding earlier offsets then miss too.
    # So the count depends on worker scheduling (1 on Linux, up to one per chunk
    # on a differently-scheduled loop, e.g. macOS) — assert the invariant instead:
    # at least one fetch, never two fetches for the same offset.
    assert 1 <= ahead.hash_requests <= SIZE // CHUNK
    assert ahead.hash_requests == len(set(ahead.hash_offsets))
    assert seeded.hash_requests == 0


async def test_cdn_download_recovers_a_corrupted_chunk_from_the_master_dc():
    # T8: one bad CDN chunk is re-fetched from the master DC once (T8), so a
    # large file no longer dies at 99% on a single CDN corruption
    dc = CdnDC(SIZE, SIZE, seed_hashes=True, corrupt_at=4 * CHUNK)

    assert await download_cdn_download(dc) == SIZE
    assert dc.master_refetches == 1


async def test_cdn_download_still_rejects_a_chunk_corrupted_everywhere():
    # only when the master-DC copy is bad too does the mismatch still raise
    with pytest.raises(CDNFileHashMismatch):
        await download_cdn_download(
            CdnDC(SIZE, SIZE, seed_hashes=True, corrupt_at=4 * CHUNK, corrupt_master_at=4 * CHUNK)
        )


async def test_cdn_download_writes_every_chunk_to_disk(tmp_path):
    dc = CdnDC(SIZE, SIZE, seed_hashes=True)
    client = make_e2e_client(dc, sessions=4)

    async def stop():
        pass

    for session in await client._get_media_session_pool(2, 4):
        session.stop = stop

    path = await client.handle_download(
        (document(), str(tmp_path), "cdn.bin", False, SIZE, None, ())
    )

    with open(path, "rb") as handle:
        data = handle.read()

    assert len(data) == SIZE

    for n in range(SIZE // CHUNK):
        assert data[n * CHUNK: (n + 1) * CHUNK] == bytes([n]) * CHUNK


class SlowCdnDC(CdnDC):
    """CdnDC with a per-GetCdnFile round trip, so a sequential loop is slow."""

    def __init__(self, size, hash_span, rtt=0.05, **kwargs):
        super().__init__(size, hash_span, **kwargs)
        self.rtt = rtt
        self.cdn_inflight = 0
        self.cdn_peak = 0

    def _send_for(self, session):
        base = super()._send_for(session)

        async def send(query, **kwargs):
            inner = getattr(query, "query", query)

            if isinstance(inner, raw.functions.upload.GetCdnFile):
                self.cdn_inflight += 1
                self.cdn_peak = max(self.cdn_peak, self.cdn_inflight)
                try:
                    await asyncio.sleep(self.rtt)
                    return self._answer(query)
                finally:
                    self.cdn_inflight -= 1

            return await base(query, **kwargs)

        return send


async def test_cdn_download_fetches_chunks_in_parallel():
    dc = SlowCdnDC(SIZE, SIZE, rtt=0.05, seed_hashes=True)

    assert await download_cdn_download(dc) == SIZE
    assert dc.cdn_peak > 1, (
        f"peak concurrent GetCdnFile was {dc.cdn_peak}; expected parallel fetches"
    )


async def test_parallel_cdn_download_reassembles_chunks_in_order():
    dc = SlowCdnDC(SIZE, SIZE, rtt=0.02, seed_hashes=True)
    client = make_e2e_client(dc, sessions=4)

    async def stop():
        pass

    for session in await client._get_media_session_pool(2, 4):
        session.stop = stop

    seen = []

    async for chunk in client.get_file(document(), SIZE):
        seen.append(chunk)

    assert b"".join(seen) == window(0, SIZE)


class ReuploadCdnDC(CdnDC):
    def __init__(self, size, hash_span, reupload_at=3 * CHUNK, **kwargs):
        super().__init__(size, hash_span, **kwargs)
        self.reupload_at = reupload_at
        self.reuploads = 0
        self._reuploaded = False

    def _answer(self, query):
        inner = getattr(query, "query", query)

        if (
            isinstance(inner, raw.functions.upload.GetCdnFile)
            and inner.offset == self.reupload_at
            and not self._reuploaded
        ):
            return raw.types.upload.CdnFileReuploadNeeded(request_token=b"rt")

        if isinstance(inner, raw.functions.upload.ReuploadCdnFile):
            self.reuploads += 1
            self._reuploaded = True
            return True

        return super()._answer(query)


async def test_parallel_cdn_download_reuploads_once_and_recovers():
    dc = ReuploadCdnDC(SIZE, SIZE, seed_hashes=True)

    assert await download_cdn_download(dc) == SIZE
    assert dc.reuploads == 1


def test_download_tier_defaults_and_env_override(monkeypatch):
    from pyrogram.client import _download_tier_params
    from pyrogram.session.session import Session

    # a 1 MiB chunk per request means rate/s == MiB/s; these are wzgram's exact
    # tiers - the base rate starts small (16 rps bot) so a transfer begins
    # under the server's limit, and the burst stays <= 8 for bots/users (only
    # small files parallelize in one RTT window); the pacer then climbs to its
    # high ceiling and holds at the server's limit (sim: 16 rps base / burst 8 /
    # ceiling 150 holds 21.9-35.9 MiB/s with 0-6 floods against 24/40/64 rps
    # servers - wzgram's sustained 19.4+ MB/s on bots)
    # wzgram's exact pool/worker counts too: 5x3 for bots keeps 15 GetFile in
    # flight, the level wzgram sustains 19.4+ MB/s with - more workers only
    # fire a bigger herd the server answers with FLOOD_WAIT
    assert _download_tier_params(True, False) == (5, 3, 16, 8)
    assert _download_tier_params(False, True) == (6, 4, 150, 35)
    assert _download_tier_params(False, False) == (5, 3, 8, 8)

    for is_bot, is_premium in ((True, False), (False, True), (False, False)):
        pool, workers, rate, burst = _download_tier_params(is_bot, is_premium)
        assert rate >= 8, f"base rate {rate} starts too low to climb from"
        assert 1 <= workers <= Session.MAX_INFLIGHT_MEDIA
        if not is_premium:
            assert burst <= 8, f"burst {burst} is a starting herd; keep it <= 8"

    monkeypatch.setenv("VEKGRAM_DL_RATE_BOT", "99")
    assert _download_tier_params(True, False)[2] == 99
    monkeypatch.setenv("VEKGRAM_DL_WORKERS_BOT", "99")
    assert _download_tier_params(True, False)[1] == Session.MAX_INFLIGHT_MEDIA


def test_upload_tier_defaults_and_env_override(monkeypatch):
    from pyrogram.methods.advanced import save_file
    from pyrogram.methods.advanced.save_file import _upload_tier_params

    # 512 KiB per part, so parts/s is twice MiB/s; wzgram's exact tiers - the
    # base rate starts small (32 parts/s bot) and the pacer climbs to its high
    # ceiling and holds at the server's limit, same shape as downloads
    assert _upload_tier_params(True, False) == (32, 8)
    assert _upload_tier_params(False, True) == (300, 14)
    assert _upload_tier_params(False, False) == (32, 12)
    assert save_file.PACER_BURST <= 16, (
        f"PACER_BURST {save_file.PACER_BURST} above wzgram's 16 is a starting herd"
    )

    monkeypatch.setenv("VEKGRAM_UPLOAD_RATE_BOT", "7")
    assert _upload_tier_params(True, False)[0] == 7


def test_client_sleep_threshold_defaults_to_60_and_env_overrides(monkeypatch):
    import pyrogram.client as client_mod

    monkeypatch.delenv("VEKGRAM_SLEEP_THRESHOLD", raising=False)
    assert client_mod.Client.SLEEP_THRESHOLD == 60
    assert client_mod.Client._default_sleep_threshold() == 60

    client = pyrogram.Client("threshold-check", api_id=1, api_hash="x", in_memory=True)
    assert client.sleep_threshold == 60

    monkeypatch.setenv("VEKGRAM_SLEEP_THRESHOLD", "15")
    assert client_mod.Client._default_sleep_threshold() == 15

    monkeypatch.setenv("VEKGRAM_SLEEP_THRESHOLD", "-1")
    assert client_mod.Client._default_sleep_threshold() == -1


async def _cdn_download_with_pool(dc, pool_size=6, fail_first=False):
    client = make_e2e_client(dc, sessions=4)

    async def stop():
        pass

    for session in await client._get_media_session_pool(2, 4):
        session.stop = stop

    cdn_sessions = dc.pool(pool_size, client)
    for s in cdn_sessions:
        s.stop = stop

    served = {}

    for s in cdn_sessions:
        real_send = s.send

        async def send(query, _s=s, _real=real_send, **kwargs):
            inner = getattr(query, "query", query)
            if isinstance(inner, raw.functions.upload.GetCdnFile):
                served[_s] = served.get(_s, 0) + 1
            return await _real(query, **kwargs)

        s.send = send

    it = iter(cdn_sessions)
    real_get_session = client.get_session
    state = {"failed": False}

    async def get_session(*args, **kwargs):
        if kwargs.get("is_cdn"):
            if fail_first and not state["failed"]:
                state["failed"] = True
                raise OSError("cdn handshake refused")
            return next(it)
        return await real_get_session(*args, **kwargs)

    client.get_session = get_session

    total = 0
    async for chunk in client.get_file(document(), SIZE):
        total += len(chunk)

    return total, served


async def test_cdn_download_spreads_workers_over_a_session_pool():
    dc = SlowCdnDC(SIZE, SIZE, rtt=0.02, seed_hashes=True)

    total, served = await _cdn_download_with_pool(dc)

    assert total == SIZE
    assert len(served) > 1, f"GetCdnFile was served by {len(served)} CDN session(s); expected a pool"
    assert sum(served.values()) == SIZE // CHUNK


async def test_cdn_download_survives_a_failed_pool_session():
    dc = SlowCdnDC(SIZE, SIZE, rtt=0.02, seed_hashes=True)

    total, served = await _cdn_download_with_pool(dc, fail_first=True)

    assert total == SIZE
    assert sum(served.values()) == SIZE // CHUNK


class CdnSessionFakeSession:
    MAX_RETRIES = 10

    def __init__(self, *args, **kwargs):
        self.auth_key = args[2]
        self.is_media = kwargs.get("is_media")
        self.is_cdn = kwargs.get("is_cdn")
        self.server_address = kwargs.get("server_address")
        self.port = kwargs.get("port")
        self.is_started = asyncio.Event()

    async def start(self, *args, **kwargs):
        self.is_started.set()

    async def invoke(self, *args, **kwargs):
        return None


class FakeAuth:
    def __init__(self, client, dc_id, test_mode, server_address=None, port=None):
        self.dc_id = dc_id
        self.server_address = server_address

    async def create(self):
        return b"cdn-key"


class CdnSessionFakeClient:
    get_session = pyrogram.Client.get_session

    def __init__(self):
        self.sessions = {}
        self.media_sessions = {}
        self._session_locks = {}
        self._session_creation_gate = asyncio.Semaphore(4)
        self.crypto_executor = None
        self.ipv6 = False
        self.business_connections = {}
        self.invoked = []

        class Storage:
            async def test_mode(self):
                return False

            async def dc_id(self):
                return 1

            async def auth_key(self):
                return b"home-key"

        self.storage = Storage()

    async def invoke(self, query, *args, **kwargs):
        self.invoked.append(type(query).__name__)
        await asyncio.sleep(0)
        return SimpleNamespace(id=1, bytes=b"exported")

    async def get_dc_option(self, dc_id, is_media=False, is_cdn=False, ipv6=False):
        return SimpleNamespace(ip_address=f"cdn{dc_id}.telegram", port=443)


async def _cdn_session(monkeypatch):
    monkeypatch.setattr(pyrogram.client, "Session", CdnSessionFakeSession)
    monkeypatch.setattr(pyrogram.client, "Auth", FakeAuth)

    client = CdnSessionFakeClient()
    session = await client.get_session(203, is_media=True, is_cdn=True, temporary=True)
    return client, session


async def test_cdn_session_is_marked_as_cdn(monkeypatch):
    _, session = await _cdn_session(monkeypatch)

    assert session.is_cdn is True
    assert session.is_media is True


async def test_cdn_session_uses_its_own_auth_key(monkeypatch):
    _, session = await _cdn_session(monkeypatch)

    assert session.auth_key == b"cdn-key"
    assert session.server_address == "cdn203.telegram"


async def test_cdn_session_does_not_import_authorization(monkeypatch):
    client, _ = await _cdn_session(monkeypatch)

    assert raw.functions.auth.ExportAuthorization.__name__ not in client.invoked


def test_cdn_redirect_carries_its_own_dc_id():
    assert "dc_id" in raw.types.upload.FileCdnRedirect.__slots__


def test_get_file_connects_to_the_redirected_dc():
    source = " ".join(inspect.getsource(pyrogram.Client.get_file).split())
    pool_source = " ".join(inspect.getsource(pyrogram.Client._get_cdn_session_pool).split())

    # the redirect branch takes its sessions from the per-DC CDN pool, and pool
    # creation is what dials the CDN dc with its own auth key
    assert "self._cdn_pool(r.dc_id" in source
    assert "is_cdn=True, temporary=True" in pool_source


class MediaPoolFakeSession:
    auth_key = b"k"
    server_address = "127.0.0.1"
    port = 443

    def __init__(self):
        self.is_started = asyncio.Event()
        self.is_started.set()
        self.is_restarting = False


def make_client(monkeypatch):
    client = Client.__new__(Client)
    client.media_session_pools = {}
    client._media_pool_demand = {}
    client._media_pool_users = {}
    client._transfer_shared = {}
    client._media_sessions_locks = {}
    client._session_creation_gate = asyncio.Semaphore(4)

    created = []

    async def fake_get_session(dc_id, is_media=False):
        return MediaPoolFakeSession()

    async def fake_make(dc_id, auth_key, server_address, port):
        created.append(dc_id)
        return MediaPoolFakeSession()

    client.get_session = fake_get_session
    client._make_media_session = fake_make
    return client, created


@pytest.mark.asyncio
async def test_single_transfer_pool_is_unchanged(monkeypatch):
    client, created = make_client(monkeypatch)

    async with client._media_pool(2, 5) as task:
        pool = await task

    assert len(pool) == 5
    assert len(created) == 5
    assert client._media_pool_demand == {}


@pytest.mark.asyncio
async def test_concurrent_transfers_add_capacity(monkeypatch):
    client, _ = make_client(monkeypatch)

    async with client._media_pool(2, 5) as first:
        pool_a = await first

        async with client._media_pool(2, 5) as second:
            pool_b = await second

            assert len(pool_a) == 5
            assert len(pool_b) == 10, "second transfer must add sessions, not share"


@pytest.mark.asyncio
async def test_a_refused_session_does_not_sink_the_pool(monkeypatch):
    client, _ = make_client(monkeypatch)
    made = []
    refuse = {2, 4}

    async def flaky_make(dc_id, auth_key, server_address, port):
        n = len(made) + 1
        made.append(n)
        await asyncio.sleep(0)
        if n in refuse:
            raise OSError(f"refused {n}")
        return MediaPoolFakeSession()

    client._make_media_session = flaky_make

    async with client._media_pool(2, 5) as task:
        pool = await task

    assert pool, "one refused session must not fail the whole transfer"
    assert len(pool) == len(made) - len(refuse & set(made)), (
        "every session that did start must be in the pool, none may leak"
    )
    assert client.media_session_pools[2] == pool

    client, _ = make_client(monkeypatch)
    made.clear()
    refuse = set(range(1, 100))
    client._make_media_session = flaky_make

    with pytest.raises(OSError):
        async with client._media_pool(2, 5) as task:
            await task


@pytest.mark.asyncio
async def test_pool_is_capped(monkeypatch):
    client, _ = make_client(monkeypatch)

    async with client._media_pool(2, 12) as a:
        await a
        async with client._media_pool(2, 12) as b:
            pool = await b

    assert len(pool) == Client.MEDIA_POOL_CAP


@pytest.mark.asyncio
async def test_demand_released_on_error(monkeypatch):
    client, _ = make_client(monkeypatch)

    with pytest.raises(RuntimeError):
        async with client._media_pool(2, 5) as task:
            await task
            raise RuntimeError("transfer blew up")

    assert client._media_pool_demand == {}

    async with client._media_pool(2, 5) as task:
        pool = await task

    assert len(pool) == 5


@pytest.mark.asyncio
async def test_parallel_leases_are_serialised(monkeypatch):
    client, created = make_client(monkeypatch)

    async def transfer():
        async with client._media_pool(2, 5) as task:
            pool = await task
            await asyncio.sleep(0)
            return len(pool)

    sizes = await asyncio.gather(*(transfer() for _ in range(4)))

    assert max(sizes) == Client.MEDIA_POOL_CAP
    assert len(created) == Client.MEDIA_POOL_CAP
    assert client._media_pool_demand == {}


@pytest.mark.asyncio
async def test_a_finished_burst_does_not_inflate_the_next_transfer(monkeypatch):
    import inspect

    from pyrogram.client import Client as RealClient

    source = inspect.getsource(RealClient.get_file)

    assert "dl_pool_size * dl_workers_per_session" in source
    assert "n_sessions) * dl_workers_per_session" not in source
    assert "max(n_sessions, 1) * dl_workers_per_session" not in source


@pytest.mark.asyncio
async def test_pool_survives_a_lease_but_the_demand_does_not(monkeypatch):
    client, created = make_client(monkeypatch)

    async with client._media_pool(2, 5) as a:
        await a
        async with client._media_pool(2, 5) as b:
            await b

    assert len(client.media_session_pools[2]) == 10
    assert client._media_pool_demand == {}

    async with client._media_pool(2, 5) as task:
        pool = await task

    assert len(pool) == 10, "an existing pool is reused, not rebuilt"
    assert len(created) == 10, "and no extra sessions are opened for it"


class MediaSessionPoolFakeSession:
    MAX_RETRIES = 10

    def __init__(self, *args, **kwargs):
        self.auth_key = args[2]
        self.server_address = kwargs.get("server_address")
        self.port = kwargs.get("port")
        self.is_started = asyncio.Event()

    async def start(self, *args, **kwargs):
        self.is_started.set()

    async def invoke(self, *args, **kwargs):
        return None


class MediaSessionPoolFakeAuth:
    def __init__(self, *args, **kwargs):
        pass

    async def create(self):
        return b"fresh-key"


class MediaSessionPoolFakeClient:
    _get_media_session_pool = pyrogram.Client._get_media_session_pool
    _make_media_session = pyrogram.Client._make_media_session

    def __init__(self):
        self.media_session_pools = {}
        self._media_sessions_locks = {}
        self._session_creation_gate = asyncio.Semaphore(4)
        self.crypto_executor = None
        self.exports = 0

        class Storage:
            async def test_mode(self):
                return False

            async def dc_id(self):
                return 1

            async def auth_key(self):
                return b"home-key"

        self.storage = Storage()

    async def invoke(self, query, *args, **kwargs):
        self.exports += 1
        await asyncio.sleep(0)
        return SimpleNamespace(id=1, bytes=b"exported")

    async def get_session(self, dc_id, is_media=False):
        self.exports += 1
        await asyncio.sleep(0)
        return MediaSessionPoolFakeSession(
            self, dc_id, b"authorized-key", False,
            server_address="media.dc", port=443,
        )


async def test_pool_exports_authorization_once(monkeypatch):
    monkeypatch.setattr(pyrogram.client, "Session", MediaSessionPoolFakeSession)
    monkeypatch.setattr(pyrogram.client, "Auth", MediaSessionPoolFakeAuth)

    client = MediaSessionPoolFakeClient()
    pools = await asyncio.gather(*(client._get_media_session_pool(2, 4) for _ in range(3)))

    assert client.exports == 1

    sessions = pools[0]
    assert len(sessions) == 4
    assert all(s.auth_key == b"authorized-key" for s in sessions)
    assert all(s.server_address == "media.dc" for s in sessions)
    assert all(p == sessions for p in pools)


async def test_pool_grows_without_re_exporting(monkeypatch):
    monkeypatch.setattr(pyrogram.client, "Session", MediaSessionPoolFakeSession)
    monkeypatch.setattr(pyrogram.client, "Auth", MediaSessionPoolFakeAuth)

    client = MediaSessionPoolFakeClient()
    small = await client._get_media_session_pool(2, 2)
    grown = await client._get_media_session_pool(2, 5)

    assert client.exports == 2
    assert len(grown) == 5
    assert grown[:2] == small


class FsPath:
    def __init__(self, path):
        self.path = path

    def __fspath__(self):
        return self.path


@pytest.fixture
def sample():
    directory = tempfile.mkdtemp()
    path = os.path.join(directory, "holiday.bin")

    with open(path, "wb") as handle:
        handle.write(b"payload")

    return path


def test_an_os_pathlike_keeps_its_real_name(sample):
    assert utils.get_file_name(FsPath(sample), fallback="file.zip") == "holiday.bin"


def test_a_pathlib_path_keeps_its_real_name(sample):
    assert utils.get_file_name(pathlib.Path(sample), fallback="file.zip") == "holiday.bin"


def test_a_string_path_keeps_its_real_name(sample):
    assert utils.get_file_name(sample, fallback="file.zip") == "holiday.bin"


def test_an_open_handle_does_not_send_its_directory(sample):
    with open(sample, "rb") as handle:
        name = utils.get_file_name(handle, fallback="file.zip")

    assert name == "holiday.bin"
    assert os.sep not in name
    assert "/" not in name


def test_a_named_buffer_is_reduced_to_its_base_name():
    buffer = io.BytesIO(b"payload")
    buffer.name = os.path.join("secret", "dir", "shared.bin")

    assert utils.get_file_name(buffer, fallback="file.zip") == "shared.bin"


def test_an_explicit_name_still_wins(sample):
    assert utils.get_file_name(
        FsPath(sample), file_name="chosen.bin", fallback="file.zip"
    ) == "chosen.bin"


@pytest.mark.parametrize("value", [b"raw", bytearray(b"raw"), 5, None, object()])
def test_something_that_is_not_a_file_falls_back(value):
    assert utils.get_file_name(value, fallback="file.zip") == "file.zip"


def test_a_nameless_buffer_falls_back():
    assert utils.get_file_name(io.BytesIO(b"payload"), fallback="file.zip") == "file.zip"


async def test_save_file_accepts_an_os_pathlike(sample):
    from types import SimpleNamespace

    import pyrogram

    client = pyrogram.Client("uploadkinds", api_id=1, api_hash="x", in_memory=True)
    client.me = SimpleNamespace(is_bot=False, is_premium=False, id=1)

    opened = {}

    async def get_pool(dc_id, n):
        opened["reached_upload"] = True
        raise RuntimeError("stop here")

    client._get_media_session_pool = get_pool

    with pytest.raises(Exception) as caught:
        await client.save_file(FsPath(sample))

    assert "Invalid file" not in str(caught.value)


async def test_save_file_still_refuses_bytes():
    from types import SimpleNamespace

    import pyrogram

    client = pyrogram.Client("uploadbytes", api_id=1, api_hash="x", in_memory=True)
    client.me = SimpleNamespace(is_bot=False, is_premium=False, id=1)

    with pytest.raises(ValueError, match="Invalid file"):
        await client.save_file(b"payload")


# ------------------------------------------------------------- resume


class FlakySession(FakeSession):
    """Answers GetFile from `chunks`, but raises 503 for chosen offsets."""

    def __init__(self, chunks, fail_on_offsets=()):
        super().__init__(chunks)
        self.fail_on_offsets = set(fail_on_offsets)
        self.requested = []

    async def invoke(self, query, **kwargs):
        self.requested.append(query.offset)

        if query.offset in self.fail_on_offsets:
            raise ServiceUnavailable(rpc_name="upload.GetFile")

        return await super().invoke(query, **kwargs)


async def test_a_failed_download_keeps_a_resumable_temp_file(tmp_path):
    chunks = [bytes([i]) * CHUNK for i in range(6)]
    session = FlakySession(chunks, fail_on_offsets={2 * CHUNK, 4 * CHUNK})
    client = FakeClient(chunks)
    client.session = session

    with pytest.raises(ServiceUnavailable):
        await client.handle_download(
            (file_id(), str(tmp_path), "out.bin", False, 6 * CHUNK, None, ())
        )

    assert (tmp_path / "out.bin.temp").exists()
    assert (tmp_path / "out.bin.temp.parts").exists()


async def test_a_retried_download_resumes_instead_of_restarting(tmp_path):
    chunks = [bytes([i]) * CHUNK for i in range(6)]
    session = FlakySession(chunks, fail_on_offsets={2 * CHUNK, 4 * CHUNK})
    client = FakeClient(chunks)
    client.session = session

    with pytest.raises(ServiceUnavailable):
        await client.handle_download(
            (file_id(), str(tmp_path), "out.bin", False, 6 * CHUNK, None, ())
        )

    session.fail_on_offsets = set()
    session.requested.clear()

    path = await client.handle_download(
        (file_id(), str(tmp_path), "out.bin", False, 6 * CHUNK, None, ())
    )

    with open(path, "rb") as handle:
        assert handle.read() == b"".join(chunks)

    # chunks that landed before the failure were never requested again; the
    # failed ones (and the first chunk, which is not sidecar-recorded) were
    assert set(session.requested) == {0, 2 * CHUNK, 4 * CHUNK}
    assert not (tmp_path / "out.bin.temp").exists()
    assert not (tmp_path / "out.bin.temp.parts").exists()


async def test_a_failed_unknown_size_download_still_cleans_up(tmp_path):
    session = FlakySession([b"x" * 2048], fail_on_offsets={0})
    client = FakeClient([])
    client.session = session

    with pytest.raises(ServiceUnavailable):
        await client.handle_download(
            (file_id(), str(tmp_path), "out.bin", False, 0, None, ())
        )

    assert not (tmp_path / "out.bin.temp").exists()


# ------------------------------------------------------- cdn session pool


async def test_cdn_sessions_are_pooled_across_downloads():
    dc = CdnDC(SIZE, SIZE, seed_hashes=True)
    client = make_e2e_client(dc, sessions=4)

    cdn_sessions = dc.pool(6, client)
    real_get_session = client.get_session
    created = []

    async def get_session(*args, **kwargs):
        if kwargs.get("is_cdn"):
            created.append(1)
            return cdn_sessions[(len(created) - 1) % len(cdn_sessions)]
        return await real_get_session(*args, **kwargs)

    client.get_session = get_session

    async def stop():
        pass

    for session in await client._get_media_session_pool(2, 4):
        session.stop = stop

    total = 0
    async for chunk in client.get_file(document(), SIZE):
        total += len(chunk)

    from pyrogram.client import _download_tier_params

    user_pool = _download_tier_params(False, False)[0]  # this client is a plain user

    assert total == SIZE
    assert len(created) == min(user_pool, SIZE // CHUNK), "first download builds the pool once"

    total = 0
    async for chunk in client.get_file(document(), SIZE):
        total += len(chunk)

    assert total == SIZE
    assert len(created) == min(user_pool, SIZE // CHUNK), (
        "the second CDN download must reuse the pooled sessions, not dial new ones"
    )


async def test_idle_cdn_sessions_are_reaped():
    client = make_e2e_client(FakeDC(SIZE), sessions=2)

    stopped = []

    class IdleSession:
        def __init__(self):
            self.results = {}
            self.last_used = 0.0

        async def stop(self):
            stopped.append(1)

    client.cdn_session_pools[203] = [IdleSession()]

    assert await client.reap_media_sessions(idle_timeout=10) == 1
    assert stopped == [1]
    assert client.cdn_session_pools == {}


# ------------------------------------------------------ progress throttle


def test_progress_due_reports_every_chunk_for_small_files():
    from pyrogram.client import progress_due

    last = -1
    calls = 0

    for sent in range(0, 8 * CHUNK + 1, CHUNK):
        if progress_due(sent, 8 * CHUNK, last, CHUNK):
            calls += 1
            last = sent

    assert calls == 9, "files up to ~100 chunks keep the per-chunk callbacks"


def test_progress_due_caps_big_files_at_about_100_callbacks():
    from pyrogram.client import progress_due

    size = 10000 * CHUNK
    last = -1
    calls = 0
    sent = 0

    while sent <= size:
        if progress_due(sent, size, last, CHUNK):
            calls += 1
            last = sent
        sent += CHUNK

    assert 100 <= calls <= 105, f"a 10 GiB file should get ~100 callbacks, got {calls}"


def test_resolve_download_dir_caches_and_creates(tmp_path):
    import shutil

    from pyrogram.client import open_download_file, resolve_download_dir, _resolved_download_dirs

    _resolved_download_dirs.clear()
    target = str(tmp_path / "nested" / "dir")

    first = resolve_download_dir(target)
    assert first == os.path.abspath(target)
    # the directory itself is created by open_download_file, off the event loop
    assert not os.path.exists(first)

    open_download_file(target, os.path.join(target, "f.temp"), 0).close()
    assert os.path.isdir(first)

    shutil.rmtree(first)
    assert resolve_download_dir(target) == first, "cached: the path is cached, creation is not redone here"


# ------------------------------------------- regression: path workdir bug


async def test_download_media_with_the_default_directory_accepts_a_path_workdir(tmp_path):
    # download_media passes workdir / "downloads/" (a pathlib.Path) as the
    # directory; handle_download must not choke on it (v3.3.3 TypeError)
    dc = FakeDC(3 * CHUNK, step=0)
    client = make_e2e_client(dc, "pathdir", sessions=2)
    client.workdir = tmp_path

    async def stop():
        pass

    for s in await client._get_media_session_pool(2, 2):
        s.stop = stop

    media = fake_media("clip.bin")
    media.file_size = 3 * CHUNK

    result = await client.download_media(media)

    assert os.path.dirname(result) == str(tmp_path / "downloads")
    with open(result, "rb") as handle:
        assert len(handle.read()) == 3 * CHUNK


async def test_a_sidecar_without_its_temp_file_does_not_resume_into_holes(tmp_path):
    # a crash that lost the temp file but kept the sidecar must start over,
    # not skip chunks that are no longer on disk
    import struct

    (tmp_path / "out.bin.temp.parts").write_bytes(struct.pack("<Q", CHUNK) * 3)

    chunks = [bytes([i]) * CHUNK for i in range(4)]
    client = FakeClient(chunks)

    path = await client.handle_download(
        (file_id(), str(tmp_path), "out.bin", False, 4 * CHUNK, None, ())
    )

    with open(path, "rb") as handle:
        assert handle.read() == b"".join(chunks)


def test_resolve_download_dir_accepts_path_objects_and_recreates(tmp_path):
    import shutil
    from pathlib import Path

    from pyrogram.client import resolve_download_dir, _resolved_download_dirs

    _resolved_download_dirs.clear()
    target = Path(tmp_path) / "dl"

    first = resolve_download_dir(target)
    assert first == os.path.abspath(str(target))
    # creation happens in open_download_file (executor), not here
    assert not os.path.exists(first)

    shutil.rmtree(first, ignore_errors=True)
    assert resolve_download_dir(target) == first

    from pyrogram.client import open_download_file
    open_download_file(str(target), os.path.join(str(target), "f.temp"), 0).close()
    assert os.path.isdir(first), "a deleted directory is recreated by the download file open"


# ------------------------------------------- paid media downloads in parallel


async def test_paid_media_items_download_in_parallel():
    workdir = tempfile.mkdtemp()
    app = pyrogram.Client("paidpar", api_id=1, api_hash="x", in_memory=True, workdir=workdir)
    app.me = SimpleNamespace(is_bot=False, is_premium=False, id=1)

    inflight = 0
    peak = 0

    async def handle_download(packet):
        nonlocal inflight, peak
        inflight += 1
        peak = max(peak, inflight)
        await asyncio.sleep(0.05)
        inflight -= 1
        return os.path.join(str(packet[1]), packet[2])

    app.handle_download = handle_download

    message = blank(types.Message)
    message.paid_media = types.PaidMediaInfo(
        stars_amount=5, media=[fake_media(f"m{i}.bin") for i in range(5)]
    )

    result = await app.download_media(message)

    assert len(result) == 5
    assert peak > 1, f"paid media items must download concurrently, peak was {peak}"


async def test_paid_media_non_blocking_download_still_returns_none():
    workdir = tempfile.mkdtemp()
    app = pyrogram.Client("paidnb", api_id=1, api_hash="x", in_memory=True, workdir=workdir)
    app.me = SimpleNamespace(is_bot=False, is_premium=False, id=1)

    started = []

    async def handle_download(packet):
        started.append(packet[2])
        return os.path.join(str(packet[1]), packet[2])

    app.handle_download = handle_download

    message = blank(types.Message)
    message.paid_media = types.PaidMediaInfo(
        stars_amount=5, media=[fake_media("a.bin"), fake_media("b.bin")]
    )

    result = await app.download_media(message, block=False)

    assert result is None

    for _ in range(10):
        await asyncio.sleep(0)

    assert sorted(started) == ["a.bin", "b.bin"], "non-blocking downloads still start in the background"


def test_transfer_pacers_match_the_wzgram_shape():
    """wzgram's exact pacing shape, pinned at the source level.

    The direct download pacer starts small and climbs to a high ceiling
    (max(rate, 150)) so it holds at the server's limit instead of
    burst-then-dropping; the CDN pacer stays flat at the base rate (wzgram's
    plain token bucket - no climb-into-flood on the CDN); the upload pacer
    climbs to max(rate, 300). Only bots and plain users are paced; premium
    users run unpaced, exactly like wzgram. Sim-measured.
    """
    import pathlib
    root = pathlib.Path(__file__).resolve().parents[1]
    client_src = (root / "pyrogram" / "client.py").read_text(encoding="utf-8")
    save_src = (root / "pyrogram" / "methods" / "advanced" / "save_file.py").read_text(encoding="utf-8")

    # downloads share ONE pacer per (client, DC) for paced accounts: parallel
    # transfers on the same DC share the quota (no herd into floods), while
    # different DCs stay isolated - a pacer shared across DCs would let one
    # DC's floods drag every other DC's rate down (the DC 5/1 slowdown).
    # Premium keeps a fresh per-file bucket. CDN path: fresh flat TokenBucket
    # at the base rate per file
    assert '("download_pacer", dc_id)' in client_src
    assert "AdaptiveBucket(\n                        rate=dl_rate, ceiling=max(dl_rate, 150), burst=dl_burst\n                    )" in client_src
    assert "TokenBucket(rate=dl_rate, burst=dl_burst)" in client_src
    assert "transfer_pacer(self" not in client_src  # downloads never call the shared per-account pacer
    assert "transfer_pacer(" not in save_src and "transfer_flood_gate(" not in save_src
    # uploads share one pacer per client for paced accounts (uploads go to a
    # single DC, so no cross-DC coupling): AdaptiveBucket to max(rate, 300);
    # premium keeps a fresh per-file bucket
    assert '"upload_pacer"' in save_src
    assert (
        "AdaptiveBucket(\n"
        "                    rate=rate_limit, ceiling=max(rate_limit, 300), burst=PACER_BURST, step=1.0\n"
        "                )"
    ) in save_src
    assert "_paced = _is_bot or not _is_premium" in client_src
    assert "_paced = is_bot or not is_premium" in save_src
    # per-worker 5xx: cut the DC pacer, back off 1..30s, jittered, capped per part
    assert "except (InternalServerError, ServiceUnavailable) as e:" in client_src
    assert "amount = min(2 ** busy, 30)" in client_src
    # flood and drop retries rotate to another session of the pool
    assert "session = pool[(at + flood_retries) % len(pool)]" in client_src
    assert "session = pool[(at + drops) % len(pool)]" in client_src
    # one shared in-flight semaphore bounds all paced downloads of the client
    assert '"download_in_flight"' in client_src
    # the reaper never touches a pool a transfer is using
    assert "if self._media_pool_users.get(dc_id):" in client_src
    # a new paced download leaves pool sessions for the transfers already running
    assert "pool_size = max(0, pool_size - self._media_pool_demand.get(dc_id, 0))" in client_src
    # read-ahead: each paced transfer owns slots outside the shared budget and
    # holds at most a quarter of it
    assert "OWN_SLOTS = 2" in client_src
    assert "self.MAX_READ_AHEAD_CHUNKS // 4" in client_src

    # transfer floods sleep the plain server-asked amount (wzgram); the gate is
    # warn-once only. A shared-deadline-plus-jitter wait on the transfer path
    # only adds delay on top of the full FLOOD_WAIT and was measured slower.
    assert "_dl_flood_gate.wait(" not in client_src
    assert "_cdn_flood_gate.wait(" not in client_src
    assert "_flood_gate.wait(" not in save_src
    # transfer floods sleep the server-asked amount PLUS a small random tail:
    # never less than asked (rate ceiling preserved), but never metronomic
    assert client_src.count("await asyncio.sleep(amount + flood_wait_jitter(amount))") == 4  # worker flood + 5xx backoff + first chunk + CDN
    assert "await asyncio.sleep(amount)" not in client_src
    assert save_src.count("await asyncio.sleep(delay + flood_wait_jitter(delay))") == 2  # upload flood retries
    assert "_cdn_rate.on_flood()" not in client_src  # flat token bucket has no rate to cut
    # stealth: paced waits carry +0..15% jitter, keepalive and watchdog intervals
    # drift instead of ticking at exact marks (source-pinned; unit-tested in
    # test_adaptive_bucket / test_session)
    assert "pace_jitter((tokens - self._tokens)" in pathlib.Path(
        __file__).resolve().parents[1].joinpath("pyrogram/methods/rate_limiter.py").read_text(encoding="utf-8")
    assert "random.uniform(0.8, 1.2)" in pathlib.Path(
        __file__).resolve().parents[1].joinpath("pyrogram/session/session.py").read_text(encoding="utf-8")
    assert "UPDATES_WATCHDOG_INTERVAL * random.uniform(0.9, 1.1)" in client_src


async def test_a_paused_transfer_leaves_slots_for_the_others():
    from pyrogram.client import ReadAhead

    budget = asyncio.Semaphore(4)
    paused = ReadAhead(budget, own=ReadAhead.OWN_SLOTS)

    for _ in range(4 + ReadAhead.OWN_SLOTS):
        await paused.acquire()

    assert budget.locked(), "the paused stream holds the whole shared budget"

    other = ReadAhead(budget, own=ReadAhead.OWN_SLOTS)
    await asyncio.wait_for(other.acquire(), timeout=1), "another transfer must still get its own slots"


async def test_a_stream_holds_at_most_a_quarter_of_the_shared_budget():
    from pyrogram.client import ReadAhead

    budget = asyncio.Semaphore(64)
    stream = ReadAhead(budget, cap=max(ReadAhead.OWN_SLOTS, 64 // 4), own=ReadAhead.OWN_SLOTS)

    for _ in range(16):
        await stream.acquire()

    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(stream.acquire(), timeout=0.2)

    other = ReadAhead(budget, own=ReadAhead.OWN_SLOTS)
    await asyncio.wait_for(other.acquire(), timeout=1), "a capped stream must leave the rest of the budget alone"


async def test_the_reaper_leaves_a_pool_a_transfer_is_using(monkeypatch):
    client, _ = make_client(monkeypatch)
    client.media_sessions = {}
    client.sessions = {}
    client.session = None
    sess = MediaPoolFakeSession()
    client.media_session_pools[2] = [sess]
    client._media_pool_users[2] = 1  # a transfer holds this pool right now

    assert await client.reap_media_sessions(idle_timeout=0) == 0
    assert client.media_session_pools[2] == [sess]


async def test_media_without_a_name_size_or_mime_type_still_downloads(client):
    # getattr only falls back when the attribute is missing; a media object
    # whose mime_type/file_size is None used to reach the size checks as None
    media = fake_media(None)
    media.file_size = None
    media.mime_type = None

    result = await client.download_media(types.PaidMediaInfo(stars_amount=5, media=[media]))

    assert [os.path.splitext(path)[1] for path in result] == [".zip"]
