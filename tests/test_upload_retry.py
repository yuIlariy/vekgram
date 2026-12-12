import asyncio
import time
from types import SimpleNamespace

import pytest

import pyrogram.methods.advanced.save_file as save_file_mod
import pyrogram.client as client_mod
import pyrogram.session.session as session_mod
from pyrogram import raw
from pyrogram.errors import FilePartTooBig, FloodWait, ServiceUnavailable
from tests.e2e import CHUNK, FakeDC, make_client


class Asyncio:
    def __init__(self, slept):
        self.slept = slept

    def __getattr__(self, name):
        return getattr(asyncio, name)

    async def sleep(self, delay, *args):
        if delay:
            self.slept.append(delay)
        await asyncio.sleep(0)


class InstantFloodWaitGate:
    def __init__(self, slept):
        self.slept = slept
        self.until = 0.0
        self.warned = False

    async def arm(self, amount):
        now = time.monotonic()
        if self.until <= now:
            self.warned = False
        self.until = max(self.until, now + amount)
        warn = not self.warned
        self.warned = True
        return warn

    async def wait(self, amount):
        self.slept.append(amount)
        await asyncio.sleep(0)


async def upload(tmp_path, monkeypatch, fail, size=4 * CHUNK, with_metrics=False):
    path = tmp_path / "up.bin"
    path.write_bytes(b"\x01" * size)

    slept = []
    monkeypatch.setattr(save_file_mod, "asyncio", Asyncio(slept))
    monkeypatch.setattr(session_mod, "asyncio", Asyncio([]))
    monkeypatch.setattr(client_mod, "FloodWaitGate", lambda: InstantFloodWaitGate(slept))

    dc = FakeDC(size, step=0)
    client = make_client(dc, "upretry", sessions=2)
    client.me = SimpleNamespace(is_bot=False, is_premium=False)
    await client.storage.open()

    attempts = []

    for session in await client._get_media_session_pool(2, 2):
        real = session.send

        async def send(query, wait_response=True, timeout=None, retry=0, real=real):
            attempts.append(query)
            outcome = fail(len(attempts))
            if isinstance(outcome, BaseException):
                raise outcome
            result = await real(query, wait_response, timeout, retry)
            return result if outcome is None else outcome

        session.send = send

    result = await asyncio.wait_for(client.save_file(str(path)), timeout=30)
    metrics = client.transfer_metrics.snapshot()
    return (result, attempts, slept, metrics) if with_metrics else (result, attempts, slept)


async def test_a_part_the_server_refuses_fails_the_upload_at_once(tmp_path, monkeypatch):
    sends = []

    def fail(n):
        sends.append(n)
        return FilePartTooBig(rpc_name="upload.SaveFilePart")

    with pytest.raises(FilePartTooBig):
        await upload(tmp_path, monkeypatch, fail)

    assert len(sends) <= 8, (
        f"{len(sends)} sends of parts the server refuses outright; only a "
        "flood wait, a 5xx or a lost connection can succeed on a retry"
    )


async def test_a_part_the_server_did_not_accept_is_sent_again(tmp_path, monkeypatch):
    result, attempts, _ = await upload(
        tmp_path, monkeypatch, lambda n: False if n == 1 else None,
    )

    assert result is not None
    assert len(attempts) == 9, (
        f"{len(attempts)} sends for 8 parts; the part answered with False was "
        "never sent again"
    )


async def test_a_flood_wait_sleeps_what_the_server_asked(tmp_path, monkeypatch):
    result, _, slept, metrics = await upload(
        tmp_path, monkeypatch,
        lambda n: FloodWait(value=42, rpc_name="upload.SaveFilePart") if n == 1 else None,
        with_metrics=True,
    )

    assert result is not None
    assert any(41 <= s < 43 for s in slept), (
        f"slept {slept}; a flooded part must sleep exactly the server-asked 42 "
        "seconds (wzgram sleeps the plain amount; the pacer paces the re-fire)"
    )
    assert metrics["flood_waits"] == 1
    assert metrics["flood_wait_seconds"] == 42
    assert metrics["upload_bytes"] == 4 * CHUNK
    assert metrics["retries"] == 1
    assert metrics["errors"] == 0


async def test_a_long_upload_flood_wait_is_capped_at_300_like_wzgram(tmp_path, monkeypatch):
    # wzgram caps the upload flood sleep at 300s (min(e.value, 300)) and then
    # retries - a 420s wait must not park a worker for the full 420s
    _, _, slept = await upload(
        tmp_path, monkeypatch,
        lambda n: FloodWait(value=420, rpc_name="upload.SaveFilePart") if n == 1 else None,
    )

    # capped at 300s, plus the small stealth jitter tail (never below the cap)
    assert len(slept) == 1 and 300 <= slept[0] <= 301, (
        f"slept {slept}; the flood sleep must be capped at 300s (+jitter tail)"
    )
    assert all(s < 420 for s in slept), slept


async def test_a_503_storm_is_still_ridden_out(tmp_path, monkeypatch):
    result, attempts, _ = await upload(
        tmp_path, monkeypatch,
        lambda n: ServiceUnavailable(rpc_name="upload.SaveFilePart") if n <= 12 else None,
    )

    assert result is not None
    assert len(attempts) > 12


async def test_parts_never_exceed_the_servers_512_kib_limit(tmp_path, monkeypatch):
    # the server answers any upload part whose content exceeds 512 KiB with
    # FILE_PART_TOO_BIG - for saveFilePart AND saveBigFilePart alike - and a
    # 4xx is not retried, so one oversized part fails the whole upload.
    # Files over 10 MiB must still switch to SaveBigFilePart (mandatory),
    # just with 512 KiB parts.
    for size_mib in (4, 11):
        result, attempts, _ = await upload(
            tmp_path, monkeypatch, lambda n: None, size=size_mib * CHUNK
        )

        assert result is not None
        assert all(len(q.bytes) <= 512 * 1024 for q in attempts), (
            f"{size_mib} MiB upload sent a part bigger than 512 KiB"
        )
        assert len(attempts) == result.parts == size_mib * 2, (
            f"{len(attempts)} sends, result.parts={result.parts}; "
            f"{size_mib} MiB in 512 KiB parts"
        )
        if size_mib * CHUNK > 10 * 1024 * 1024:
            assert all(
                isinstance(q, raw.functions.upload.SaveBigFilePart) for q in attempts
            ), "files over 10 MiB must use SaveBigFilePart"
        else:
            assert all(
                isinstance(q, raw.functions.upload.SaveFilePart) for q in attempts
            ), "files up to 10 MiB must use SaveFilePart"


async def test_simultaneous_floods_each_sleep_the_server_amount_once(tmp_path, monkeypatch, caplog):
    # the first three part sends are all flooded at once; each flooded part
    # sleeps exactly the server-asked 10s (wzgram's plain sleep - the pacer's
    # on_flood cut paces the re-fire), and the gate logs one warning per episode
    import logging

    with caplog.at_level(logging.WARNING, logger="pyrogram.methods.advanced.save_file"):
        result, attempts, slept = await upload(
            tmp_path, monkeypatch,
            lambda n: FloodWait(value=10, rpc_name="upload.SaveFilePart") if n <= 3 else None,
        )

    assert result is not None
    assert len(attempts) == 8 + 3, f"{len(attempts)} sends for 8 parts, 3 flooded"
    assert len(slept) == 3, f"slept {slept}; one plain wait per flooded part"
    assert all(9 <= s <= 11 for s in slept), (
        f"slept {slept}; each wait is exactly the server-asked ~10s"
    )
    assert caplog.text.count("Retrying upload part") == 1, (
        f"3 flooded parts must produce one warning per episode, not three:\n{caplog.text}"
    )


def test_stall_timeout_defaults_to_900_and_is_env_tunable(monkeypatch):
    import importlib

    # 900s is wzgram's value: a flooded upload may sit in its flood waits that
    # long before it is declared stalled
    monkeypatch.delenv("VEKGRAM_UPLOAD_STALL_TIMEOUT", raising=False)
    importlib.reload(save_file_mod)
    assert save_file_mod.STALL_TIMEOUT == 900
    monkeypatch.setenv("VEKGRAM_UPLOAD_STALL_TIMEOUT", "42")
    importlib.reload(save_file_mod)
    assert save_file_mod.STALL_TIMEOUT == 42

    monkeypatch.delenv("VEKGRAM_UPLOAD_STALL_TIMEOUT")
    importlib.reload(save_file_mod)
    assert save_file_mod.STALL_TIMEOUT == 900


def test_upload_workers_default_to_2_and_are_capped_by_the_media_connection_limit(monkeypatch):
    import importlib
    from pyrogram.session.session import Session

    # 2 per session is wzgram's value: bot 8x2=16 upload parts in flight
    monkeypatch.delenv("VEKGRAM_UPLOAD_WORKERS_PER_SESSION", raising=False)
    importlib.reload(save_file_mod)
    assert save_file_mod.UPLOAD_WORKERS_PER_SESSION == 2

    monkeypatch.setenv("VEKGRAM_UPLOAD_WORKERS_PER_SESSION", "99")
    importlib.reload(save_file_mod)
    assert save_file_mod.UPLOAD_WORKERS_PER_SESSION == Session.MAX_INFLIGHT_MEDIA

    monkeypatch.delenv("VEKGRAM_UPLOAD_WORKERS_PER_SESSION")
    importlib.reload(save_file_mod)
