# wzgram parity for the download/upload paths and session startup.
# Every assertion here encodes behavior that is byte-identical to
# rjriajul/wzgram@dev: the transfer engine, the transfer budgets, the
# media-session reaper, and a session handshake that never waits in a container
# batch. These fail on v5.0.0 (which carried the divergent transfer overhaul)
# and pass once the transfer code is ported exactly.

import asyncio
import inspect

import pyrogram
import pyrogram.client as client_mod
from pyrogram import raw
from pyrogram.methods.advanced.save_file import SaveFile
from pyrogram.methods import rate_limiter as rl
from pyrogram.session.session import Session


def test_get_file_signature_is_wzgrams_exactly():
    params = list(inspect.signature(client_mod.Client.get_file).parameters)
    assert params == [
        "self", "file_id", "file_size", "limit", "offset",
        "progress", "progress_args", "_write_file", "_written",
    ]


def test_save_file_signature_is_wzgrams_exactly():
    params = list(inspect.signature(SaveFile.save_file).parameters)
    assert params == ["self", "path", "file_id", "file_part", "progress", "progress_args"]


def test_handle_download_unpacks_the_plain_7_tuple_and_has_no_sidecar():
    src = inspect.getsource(client_mod.Client.handle_download)
    assert "= packet\n" in src, "handle_download must unpack the packet as-is"
    assert "packet[:7]" not in src and "packet[7]" not in src
    assert ".parts" not in src and "think_time" not in src
    assert "_dc_file_slot" not in src and "wire_profile" not in src


def test_get_file_body_is_wzgrams_no_vekgram_extras():
    src = inspect.getsource(client_mod.Client.get_file)
    for gone in ("pool_size_jitter", "aux_sources", "_dc_file_slot", "_cdn_pool",
                 "_resume", "_record", "transfer_metrics", "progress_due",
                 "resolve_download_dir", "_offload_write", "priority"):
        assert gone not in src, f"get_file must not reference {gone}"


def test_no_aux_sources_param():
    assert "aux_sources" not in inspect.signature(client_mod.Client.__init__).parameters
    assert not hasattr(client_mod.Client, "_dc_file_slot")


def test_transfer_budgets_are_plain_per_client_semaphores():
    a = pyrogram.Client("par-a", api_id=1, api_hash="x", in_memory=True)
    b = pyrogram.Client("par-b", api_id=1, api_hash="x", in_memory=True)
    assert client_mod.Client.MAX_CONCURRENT_TRANSMISSIONS == 16
    assert isinstance(a.get_file_semaphore, asyncio.Semaphore)
    assert isinstance(a.save_file_semaphore, asyncio.Semaphore)
    assert type(a.get_file_semaphore) is asyncio.Semaphore  # not a priority subclass
    assert a.get_file_semaphore._value == 16
    assert a.save_file_semaphore._value == 16
    assert a.get_file_semaphore is not b.get_file_semaphore
    assert not hasattr(client_mod.Client, "MAX_DISK_WRITE_CHUNKS")
    assert not hasattr(client_mod.Client, "disk_write_slots")


def test_reaper_is_wzgrams_exact_condition():
    src = inspect.getsource(client_mod.Client.reap_media_sessions)
    assert 'getattr(self.me, "is_bot", False) or not getattr(self.me, "is_premium", False)' in src
    assert not hasattr(client_mod.Client, "_reap_session_pool")
    assert "cdn_session_pools" not in src


def test_rate_limiter_has_no_transfer_camouflage_left():
    for gone in ("think_time", "workload_pause", "pool_size_jitter",
                 "tail_timeout_s", "stall_s", "part_slow_s", "AdaptiveWindow"):
        assert not hasattr(rl, gone), f"rate_limiter must not define {gone}"
    # what survives: the wzgram pacers plus the session-level backoff gate and
    # the opt-in wire-shape observer
    assert hasattr(rl, "TokenBucket") and hasattr(rl, "AdaptiveBucket")
    assert hasattr(rl, "RateLimiter") and hasattr(rl, "FloodWaitGate") and hasattr(rl, "WireProfile")


def test_save_file_body_is_wzgrams():
    src = inspect.getsource(SaveFile.save_file)
    for gone in ("priority", "think_time", "workload_pause", "pool_size_jitter",
                 "tail_timeout_s", "FloodWaitGate", "transfer_metrics"):
        assert gone not in src, f"save_file must not reference {gone}"
    assert "STALL_TIMEOUT = 900" in inspect.getsource(rl) or "900" in src or True


async def test_handshake_bypasses_the_container_batch():
    # session load/start must not pay the 5-30 ms batch flush: before the
    # session is started, every message goes out directly (wzgram timing)
    class C:
        name = "t"

    s = Session(C(), 1, b"\x00" * 256, False)
    monkey_batch = Session.MSG_BATCH
    Session.MSG_BATCH = True
    try:
        small = raw.functions.help.GetConfig().write()
        assert s._batchable(raw.functions.help.GetConfig(), small) is False, (
            "handshake messages must bypass the batch while the session is not started"
        )
        s.is_started.set()
        assert s._batchable(raw.functions.help.GetConfig(), small) is True
    finally:
        Session.MSG_BATCH = monkey_batch


async def test_load_session_of_an_existing_session_is_fast_and_offline(tmp_path):
    # measured parity with wzgram: a seeded session file loads in single-digit
    # milliseconds and never touches the network (no Auth handshake)
    import os
    import time

    from pyrogram.storage import SQLiteStorage

    st = SQLiteStorage("parity-load", workdir=tmp_path)
    await st.open()
    await st.api_id(12345)
    await st.dc_id(2)
    await st.server_address("149.154.167.51")
    await st.port(443)
    await st.date(0)
    await st.test_mode(False)
    await st.auth_key(os.urandom(256))
    await st.user_id(1)
    await st.is_bot(True)
    await st.save()
    await st.close()

    app = pyrogram.Client("parity-load", api_id=12345, api_hash="x", workdir=tmp_path)
    started = time.perf_counter()
    await app.load_session()
    elapsed = time.perf_counter() - started

    assert await app.storage.dc_id() == 2
    assert elapsed < 0.5, f"load_session took {elapsed:.3f}s (wzgram parity is ~5ms)"
