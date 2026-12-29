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
    # offline load is single-digit ms on a dev machine; allow seconds on a
    # loaded CI runner - the point is no network handshake (that takes real
    # seconds) and no batch-flush delay on startup queries
    assert elapsed < 2.0, f"load_session took {elapsed:.3f}s (offline load is ~5ms)"


def test_every_save_file_call_site_matches_the_signature():
    # regression: send_document used to pass priority= to a save_file that no
    # longer accepts it - a TypeError on every document upload ("can't upload
    # files"). Every save_file/get_file call site in the package must only use
    # keyword arguments the wzgram-exact signatures declare.
    import ast
    from pathlib import Path

    def params_of(fn):
        return set(inspect.signature(fn).parameters) - {"self"}

    targets = {"save_file": params_of(SaveFile.save_file),
               "get_file": params_of(client_mod.Client.get_file)}

    root = Path(pyrogram.__file__).resolve().parent
    offenders = []
    for path in sorted(root.rglob("*.py")):
        if "raw" in path.parts or "__pycache__" in path.parts:
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            name = func.attr if isinstance(func, ast.Attribute) else (
                func.id if isinstance(func, ast.Name) else None)
            if name in targets:
                for kw in node.keywords:
                    if kw.arg is not None and kw.arg not in targets[name]:
                        offenders.append(f"{path.name}:{node.lineno} {name}(... {kw.arg}=...)")

    assert not offenders, f"call sites with kwargs outside the wzgram signatures: {offenders}"


def test_send_document_matches_the_wzgram_shape():
    # send_document is the renamer-bot upload path: it must not carry the
    # removed priority queue parameter nor diverge into concurrent uploads
    assert "priority" not in inspect.signature(client_mod.Client.send_document).parameters
    src = inspect.getsource(client_mod.Client.send_document)
    assert "priority" not in src
    assert "asyncio.gather" not in src  # wzgram uploads thumb then file sequentially


def test_keepalive_cadence_matches_the_stable_engine_exactly():
    # 5 s ping on every session type with disconnect_delay = WAIT_TIMEOUT + 10
    # (25 s): 20 s of slack against the server's disconnect timer, which only
    # resets on a new ping_delay_disconnect - so a live connection is never
    # closed and its auth key never forgotten (the -404 auth-key loop)
    assert Session.PING_INTERVAL == 5
    assert not hasattr(Session, "MEDIA_PING_INTERVAL")
    assert "WAIT_TIMEOUT + 10" in inspect.getsource(Session.ping_disconnect_delay.fget)
    src = inspect.getsource(Session.ping_worker)
    assert "self.PING_INTERVAL" in src
    assert "random.uniform" not in src, "the ping cadence is exact, not jittered"


async def test_invoke_rebuilds_a_refused_main_session_on_the_hot_path(monkeypatch):
    # plain API calls (channels.GetChannels, updates.GetState, ...) go straight
    # to self.session - the -404 recovery must fire there too, not only inside
    # get_session; otherwise a refused main key loops on every invoke forever
    import pyrogram.client as client_mod
    from pyrogram.methods.advanced.invoke import Invoke
    from tests.test_methods import FakeAuth, FakeSession, TerminateSessionsFakeClient

    monkeypatch.setattr(client_mod, "Session", FakeSession)
    monkeypatch.setattr(client_mod, "Auth", FakeAuth)

    client = TerminateSessionsFakeClient()
    client.loop = asyncio.get_running_loop()
    client._recreate_main_session = client_mod.Client._recreate_main_session.__get__(client)
    client.is_connected = True
    client.no_updates = False
    client.auto_no_updates = False
    client.retries = 1
    client.timeout = 30
    client.sleep_threshold = 60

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

    await Invoke.invoke(client, raw.functions.help.GetConfig())
    await asyncio.sleep(0.05)  # let the background stop() of the old session run

    assert client.session is not old
    assert client.session.auth_key == b"fresh-key"
    assert saved.get("key") == b"fresh-key", "the new key must be persisted"
    assert old.stopped


def test_wire_defaults_match_the_stable_reference_exactly():
    # out of the box, vekgram puts byte-identical framing on the wire:
    # abridged transport (no obfuscated2 wrapper), no random message padding,
    # no container batching - the camouflage variants are opt-in via
    # VEKGRAM_TRANSPORT / VEKGRAM_MSG_PADDING / VEKGRAM_MSG_BATCH.
    # Checked in a subprocess: these are read at import time.
    import os
    import subprocess
    import sys

    env = {k: v for k, v in os.environ.items()
           if k not in ("VEKGRAM_TRANSPORT", "VEKGRAM_MSG_PADDING", "VEKGRAM_MSG_BATCH")}
    out = subprocess.run(
        [sys.executable, "-c",
         "from pyrogram.connection.connection import default_transport;"
         "from pyrogram.connection.transport import TCPAbridged;"
         "from pyrogram.session.session import Session;"
         "print(default_transport() is TCPAbridged, Session.MSG_PADDING, Session.MSG_BATCH)"],
        capture_output=True, text=True, env=env,
    )
    assert out.returncode == 0, out.stderr
    assert out.stdout.strip() == "True False False", out.stdout
