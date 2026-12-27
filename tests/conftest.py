import os

# Xmas camouflage flags are ON in production; the suite opts in explicitly.
# These are read at import time, so they must be set before pyrogram loads.
os.environ.setdefault("VEKGRAM_MSG_BATCH", "0")

import pytest

from pyrogram.session.internals import MsgId


@pytest.fixture(scope="session")
def auth_key():
    return os.urandom(256)


@pytest.fixture(scope="session")
def session_id():
    return os.urandom(8)


@pytest.fixture(scope="session")
def auth_key_id(auth_key):
    from hashlib import sha1
    return sha1(auth_key).digest()[-8:]


@pytest.fixture
def msg_id():
    return MsgId()


@pytest.fixture(autouse=True)
def _xmas_jitter_off_by_default(monkeypatch):
    """Xmas camouflage jitter (think-time, workload pauses, pool jitter) is ON in
    production; tests opt in explicitly so timing assertions stay deterministic."""
    monkeypatch.setenv("VEKGRAM_THINK_TIME", "0")
    monkeypatch.setenv("VEKGRAM_WORKLOAD_JITTER", "0")
    monkeypatch.setenv("VEKGRAM_POOL_JITTER", "0")
    # transfer-tail machinery is ON in production; tests that exercise it set
    # these explicitly, the rest run with them off so timing stays deterministic
    monkeypatch.setenv("VEKGRAM_PART_SLOW_S", "0")
    monkeypatch.setenv("VEKGRAM_STALL_S", "0")
    monkeypatch.setenv("VEKGRAM_TAIL_FIRST", "0")
    monkeypatch.setenv("VEKGRAM_DL_FAIR_SHARE", "0")
    monkeypatch.setenv("VEKGRAM_DL_ADAPTIVE_WINDOW", "0")
