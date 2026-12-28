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
def _wire_profile_off_by_default(monkeypatch):
    """The wire-shape profile is opt-in (VEKGRAM_WIRE_PROFILE=1); tests that need
    it enable it explicitly."""
    monkeypatch.delenv("VEKGRAM_WIRE_PROFILE", raising=False)
