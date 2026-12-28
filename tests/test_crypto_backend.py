import pyrogram.crypto.aes as aes
import pyrogram.crypto.backend as backend
import pyrogram.crypto.mtproto as mtproto
import pyrogram.session.session as session_mod


def test_backend_is_warpcrypto():
    import warpcrypto

    assert backend.BACKEND == "warpcrypto"
    assert backend.warpcrypto is warpcrypto


def test_all_crypto_call_sites_use_the_backend():
    assert aes.warpcrypto is backend.warpcrypto
    assert mtproto.warpcrypto is backend.warpcrypto
    assert mtproto.kdf is backend.warpcrypto.kdf
    assert session_mod.warpcrypto is backend.warpcrypto


def test_warpcrypto_is_a_core_dependency_and_swiftcrypto_is_gone():
    # plain text, not tomllib: the suite also runs on 3.10
    import re

    text = open("pyproject.toml", encoding="utf-8").read()

    deps = re.search(r'^dependencies = \[(.*?)^\]', text, re.M | re.S).group(1)
    assert '"warpcrypto' in deps, "warpcrypto must be a core dependency of vekgram"

    # the swift extra and every swiftcrypto reference are gone
    assert not re.search(r'^swift = \[', text, re.M), "the swift extra must not exist anymore"
    assert "swiftcrypto" not in text, "swiftcrypto must not appear in pyproject.toml at all"

    fast_block = re.search(r'^fast = \[(.*?)^\]', text, re.M | re.S).group(1)
    assert '"uvloop' in fast_block, "vekgram[fast] still bundles uvloop"
    assert '"swiftcrypto' not in fast_block


def test_missing_backend_raises_clear_error(monkeypatch):
    import importlib
    import sys

    import pytest

    import pyrogram.crypto.backend as backend

    monkeypatch.setitem(sys.modules, "warpcrypto", None)
    with pytest.raises(ImportError, match=r"warpcrypto"):
        importlib.reload(backend)
