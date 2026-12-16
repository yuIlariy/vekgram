import pyrogram.crypto.aes as aes
import pyrogram.crypto.backend as backend
import pyrogram.crypto.mtproto as mtproto
import pyrogram.session.session as session_mod


def test_backend_prefers_swiftcrypto_when_installed():
    try:
        import swiftcrypto
    except ImportError:
        import warpcrypto

        assert backend.BACKEND == "warpcrypto"
        assert backend.warpcrypto is warpcrypto
    else:
        assert backend.BACKEND == "swiftcrypto"
        assert backend.warpcrypto is swiftcrypto


def test_all_crypto_call_sites_use_the_selected_backend():
    assert aes.warpcrypto is backend.warpcrypto
    assert mtproto.warpcrypto is backend.warpcrypto
    assert mtproto.kdf is backend.warpcrypto.kdf
    assert session_mod.warpcrypto is backend.warpcrypto


def test_swift_extra_bundles_swiftcrypto_and_uvloop():
    # plain text, not tomllib: the suite also runs on 3.10
    import re

    text = open("pyproject.toml", encoding="utf-8").read()
    swift_block = re.search(r'^swift = \[(.*?)^\]', text, re.M | re.S).group(1)

    assert '"swiftcrypto' in swift_block
    assert '"uvloop' in swift_block, "vekgram[swift] must bundle uvloop like vekgram[fast]"
    fast_block = re.search(r'^fast = \[(.*?)^\]', text, re.M | re.S).group(1)
    assert '"warpcrypto' in fast_block, "vekgram[fast] must bundle warpcrypto"
    assert '"uvloop' in fast_block
    deps = re.search(r'^dependencies = \[(.*?)^\]', text, re.M | re.S).group(1)
    assert '"warpcrypto' not in deps, "warpcrypto must not be a core dep (vekgram[swift] would pull it in)"
    assert '"swiftcrypto' not in deps, "swiftcrypto must not be a core dep (vekgram[fast] would pull it in)"
    assert '"swiftcrypto' not in fast_block and '"warpcrypto' not in swift_block, "extras must not mix backends"


def test_missing_backend_raises_clear_error(monkeypatch):
    import importlib
    import sys

    import pytest

    import pyrogram.crypto.backend as backend

    monkeypatch.setitem(sys.modules, "swiftcrypto", None)
    monkeypatch.setitem(sys.modules, "warpcrypto", None)
    with pytest.raises(ImportError, match=r"vekgram\[(swift|fast)\]"):
        importlib.reload(backend)
