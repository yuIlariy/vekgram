import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(ROOT / "compiler" / "botapi"))
from coverage import Coverage  # noqa: E402

from pyrogram import raw  # noqa: E402
from pyrogram.methods.payments.get_stars_balance import GetStarsBalance  # noqa: E402

COVERAGE = Coverage()


PROMOTED_TYPES = [
    "BackgroundFill",
    "BackgroundType",
    "BotFullInfo",
    "BusinessOpeningHours",
    "BusinessOpeningHoursInterval",
    "ChatShareTheme",
    "EmojiType",
    "File",
    "InputPaidMedia",
    "PaidMedia",
    "SharedUser",
    "TonWalletTransfer",
    "VideoChatParticipantsInvited",
    "VideoQuality",
]

PROMOTED_METHODS = [
    "deleteMyCommands",
    "getMyCommands",
    "getMyDescription",
    "getMyName",
    "getMyShortDescription",
    "getMyStarBalance",
    "setMyCommands",
    "setMyDescription",
    "setMyName",
    "setMySettings",
    "setMyShortDescription",
]


def test_no_absent_bot_api_types_remain():
    """Every Bot API type reachable from an implemented method is now either
    mapped to a vekgram class (manifest supported) or declared unsupported with
    a reason, so the absent list must be empty."""
    report = COVERAGE.report()

    assert report["types"]["absent"] == []
    assert report["types"]["implemented"] == report["types"]["required"]


def test_no_pending_methods_remain():
    pending = (COVERAGE.manifest.get("methods") or {}).get("pending") or {}

    assert pending == {}


def test_the_promoted_types_and_methods_are_listed_as_supported():
    supported_types = set((COVERAGE.manifest.get("types") or {}).get("supported") or [])
    supported_methods = set((COVERAGE.manifest.get("methods") or {}).get("supported") or [])

    assert set(PROMOTED_TYPES) <= supported_types
    assert set(PROMOTED_METHODS) <= supported_methods


def test_the_manifest_check_is_clean():
    findings = COVERAGE.check()

    assert not findings, "\n".join(str(f) for f in findings)


def _balance_client(captured):
    async def invoke(query, *args, **kw):
        captured["query"] = query

        return SimpleNamespace(balance=SimpleNamespace(amount=100, nanos=5))

    client = AsyncMock()
    client.invoke = invoke
    client.resolve_peer = AsyncMock(return_value=raw.types.InputPeerSelf())

    return client


async def test_get_stars_balance_passes_the_transaction_filters_through():
    captured = {}
    client = _balance_client(captured)

    balance = await GetStarsBalance.get_stars_balance(
        client,
        chat_id=123,
        inbound=True,
        outbound=True,
        ascending=True,
        ton=True,
        subscription_id="sub-1",
        offset="off-9",
        limit=50,
    )

    assert balance == 100 + 5 / 1e9

    query = captured["query"]

    assert isinstance(query, raw.functions.payments.GetStarsTransactions)
    assert query.inbound is True
    assert query.outbound is True
    assert query.ascending is True
    assert query.ton is True
    assert query.subscription_id == "sub-1"
    assert query.offset == "off-9"
    assert query.limit == 50
    query.write()


async def test_get_stars_balance_defaults_keep_the_balance_only_call():
    captured = {}
    client = _balance_client(captured)

    await GetStarsBalance.get_stars_balance(client)

    query = captured["query"]

    assert isinstance(query, raw.functions.payments.GetStarsTransactions)
    assert isinstance(query.peer, raw.types.InputPeerSelf)
    assert query.inbound is None
    assert query.outbound is None
    assert query.ascending is None
    assert query.ton is None
    assert query.subscription_id == ""
    assert query.offset == ""
    assert query.limit == 0
    query.write()
