from unittest.mock import AsyncMock

import pytest

from pyrogram import enums, raw, types
from pyrogram.errors import RPCError
from pyrogram.errors.exceptions.service_unavailable_503 import Timeout as ServiceUnavailableTimeout
from pyrogram.methods.bots.get_inline_bot_results import GetInlineBotResults


def _text_message(message="hi", entities=None, no_webpage=None):
    return raw.types.BotInlineMessageText(
        message=message,
        no_webpage=no_webpage,
        entities=entities,
    )


def _bot_results_raw():
    article = raw.types.BotInlineResult(
        id="1",
        type="article",
        title="Title",
        description="Desc",
        url="https://example.com",
        thumb=raw.types.WebDocument(
            url="https://example.com/t.jpg",
            access_hash=0,
            size=1,
            mime_type="image/jpeg",
            attributes=[raw.types.DocumentAttributeImageSize(w=90, h=60)],
        ),
        content=None,
        send_message=_text_message(
            "hello",
            entities=[raw.types.MessageEntityBold(offset=0, length=2)],
        ),
    )
    photo_result = raw.types.BotInlineMediaResult(
        id="2",
        type="photo",
        photo=raw.types.Photo(
            id=10,
            access_hash=1,
            file_reference=b"",
            date=0,
            sizes=[raw.types.PhotoSize(type="s", w=90, h=60, size=1)],
            dc_id=1,
        ),
        document=None,
        title="Pic",
        description=None,
        send_message=_text_message("caption"),
    )

    return raw.types.messages.BotResults(
        query_id=42,
        results=[article, photo_result],
        cache_time=60,
        users=[raw.types.User(id=5, first_name="Ann", username="ann")],
        gallery=False,
        next_offset="next-page",
    )


def _client(return_value=None, side_effect=None):
    async def invoke(query, *args, **kw):
        if side_effect is not None:
            raise side_effect

        return return_value

    client = AsyncMock()
    client.invoke = invoke
    client.resolve_peer = AsyncMock(return_value=raw.types.InputPeerSelf())

    return client


async def test_get_inline_bot_results_returns_a_parsed_bot_results():
    client = _client(return_value=_bot_results_raw())

    results = await GetInlineBotResults.get_inline_bot_results(client, bot=123, query="q")

    assert isinstance(results, types.BotResults)
    assert results.query_id == 42
    assert results.next_offset == "next-page"
    assert results.cache_time == 60
    assert results.gallery is False

    assert len(results.results) == 2

    article = results.results[0]
    assert isinstance(article, types.InlineQueryResultArticle)
    assert article.id == "1"
    assert article.title == "Title"
    assert article.url == "https://example.com"
    assert article.thumb_url == "https://example.com/t.jpg"
    assert (article.thumb_width, article.thumb_height) == (90, 60)
    assert isinstance(article.input_message_content, types.InputTextMessageContent)
    assert article.input_message_content.message_text == "hello"
    assert [type(e).__name__ for e in article.input_message_content.entities] == ["MessageEntity"]
    assert article.input_message_content.entities[0].type == enums.MessageEntityType.BOLD

    photo = results.results[1]
    assert isinstance(photo, types.InlineQueryResultCachedPhoto)
    assert photo.id == "2"
    assert photo.title == "Pic"
    assert photo.photo_file_id == types.Photo._parse(client, _bot_results_raw().results[1].photo).file_id

    assert len(results.users) == 1
    assert isinstance(results.users[0], types.User)
    assert results.users[0].id == 5
    assert results.users[0].username == "ann"


async def test_get_inline_bot_results_maps_the_503_timeout_to_timeout_error():
    client = _client(
        side_effect=ServiceUnavailableTimeout(
            value="Timeout",
            rpc_name="messages.getInlineBotResults",
        )
    )

    with pytest.raises(TimeoutError, match="didn't answer in time"):
        await GetInlineBotResults.get_inline_bot_results(client, bot=123)


def test_the_error_db_maps_503_timeout_to_a_typed_error():
    """The -503 Timeout the inline-bot call can answer with is registered in
    the error DB, so RPCError.raise_it produces the typed class instead of an
    UnknownError."""
    with pytest.raises(ServiceUnavailableTimeout):
        RPCError.raise_it(
            raw.types.RpcError(error_code=-503, error_message="Timeout"),
            raw.functions.messages.GetInlineBotResults,
        )


async def test_get_inline_bot_results_reraises_other_rpc_errors_unchanged():
    from pyrogram.errors.exceptions.service_unavailable_503 import ApiCallError

    client = _client(side_effect=ApiCallError(value="x", rpc_name="messages.getInlineBotResults"))

    with pytest.raises(ApiCallError):
        await GetInlineBotResults.get_inline_bot_results(client, bot=123)
