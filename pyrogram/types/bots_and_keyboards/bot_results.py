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

from typing import Dict, List, Optional

import pyrogram
from pyrogram import raw, types

from ..object import Object


class BotResults(Object):
    """Results of an inline bot query, as returned by
    :meth:`~pyrogram.Client.get_inline_bot_results`.

    Parameters:
        query_id (``int``):
            Unique identifier of the inline query this answer belongs to.

        results (List of :obj:`~pyrogram.types.InlineQueryResult`):
            The results returned by the bot.

        next_offset (``str``, *optional*):
            Offset to pass to the next call to get more results.

        cache_time (``int``, *optional*):
            For how long the results should be cached on the client.

        gallery (``bool``, *optional*):
            True, if the results should be shown as a gallery.

        users (List of :obj:`~pyrogram.types.User`, *optional*):
            The users mentioned by the results.
    """

    def __init__(
        self,
        *,
        query_id: int,
        results: List["types.InlineQueryResult"],
        next_offset: Optional[str] = None,
        cache_time: int = 0,
        gallery: bool = False,
        users: Optional[List["types.User"]] = None,
    ):
        super().__init__()

        self.query_id = query_id
        self.results = results
        self.next_offset = next_offset
        self.cache_time = cache_time
        self.gallery = gallery
        self.users = users

    @staticmethod
    async def _parse(
        client: "pyrogram.Client",
        bot_results: "raw.types.messages.BotResults",
    ) -> "BotResults":
        from ..inline_mode.inline_query_result import InlineQueryResult
        from ..user_and_chats.user import User

        users_map: Dict[int, "raw.base.User"] = {u.id: u for u in bot_results.users}

        results = []

        for result in bot_results.results:
            parsed = await InlineQueryResult._parse(client, result, users_map)

            if parsed is not None:
                results.append(parsed)

        return BotResults(
            query_id=bot_results.query_id,
            results=types.List(results),
            next_offset=bot_results.next_offset,
            cache_time=bot_results.cache_time,
            gallery=bot_results.gallery,
            users=types.List(
                u for u in (User._parse(client, u) for u in bot_results.users) if u
            ) or None,
        )


async def _parse_send_message(
    client: "pyrogram.Client",
    send_message: "raw.base.BotInlineMessage",
    users: Dict[int, "raw.base.User"],
):
    """Reverse-map a raw BotInlineMessage to (reply_markup, InputMessageContent).

    Invoice, widget and rich send-messages have no 1:1 InputMessageContent, so
    they parse to None and the result keeps the parsed markup only.
    """
    reply_markup = None

    if getattr(send_message, "reply_markup", None) is not None:
        reply_markup = types.InlineKeyboardMarkup.read(send_message.reply_markup)

    entities = [
        e for e in (
            types.MessageEntity._parse(client, entity, users)
            for entity in getattr(send_message, "entities", None) or []
        )
        if e is not None
    ] or None

    if isinstance(send_message, raw.types.BotInlineMessageText):
        return reply_markup, types.InputTextMessageContent(
            message_text=send_message.message,
            entities=entities,
            disable_web_page_preview=True if send_message.no_webpage else None,
        )

    if isinstance(send_message, raw.types.BotInlineMessageMediaAuto):
        return reply_markup, types.InputTextMessageContent(
            message_text=send_message.message,
            entities=entities,
        )

    if isinstance(send_message, raw.types.BotInlineMessageMediaWebPage):
        return reply_markup, types.InputTextMessageContent(
            message_text=send_message.message,
            entities=entities,
            link_preview_options=types.LinkPreviewOptions(url=send_message.url)
            if send_message.url else None,
        )

    if isinstance(send_message, raw.types.BotInlineMessageMediaGeo):
        return reply_markup, types.InputLocationMessageContent(
            latitude=send_message.geo.lat,
            longitude=send_message.geo.long,
            heading=send_message.heading,
            live_period=send_message.period,
            proximity_alert_radius=send_message.proximity_notification_radius,
        )

    if isinstance(send_message, raw.types.BotInlineMessageMediaVenue):
        return reply_markup, types.InputVenueMessageContent(
            latitude=send_message.geo.lat,
            longitude=send_message.geo.long,
            title=send_message.title,
            address=send_message.address,
            foursquare_id=send_message.venue_id,
            foursquare_type=send_message.venue_type,
        )

    if isinstance(send_message, raw.types.BotInlineMessageMediaContact):
        return reply_markup, types.InputContactMessageContent(
            phone_number=send_message.phone_number,
            first_name=send_message.first_name,
            last_name=send_message.last_name,
            vcard=send_message.vcard,
        )

    # BotInlineMessageMediaInvoice / BotInlineMessageRichMessage /
    # BotInlineMessageWidget carry no 1:1 InputMessageContent
    return reply_markup, None


def _thumb(result) -> tuple:
    """(thumb_url, thumb_width, thumb_height) from a raw WebDocument thumb."""
    thumb = getattr(result, "thumb", None)

    if thumb is None:
        return None, 0, 0

    width = height = 0

    for attribute in thumb.attributes or []:
        if isinstance(attribute, raw.types.DocumentAttributeImageSize):
            width, height = attribute.w, attribute.h

    return thumb.url, width, height
