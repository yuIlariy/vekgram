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

from typing import Dict, Optional
from uuid import uuid4

import pyrogram
from pyrogram import raw, types
from ..object import Object


class InlineQueryResult(Object):
    """One result of an inline query.

    - :obj:`~pyrogram.types.InlineQueryResultCachedAudio`
    - :obj:`~pyrogram.types.InlineQueryResultCachedDocument`
    - :obj:`~pyrogram.types.InlineQueryResultCachedAnimation`
    - :obj:`~pyrogram.types.InlineQueryResultCachedPhoto`
    - :obj:`~pyrogram.types.InlineQueryResultCachedSticker`
    - :obj:`~pyrogram.types.InlineQueryResultCachedVideo`
    - :obj:`~pyrogram.types.InlineQueryResultCachedVoice`
    - :obj:`~pyrogram.types.InlineQueryResultArticle`
    - :obj:`~pyrogram.types.InlineQueryResultAudio`
    - :obj:`~pyrogram.types.InlineQueryResultContact`
    - :obj:`~pyrogram.types.InlineQueryResultDocument`
    - :obj:`~pyrogram.types.InlineQueryResultGame`
    - :obj:`~pyrogram.types.InlineQueryResultAnimation`
    - :obj:`~pyrogram.types.InlineQueryResultLocation`
    - :obj:`~pyrogram.types.InlineQueryResultPhoto`
    - :obj:`~pyrogram.types.InlineQueryResultVenue`
    - :obj:`~pyrogram.types.InlineQueryResultVideo`
    - :obj:`~pyrogram.types.InlineQueryResultVoice`
    """

    def __init__(
        self,
        type: str,
        id: str,
        input_message_content: "types.InputMessageContent",
        reply_markup: "types.InlineKeyboardMarkup"
    ):
        super().__init__()

        self.type = type
        self.id = str(uuid4()) if id is None else str(id)
        self.input_message_content = input_message_content
        self.reply_markup = reply_markup

    async def write(self, client: "pyrogram.Client"):
        pass

    @staticmethod
    async def _parse(
        client: "pyrogram.Client",
        result: "raw.base.BotInlineResult",
        users: Dict[int, "raw.base.User"],
    ) -> Optional["InlineQueryResult"]:
        """Reverse-map a raw bot result into the matching InlineQueryResult subclass.

        Media results (photo/document) become the cached variants keyed by file
        id; the remaining results are mapped by their ``type`` string, with the
        article class as the fallback for anything without a URL.
        """
        from ..bots_and_keyboards.bot_results import _parse_send_message, _thumb
        from .inline_query_result_animation import InlineQueryResultAnimation
        from .inline_query_result_article import InlineQueryResultArticle
        from .inline_query_result_audio import InlineQueryResultAudio
        from .inline_query_result_cached_document import InlineQueryResultCachedDocument
        from .inline_query_result_cached_photo import InlineQueryResultCachedPhoto
        from .inline_query_result_document import InlineQueryResultDocument
        from .inline_query_result_game import InlineQueryResultGame
        from .inline_query_result_photo import InlineQueryResultPhoto
        from .inline_query_result_video import InlineQueryResultVideo
        from .inline_query_result_voice import InlineQueryResultVoice
        from ..messages_and_media.document import Document
        from ..messages_and_media.photo import Photo

        reply_markup, content = await _parse_send_message(client, result.send_message, users)
        thumb_url, thumb_width, thumb_height = _thumb(result)

        if isinstance(result, raw.types.BotInlineMediaResult):
            if result.photo is not None:
                photo = Photo._parse(client, result.photo)

                return InlineQueryResultCachedPhoto(
                    photo_file_id=photo.file_id,
                    id=result.id,
                    title=result.title,
                    description=result.description,
                    reply_markup=reply_markup,
                    input_message_content=content,
                )

            if result.document is not None:
                file_name = next(
                    (
                        a.file_name
                        for a in result.document.attributes
                        if isinstance(a, raw.types.DocumentAttributeFilename)
                    ),
                    "",
                )
                document = Document._parse(client, result.document, file_name=file_name)

                return InlineQueryResultCachedDocument(
                    document_file_id=document.file_id,
                    title=result.title or "",
                    id=result.id,
                    description=result.description,
                    reply_markup=reply_markup,
                    input_message_content=content,
                )

            return None

        type_ = result.type or "article"

        if type_ == "game":
            return InlineQueryResultGame(id=result.id, title=result.title)
        url = result.url or (result.content.url if result.content is not None else None)

        if type_ == "photo" and url:
            return InlineQueryResultPhoto(
                photo_url=url,
                thumb_url=thumb_url,
                id=result.id,
                title=result.title,
                description=result.description,
                reply_markup=reply_markup,
                input_message_content=content,
            )

        if type_ == "video" and url:
            return InlineQueryResultVideo(
                video_url=url,
                thumb_url=thumb_url or "",
                title=result.title or "",
                id=result.id,
                description=result.description,
                reply_markup=reply_markup,
                input_message_content=content,
            )

        if type_ == "audio" and url:
            return InlineQueryResultAudio(
                audio_url=url,
                title=result.title or "",
                id=result.id,
                reply_markup=reply_markup,
                input_message_content=content,
            )

        if type_ == "voice" and url:
            return InlineQueryResultVoice(
                voice_url=url,
                title=result.title or "",
                id=result.id,
                reply_markup=reply_markup,
                input_message_content=content,
            )

        if type_ in ("gif", "animation", "mpeg4_gif") and url:
            return InlineQueryResultAnimation(
                animation_url=url,
                thumb_url=thumb_url,
                id=result.id,
                title=result.title,
                description=result.description,
                reply_markup=reply_markup,
                input_message_content=content,
            )

        if type_ == "document" and url:
            return InlineQueryResultDocument(
                document_url=url,
                title=result.title or "",
                id=result.id,
                description=result.description or "",
                reply_markup=reply_markup,
                input_message_content=content,
                thumb_url=thumb_url,
                thumb_width=thumb_width,
                thumb_height=thumb_height,
            )

        return InlineQueryResultArticle(
            title=result.title or "",
            input_message_content=content or types.InputTextMessageContent(message_text=""),
            id=result.id,
            url=url,
            description=result.description,
            reply_markup=reply_markup,
            thumb_url=thumb_url,
            thumb_width=thumb_width,
            thumb_height=thumb_height,
        )
