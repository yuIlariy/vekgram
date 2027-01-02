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

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

import pyrogram
from pyrogram import enums, raw, types
from pyrogram.file_id import FileId, FileType


def _group():
    return raw.types.Chat(
        id=7, title="g", photo=raw.types.ChatPhotoEmpty(), participants_count=2, date=1, version=1
    )


@pytest.mark.parametrize("users", [{}, {5: raw.types.UserEmpty(id=5)}])
async def test_an_update_whose_user_is_missing_still_names_the_user(users):
    client = SimpleNamespace(me=None)
    peer = raw.types.PeerUser(user_id=5)
    group = raw.types.PeerChat(chat_id=7)
    inline_id = raw.types.InputBotInlineMessageID(dc_id=2, id=1, access_hash=1)

    callback = await types.CallbackQuery._parse(client, raw.types.UpdateInlineBotCallbackQuery(
        query_id=1, user_id=5, msg_id=inline_id, chat_instance=1, data=b"x"
    ), users, {})
    inline = types.InlineQuery._parse(client, raw.types.UpdateBotInlineQuery(
        query_id=1, user_id=5, query="q", offset=""
    ), users)
    chosen = types.ChosenInlineResult._parse(client, raw.types.UpdateBotInlineSend(
        user_id=5, query="q", id="1"
    ), users)
    checkout = await types.PreCheckoutQuery._parse(client, raw.types.UpdateBotPrecheckoutQuery(
        query_id=1, user_id=5, payload=b"p", currency="XTR", total_amount=1
    ), users)
    request = types.ChatJoinRequest._parse(client, raw.types.UpdateBotChatInviteRequester(
        peer=group, date=1, user_id=5, about="", qts=1,
        invite=raw.types.ChatInviteExported(link="https://t.me/+a", admin_id=5, date=1)
    ), users, {7: _group()})
    member = types.ChatMemberUpdated._parse(client, raw.types.UpdateChatParticipant(
        chat_id=7, date=1, actor_id=5, user_id=5, qts=1,
        new_participant=raw.types.ChatParticipant(user_id=5, inviter_id=5, date=1)
    ), users, {7: _group()})
    reaction = types.MessageReactionUpdated._parse(client, raw.types.UpdateBotMessageReaction(
        peer=peer, msg_id=1, date=1, actor=peer, old_reactions=[], new_reactions=[], qts=1
    ), users, {})
    count = types.MessageReactionCountUpdated._parse(client, raw.types.UpdateBotMessageReactions(
        peer=peer, msg_id=1, date=1, reactions=[], qts=1
    ), users, {})
    purchase = types.PurchasedPaidMedia._parse(client, raw.types.UpdateBotPurchasedPaidMedia(
        user_id=5, payload="p", qts=1
    ), users)

    named = [
        callback.from_user, inline.from_user, chosen.from_user, checkout.from_user, request.from_user,
        request.invite_link.creator, member.from_user, member.new_chat_member.user, reaction.user,
        reaction.chat, count.chat, purchase.from_user
    ]

    assert [user.id for user in named] == [5] * len(named)
    assert reaction.chat.type == count.chat.type == enums.ChatType.PRIVATE


@pytest.mark.parametrize("reply_to, topic_id", [
    (None, 942),
    (raw.types.MessageReplyHeader(forum_topic=True, reply_to_top_id=3507), 3507),
])
def test_a_created_topic_has_the_id_messages_are_sent_with(reply_to, topic_id):
    created = types.ForumTopicCreated._parse(raw.types.MessageService(
        id=942, peer_id=raw.types.PeerUser(user_id=5), date=1, reply_to=reply_to,
        action=raw.types.MessageActionTopicCreate(title="t", icon_color=1)
    ))

    assert created.id == topic_id


def make_client():
    return SimpleNamespace(me=None, fetch_stories=False, invoke=AsyncMock())


def test_parse_chat_user_empty_is_none():
    assert types.Chat._parse_chat(make_client(), raw.types.UserEmpty(id=5)) is None


def test_community_forbidden_is_banned():
    chat = types.Chat._parse_chat(make_client(), raw.types.CommunityForbidden(id=7, title="t"))
    assert chat.is_banned is True
    assert chat.id == -1000000000007


def test_story_channel_peer_ignores_colliding_user():
    users = {10: raw.types.User(id=10, first_name="u")}
    chats = {10: raw.types.ChannelForbidden(id=10, access_hash=1, title="c")}
    story = asyncio.run(types.Story._parse(
        make_client(), raw.types.StoryItemDeleted(id=1), raw.types.PeerChannel(channel_id=10), users, chats
    ))
    assert story.from_user is None
    assert story.sender_chat.title == "c"


def make_media_poll(answer_added_by, voter):
    poll = raw.types.Poll(
        id=1, question=raw.types.TextWithEntities(text="q", entities=[]),
        answers=[raw.types.PollAnswer(
            text=raw.types.TextWithEntities(text="a", entities=[]), option=b"0", added_by=answer_added_by, date=1
        )],
        hash=0,
    )
    results = raw.types.PollResults(
        results=[raw.types.PollAnswerVoters(option=b"0", voters=1, recent_voters=[voter])], total_voters=1
    )
    return raw.types.MessageMediaPoll(poll=poll, results=results)


def test_poll_peers_resolve_by_type():
    users = {10: raw.types.User(id=10, first_name="u")}
    chats = {10: raw.types.ChannelForbidden(id=10, access_hash=1, title="c")}
    media = make_media_poll(raw.types.PeerUser(user_id=10), raw.types.PeerChannel(channel_id=10))
    poll = asyncio.run(types.Poll._parse(make_client(), media, users=users, chats=chats))
    option = poll.options[0]
    assert option.recent_voters[0].title == "c"
    assert option.added_by_user.first_name == "u"
    assert option.added_by_chat is None


def test_channel_location_empty_geo():
    loc = raw.types.ChannelLocation(geo_point=raw.types.GeoPointEmpty(), address="x")
    assert types.Location._parse(loc) is None


def test_gift_original_details_returns_chats():
    users = {10: raw.types.User(id=10, first_name="u")}
    chats = {10: raw.types.ChannelForbidden(id=10, access_hash=1, title="c")}
    attr = raw.types.StarGiftAttributeOriginalDetails(
        recipient_id=raw.types.PeerUser(user_id=10), date=0, sender_id=raw.types.PeerChannel(channel_id=10)
    )
    details = asyncio.run(types.UpgradedGiftOriginalDetails._parse(make_client(), attr, users, chats))
    assert isinstance(details.sender, types.Chat) and details.sender.title == "c"
    assert isinstance(details.receiver, types.Chat) and details.receiver.first_name == "u"


def test_set_chat_username_channel_from_message():
    import pyrogram
    peer = raw.types.InputPeerChannelFromMessage(peer=raw.types.InputPeerEmpty(), msg_id=3, channel_id=9)
    client = SimpleNamespace(resolve_peer=AsyncMock(return_value=peer), invoke=AsyncMock(return_value=True))
    assert asyncio.run(pyrogram.Client.set_chat_username(client, -1009, "x")) is True
    sent = client.invoke.call_args.args[0]
    assert isinstance(sent.channel, raw.types.InputChannelFromMessage)


def test_premium_sticker_animation_points_at_the_effect_file():
    document = raw.types.Document(
        id=11, access_hash=12, file_reference=b"r", date=1, mime_type="image/webp", size=1000, dc_id=2,
        attributes=[], thumbs=[],
        video_thumbs=[raw.types.VideoSize(type="f", w=512, h=512, size=50000)],
    )
    attributes = {raw.types.DocumentAttributeFilename: raw.types.DocumentAttributeFilename(file_name="s.webp")}
    client = SimpleNamespace(fetch_stickers=False)
    sticker = asyncio.run(types.Sticker._parse(client, document, attributes))
    effect = FileId.decode(sticker.premium_animation.file_id)
    assert effect.file_type == FileType.THUMBNAIL
    assert effect.thumbnail_size == "f"
    assert sticker.premium_animation.file_size == 50000
