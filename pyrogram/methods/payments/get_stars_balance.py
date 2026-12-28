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

from typing import Optional, Union

import pyrogram
from pyrogram import raw


class GetStarsBalance:
    async def get_stars_balance(
        self: "pyrogram.Client",
        chat_id: Optional[Union[int, str]] = None,
        inbound: Optional[bool] = None,
        outbound: Optional[bool] = None,
        ascending: Optional[bool] = None,
        ton: Optional[bool] = None,
        subscription_id: Optional[str] = None,
        offset: Optional[str] = None,
        limit: int = 0,
    ) -> float:
        """Get the current Telegram Stars balance of the current account.

        .. include:: /_includes/usable-by/users-bots.rst

        Parameters:
            chat_id (``int`` | ``str``, *optional*):
                Unique identifier (int) or username (str) of the target chat.
                For your personal cloud (Saved Messages) you can simply use "me" or "self".

            inbound (``bool``, *optional*):
                Pass True to get only incoming transactions.

            outbound (``bool``, *optional*):
                Pass True to get only outgoing transactions.

            ascending (``bool``, *optional*):
                Pass True to get transactions in ascending order (oldest first).

            ton (``bool``, *optional*):
                Pass True to get the TON wallet balance instead of Stars.

            subscription_id (``str``, *optional*):
                Pass a subscription ID to get only transactions for that subscription.

            offset (``str``, *optional*):
                Offset of the first transaction to return, as returned by a previous call.

            limit (``int``, *optional*):
                Maximum number of transactions to fetch. Pass 0 (default) to only read the balance.

        Returns:
            ``float``: On success, the current stars balance is returned.

        Example:
            .. code-block:: python

                # Get stars balance of current account
                await app.get_stars_balance()

                # Get stars balance of a bot
                await app.get_stars_balance(chat_id="pyrogrambot")
        """
        if chat_id is None:
            peer = raw.types.InputPeerSelf()
        else:
            peer = await self.resolve_peer(chat_id)

        r = await self.invoke(
            raw.functions.payments.GetStarsTransactions(
                inbound=inbound,
                outbound=outbound,
                ascending=ascending,
                ton=ton,
                subscription_id=subscription_id or "",
                peer=peer,
                offset=offset or "",
                limit=limit
            )
        )

        return r.balance.amount + r.balance.nanos / 1e9

