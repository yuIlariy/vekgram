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
import logging
import os
from concurrent.futures import ThreadPoolExecutor
from typing import Optional, Type

from pyrogram.crypto.executor import get_crypto_executor
from .proxy import Proxy, uses_random_padding
from .transport import (
    TCP,
    TCPAbridged,
    TCPAbridgedO,
    TCPFull,
    TCPIntermediate,
    TCPIntermediateO,
    TCPPaddedIntermediate,
    TCPPaddedIntermediateO,
)
from ..session.internals import DataCenter, get_dc_address

log = logging.getLogger(__name__)

_TRANSPORTS = {
    "abridged": TCPAbridged,
    "abridged_o": TCPAbridgedO,
    "intermediate": TCPIntermediate,
    "intermediate_o": TCPIntermediateO,
    "padded": TCPPaddedIntermediate,
    "padded_o": TCPPaddedIntermediateO,
    "full": TCPFull,
}


def default_transport() -> Type[TCP]:
    """The transport used for direct DC connections.

    Official clients default to obfuscated2-wrapped padded intermediate -
    core.telegram.org/mtproto/mtproto-transports: "clients should default to
    the padded intermediate transport" - so wire bytes look random and packet
    lengths carry no plaintext signal. That is vekgram's default too;
    ``VEKGRAM_TRANSPORT`` picks another framing: ``abridged``, ``intermediate``,
    ``padded``, ``full`` or any of the ``*_o`` obfuscated2 variants.
    """
    name = os.environ.get("VEKGRAM_TRANSPORT", "padded_o").strip().lower()

    try:
        return _TRANSPORTS[name]
    except KeyError:
        raise ValueError(
            f"VEKGRAM_TRANSPORT must be one of {sorted(_TRANSPORTS)}, got {name!r}"
        )

# tdesktop's `kTestModeDcIdShift`.
#  https://github.com/telegramdesktop/tdesktop/blob/23dff657fc857c3223fa20472aa8614b9ab2c7eb/Telegram/SourceFiles/mtproto/connection_abstract.h#L29
TEST_MODE_DC_ID_SHIFT = 10000


def transport_class_for(proxy: Optional[Proxy], default: Optional[Type[TCP]] = None) -> Type[TCP]:
    """The transport a proxy's secret requires, or ``default`` when it requires none.

    ``default=None`` resolves to :func:`default_transport` (padded intermediate
    inside obfuscated2, like the official clients).
    """
    # A dd- or ee-prefixed secret asks for random padding, so the secret decides
    #  the framing and the caller does not: TDLib builds the same choice into its
    #  obfuscated transport's constructor.
    #  https://github.com/tdlib/td/blob/d1085f9cebc5a62379991ae1652673954f229c1f/td/mtproto/TcpTransport.h#L102-L103
    if uses_random_padding(proxy):
        return TCPPaddedIntermediate

    return default if default is not None else default_transport()


def protocol_dc_id(dc_id: int, test_mode: bool, media: bool) -> int:
    # Mirrors tdesktop's `SessionPrivate::getProtocolDcId()`: the media cluster
    #  is the negated dc id, test-mode servers get the shift above. Only the
    #  obfuscated2 header carries this, and the other transports address the DC
    #  by IP and never see it.
    #  https://github.com/telegramdesktop/tdesktop/blob/23dff657fc857c3223fa20472aa8614b9ab2c7eb/Telegram/SourceFiles/mtproto/session_private.cpp#L253-L265
    shifted = dc_id + (TEST_MODE_DC_ID_SHIFT if test_mode else 0)

    return -shifted if media else shifted


TRANSPORT_ERRORS = {
    404: "auth key not found",
    429: "transport flood",
    444: "invalid DC"
}


def transport_error(packet: Optional[bytes]) -> Optional[str]:
    """Describe a packet too short to be a message, or None if it is one."""
    if packet is not None and len(packet) > 4:
        return None

    if not packet or len(packet) < 4:
        return "Connection closed by the server"

    error_code = -int.from_bytes(packet, "little", signed=True)

    return "Server sent transport error: {} ({})".format(
        error_code, TRANSPORT_ERRORS.get(error_code, "unknown error")
    )


class Connection:
    MAX_CONNECTION_ATTEMPTS = 3

    TRANSPORT_ERRORS = TRANSPORT_ERRORS

    def __init__(
        self,
        dc_id: int,
        test_mode: bool,
        ipv6: bool,
        proxy: Optional[Proxy] = None,
        media: bool = False,
        protocol_factory: Optional[Type[TCP]] = None,
        crypto_executor: Optional[ThreadPoolExecutor] = None,
        loop: Optional[asyncio.AbstractEventLoop] = None,
        server_address: Optional[str] = None,
        port: Optional[int] = None
    ):
        self.dc_id = dc_id
        self.test_mode = test_mode
        self.ipv6 = ipv6
        self.proxy = proxy
        self.media = media
        # The proxy secret overrides whatever framing the caller asked for, so a
        #  proxy is the only thing a caller has to pass to reach one.
        self.protocol_factory = transport_class_for(proxy, protocol_factory)
        self.crypto_executor = crypto_executor or get_crypto_executor()

        if proxy is not None and protocol_factory is not None and self.protocol_factory is not protocol_factory:
            log.debug(
                "Proxy secret asks for random padding, so %s frames this connection",
                self.protocol_factory.__name__
            )

        if server_address and port:
            self.address = (server_address, port)
        else:
            self.address = get_dc_address(dc_id, test_mode, ipv6, media)
        self.protocol: TCP = None
        self.protocol_dc_id = protocol_dc_id(dc_id, test_mode, media)

        if isinstance(loop, asyncio.AbstractEventLoop):
            self.loop = loop
        else:
            try:
                self.loop = asyncio.get_running_loop()
            except RuntimeError:
                self.loop = asyncio.get_event_loop_policy().get_event_loop()

    async def connect(self):
        last_error = None

        for i in range(Connection.MAX_CONNECTION_ATTEMPTS):
            self.protocol = self.protocol_factory(
                self.ipv6, self.proxy, self.crypto_executor, self.loop, self.protocol_dc_id
            )

            try:
                log.info("Connecting...")
                await self.protocol.connect(self.address)
            except OSError as e:
                last_error = e
                log.warning("Unable to connect due to network issues: %s", e)
                await self.protocol.close()
                # pooled sessions reconnecting after an outage must not retry in
                # lockstep; session.py imports this module, so import lazily
                from ..session.session import flood_wait_jitter
                await asyncio.sleep(1 + flood_wait_jitter(1))
            else:
                log.info("Connected! %s DC%s%s - IPv%s",
                         "Test" if self.test_mode else "Production",
                         self.dc_id,
                         " (media)" if self.media else "",
                         "6" if self.ipv6 else "4")
                break
        else:
            log.warning("Connection failed! Trying again...")
            raise ConnectionError(
                "Connection to DC{} at {}:{}{} failed: {}".format(
                    self.dc_id, self.address[0], self.address[1], self._via_proxy(), last_error
                )
            ) from last_error

    def _via_proxy(self) -> str:
        # An obfuscated2 proxy is dialed instead of the DC address, so naming only
        #  the DC sends the reader after an address the failure never touched.
        if self.proxy is None:
            return ""

        return " via {} proxy {}:{}".format(
            self.proxy.scheme.value, self.proxy.hostname, self.proxy.port
        )

    async def close(self):
        if self.protocol is None:
            return
        async with self.protocol.lock:
            await self.protocol.close()
        log.info("Disconnected")

    async def send(self, data: bytes):
        await self.protocol.send(data)

    async def recv(self) -> Optional[bytes]:
        self.protocol.mid_message = False

        return await self.protocol.recv()
