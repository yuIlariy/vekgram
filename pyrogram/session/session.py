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
import bisect
import logging
import os
import random
import struct
import time
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha1
from io import BytesIO
from typing import Optional

from pyrogram.crypto import mtproto
from pyrogram.env import env_flag
from pyrogram.crypto.backend import warpcrypto

import pyrogram
from pyrogram import utils
from pyrogram import raw
from pyrogram.connection import Connection, transport_error
from pyrogram.connection.proxy import client_proxy_address
from pyrogram.crypto.executor import get_crypto_executor
from pyrogram.errors import (
    RPCError, InternalServerError, AuthKeyDuplicated, FloodWait, FloodPremiumWait, ServiceUnavailable,
    BadMsgNotification, SecurityCheckMismatch, PersistentTimestampOutdated
)
from pyrogram.raw.all import layer
from pyrogram.raw.core import TLObject, Message, MsgContainer, Int, FutureSalts
from .internals import MsgId, MsgFactory

log = logging.getLogger(__name__)


def _serialize_file_part(data: TLObject) -> Optional[bytes]:
    if isinstance(data, raw.functions.upload.SaveBigFilePart):
        header = struct.pack(
            "<Iqii", data.ID, data.file_id, data.file_part, data.file_total_parts
        )
    elif isinstance(data, raw.functions.upload.SaveFilePart):
        header = struct.pack("<Iqi", data.ID, data.file_id, data.file_part)
    else:
        return None

    length = len(data.bytes)

    if length > 253:
        prefix = b"\xfe" + length.to_bytes(3, "little")
        padding = -length % 4
    else:
        prefix = bytes((length,))
        padding = -(length + 1) % 4

    return b"".join((header, prefix, data.bytes, bytes(padding)))


def _pack_message(msg_id, seq_no, body, salt, session_id, auth_key, auth_key_id):
    """Pack one outgoing message, with random 12..1024 padding unless disabled."""
    if Session.MSG_PADDING:
        return mtproto.pack_message_padded(
            msg_id, seq_no, body, salt, session_id, auth_key, auth_key_id
        )

    return warpcrypto.pack_message(
        msg_id, seq_no, body, salt, session_id, auth_key, auth_key_id
    )


def flood_wait_jitter(amount: float) -> float:
    # Requests that all hit the same FLOOD_WAIT and all sleep exactly `amount`
    # re-fire as one synchronized burst, which is what invites the next flood;
    # a small random tail spreads the retries over a short window instead.
    return random.uniform(0.0, min(1.0, amount * 0.2 + 0.1))


class Result:
    def __init__(self):
        self.value = None
        self.event = asyncio.Event()


class ConnectionLost:
    pass


class Session:
    START_TIMEOUT = 2
    WAIT_TIMEOUT = 15
    MEDIA_WAIT_TIMEOUT = int(os.environ.get("VEKGRAM_MEDIA_TIMEOUT", 60))
    SLEEP_THRESHOLD = 10
    MAX_RETRIES = 10
    KEY_REJECTIONS = int(os.environ.get("VEKGRAM_KEY_REJECTIONS", 3))
    ACKS_THRESHOLD = 10
    # Keepalive every 5 s with disconnect_delay = WAIT_TIMEOUT + 10 (25 s) -
    # the proven-stable pairing, with 20 s of slack: the server only resets its
    # disconnect timer on a new ping_delay_disconnect (not on ordinary
    # traffic), so even a heavily stalled event loop cannot let the server close
    # an active connection and forget the key (the -404 auth-key loop).
    # VEKGRAM_PING_INTERVAL overrides.
    PING_INTERVAL = float(os.environ.get("VEKGRAM_PING_INTERVAL", 5))
    # A request whose pong sits behind other traffic is extended instead of
    # timing out, while packets keep arriving (tdlib SessionConnection resets
    # liveness on ANY packet; tdesktop onReceivedSome) - at most this many times
    MAX_TRAFFIC_EXTENSIONS = int(os.environ.get("VEKGRAM_MAX_TRAFFIC_EXTENSIONS", 4))
    # MTProto 2.0 allows padding every message with 12..1024 random bytes (official
    # clients do, so packet lengths carry no plaintext signal). Off by default so
    # the wire bytes are exactly the reference configuration's; VEKGRAM_MSG_PADDING=1
    # enables the random padding (the backend's minimum-alignment padding stays otherwise)
    MSG_PADDING = env_flag("VEKGRAM_MSG_PADDING", False)
    # Small control messages on non-media sessions can be coalesced into one
    # msg_container flushed after a random 5-30 ms (tdesktop coalesces the same
    # way); media/CDN sessions and big payloads bypass batching entirely. Off by
    # default so the wire bytes are exactly the reference configuration's;
    # VEKGRAM_MSG_BATCH=1 enables it
    MSG_BATCH = env_flag("VEKGRAM_MSG_BATCH", False)
    BATCH_MAX_BYTES = int(os.environ.get("VEKGRAM_BATCH_MAX_BYTES", 4096))
    BATCH_MAX_MSGS = int(os.environ.get("VEKGRAM_BATCH_MAX_MSGS", 16))
    BATCH_FLUSH_MIN_MS = float(os.environ.get("VEKGRAM_BATCH_FLUSH_MIN_MS", 5))
    BATCH_FLUSH_MAX_MS = float(os.environ.get("VEKGRAM_BATCH_FLUSH_MAX_MS", 30))
    STORED_MSG_IDS_MAX_SIZE = 1000 * 2
    MAX_SKEW_AHEAD = 30
    MAX_SKEW_BEHIND = 300
    MAX_SKEW_BREACHES = 3
    MAX_INFLIGHT_PACKETS = int(os.environ.get("VEKGRAM_MAX_INFLIGHT_PACKETS", 16))
    MAX_INFLIGHT_MEDIA = int(os.environ.get("VEKGRAM_MAX_INFLIGHT_MEDIA", 6))
    MAX_PENDING_UPDATES = int(os.environ.get("VEKGRAM_MAX_PENDING_UPDATES", 256))
    INLINE_CRYPTO_MAX = int(os.environ.get("VEKGRAM_INLINE_CRYPTO_MAX", 32 * 1024))

    # A new pool of salts is asked for when the pool is empty or the salt in use has
    #  under a minute left, and never more often than once a minute. Thresholds and
    #  count are TDLib's:
    #  https://github.com/tdlib/td/blob/d1085f9cebc5a62379991ae1652673954f229c1f/td/mtproto/AuthData.h#L233-L245
    FUTURE_SALTS_COUNT = int(os.environ.get("VEKGRAM_FUTURE_SALTS_COUNT", 64))
    FUTURE_SALTS_THRESHOLD = int(os.environ.get("VEKGRAM_FUTURE_SALTS_THRESHOLD", 60))
    FUTURE_SALTS_INTERVAL = int(os.environ.get("VEKGRAM_FUTURE_SALTS_INTERVAL", 60))

    TRANSPORT_ERRORS = Connection.TRANSPORT_ERRORS

    def __init__(
        self,
        client: "pyrogram.Client",
        dc_id: int,
        auth_key: bytes,
        test_mode: bool,
        is_media: bool = False,
        is_cdn: bool = False,
        server_address: Optional[str] = None,
        port: Optional[int] = None,
        crypto_executor: Optional[ThreadPoolExecutor] = None
    ):
        self.client = client
        self.dc_id = dc_id
        self.auth_key = auth_key
        self.test_mode = test_mode
        self.is_media = is_media
        self.is_cdn = is_cdn
        self.server_address = server_address
        self.port = port
        self.crypto_executor = crypto_executor or get_crypto_executor()

        self.connection = None

        self.auth_key_id = sha1(auth_key).digest()[-8:]

        self.session_id = os.urandom(8)
        self.msg_factory = MsgFactory()

        self.salt = 0

        # A salt is retired every so often and a session holding a single one is
        #  rejected once it is: https://core.telegram.org/mtproto/description
        #  The pool keeps the salts that follow it as (valid_since, valid_until, salt)
        #  on the monotonic clock, so neither the local clock nor a resynced MTProto
        #  time offset can move the switch-over.
        self._salt_valid_until = 0.0
        self._future_salts: list = []
        self._future_salts_requested_at = None

        self.pending_acks = set()

        self.results = {}

        self.stored_msg_ids = []

        self._handler_lock = asyncio.Lock()
        self._packet_tasks = set()
        self._packet_semaphore = asyncio.Semaphore(Session.MAX_INFLIGHT_PACKETS)
        self._update_semaphore = asyncio.Semaphore(32)
        self._pending_updates = 0
        self._dropped_updates = 0
        self._flood_until = 0.0
        self._flood_gate = asyncio.Lock()
        self._flood_warned = False
        # identical small queries in flight at once share one task (S6 coalescing)
        self._inflight = {}
        # pending container batch for small non-media messages (S7 batching)
        self._batch_buf = []
        self._batch_lock = asyncio.Lock()
        self._batch_flush_task = None
        self._last_wire_send = 0.0
        self._backoff_until = 0.0
        self._backoff_gate = asyncio.Lock()
        self._backoff_warned = False
        self._invoke_semaphore = (
            asyncio.Semaphore(Session.MAX_INFLIGHT_MEDIA) if is_media else None
        )

        self.ping_task = None
        self.ping_task_event = asyncio.Event()

        self.recv_task = None

        self._restart_lock = asyncio.Lock()
        self._restart_done = asyncio.Event()
        self._restart_done.set()

        self._skew_breaches = 0
        self._msg_id_floor = 0
        self._teardown_started = False
        self._key_rejections = 0

        self.is_started = asyncio.Event()
        self._start_exc = None
        self._start_active = False
        self._start_completed = asyncio.Event()
        self._stopping = False
        self._closed = False

        try:
            self.loop = asyncio.get_running_loop()
        except RuntimeError:
            self.loop = asyncio.get_event_loop_policy().get_event_loop()

        self.last_packet_received = 0.0
        self.last_used = time.monotonic()

    def _adopt_running_loop(self):
        """Move the session onto the running loop, ready to be started there.

        A client started on one ``asyncio.run`` and called on the next finds this
        session's tasks and socket on a loop that is gone, and its locks, events
        and semaphores bound to it. Everything loop-bound is made anew and the
        session is marked not started, so the next request restarts it here
        instead of timing out against a connection nobody reads.
        """
        self.loop = asyncio.get_running_loop()

        self._handler_lock = asyncio.Lock()
        self._packet_semaphore = asyncio.Semaphore(Session.MAX_INFLIGHT_PACKETS)
        self._update_semaphore = asyncio.Semaphore(32)
        self._pending_updates = 0

        if self._invoke_semaphore is not None:
            self._invoke_semaphore = asyncio.Semaphore(Session.MAX_INFLIGHT_MEDIA)

        self.ping_task_event = asyncio.Event()

        self._restart_lock = asyncio.Lock()
        self._restart_done = asyncio.Event()
        self._restart_done.set()

        self.is_started = asyncio.Event()
        self._start_active = False
        self._start_completed = asyncio.Event()

    async def start(self, max_attempts: Optional[int] = None):
        if self.loop is not asyncio.get_running_loop():
            self._adopt_running_loop()

        self._stopping = False
        self._start_exc = None
        self._start_active = True
        self._start_completed.clear()
        attempt = 0
        try:
            while True:
                attempt += 1

                if self._closed:
                    return

                self._stopping = False
                self._teardown_started = False
                self._skew_breaches = 0
                self._msg_id_floor = 0
                self.connection = self.client.connection_factory(
                    self.dc_id,
                    self.test_mode,
                    self.client.ipv6,
                    self.client.proxy,
                    self.is_media,
                    protocol_factory=self.client.protocol_factory,
                    crypto_executor=self.crypto_executor,
                    loop=self.loop,
                    server_address=self.server_address,
                    port=self.port,
                )

                handshake_timeout = min(self.START_TIMEOUT * attempt, self.WAIT_TIMEOUT)

                try:
                    await self.connection.connect()

                    self.recv_task = asyncio.create_task(self.recv_worker())

                    await self.send(raw.functions.Ping(ping_id=0), timeout=handshake_timeout)

                    # Telegram wants to know which proxy a client sits behind.
                    proxy_address = client_proxy_address(self.client.proxy)
                    client_proxy = None

                    if proxy_address is not None:
                        client_proxy = raw.types.InputClientProxy(
                            address=proxy_address.hostname,
                            port=proxy_address.port
                        )

                    if not self.is_cdn:
                        await self.send(
                            raw.functions.InvokeWithLayer(
                                layer=layer,
                                query=raw.functions.InitConnection(
                                    api_id=await self.client.storage.api_id(),
                                    app_version=self.client.app_version,
                                    device_model=self.client.device_model,
                                    system_version=self.client.system_version,
                                    system_lang_code=self.client.lang_code,
                                    lang_code=self.client.lang_code,
                                    lang_pack="",
                                    query=raw.functions.help.GetConfig(),
                                    params=(
                                        utils.obj_to_jsonvalue(self.client.init_connection_params)
                                        if self.client.init_connection_params
                                        else None
                                    ),
                                    proxy=client_proxy,
                                )
                            ),
                            timeout=handshake_timeout
                        )

                    self.ping_task = asyncio.create_task(self.ping_worker())

                    log.info("Session initialized: Layer %s", layer)
                    log.info("Device: %s - %s", self.client.device_model, self.client.app_version)
                    log.info("System: %s (%s)", self.client.system_version, self.client.lang_code)
                except AuthKeyDuplicated as e:
                    self._start_exc = e
                    await self._stop()
                    raise e
                except (FloodWait, FloodPremiumWait) as e:
                    await self._stop()

                    if self._closed:
                        return

                    if max_attempts is not None and attempt >= max_attempts:
                        self._start_exc = e
                        raise

                    backoff = min(e.value, 30)
                    # an unbounded start logs its way through an outage; at debug
                    # only, a client that cannot reach Telegram looks hung
                    (log.warning if attempt >= 3 else log.debug)(
                        "Session start attempt %d flood-limited, retrying in %ss",
                        attempt, backoff
                    )
                    # sessions created as a pool all flood on the same attempt;
                    # jitter keeps them from retrying in lockstep
                    await asyncio.sleep(backoff + flood_wait_jitter(backoff))
                except (InternalServerError, ServiceUnavailable, TimeoutError, OSError) as e:
                    await self._stop()

                    if self._closed:
                        return

                    if max_attempts is not None and attempt >= max_attempts:
                        self._start_exc = e
                        raise

                    backoff = min(2 ** (attempt - 1), 30)
                    (log.warning if attempt >= 3 else log.debug)(
                        "Session start attempt %d failed, retrying in %ss: %s",
                        attempt, backoff, str(e) or type(e).__name__
                    )
                    await asyncio.sleep(backoff + flood_wait_jitter(backoff))
                except BadMsgNotification as e:
                    # a non-resendable bad-msg notification (bad container, message
                    # too old, ...) is a protocol-level failure: stop, do not
                    # restart-loop on it. A resendable one (wrong msg_id/msg_seqno)
                    # is handled like a lost connection: sync the clock, restart.
                    if e.code not in BadMsgNotification.RESENDABLE_CODES:
                        self._start_exc = e
                        await self._stop()
                        raise e
                    await self._stop()

                    if self._closed:
                        return

                    if max_attempts is not None and attempt >= max_attempts:
                        self._start_exc = e
                        raise

                    backoff = min(2 ** (attempt - 1), 30)
                    log.info("Restarting session due to - %s - %s", e.__class__.__name__, e)
                    await asyncio.sleep(backoff + flood_wait_jitter(backoff))
                except RPCError as e:
                    self._start_exc = e
                    await self._stop()
                    raise
                except (Exception, asyncio.CancelledError) as e:
                    self._start_exc = e
                    await self._stop()
                    raise e
                else:
                    break

            if self._closed:
                await self._stop()
                return

            self.is_started.set()

            log.info("Session started")
        finally:
            self._start_active = False
            self._start_completed.set()

        if self is self.client.session and callable(self.client.connect_handler):
            try:
                await self.client.connect_handler(self.client, self)
            except (Exception, asyncio.CancelledError) as e:
                log.exception(e)

    async def stop(self):
        self._closed = True

        await self._stop()

    async def _stop(self):
        self.is_started.clear()
        self._stopping = True

        self.ping_task_event.set()

        # tasks a session started on a loop that has since gone (a client stopped on
        # a later asyncio.run) cannot be awaited from this one; they are dropped
        if self.ping_task is not None and not utils.left_on_another_loop(self.ping_task):
            try:
                await self.ping_task
            except (Exception, asyncio.CancelledError):
                pass

        self.ping_task_event.clear()

        if (
            self.recv_task
            and self.recv_task is not asyncio.current_task()
            and not utils.left_on_another_loop(self.recv_task)
        ):
            self.recv_task.cancel()
            try:
                await self.recv_task
            except (Exception, asyncio.CancelledError):
                pass

        packet_tasks = [task for task in self._packet_tasks if not utils.left_on_another_loop(task)]

        for task in packet_tasks:
            task.cancel()
        if self._packet_tasks:
            await asyncio.gather(*packet_tasks, return_exceptions=True)
            self._packet_tasks.clear()

        self.stored_msg_ids.clear()
        self._msg_id_floor = 0
        self._flood_until = 0.0
        self._flood_warned = False
        self._backoff_until = 0.0
        self._backoff_warned = False
        self._inflight = {}
        self._batch_buf = []
        self._batch_flush_task = None

        if self.connection:
            await self.connection.close()

        self._fail_pending()

        if self is self.client.session and callable(self.client.disconnect_handler):
            try:
                await self.client.disconnect_handler(self.client)
            except (Exception, asyncio.CancelledError) as e:
                log.exception(e)

        log.info("Session stopped")

    def _fail_pending(self, value=ConnectionLost):
        # a still-buffered container batch must fail its waiters too
        for m, _ in self._batch_buf:
            r = self.results.get(m.msg_id)
            if r is not None and r.value is None:
                r.value = value
                r.event.set()

        self._batch_buf = []

        for result in self.results.values():
            if result.value is None:
                result.value = value
            result.event.set()

    @property
    def auth_key_rejected(self) -> bool:
        # transport error -404 means the datacentre forgot this auth key; after
        # KEY_REJECTIONS refusals in a row the key is dead and the session (plus
        # every cached session for that DC sharing the key) must be replaced
        return self._key_rejections >= self.KEY_REJECTIONS

    @property
    def is_restarting(self) -> bool:
        return self._restart_lock.locked() or self._start_active

    async def restart(self):
        if self._closed:
            return

        if self._restart_lock.locked():
            await self._restart_done.wait()
            return
        async with self._restart_lock:
            self._restart_done.clear()
            try:
                await self._stop()

                if self._closed:
                    return

                if getattr(self.client.storage, "conn", True) is None:
                    await self.client.storage.open()
                await self.start(max_attempts=self.MAX_RETRIES)
            finally:
                self._restart_done.set()

    async def _teardown(self, reason: str):
        if self._teardown_started:
            return

        self._teardown_started = True

        log.warning("Discarding packet and closing connection: %s", reason)

        utils.run_in_background(self._safe_restart())

    async def handle_packet(self, packet):
        try:
            # a thread hand-off costs a flat ~110us; a packet this size costs
            # single-digit microseconds to decrypt, so below the threshold the
            # executor is pure overhead. Above it a transfer part would stall the
            # loop for milliseconds, which is what the pool is for.
            if len(packet) <= Session.INLINE_CRYPTO_MAX:
                msg_id, seq_no, length, body_bytes, total_len = warpcrypto.unpack_message(
                    packet,
                    self.session_id,
                    self.auth_key,
                    self.auth_key_id
                )
            else:
                msg_id, seq_no, length, body_bytes, total_len = await asyncio.get_running_loop().run_in_executor(
                    self.connection.protocol.crypto_executor,
                    warpcrypto.unpack_message,
                    packet,
                    self.session_id,
                    self.auth_key,
                    self.auth_key_id
                )
        except Exception as e:
            log.warning("Failed to decrypt packet: %s %s", type(e).__name__, e)
            return

        self.last_packet_received = time.monotonic()

        if self._teardown_started:
            return

        try:
            # https://core.telegram.org/mtproto/security_guidelines#checking-message-length
            padding_len = total_len - 16 - length
            SecurityCheckMismatch.check(12 <= padding_len <= 1024, "12 <= len(padding) <= 1024")
            SecurityCheckMismatch.check(total_len % 4 == 0, "len(data) % 4 == 0")

            # https://core.telegram.org/mtproto/security_guidelines#checking-msg-id
            SecurityCheckMismatch.check(msg_id % 2 != 0, "message.msg_id % 2 != 0")
        except SecurityCheckMismatch as e:
            await self._teardown(str(e))
            return

        body = TLObject.read(BytesIO(body_bytes))
        message = Message(body, msg_id, seq_no, length)

        messages = (
            message.body.messages
            if isinstance(message.body, MsgContainer)
            else [message]
        )

        log.debug("Received: %s", message)

        for msg in messages:
            is_bad_notification = isinstance(
                msg.body, (raw.types.BadMsgNotification, raw.types.BadServerSalt)
            )

            if isinstance(msg.body, raw.types.BadServerSalt):
                self._set_salt(msg.body.new_server_salt)

            # clock codes (msg_id too low/high): the client clock is off, so sync
            # it from the notification's msg_id and let the resend pick a fresh
            # identity (kurigram #577 / tdlib SessionConnection.cpp)
            rejected = (
                isinstance(msg.body, raw.types.BadMsgNotification)
                and msg.body.error_code in BadMsgNotification.CLOCK_CODES
            )

            # one lock section per message instead of two: the ack bookkeeping
            # rides along with the replay-window bookkeeping
            async with self._handler_lock:
                if msg.seq_no % 2 != 0 and msg.msg_id not in self.pending_acks:
                    self.pending_acks.add(msg.msg_id)

                if rejected or not self.stored_msg_ids:
                    MsgId.sync(msg.msg_id, rejected)

                if len(self.stored_msg_ids) > Session.STORED_MSG_IDS_MAX_SIZE:
                    cut = Session.STORED_MSG_IDS_MAX_SIZE // 2
                    self._msg_id_floor = self.stored_msg_ids[cut - 1]
                    del self.stored_msg_ids[:cut]

                replayed = None
                skew = None

                if self.stored_msg_ids:
                    if msg.msg_id <= self._msg_id_floor:
                        replayed = "The msg_id is below the replay window"
                    else:
                        index = bisect.bisect_left(self.stored_msg_ids, msg.msg_id)

                        if index < len(self.stored_msg_ids) and self.stored_msg_ids[index] == msg.msg_id:
                            replayed = "The msg_id is equal to any of the stored values"

                    if replayed is None and not is_bad_notification:
                        time_diff = (msg.msg_id >> 32) - MsgId.now()

                        if time_diff > Session.MAX_SKEW_AHEAD or time_diff < -Session.MAX_SKEW_BEHIND:
                            skew = time_diff

                if replayed is not None:
                    log.debug("Discarding message: %s", replayed)
                    continue

                if skew is not None:
                    self._skew_breaches += 1

                    log.debug(
                        "Discarding message %ss out of step (%s/%s)",
                        int(skew), self._skew_breaches, Session.MAX_SKEW_BREACHES
                    )

                    if self._skew_breaches >= Session.MAX_SKEW_BREACHES:
                        self._skew_breaches = 0
                        MsgId.sync(msg.msg_id)

                        log.warning(
                            "Client clock is %ss out of step with the server; "
                            "time offset resynchronised to %.1fs",
                            int(skew), MsgId.time_offset
                        )

                    continue

                self._skew_breaches = 0
                bisect.insort(self.stored_msg_ids, msg.msg_id)

            if isinstance(msg.body, (raw.types.MsgDetailedInfo, raw.types.MsgNewDetailedInfo)):
                self.pending_acks.add(msg.body.answer_msg_id)
                continue

            if isinstance(msg.body, raw.types.NewSessionCreated):
                self._set_salt(msg.body.server_salt)

                if self.client is not None and self is self.client.session:
                    self.client._catch_up_after_new_session()

                continue

            msg_id = None

            if is_bad_notification:
                msg_id = msg.body.bad_msg_id
            elif isinstance(msg.body, (FutureSalts, raw.types.RpcResult)):
                msg_id = msg.body.req_msg_id
            elif isinstance(msg.body, raw.types.Pong):
                msg_id = msg.body.msg_id
            else:
                if self.client is not None:
                    self._schedule_update(msg.body)

            if msg_id in self.results:
                self.results[msg_id].value = getattr(msg.body, "result", msg.body)
                self.results[msg_id].event.set()

        async with self._handler_lock:
            ack_ids = None
            if len(self.pending_acks) >= self.ACKS_THRESHOLD:
                ack_ids = list(self.pending_acks)
                self.pending_acks.clear()

        if ack_ids:
            log.debug("Sending %s acks", len(ack_ids))

            try:
                try:
                    await self.send(raw.types.MsgsAck(msg_ids=ack_ids), False)
                except OSError:
                    # Still owed: keep them for the next flush
                    async with self._handler_lock:
                        self.pending_acks.update(ack_ids)
            except OSError:
                pass

    @property
    def ping_disconnect_delay(self) -> int:
        # The server closes the connection disconnect_delay seconds after the
        # last ping_delay_disconnect unless a new one arrives
        # (core.telegram.org/mtproto/service_messages). Keep the classic
        # WAIT_TIMEOUT + 10 (25 s): always far above the 5 s ping cadence, so the
        # server never closes a live connection even if a ping is late.
        return self.WAIT_TIMEOUT + 10

    async def ping_worker(self):
        log.info("PingTask started")

        while True:
            try:
                # ping on every cadence, exactly: the server's disconnect timer
                # only resets on a new ping, so a late ping is a risk, never a
                # skip - whatever the traffic looks like
                await asyncio.wait_for(self.ping_task_event.wait(), self.PING_INTERVAL)
            except asyncio.TimeoutError:
                pass
            else:
                break

            try:
                # The server-side disconnect timer is only reset by a new
                # ping_delay_disconnect, not by ordinary traffic, so the ping
                # goes out on every cadence even while the link is busy -
                # official clients do exactly this (gotd's pingLoop sends on
                # an interval unconditionally; tdlib's Ping actor likewise).
                # Skipping it on a busy link let the server close an active
                # connection mid-transfer 25 s after the last ping.
                if getattr(self.client, "wire_profile", None) is not None:
                    self.client.wire_profile.record_ping()

                await self.send(
                    raw.functions.PingDelayDisconnect(
                        ping_id=0, disconnect_delay=self.ping_disconnect_delay
                    ), False
                )

                await self.flush_acks()
            except (OSError, TimeoutError, RPCError):
                pass

            if self.ping_task_event.is_set():
                break

            try:
                await self._update_future_salts()
            # Only logged: the salt in use still has a minute left, and a
            #  BadServerSalt recovers the session anyway.
            except (OSError, RPCError, BadMsgNotification) as e:
                log.info("Could not get future salts: %s: %s", type(e).__name__, e)

        log.info("PingTask stopped")

    def _set_salt(self, salt: int):
        """Take a salt the server handed out directly.

        The server only does so when the salt the session holds is not the one it
        expects, so the pool that salt came from is dropped and asked for again.
        """
        self.salt = salt
        self._salt_valid_until = 0.0
        self._future_salts.clear()

    def _current_salt(self) -> int:
        """Get the salt to pack with, moving on to the pooled ones that are due"""
        if self._future_salts:
            now = time.monotonic()

            while self._future_salts and self._future_salts[0][0] <= now:
                _, self._salt_valid_until, self.salt = self._future_salts.pop(0)

        return self.salt

    def _future_salts_due(self) -> bool:
        now = time.monotonic()

        if (
            self._future_salts_requested_at is not None
            and now - self._future_salts_requested_at < self.FUTURE_SALTS_INTERVAL
        ):
            return False

        # Promote first, so the deadline checked is the one of the salt in use.
        self._current_salt()

        return (
            not self._future_salts
            or self._salt_valid_until - now <= self.FUTURE_SALTS_THRESHOLD
        )

    async def _update_future_salts(self):
        if not self._future_salts_due():
            return

        self._future_salts_requested_at = time.monotonic()

        # START_TIMEOUT rather than WAIT_TIMEOUT: stop() waits on the ping task, and
        #  an answer that never comes is simply asked for again a minute later.
        answer = await self.send(
            raw.functions.GetFutureSalts(num=self.FUTURE_SALTS_COUNT),
            timeout=self.START_TIMEOUT
        )

        # Anything else must not end the ping task: the pool is asked for again later.
        if not isinstance(answer, FutureSalts):
            log.info("Could not get future salts: unexpected answer %s", type(answer).__name__)
            return

        # The answer's `now` is the server's clock: each salt is placed relative to
        #  it, so a local clock or time offset that is off does not shift them.
        received_at = time.monotonic()

        self._future_salts = sorted(
            (
                received_at + salt.valid_since - answer.now,
                received_at + salt.valid_until - answer.now,
                salt.salt
            )
            for salt in answer.salts
        )

        self._current_salt()

    async def flush_acks(self):
        """Send whatever acks are owed, however few.

        handle_packet only flushes once ACKS_THRESHOLD of them pile up, so a link
        that goes quiet below that mark leaves them owed - and the server keeps
        re-delivering the updates they belong to for as long as the client runs.
        """
        async with self._handler_lock:
            if not self.pending_acks:
                return

            ack_ids = list(self.pending_acks)
            self.pending_acks.clear()

        log.debug("Sending %s acks", len(ack_ids))

        try:
            await self.send(raw.types.MsgsAck(msg_ids=ack_ids), False)
        except BaseException:
            # Still owed: keep them for the next flush
            async with self._handler_lock:
                self.pending_acks.update(ack_ids)
            raise

    def _schedule_update(self, body):
        if self._pending_updates >= Session.MAX_PENDING_UPDATES:
            self._dropped_updates += 1

            if self._dropped_updates == 1:
                log.warning(
                    "Dropping %s: %s update batches are already waiting for handlers, "
                    "handlers cannot keep up with the update rate. Consider raising "
                    "`workers` or moving slow work off the handler.",
                    type(body).__name__, self._pending_updates
                )

            return

        task = utils.run_in_background(self._run_update(body))
        self._pending_updates += 1
        task.add_done_callback(self._update_done)

    def _update_done(self, task):
        self._pending_updates -= 1

        if not task.cancelled():
            error = task.exception()
            if error is not None:
                log.error(
                    "Error handling update batch",
                    exc_info=(type(error), error, error.__traceback__),
                )

        if self._dropped_updates and self._pending_updates <= Session.MAX_PENDING_UPDATES // 2:
            log.warning("Dropped %s update batches while handlers were busy", self._dropped_updates)
            self._dropped_updates = 0

    async def _run_update(self, body):
        async with self._update_semaphore:
            await self.client.handle_updates(body)

    async def _handle_packet_wrapper(self, packet):
        task = asyncio.current_task()
        self._packet_tasks.add(task)
        try:
            await self.handle_packet(packet)
        except asyncio.CancelledError:
            pass
        except Exception:
            log.exception("Error handling packet")
        finally:
            self._packet_tasks.discard(task)

    async def recv_worker(self):
        log.info("NetworkTask started")

        while True:
            try:
                packet = await self.connection.recv()
            except TimeoutError:
                log.debug("Socket read timed out, continuing")
                continue
            except Exception as e:
                if self._teardown_started or self._stopping:
                    log.debug("Receive loop ending after a deliberate teardown")
                else:
                    log.exception("Error receiving packet")

                self._fail_pending(ConnectionResetError(str(e) or type(e).__name__))

                if self.is_started.is_set():
                    await self._reconnect_delay()
                    await self._safe_restart()
                break

            reason = transport_error(packet)

            if reason is None:
                self._key_rejections = 0
            elif packet and len(packet) >= 4 and int.from_bytes(packet, "little", signed=True) == -404:
                self._key_rejections += 1

            if reason is not None:
                log.warning(reason)

                self._fail_pending(ConnectionResetError(reason))

                if self.is_started.is_set():
                    await self._reconnect_delay()
                    await self._safe_restart()

                break

            if self._stopping:
                continue

            if len(packet) <= Session.INLINE_CRYPTO_MAX:
                # small packets (updates, acks, pongs) decrypt and parse in
                # microseconds; spawning a task per packet is pure churn at
                # update rates, so only big (media) packets take the
                # semaphore + task path
                try:
                    await self.handle_packet(packet)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    log.exception("Error handling packet")
                continue

            await self._packet_semaphore.acquire()

            if self._stopping:
                self._packet_semaphore.release()
                break

            task = asyncio.create_task(self._handle_packet_wrapper(packet))
            # the semaphore it took, not whatever the session holds when it ends
            task.add_done_callback(lambda _, slots=self._packet_semaphore: slots.release())

        log.info("NetworkTask stopped")

    async def _safe_restart(self):
        try:
            await self.restart()
        except (Exception, asyncio.CancelledError) as e:
            log.error("Session restart failed: %s", e)

    async def _reconnect_delay(self):
        # An unexpected close (server-side idle timeout, reset, transport
        # error) must not be answered with an instant new connection: give
        # the server a short, jittered breath. Bounded, so recovery stays fast;
        # randomized, so pooled sessions reconnecting after an outage do not
        # line up into a reconnect storm. Skipped entirely during a deliberate
        # teardown/stop.
        if self._teardown_started or self._stopping:
            return

        delay = random.uniform(0.5, 2.0)
        log.info("Connection lost; reconnecting in %.1fs", delay)
        await asyncio.sleep(delay)

    def _record_wire(self, size: int) -> None:
        wp = getattr(self.client, "wire_profile", None)

        if wp is None:
            return

        now = time.monotonic()

        if self._last_wire_send:
            wp.record_gap(now - self._last_wire_send)

        self._last_wire_send = now
        wp.record_packet(size)

    def _batchable(self, data: TLObject, serialized: bytes) -> bool:
        """Whether this message may join the pending container batch.

        Media/CDN sessions carry bulk parts and bypass coalescing (tdesktop
        does the same for file-transfer connections); anything big goes out
        on its own immediately. Keepalives never batch either: the server's
        disconnect timer only resets on a ping_delay_disconnect of its own,
        so a ping must not wait in a container for the next flush. The
        handshake before the session is started never batches either: the
        startup queries (ping, initConnection/getConfig) are latency-critical
        and have no siblings to coalesce with, so waiting for the flush timer
        would only add 5-30 ms to every session load.
        """
        if not Session.MSG_BATCH:
            return False

        if not self.is_started.is_set():
            return False

        if self.is_media or self.is_cdn:
            return False

        if isinstance(data, (raw.functions.Ping, raw.functions.PingDelayDisconnect)):
            return False

        return len(serialized) <= Session.BATCH_MAX_BYTES

    async def _flush_batch_later(self, delay: float) -> None:
        await asyncio.sleep(delay)
        await self._flush_batch()

    async def _flush_batch(self) -> None:
        """Send the pending container batch as one msg_container message.

        A failed flush pushes the error into every buffered result, so each
        waiter sees it exactly as if its own send had failed.
        """
        async with self._batch_lock:
            batch = self._batch_buf
            self._batch_buf = []
            self._batch_flush_task = None

        if not batch:
            return

        # msg_id is assigned before the batch lock is taken, so concurrent sends
        # can buffer out of order; a container must list its messages in msg_id
        # order - the server flags a lower msg_id arriving after a higher one
        # as bad_msg_notification 16 ("msg_id too low")
        batch.sort(key=lambda item: item[0].msg_id)
        container = MsgContainer([m for m, _ in batch])
        serialized = container.write()

        try:
            outer = self.msg_factory(container, len(serialized))

            if len(serialized) <= Session.INLINE_CRYPTO_MAX:
                payload = _pack_message(
                    outer.msg_id, outer.seq_no, serialized,
                    self._current_salt(), self.session_id, self.auth_key, self.auth_key_id,
                )
            else:
                payload = await asyncio.get_running_loop().run_in_executor(
                    self.connection.protocol.crypto_executor,
                    _pack_message, outer.msg_id, outer.seq_no, serialized,
                    self._current_salt(), self.session_id, self.auth_key, self.auth_key_id,
                )

            self._record_wire(len(payload))

            await asyncio.wait_for(
                self.connection.send(payload), timeout=self.WAIT_TIMEOUT
            )
        except BaseException as e:
            for m, _ in batch:
                r = self.results.get(m.msg_id)
                if r is not None:
                    r.value = e
                    r.event.set()

    async def send(self, data: TLObject, wait_response: bool = True, timeout: float = WAIT_TIMEOUT,
                   retry: int = 0):
        if self.connection is None or self.connection.protocol is None:
            raise OSError("Connection is not established")

        serialized = _serialize_file_part(data)
        if serialized is None:
            serialized = data.write()

        message = self.msg_factory(data, len(serialized))
        msg_id = message.msg_id

        if wait_response:
            self.results[msg_id] = Result()

        log.debug("Sent: %s", message)

        delivered = False

        if self._batchable(data, serialized):
            # buffer into the pending container; flushed within 5-30 ms by the
            # timer task, immediately when the buffer is full, or before the next
            # non-batchable message (ordering)
            async with self._batch_lock:
                self._batch_buf.append((message, serialized))
                full = (
                    len(self._batch_buf) >= Session.BATCH_MAX_MSGS
                    or sum(len(s) for _, s in self._batch_buf) >= 4 * Session.BATCH_MAX_BYTES
                )

                if not full and (self._batch_flush_task is None or self._batch_flush_task.done()):
                    delay = random.uniform(Session.BATCH_FLUSH_MIN_MS, Session.BATCH_FLUSH_MAX_MS) / 1000
                    self._batch_flush_task = asyncio.ensure_future(self._flush_batch_later(delay))

            if full:
                await self._flush_batch()

            delivered = True
        else:
            # a big/media message goes out directly; anything still buffered
            # must go first to preserve order
            if self._batch_buf:
                await self._flush_batch()

            try:
                if len(serialized) <= Session.INLINE_CRYPTO_MAX:
                    payload = _pack_message(
                        message.msg_id,
                        message.seq_no,
                        serialized,
                        self._current_salt(),
                        self.session_id,
                        self.auth_key,
                        self.auth_key_id
                    )
                else:
                    payload = await asyncio.get_running_loop().run_in_executor(
                        self.connection.protocol.crypto_executor,
                        _pack_message,
                        message.msg_id,
                        message.seq_no,
                        serialized,
                        self._current_salt(),
                        self.session_id,
                        self.auth_key,
                        self.auth_key_id
                    )

                self._record_wire(len(payload))

                try:
                    await asyncio.wait_for(self.connection.send(payload), timeout=timeout or self.WAIT_TIMEOUT)
                except asyncio.TimeoutError:
                    raise TimeoutError("Request send timed out")

                delivered = True
            finally:
                if wait_response and not delivered:
                    self.results.pop(msg_id, None)

        if wait_response:
            try:
                try:
                    # TDLib/Telegram Android semantics: a response queued behind
                    # other packets must not time out while the link still delivers
                    # (gotd/td#1861, tdesktop onReceivedSome) - extend the deadline
                    # once per burst of received packets, capped
                    mark = self.last_packet_received
                    deadline = time.monotonic() + timeout
                    extensions = 0

                    while True:
                        remaining = deadline - time.monotonic()

                        if remaining <= 0:
                            break

                        try:
                            await asyncio.wait_for(self.results[msg_id].event.wait(), remaining)
                            break
                        except asyncio.TimeoutError:
                            if (
                                self.last_packet_received > mark
                                and extensions < Session.MAX_TRAFFIC_EXTENSIONS
                            ):
                                mark = self.last_packet_received
                                extensions += 1
                                deadline = time.monotonic() + timeout
                            else:
                                break
                except asyncio.TimeoutError:
                    pass
            finally:
                result = self.results.pop(msg_id, None)
                result = result.value if result is not None else None

            if result is ConnectionLost:
                raise ConnectionResetError("Connection lost while awaiting a response")

            if isinstance(result, BaseException):
                raise ConnectionResetError(str(result))

            if result is None:
                raise TimeoutError("Request timed out")

            if isinstance(result, raw.types.RpcError):
                if isinstance(data, (raw.functions.InvokeWithoutUpdates, raw.functions.InvokeWithTakeout)):
                    data = data.query

                RPCError.raise_it(result, type(data))

            if isinstance(result, raw.types.BadMsgNotification):
                # only wrong msg_id/msg_seqno (16/17/32/33) are safe to resend under
                # a new identity; the other codes are not - resending them just
                # collects another notification (kurigram #577, tdlib SessionConnection)
                if retry > 1 or result.error_code not in BadMsgNotification.RESENDABLE_CODES:
                    raise BadMsgNotification(result.error_code)
                return await self.send(data, wait_response, timeout, retry + 1)

            if isinstance(result, raw.types.BadServerSalt):
                if retry > 3:
                    raise BadMsgNotification(result.error_code)
                # handle_packet has already taken the new salt, so this only re-sends.
                return await self.send(data, wait_response, timeout, retry + 1)

            return result

    async def _wait_started(self):
        if self._start_active:
            await self._start_completed.wait()

        if self._closed:
            raise ConnectionError("Session is stopped")

        if not self.is_started.is_set():
            await self.restart()

        if not self.is_started.is_set() and self._start_exc is not None:
            raise self._start_exc

    async def invoke(
        self,
        query: TLObject,
        retries: int = MAX_RETRIES,
        timeout: float = WAIT_TIMEOUT,
        sleep_threshold: float = SLEEP_THRESHOLD
    ):
        self.last_used = time.monotonic()

        if self.loop is not asyncio.get_running_loop() and not self._closed:
            self._adopt_running_loop()

        key = self._inflight_key(query)

        if key is not None:
            existing = self._inflight.get(key)

            if existing is not None and not existing.done():
                # the identical query is already in flight on this session: await
                # it instead of firing a duplicate at a possibly flooded method
                return await asyncio.shield(existing)

            task = asyncio.ensure_future(self._invoke_locked(query, retries, timeout, sleep_threshold))
            self._inflight[key] = task

            try:
                return await asyncio.shield(task)
            finally:
                self._inflight_pop(key, task)

        return await self._invoke_locked(query, retries, timeout, sleep_threshold)

    def _inflight_pop(self, key, task) -> None:
        # only drop our own entry: a later caller may already have stored a
        # fresh task under the same key while this one was finishing
        if self._inflight.get(key) is task:
            self._inflight.pop(key, None)

    def _inflight_key(self, query):
        """Coalescing key for identical in-flight queries, or None to skip.

        Media/CDN sessions and every ``upload.*`` call never coalesce: a GetFile
        part is unique per offset and one shared answer must not stand in for
        two workers (wzgram parity on the transfer path). Big payloads are
        never alike, so only small idempotent queries on the main session
        coalesce.
        """
        if self.is_media or self.is_cdn:
            return None

        if isinstance(query, (raw.functions.InvokeWithoutUpdates,
                              raw.functions.InvokeWithTakeout,
                              raw.functions.InvokeWithReCaptcha)):
            inner = query.query
        else:
            inner = query

        if "upload" in inner.QUALNAME.split("."):
            return None

        try:
            body = inner.write()
        except Exception:
            return None

        if len(body) > 4096:
            return None

        return (inner.QUALNAME, bytes(body))

    async def _invoke_locked(self, query, retries, timeout, sleep_threshold):
        if self._invoke_semaphore is None:
            return await self._invoke(query, retries, timeout, sleep_threshold)

        async with self._invoke_semaphore:
            return await self._invoke(query, retries, timeout, sleep_threshold)

    async def _invoke(
        self,
        query: TLObject,
        retries: int,
        timeout: float,
        sleep_threshold: float
    ):
        slept = 0.0
        flood_budget = sleep_threshold * Session.MAX_RETRIES
        retries = max(1, retries)
        attempt = 0

        while retries > 0:
            if not self.is_started.is_set():
                await self._wait_started()

            if isinstance(query, (raw.functions.InvokeWithoutUpdates,
                                  raw.functions.InvokeWithTakeout,
                                  raw.functions.InvokeWithReCaptcha)):
                inner_query = query.query
            else:
                inner_query = query

            query_name = ".".join(inner_query.QUALNAME.split(".")[1:])

            try:
                result = await self.send(query, timeout=timeout)
                # a success ends any backoff episode: the next failure is a new one
                self._backoff_warned = False
                return result
            except (FloodWait, FloodPremiumWait) as e:
                amount = e.value

                if amount > sleep_threshold >= 0:
                    raise

                if (
                    isinstance(e, FloodPremiumWait)
                    and not getattr(getattr(self.client, "me", None), "is_premium", False)
                ):
                    # a premium-only limit is not lifted by waiting on a
                    # non-premium account: cap the sleep instead of parking
                    # the request for the whole premium wait
                    amount = min(amount, 30)

                if sleep_threshold >= 0 and slept + amount > flood_budget:
                    raise

                slept += amount

                # Every in-flight request that hit this FLOOD_WAIT would sleep
                # exactly `amount` and re-fire on the same tick, so one gate
                # arms the earliest retry time for the whole session and each
                # waiter adds its own jitter on top. One warning per flood
                # episode, not one per waiter.
                async with self._flood_gate:
                    now = time.monotonic()
                    if self._flood_until <= now:
                        self._flood_warned = False  # the previous episode has passed
                    shared = getattr(self.client, "_flood_deadlines", None)
                    if shared is not None:
                        # one deadline per (DC, method) for the whole account: every
                        # session that hits this FLOOD_WAIT waits it out together
                        # instead of each stacking its own sleep on the same tick
                        key = (self.dc_id, query_name)
                        shared[key] = max(shared.get(key, 0.0), now + amount)
                        deadline = shared[key]
                    else:
                        deadline = self._flood_until = max(self._flood_until, now + amount)
                    self._flood_until = max(self._flood_until, deadline)
                    wait = deadline - time.monotonic()
                    warn = not self._flood_warned
                    self._flood_warned = True

                (log.warning if warn else log.debug)(
                    '[%s] Waiting for %s seconds before continuing (required by "%s")',
                    self.client.name, amount, query_name
                )

                await asyncio.sleep(wait + flood_wait_jitter(amount))
            except PersistentTimestampOutdated:
                # A 500 about the state of one chat rather than the DC: the same pts gets the
                # same answer for a while, and whoever recovers the chat has others to go through
                raise
            except (OSError, RPCError, TimeoutError) as e:
                if isinstance(e, RPCError) and not 500 <= (e.CODE or 0) < 600:
                    # not a server-side overload (and not a flood, those are
                    # handled above): surface the real error at once
                    raise

                retries -= 1
                if retries == 0:
                    raise

                attempt += 1

                if isinstance(e, ConnectionResetError):
                    # a reset connection re-fires every in-flight request at
                    # once; stagger them through the same backoff gate
                    backoff = 0.1
                elif isinstance(e, RPCError) or (
                    isinstance(e, TimeoutError)
                    and time.monotonic() - self.last_packet_received < self.WAIT_TIMEOUT
                ):
                    # A transient 5xx or recent request timeout is not enough to
                    # declare a DC unavailable. Coordinate retries across sessions
                    # for this account/DC to avoid amplifying a brief failure.
                    backoff = min(2 ** (attempt - 1), 30)
                else:
                    await self.restart()
                    continue

                # one warning per backoff episode, not per retrying waiter;
                # when the retries run out the error itself propagates
                get_shared_gate = getattr(
                    self.client, "_transfer_server_error_gate", None
                )
                if get_shared_gate is not None:
                    backoff_gate = get_shared_gate(self.dc_id)
                    warn = await backoff_gate.arm(backoff)
                else:
                    backoff_gate = None
                    async with self._backoff_gate:
                        self._backoff_until = max(
                            self._backoff_until, time.monotonic() + backoff
                        )
                        wait = self._backoff_until - time.monotonic()
                        warn = not self._backoff_warned
                        self._backoff_warned = True

                (log.warning if warn else log.debug)(
                    '[%s] Retrying "%s" (attempt %s/%s) due to: %s',
                    self.client.name, query_name,
                    Session.MAX_RETRIES - retries, Session.MAX_RETRIES,
                    str(e) or repr(e)
                )

                if backoff_gate is not None:
                    await backoff_gate.wait(backoff)
                else:
                    await asyncio.sleep(wait + flood_wait_jitter(backoff))

        raise TimeoutError("Exceeded maximum number of retries")
