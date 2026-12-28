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
import contextlib
import functools
import heapq
import inspect
import logging
import math
import os
import random
import platform
import re
import shutil
import struct
import sys
import threading
import weakref
import time
from collections import OrderedDict
from concurrent.futures.thread import ThreadPoolExecutor
from datetime import datetime, timedelta
from hashlib import sha256
from importlib import import_module
from io import BytesIO, StringIO
from mimetypes import MimeTypes
from pathlib import Path
from typing import Any, AsyncGenerator, BinaryIO, Callable, List, Optional, Type, Union

import pyrogram
from pyrogram import __license__, __version__, enums, raw, utils
from pyrogram.crypto import aes
from pyrogram.crypto.executor import get_crypto_executor
from pyrogram.errors import (
    AuthBytesInvalid,
    BadRequest,
    CDNFileHashMismatch,
    ChannelPrivate,
    FileMigrate,
    Flood,
    FloodPremiumWait,
    FloodWait,
    IncompleteDownload,
    InternalServerError,
    PersistentTimestampInvalid,
    ServiceUnavailable,
    NetworkMigrate,
    PersistentTimestampOutdated,
    RPCError,
    SessionPasswordNeeded,
    Unauthorized,
    VolumeLocNotFound,
    AuthTokenExpired
)
from pyrogram.handlers.handler import Handler
from pyrogram.methods import Methods
from pyrogram.methods.rate_limiter import (
    AdaptiveBucket,
    AdaptiveWindow,
    FloodWaitGate,
    TokenBucket,
    WireProfile,
    part_slow_s,
    pool_size_jitter,
    stall_s,
    tail_timeout_s,
    think_time,
    workload_pause,
)
from pyrogram.env import env_flag, env_float
from pyrogram.qrlogin import QRLogin
from pyrogram.session import Auth, Session
from pyrogram.session.session import flood_wait_jitter
from pyrogram.storage import SQLiteStorage, Storage
from pyrogram.types import LinkPreviewOptions, ListenerRegistry, TermsOfService, User
from pyrogram.utils import ainput

from .connection import Connection, Proxy
from .connection.connection import default_transport
from .connection.proxy import ProxyDict, normalize_proxy
from .connection.transport import TCP
from .dispatcher import Dispatcher
from .file_id import FileId, FileType, ThumbnailSource
from .mime_types import mime_types
from .parser import Parser
from .session.internals import MsgId

log = logging.getLogger(__name__)


def _plugin_handlers(target: Any) -> Optional[List[tuple]]:
    try:
        handlers = target.handlers

        if not isinstance(handlers, (list, tuple)):
            return None

        pairs = list(handlers)
    except Exception:
        return None

    for pair in pairs:
        if not (isinstance(pair, (tuple, list)) and len(pair) == 2 and isinstance(pair[0], Handler)):
            return None

    return pairs


_handler_executor: Optional[ThreadPoolExecutor] = None


def get_handler_executor() -> ThreadPoolExecutor:
    global _handler_executor

    if _handler_executor is None:
        override = os.environ.get("VEKGRAM_HANDLER_WORKERS")

        try:
            size = max(1, int(override)) if override else 0
        except ValueError:
            size = 0

        _handler_executor = ThreadPoolExecutor(
            size or min(16, max(4, (os.cpu_count() or 1) * 2)),
            thread_name_prefix="Handler"
        )

    return _handler_executor


_transfer_budgets: "weakref.WeakKeyDictionary" = weakref.WeakKeyDictionary()
_transfer_resources: "weakref.WeakKeyDictionary" = weakref.WeakKeyDictionary()


def _resources_for_loop(loop: asyncio.AbstractEventLoop) -> dict:
    resources = _transfer_resources.get(loop)
    if resources is None:
        resources = {
            "semaphores": {},
            "server_error_gates": {},
        }
        _transfer_resources[loop] = resources
    return resources


def transfer_budget(size: int, name: str = "") -> asyncio.Semaphore:
    # one semaphore per (loop, name, size): the read-ahead budget and the
    # disk-write budget must stay independent on the same loop even when they
    # are sized alike
    loop = asyncio.get_event_loop()
    budgets = _transfer_budgets.get(loop)

    if budgets is None:
        budgets = {}
        _transfer_budgets[loop] = budgets

    key = (name, size)
    budget = budgets.get(key)

    if budget is None:
        budget = asyncio.Semaphore(size)
        budgets[key] = budget

    return budget


class TransferMetrics:
    """Counters for transfer throughput, queueing, flood waits, and failures."""

    def __init__(self):
        self._values = {
            "download_bytes": 0,
            "upload_bytes": 0,
            "download_queue_wait_seconds": 0.0,
            "upload_queue_wait_seconds": 0.0,
            "flood_waits": 0,
            "flood_wait_seconds": 0.0,
            "retries": 0,
            "errors": 0,
        }

    def add(self, name: str, value=1) -> None:
        self._values[name] += value

    def snapshot(self) -> dict:
        return dict(self._values)


def transfer_priority_budget(
    loop: asyncio.AbstractEventLoop, size: int, name: str
) -> "PrioritySemaphore":
    """Return one transfer-slot budget per event loop, shared by its clients."""
    resources = _resources_for_loop(loop)
    budgets = resources["semaphores"]
    budget = budgets.get(name)

    if budget is None:
        budget = PrioritySemaphore(size)
        budgets[name] = budget
    elif budget.capacity != size:
        log.warning(
            "Transfer budget %s is already configured for %d concurrent jobs; "
            "the first client on this event loop sets the process-wide limit",
            name,
            budget.capacity,
        )

    return budget


def transfer_server_error_gate(client: "Client", dc_id: int) -> FloodWaitGate:
    """Share transient server-error backoff across sessions for one account/DC."""
    account_id = getattr(getattr(client, "me", None), "id", None)
    if account_id is None:
        account_id = ("client", getattr(client, "name", id(client)))

    gates = _resources_for_loop(client.loop)["server_error_gates"]
    key = (account_id, dc_id)
    gate = gates.get(key)

    if gate is None:
        gate = FloodWaitGate()
        gates[key] = gate

    return gate


class _PriorityLease:
    __slots__ = ("_sem", "_fut")

    def __init__(self, sem: "PrioritySemaphore", fut: "asyncio.Future | None"):
        self._sem = sem
        self._fut = fut  # None when the slot was free at acquire() time

    async def __aenter__(self):
        fut = self._fut
        if fut is None:
            return self
        try:
            await fut
        except BaseException:
            if fut.done() and not fut.cancelled():
                # the slot was granted but the waiter was cancelled before it
                # resumed: hand the slot straight to the next waiter
                self._sem.release()
            raise
        return self

    async def __aexit__(self, *exc):
        self._sem.release()


class PrioritySemaphore:
    """Semaphore whose waiters are served highest-priority first (FIFO within a priority).

    Use as ``async with sem:`` (priority 0) or ``async with sem.acquire(priority):``.
    Downloads and uploads share the transfer slots; a renamer bot wants small
    files (quick renames) to jump ahead of a big background transfer.
    """

    def __init__(self, value: int):
        self.capacity = max(0, int(value))
        self._value = self.capacity
        self._waiters = []  # heap of (-priority, seq, future)
        self._seq = 0

    @property
    def value(self) -> int:
        return self._value

    def locked(self) -> bool:
        return self._value == 0

    def acquire(self, priority: int = 0) -> _PriorityLease:
        if self._value > 0 and not self._waiters:
            self._value -= 1
            return _PriorityLease(self, None)

        fut = asyncio.get_running_loop().create_future()
        heapq.heappush(self._waiters, (-int(priority), self._seq, fut))
        self._seq += 1
        return _PriorityLease(self, fut)

    def release(self):
        self._value += 1
        while self._waiters and self._value > 0:
            _, _, fut = heapq.heappop(self._waiters)
            if not fut.done():
                self._value -= 1
                fut.set_result(None)
                return

    async def __aenter__(self):
        await self.acquire(0).__aenter__()
        return self

    async def __aexit__(self, *exc):
        self.release()


class ReadAhead:
    """Borrows read-ahead slots from a client-wide budget and always gives them back.

    The budget is shared by every transfer, so a transfer that ends with chunks
    still buffered — a short read, an early break out of ``stream_media`` — has
    to return those slots or the pool bleeds away one transfer at a time.
    """

    OWN_SLOTS = 2

    __slots__ = ("_budget", "_own", "_cap", "_shared", "_private")

    def __init__(self, budget: asyncio.Semaphore, cap: Optional[int] = None, own: int = 0):
        self._budget = budget
        self._own = asyncio.Semaphore(own) if own else None
        self._cap = asyncio.Semaphore(cap) if cap else None
        self._shared = 0
        self._private = 0

    @property
    def _held(self) -> int:
        return self._shared + self._private

    async def _either(self) -> asyncio.Semaphore:
        # own slots first, so a paused stream cannot eat the shared budget
        if self._own is None:
            await self._budget.acquire()
            return self._budget

        if not self._own.locked():
            await self._own.acquire()
            return self._own

        if not self._budget.locked():
            await self._budget.acquire()
            return self._budget

        waits = {
            asyncio.ensure_future(self._own.acquire()): self._own,
            asyncio.ensure_future(self._budget.acquire()): self._budget,
        }

        try:
            await asyncio.wait(waits, return_when=asyncio.FIRST_COMPLETED)
        finally:
            won = [
                slot for wait, slot in waits.items()
                if not wait.cancel() and not wait.cancelled() and wait.exception() is None
            ]

            for slot in won[1:]:
                slot.release()

        return won[0]

    async def acquire(self):
        if self._cap is not None:
            await self._cap.acquire()

        try:
            slot = await self._either()
        except BaseException:
            if self._cap is not None:
                self._cap.release()
            raise

        if slot is self._own:
            self._private += 1
        else:
            self._shared += 1

    def release(self):
        if self._shared:
            self._shared -= 1
            self._budget.release()
        elif self._private:
            self._private -= 1
            self._own.release()
        else:
            return

        if self._cap is not None:
            self._cap.release()

    def release_all(self):
        while self._held:
            self.release()


_pwrite = getattr(os, "pwrite", None)
# os.pwrite is positional, so any number of threads may call it concurrently.
# The fallback below (lseek + write) shares the fd offset, so it must be
# serialized once download workers write from the executor in parallel.
_write_fallback_lock = threading.Lock()


def write_at(fd: int, data: bytes, offset: int) -> None:
    """Write *data* at *offset* without disturbing the file position.

    ``os.pwrite`` is POSIX-only and thread-safe. On Windows the seek and the
    write are two syscalls sharing the fd offset, so the fallback is guarded
    by ``_write_fallback_lock``.
    """
    view = memoryview(data)

    if _pwrite is not None:
        while view:
            written = _pwrite(fd, view, offset)
            view = view[written:]
            offset += written
        return

    with _write_fallback_lock:
        os.lseek(fd, offset, os.SEEK_SET)

        while view:
            view = view[os.write(fd, view):]


class _as_task:
    """Awaitable wrapper around an already-computed value (for pool lists)."""

    def __init__(self, value):
        self._value = value

    def __await__(self):
        async def _coro():
            return self._value

        return _coro().__await__()


def open_download_file(directory: str, path: str, size: int) -> BinaryIO:
    """Create *directory* and open the temporary download file *path*, pre-sized to *size*.

    Every step is a blocking syscall, so the call is made from an executor and
    never on the event loop.
    """
    os.makedirs(directory, exist_ok=True)
    file = open(path, "w+b")

    if size > 0:
        try:
            file.truncate(size)
        except BaseException:
            file.close()
            os.remove(path)
            raise

    return file


def _remove_quiet(path: str) -> None:
    try:
        os.remove(path)
    except OSError:
        pass


def discard_download_file(file: BinaryIO, path: str) -> None:
    """Close and delete the temporary file of a download that did not finish."""
    file.close()
    os.remove(path)
    _remove_quiet(path + ".parts")


def finish_download_file(file: BinaryIO, path: str, final_path: str) -> None:
    """Close the temporary file of a finished download and move it to *final_path*."""
    file.close()
    shutil.move(path, final_path)
    _remove_quiet(path + ".parts")


def _open_existing_download_file(path: str, size: int) -> BinaryIO:
    """Reopen a pre-sized temporary download file to resume it, sized to *size*."""
    file = open(path, "r+b")

    if size > 0:
        try:
            file.truncate(size)
        except BaseException:
            file.close()
            raise

    return file


def _write_and_record(fd: int, data: bytes, offset: int, record) -> None:
    """Write a chunk and record its offset as one unit, inside one thread.

    The resume sidecar may only claim an offset once its bytes are on disk, so
    the record must not be a separate step that a cancellation can skip.
    """
    write_at(fd, data, offset)
    if record is not None:
        record(offset)


async def _offload_write(loop, executor, fd: int, data: bytes, offset: int, record=None, pending=None) -> None:
    """Write one download chunk off the event-loop thread.

    A 1 MiB write to a slow disk blocks the loop for the whole syscall and
    stalls every other session and handler; the read-ahead budget already
    bounds how many writes may be in flight, so the executor cannot run away.
    When *pending* is given the in-flight future is tracked there, so the
    caller can await it before closing the file or sidecar underneath it.
    """
    if loop is None:
        loop = asyncio.get_running_loop()

    if record is None and pending is None:
        await loop.run_in_executor(executor, write_at, fd, data, offset)
        return

    fut = asyncio.ensure_future(
        loop.run_in_executor(executor, _write_and_record, fd, data, offset, record)
    )
    if pending is not None:
        pending.add(fut)
        fut.add_done_callback(pending.discard)
    # shield: cancelling the worker must not detach an in-flight write from
    # *pending* - the thread keeps running and the record must still land
    await asyncio.shield(fut)


async def _offload_move(client, src: str, dst: str) -> None:
    """Rename a finished temp file off the event-loop thread."""
    loop = client.loop or asyncio.get_running_loop()
    await loop.run_in_executor(client.executor, shutil.move, src, dst)


_resolved_download_dirs: "dict[str, str]" = {}


def resolve_download_dir(directory) -> str:
    """Absolute path of *directory*, cached per directory string.

    The directory itself is created by :func:`open_download_file` off the event
    loop, together with opening the temp file.
    """
    # download_media hands in a pathlib.Path (workdir / ...); re.sub needs a str
    directory = os.fspath(directory)
    resolved = _resolved_download_dirs.get(directory)

    if resolved is None:
        resolved = os.path.abspath(re.sub("\\\\", "/", directory))

        if len(_resolved_download_dirs) >= 1024:
            _resolved_download_dirs.clear()

        _resolved_download_dirs[directory] = resolved

    return resolved


def progress_due(sent: int, file_size: int, last_reported: int, chunk_size: int) -> bool:
    """Progress rule: every chunk up to ~100 chunks, then about 100 callbacks per file."""
    if sent == last_reported:
        return False

    if not file_size or sent == 0 or sent >= file_size:
        return True

    return sent - last_reported >= max(chunk_size, file_size // 100)


def _download_tier_params(is_bot: bool, is_premium: bool) -> tuple:
    """Per-account download tier: (pool sessions, workers per session, GetFile rate/s, burst).

    Each chunk is 1 MiB, so the rate in requests/s is also the ceiling in MiB/s.
    These are the tuned tiers: the base rate starts small (16 rps for bots,
    so a transfer begins gently under the server's limit, not as a herd) and the
    pacer then climbs to its high ceiling and holds at the server's limit; on
    FLOOD_WAIT the rate is cut x0.85 at most once per second, so it converges
    smoothly just under the limit instead of bursting and dropping. Pool and
    worker counts (5x3 for bots, 6x4 premium, 5x3 users) set how many
    concurrent GetFile requests stay in flight; the worker count is still
    capped by the per-connection in-flight limit no matter what the env
    override says.
    """

    def tier_workers(name: str, default: int) -> int:
        return max(1, min(int(os.environ.get(name, default)), Session.MAX_INFLIGHT_MEDIA))

    if is_bot:
        return (
            int(os.environ.get("VEKGRAM_DL_POOL_BOT", 5)),
            tier_workers("VEKGRAM_DL_WORKERS_BOT", 3),
            int(os.environ.get("VEKGRAM_DL_RATE_BOT", 16)),
            int(os.environ.get("VEKGRAM_DL_BURST_BOT", 8)),
        )
    if is_premium:
        return (
            int(os.environ.get("VEKGRAM_DL_POOL_PREMIUM", 6)),
            tier_workers("VEKGRAM_DL_WORKERS_PREMIUM", 4),
            int(os.environ.get("VEKGRAM_DL_RATE_PREMIUM", 150)),
            int(os.environ.get("VEKGRAM_DL_BURST_PREMIUM", 35)),
        )
    return (
        int(os.environ.get("VEKGRAM_DL_POOL_USER", 5)),
        tier_workers("VEKGRAM_DL_WORKERS_USER", 3),
        int(os.environ.get("VEKGRAM_DL_RATE_USER", 8)),
        int(os.environ.get("VEKGRAM_DL_BURST_USER", 8)),
    )


class Client(Methods):
    """vekgram Client, the main means for interacting with Telegram.

    Parameters:
        name (``str``):
            A name for the client, e.g.: "my_account".

        api_id (``int`` | ``str``, *optional*):
            The *api_id* part of the Telegram API key, as integer or string.
            E.g.: 12345 or "12345".

        api_hash (``str``, *optional*):
            The *api_hash* part of the Telegram API key, as string.
            E.g.: "0123456789abcdef0123456789abcdef".

        app_version (``str``, *optional*):
            Application version.
            Defaults to "vekgram x.y.z".

        device_model (``str``, *optional*):
            Device model.
            Defaults to *platform.python_implementation() + " " + platform.python_version()*.

        system_version (``str``, *optional*):
            Operating System version.
            Defaults to *platform.system() + " " + platform.release()*.

        lang_pack (``str``, *optional*):
            Name of the language pack used on the client.
            Defaults to "" (empty string).

        lang_code (``str``, *optional*):
            Code of the language used on the client, in ISO 639-1 standard.
            Defaults to "en".

        system_lang_code (``str``, *optional*):
            Code of the language used on the system, in ISO 639-1 standard.
            Defaults to "en".

        ipv6 (``bool``, *optional*):
            Pass True to connect to Telegram using IPv6.
            If the session was previously used with IPv4,
            the first request will be made via IPv4,
            after which the server address will be updated (works both ways).
            Defaults to False (IPv4).

        proxy (``str`` | ``dict`` | :obj:`~pyrogram.connection.Proxy`, *optional*):
            The Proxy settings as a url, a dict, or one of the
            :obj:`~pyrogram.connection.Proxy` dataclasses.
            E.g.: *dict(scheme="socks5", hostname="11.22.33.44", port=1234, username="user", password="pass")*
            or *"http://11.22.33.44:1234"* or *"socks5://user:pass@11.22.33.44:1234"* or
            *"tg://socks?server=11.22.33.44&port=1234"*.
            The *scheme* can be "socks4", "socks5", "http", "mtproxy" or "web".
            The *username* and *password* can be omitted if the proxy doesn't require authorization.
            A WEB proxy takes *dict(scheme="web", hostname="relay.example.com", secret="...")* and a
            classic MTProxy *dict(scheme="mtproxy", hostname="11.22.33.44", port=443, secret="...")*
            or its ordinary share link *"tg://proxy?server=11.22.33.44&port=443&secret=..."*. A
            secret is read as hex, base64url or base64. The mtproxy scheme also takes an ee-prefixed
            secret, which appends the domain the connection then imitates a TLS session with;
            the web scheme cannot, because the relay speaks obfuscated2 to its own MTProxy and
            never adds the TLS record layer. A secret longer than 16 bytes - dd-prefixed or
            ee-prefixed - asks for random padding, and the transport that sends it is picked
            from the secret, so *proxy* is the only argument either scheme needs.

        protocol_factory (``Type[TCP]``, *optional*):
            Pass a custom TCP transport class for direct DC connections. Defaults to
            obfuscated2-wrapped **padded intermediate** — the framing every official
            client uses, so wire bytes look random and packet lengths carry no
            plaintext signal. ``VEKGRAM_TRANSPORT`` picks another framing without
            code changes: ``abridged``, ``intermediate``, ``padded``, ``full`` or any
            of the ``*_o`` obfuscated2 variants (default ``padded_o``). A proxy secret
            still overrides this, as before.

        aux_sources (``list``, *optional*):
            Other started :obj:`Client` instances (extra accounts) whose media sessions
            big transfers may shard across, e.g. ``aux_sources=[aux]``. Each account keeps
            its own human-like per-session rate; the main account's paced pool is never
            diluted by the aux sessions. Used for heavy download/upload workloads.

        test_mode (``bool``, *optional*):
            Enable or disable login to the test servers.
            Only applicable for new sessions and will be ignored in case previously created sessions are loaded.
            Defaults to False.

        bot_token (``str``, *optional*):
            Pass the Bot API token to create a bot session, e.g.: "123456:ABC-DEF1234ghIkl-zyx57W2v1u123ew11"
            Only applicable for new sessions.

        session_string (``str``, *optional*):
            Pass a session string to load the session in-memory.
            Implies ``in_memory=True``.

        in_memory (``bool``, *optional*):
            Pass True to start an in-memory session that will be discarded as soon as the client stops.
            In order to reconnect again using an in-memory session without having to login again, you can use
            :meth:`~pyrogram.Client.export_session_string` before stopping the client to get a session string you can
            pass to the ``session_string`` parameter.
            Defaults to False.

        phone_number (``str``, *optional*):
            Pass the phone number as string (with the Country Code prefix included) to avoid entering it manually.
            Only applicable for new sessions.

        phone_code (``str``, *optional*):
            Pass the phone code as string (for test numbers only) to avoid entering it manually.
            Only applicable for new sessions.

        password (``str``, *optional*):
            Pass the Two-Step Verification password as string (if required) to avoid entering it manually.
            Only applicable for new sessions.

        workers (``int``, *optional*):
            Number of maximum concurrent workers for handling incoming updates.
            Defaults to ``min(32, os.cpu_count() + 4)``.

        workdir (``str``, *optional*):
            Define a custom working directory.
            The working directory is the location in the filesystem where vekgram will store the session files.
            Defaults to the parent directory of the main script.

        plugins (``dict``, *optional*):
            Smart Plugins settings as dict, e.g.: *dict(root="plugins")*.

        parse_mode (:obj:`~pyrogram.enums.ParseMode`, *optional*):
            Set the global parse mode of the client. By default, texts are parsed using both Markdown and HTML styles.
            You can combine both syntaxes together.

        no_updates (``bool``, *optional*):
            Pass True to disable incoming updates.
            When updates are disabled the client can't receive messages or other updates.
            Useful for batch programs that don't need to deal with updates.
            Defaults to False (updates enabled and received).

        skip_updates (``bool``, *optional*):
            Pass True to skip pending updates that arrived while the client was offline.
            Doesn't work if *in_memory* is set to True.
            Skipped updates can still be fetched on demand with :meth:`~pyrogram.Client.recover_gaps`.
            Defaults to True.

        takeout (``bool``, *optional*):
            Pass True to let the client use a takeout session instead of a normal one, implies *no_updates=True*.
            Useful for exporting Telegram data. Methods invoked inside a takeout session (such as get_chat_history,
            download_media, ...) are less prone to throw FloodWait exceptions.
            Only available for users, bots will ignore this parameter.
            Defaults to False (normal session).

        retries (``int``, *optional*):
            Set how many times a request is sent again after a network failure or a server error before it raises.
            Useful when the connection is lost for a few minutes.
            Defaults to 10.

        timeout (``float``, *optional*):
            Set how many seconds a request waits for its answer. Useful with a proxy or a slow connection.
            Defaults to 15 seconds.

        sleep_threshold (``int``, *optional*):
            Set a sleep threshold for flood wait exceptions happening globally in this client instance, below which any
            request that raises a flood wait will be automatically invoked again after sleeping for the required amount
            of time. Flood wait exceptions requiring higher waiting times will be raised.
            Defaults to 60 seconds (override with the ``VEKGRAM_SLEEP_THRESHOLD`` environment variable).

        hide_password (``bool``, *optional*):
            Pass True to hide the password when typing it during the login.
            Defaults to False, because ``getpass`` (the library used) is known to be problematic in some
            terminal environments.

        max_concurrent_transmissions (``int``, *optional*):
            Fallback limit for concurrent uploads and, separately, downloads
            shared by clients on the same event loop. Environment variables
            ``VEKGRAM_MAX_CONCURRENT_UPLOADS`` and
            ``VEKGRAM_MAX_CONCURRENT_DOWNLOADS`` override the two directions.
            Defaults to 16.

        max_message_cache_size (``int``, *optional*):
            Set the maximum size of the message cache.
            Defaults to 1000.

        max_topic_cache_size (``int``, *optional*):
            Set the maximum size of the topic cache.
            Defaults to 1000.

        max_listeners (``int``, *optional*):
            Set the maximum number of concurrent listeners. The ceiling is shared
            by every client on the event loop, so fifteen clients do not get
            fifteen times the budget. Defaults to ``VEKGRAM_MAX_LISTENERS`` (1000).

        listener_timeout (``float``, *optional*):
            Default timeout, in seconds, for :meth:`~pyrogram.Client.listen`.
            Pass None to wait forever by default. Defaults to 300.

        unallowed_click_alert (``bool``, *optional*):
            Answer callback queries coming from a user a listener did not expect.
            Defaults to True.

        unallowed_click_alert_text (``str``, *optional*):
            Text shown by *unallowed_click_alert*.

        storage_engine (:obj:`~pyrogram.storage.Storage`, *optional*):
            Where to keep the session. Defaults to a SQLite file named after the client.
            Pass :obj:`~pyrogram.storage.MongoStorage` or :obj:`~pyrogram.storage.RedisStorage`
            to keep it in a database, :obj:`~pyrogram.storage.HybridStorage` to put a local
            cache in front of one, or your own :obj:`~pyrogram.storage.Storage` subclass.
            An explicit engine takes precedence over *session_string*, which is loaded into
            it rather than replacing it.

        client_platform (:obj:`~pyrogram.enums.ClientPlatform`, *optional*):
            The platform where this client is running.
            Defaults to 'other'

        link_preview_options (:obj:`~pyrogram.types.LinkPreviewOptions`, *optional*):
            Global link preview options for the client.

        fetch_replies (``bool``, *optional*):
            Pass True to automatically fetch replies for messages.
            Defaults to True.

        fetch_topics (``bool``, *optional*):
            Pass True to automatically fetch forum topics.
            Defaults to True.

        fetch_stories (``bool``, *optional*):
            Pass True to automatically fetch stories if they are missing.
            Defaults to True.

        fetch_stickers (``bool``, *optional*):
            Pass True to automatically fetch names of sticker sets.
            Defaults to True.

        loop (:py:class:`asyncio.AbstractEventLoop`, *optional*):
            Event loop.

        init_connection_params (``dict``, *optional*):
            Additional initConnection parameters.
            For now, only the tz_offset field is supported, for specifying timezone offset in seconds.

        rate_limits (``dict``, *optional*):
            Rate limits for different categories of API calls. Each category can have "rate" (calls/sec) and
            "burst" (max burst). Available categories: "message", "media", "query", "admin", "bulk", "account",
            "global". Example: ``{"message": {"rate": 20, "burst": 30}}``.
            Passing any value (even an empty dict) enables the client-side rate limiter with the given limits
            (or the built-in per-category defaults, 20 msg/s, 5 media/s, etc.). The limiter is **disabled by
            default**; leave this ``None`` to match upstream Pyrogram behaviour and send without client-side
            throttling, letting Telegram's server-side FloodWait handling (see *sleep_threshold*) manage the pace.

        auto_no_updates (``bool``, *optional*):
            Pass True to automatically wrap read-only and non-critical API calls with InvokeWithoutUpdates,
            reducing server-side update traffic and flood pressure.
            Defaults to True.
    """

    APP_VERSION = f"vekgram {__version__}"
    DEVICE_MODEL = f"{platform.python_implementation()} {platform.python_version()}"
    SYSTEM_VERSION = f"{platform.system()} {platform.release()}"

    LANG_PACK = ""
    LANG_CODE = "en"
    SYSTEM_LANG_CODE = "en"

    PARENT_DIR = Path(sys.argv[0]).parent

    INVITE_LINK_RE = re.compile(r"^(?:https?://)?(?:www\.)?(?:t(?:elegram)?\.(?:org|me|dog)/(?:joinchat/|\+))([\w-]+)$")
    UPGRADED_GIFT_RE = re.compile(r"^(?:https?://)?(?:www\.)?(?:t(?:elegram)?\.(?:org|me|dog)/(?:nft/|\+))([\w-]+)$")
    CHATLIST_INVITE_RE = re.compile(r"^(?:https?://)?(?:www\.)?(?:t(?:elegram)?\.(?:org|me|dog)/(?:addlist/|\+))([\w-]+)$")
    SAVED_GIFT_RE = re.compile(r"^(-\d+)_(\d+)$")
    CHANNEL_MESSAGE_LINK_RE = re.compile(r"^(?:https?://)?(?:www\.)?(?:t(?:elegram)?\.(?:org|me|dog)/(?:c/)?)([\w]+)(?:.+)?$")
    def _default_workers() -> int:
        override = os.environ.get("VEKGRAM_WORKERS")

        if override:
            try:
                return max(1, int(override))
            except ValueError:
                pass

        return min(32, (os.cpu_count() or 0) + 4)

    def _default_sleep_threshold() -> int:
        # 60 matches what the send/edit methods already pass explicitly: reads,
        # forwards and deletes should sit out a FLOOD_WAIT the same way instead
        # of raising the moment it exceeds 10 s. -1 keeps "wait out anything".
        override = os.environ.get("VEKGRAM_SLEEP_THRESHOLD")

        if override:
            try:
                return max(-1, int(override))
            except ValueError:
                pass

        return 60

    WORKERS = _default_workers()
    SLEEP_THRESHOLD = _default_sleep_threshold()
    WORKDIR = PARENT_DIR

    # Interval of seconds in which the updates watchdog will kick in
    UPDATES_WATCHDOG_INTERVAL = 15 * 60

    MEDIA_SESSION_IDLE_TIMEOUT = int(os.environ.get("VEKGRAM_MEDIA_SESSION_IDLE_TIMEOUT", 300))
    MEDIA_SESSION_REAP_INTERVAL = 60

    MAX_READ_AHEAD_CHUNKS = int(os.environ.get("VEKGRAM_MAX_READ_AHEAD", 64))
    # chunks resident in memory while their offloaded disk write is in flight;
    # write-mode downloads count against this tighter budget instead of the
    # read-ahead one, so 1 MiB parts are not held across executor round-trips
    # same budget as the read-ahead (64) so write-mode downloads are not
    # throttled below wzgram's effective in-flight level when many transfers
    # run at once; the offloaded pwrite still keeps slow disks off the loop
    MAX_DISK_WRITE_CHUNKS = int(os.environ.get("VEKGRAM_MAX_DISK_WRITE_CHUNKS", 64))

    DOWNLOAD_POOL_SIZE = 4  # fallback default
    MEDIA_POOL_CAP = 16
    MAX_CONCURRENT_TRANSMISSIONS = int(os.environ.get("VEKGRAM_MAX_CONCURRENT_TRANSMISSIONS", 16))
    MAX_MESSAGE_CACHE_SIZE = 1000
    MAX_TOPIC_CACHE_SIZE = 1000
    MAX_BUSINESS_CONNECTIONS = 512
    LISTENER_TIMEOUT = 300
    UNALLOWED_CLICK_ALERT_TEXT = "You are not expected to click this button."

    mimetypes = MimeTypes()
    mimetypes.readfp(StringIO(mime_types))

    def __init__(
        self,
        name: str,
        api_id: Optional[Union[int, str]] = None,
        api_hash: Optional[str] = None,
        app_version: str = APP_VERSION,
        device_model: str = DEVICE_MODEL,
        system_version: str = SYSTEM_VERSION,
        lang_pack: str = LANG_PACK,
        lang_code: str = LANG_CODE,
        system_lang_code: str = SYSTEM_LANG_CODE,
        ipv6: Optional[bool] = False,
        proxy: Optional[Union[str, ProxyDict, Proxy]] = None,
        test_mode: Optional[bool] = False,
        bot_token: Optional[str] = None,
        session_string: Optional[str] = None,
        in_memory: Optional[bool] = None,
        phone_number: Optional[str] = None,
        phone_code: Optional[str] = None,
        password: Optional[str] = None,
        workers: int = WORKERS,
        workdir: Union[str, Path] = WORKDIR,
        plugins: Optional[dict] = None,
        parse_mode: "enums.ParseMode" = enums.ParseMode.DEFAULT,
        no_updates: Optional[bool] = None,
        skip_updates: Optional[bool] = True,
        takeout: Optional[bool] = None,
        retries: int = Session.MAX_RETRIES,
        timeout: float = Session.WAIT_TIMEOUT,
        sleep_threshold: int = SLEEP_THRESHOLD,
        hide_password: Optional[bool] = False,
        max_concurrent_transmissions: int = MAX_CONCURRENT_TRANSMISSIONS,
        max_message_cache_size: int = MAX_MESSAGE_CACHE_SIZE,
        max_topic_cache_size: int = MAX_TOPIC_CACHE_SIZE,
        max_listeners: Optional[int] = None,
        listener_timeout: Optional[float] = LISTENER_TIMEOUT,
        unallowed_click_alert: bool = True,
        unallowed_click_alert_text: str = UNALLOWED_CLICK_ALERT_TEXT,
        storage_engine: Optional[Storage] = None,
        client_platform: "enums.ClientPlatform" = enums.ClientPlatform.OTHER,
        link_preview_options: Optional[LinkPreviewOptions] = None,
        fetch_replies: Optional[bool] = True,
        fetch_topics: Optional[bool] = True,
        fetch_stories: Optional[bool] = True,
        fetch_stickers: Optional[bool] = True,
        init_connection_params: Optional[dict] = None,
        connection_factory: Type[Connection] = Connection,
        protocol_factory: Optional[Type[TCP]] = None,
        loop: Optional[asyncio.AbstractEventLoop] = None,
        rate_limits: Optional[dict] = None,
        aux_sources: Optional[list] = None,
        auto_no_updates: Optional[bool] = True
    ):
        super().__init__()

        self.name = name
        self.api_id = int(api_id) if api_id else None
        self.api_hash = api_hash
        self.app_version = app_version
        self.device_model = device_model
        self.system_version = system_version
        self.lang_pack = lang_pack.lower()
        self.lang_code = lang_code.lower()
        self.system_lang_code = system_lang_code.lower()

        self.ipv6 = ipv6
        self.proxy = proxy
        self.test_mode = test_mode
        self.bot_token = bot_token
        self.session_string = session_string
        self.in_memory = in_memory
        self.phone_number = phone_number
        self.phone_code = phone_code
        self.password = password
        self.workers = workers
        self.workdir = Path(workdir)
        self.plugins = plugins
        self.parse_mode = parse_mode
        self.no_updates = no_updates
        self.skip_updates = skip_updates
        self.takeout = takeout
        self.retries = retries
        self.timeout = timeout
        self.sleep_threshold = sleep_threshold
        self.hide_password = hide_password
        self.max_concurrent_transmissions = max_concurrent_transmissions
        # extra clients (e.g. other bots) whose media sessions shard big
        # transfers alongside this one - see get_file/save_file
        self.aux_sources = list(aux_sources) if aux_sources else []
        self.max_message_cache_size = max_message_cache_size
        self.max_listeners = max_listeners
        self.listener_timeout = listener_timeout
        self.unallowed_click_alert = unallowed_click_alert
        self.unallowed_click_alert_text = unallowed_click_alert_text
        self.max_topic_cache_size = max_topic_cache_size
        self.client_platform = client_platform
        self.link_preview_options = link_preview_options
        self.fetch_replies = fetch_replies
        self.fetch_topics = fetch_topics
        self.fetch_stories = fetch_stories
        self.fetch_stickers = fetch_stickers
        self.init_connection_params = init_connection_params
        self.connection_factory = connection_factory
        self.protocol_factory = protocol_factory if protocol_factory is not None else default_transport()

        if isinstance(loop, asyncio.AbstractEventLoop):
            self.loop = loop
        else:
            self.loop = None

        from pyrogram.methods.rate_limiter import RateLimiter
        self.rate_limiter = RateLimiter(rate_limits) if rate_limits is not None else None
        self.auto_no_updates = auto_no_updates

        self.executor = get_handler_executor()
        self.crypto_executor = get_crypto_executor()

        self.storage: Storage

        if isinstance(storage_engine, Storage):
            # An explicit engine wins over session_string and in_memory: those
            # used to be checked first and silently replaced it with SQLite.
            # A session string is loaded *into* it instead, which every engine
            # can do now that load_session_string lives on the base class.
            self.storage = storage_engine

            if self.session_string:
                self.storage.session_string = self.session_string
        elif self.session_string:
            self.storage = SQLiteStorage(
                self.name,
                workdir=self.workdir,
                session_string=self.session_string,
                in_memory=True
            )
        elif self.in_memory:
            self.storage = SQLiteStorage(self.name, workdir=self.workdir, in_memory=True)
        else:
            self.storage = SQLiteStorage(self.name, workdir=self.workdir)

        self.listeners = ListenerRegistry(self)

        self.dispatcher: Dispatcher = Dispatcher(self)

        self.rnd_id = MsgId

        self.parser: Parser = Parser(self)

        self.session: Optional[Session] = None

        self.business_connections: "OrderedDict[str, int]" = OrderedDict()

        self.sessions = {}
        self.media_sessions = {}
        self.media_session_pools = {}
        self._media_pool_demand = {}
        self._media_pool_users = {}
        self._transfer_shared = {}
        # one flood deadline per (dc_id, method) shared by every session of this
        # account, so a FLOOD_WAIT is waited out once, not once per session
        self._flood_deadlines = {}
        self._primitives_loop = None
        self._app_config: Optional["raw.base.help.AppConfig"] = None
        self.cdn_session_pools = {}
        self._cdn_pool_demand = {}
        self._session_locks = {}
        self._media_sessions_locks = {}
        self._cdn_sessions_locks = {}

        self.max_concurrent_downloads = int(
            os.environ.get("VEKGRAM_MAX_CONCURRENT_DOWNLOADS", max_concurrent_transmissions)
        )
        self.max_concurrent_uploads = int(
            os.environ.get("VEKGRAM_MAX_CONCURRENT_UPLOADS", max_concurrent_transmissions)
        )
        self.save_file_semaphore = transfer_priority_budget(
            self.loop, self.max_concurrent_uploads, "uploads"
        )
        self.get_file_semaphore = transfer_priority_budget(
            self.loop, self.max_concurrent_downloads, "downloads"
        )
        self.transfer_metrics = TransferMetrics()

        # per-DC fan-out caps by size class, like the official clients' queues
        # (small/large queue max active operations, split at 20 MB): a human
        # never streams fifteen files from one DC at once
        self.dc_small_file_cap = int(os.environ.get("VEKGRAM_DC_SMALL_FILES", 4))
        self.dc_large_file_cap = int(os.environ.get("VEKGRAM_DC_LARGE_FILES", 2))
        self.small_file_bytes = int(os.environ.get("VEKGRAM_SMALL_FILE_BYTES", 20 * 1024 * 1024))
        self._dc_file_slots = {}
        # wire-shape profile (VEKGRAM_WIRE_PROFILE=1): packet/gap/ping/fan-out stats
        self.wire_profile = WireProfile() if env_flag("VEKGRAM_WIRE_PROFILE", False) else None

        self._session_creation_gate = asyncio.Semaphore(4)

        self.is_connected = None
        self.is_initialized = None

        self.takeout_id = None

        self.start_handler = None
        self.stop_handler = None
        self.connect_handler = None
        self.disconnect_handler = None

        self.me: Optional[User] = None

        self.message_cache = Cache(self.max_message_cache_size)
        self.topic_cache = Cache(self.max_topic_cache_size)

        # Sometimes, for some reason, the server will stop sending updates and will only respond to pings.
        # This watchdog will invoke updates.GetState in order to wake up the server and enable it sending updates again
        # after some idle time has been detected.
        self.updates_watchdog_task = None
        self.updates_watchdog_event = asyncio.Event()
        self.last_update_time = datetime.now()
        self._last_update_monotonic = time.monotonic()
        self._state_marks = {}
        self._recovering = set()
        self._last_seq: Optional[int] = None

        self.media_pool_reaper_task = None
        self.media_pool_reaper_event = asyncio.Event()

        self.__config: "raw.types.Config" = None

    @property
    def proxy(self) -> Optional[Proxy]:
        return self._proxy

    @proxy.setter
    def proxy(self, value: Optional[Union[str, ProxyDict, Proxy]]) -> None:
        self._proxy = normalize_proxy(value)

    @property
    def read_ahead_slots(self) -> asyncio.Semaphore:
        return transfer_budget(self.MAX_READ_AHEAD_CHUNKS, "read_ahead")

    @property
    def disk_write_slots(self) -> asyncio.Semaphore:
        return transfer_budget(self.MAX_DISK_WRITE_CHUNKS, "disk_write")

    @property
    def loop(self) -> asyncio.AbstractEventLoop:
        if self._loop and self._loop.is_running():
            return self._loop
        try:
            self._loop = asyncio.get_running_loop()
        except RuntimeError:
            # asyncio.run() closes its loop on the way out, and a client that ran
            # there must not hand that loop to the next run()
            if self._loop is None or self._loop.is_closed():
                self._loop = asyncio.new_event_loop()
                asyncio.set_event_loop(self._loop)
        return self._loop

    @loop.setter
    def loop(self, value: asyncio.AbstractEventLoop):
        self._loop = value

    def _rebuild_loop_bound_state(self) -> None:
        """Give the asyncio primitives the client keeps a fresh start on a new loop.

        A lock, event or semaphore binds to the first loop that waits on it and
        refuses every other one, so a client stopped on one ``asyncio.run`` and
        started on the next died with "bound to a different event loop". Called
        on every connect, on the loop the client is about to run on, and on every
        update batch, so a client started on one loop and used on the next has
        its updates follow it there: the handler workers, the updates watchdog and
        the media pool reaper of a started client are dropped on the loop they
        were started on, without being awaited across loops, and started anew on
        this one. The first connect and a reconnect or update on the same loop
        keep everything as is: nothing built in ``__init__`` is bound until it is
        first waited on.
        """
        loop = asyncio.get_running_loop()
        previous, self._primitives_loop = self._primitives_loop, loop

        if previous is None or previous is loop:
            return

        self.save_file_semaphore = asyncio.Semaphore(self.max_concurrent_transmissions)
        self.get_file_semaphore = asyncio.Semaphore(self.max_concurrent_transmissions)
        self._session_creation_gate = asyncio.Semaphore(4)
        self._session_locks = {}
        self._media_sessions_locks = {}
        # the pacers keep what they learned and rebind their own lock; the shared
        # download cap is a plain semaphore and starts over
        self._transfer_shared.pop("download_in_flight", None)
        # adaptive per-DC windows hold a Condition - loop-bound, start over
        for key in [k for k in self._transfer_shared
                    if isinstance(k, tuple) and k and k[0] == "download_window"]:
            self._transfer_shared.pop(key, None)
        self._dc_file_slots = {}

        self.updates_watchdog_event = asyncio.Event()
        self.media_pool_reaper_event = asyncio.Event()

        self.dispatcher._rebuild_loop_bound_state()
        self.listeners._rebuild_loop_bound_state()

        if self.is_initialized:
            self._move_background_tasks()

    def _move_background_tasks(self) -> None:
        """Start the watchdog and reaper of a started client on the running loop.

        Whatever ran on the previous loop is cancelled there, or is gone already if
        ``asyncio.run`` closed it. Gaps opened while nobody read the old connection
        are recovered here when the client recovers on its own.
        """
        for name, worker in (
            ("updates_watchdog_task", self.updates_watchdog),
            ("media_pool_reaper_task", self.media_pool_reaper),
        ):
            task = getattr(self, name)

            if task is not None and utils.left_on_another_loop(task):
                setattr(self, name, asyncio.create_task(worker()))

        if not self.no_updates and not self.skip_updates:
            utils.run_in_background(self._recover_gaps_after_loop_change())

    def _follow_running_loop(self) -> None:
        """Bring a started client over to the running loop before any request is made on it.

        Its handler workers and background tasks start here, and ``updates.GetState``
        is sent from here in the background: the main session reconnects on this
        loop to send it, the same way any request moves it, and the server starts
        sending updates to the new connection. A client that is not started,
        already runs on this loop, or runs on a loop that is still running (one
        kept in another thread and driven with ``run_coroutine_threadsafe``) is
        left as is.
        """
        previous = self._primitives_loop

        if not self.is_initialized or previous is asyncio.get_running_loop():
            return

        if previous is not None and previous.is_running():
            return

        self._rebuild_loop_bound_state()
        utils.run_in_background(self._resume_updates_after_loop_change())

    async def _resume_updates_after_loop_change(self) -> None:
        try:
            await self.invoke(raw.functions.updates.GetState())
        except Exception:
            log.exception("[%s] Could not resume updates on the new event loop", self.name)

    async def _recover_gaps_after_loop_change(self) -> None:
        try:
            await self.recover_gaps()
        except Exception:
            log.exception("[%s] Gap recovery on the new event loop failed", self.name)

    async def __aenter__(self):
        return await self.start()

    async def __aexit__(self, *args):
        try:
            await self.stop()
        except ConnectionError:
            pass

    async def updates_watchdog(self):
        while True:
            # a watchdog firing at exact 15-minute marks is a fingerprint;
            # jitter the interval ±10% (never shorter, so it never polls more)
            interval = self.UPDATES_WATCHDOG_INTERVAL * random.uniform(0.9, 1.1)

            try:
                await asyncio.wait_for(self.updates_watchdog_event.wait(), interval)
            except asyncio.TimeoutError:
                pass
            else:
                break

            idle = time.monotonic() - self._last_update_monotonic

            if idle > interval:
                try:
                    await self.invoke(raw.functions.updates.GetState())

                    if not self.skip_updates:
                        await self.recover_gaps()
                except Exception:
                    log.exception("Updates watchdog poll failed")

    async def media_pool_reaper(self):
        """Close media sessions that have gone idle since their transfer ended."""
        while True:
            try:
                await asyncio.wait_for(
                    self.media_pool_reaper_event.wait(),
                    self.MEDIA_SESSION_REAP_INTERVAL
                )
            except asyncio.TimeoutError:
                pass
            else:
                break

            try:
                await self.reap_media_sessions()
            except Exception:
                log.exception("Media session reaper failed")

    async def _reap_session_pool(self, pools: dict, locks: dict, dc_id: int, now: float, idle_timeout: int) -> int:
        lock = locks.setdefault(dc_id, asyncio.Lock())

        # T9: never reap a session used within the warm grace, even when the
        # caller's idle_timeout is shorter
        idle_timeout = max(idle_timeout, int(env_float("VEKGRAM_MEDIA_WARM_GRACE", 60)))

        async with lock:
            pool = pools.get(dc_id) or []
            keep = []
            reaped = 0

            for session in pool:
                if session.results or now - session.last_used < idle_timeout:
                    keep.append(session)
                    continue

                try:
                    await session.stop()
                except Exception:
                    log.exception("Error stopping idle media session")

                reaped += 1

            if keep:
                pools[dc_id] = keep
            else:
                pools.pop(dc_id, None)

            return reaped

    async def reap_media_sessions(self, idle_timeout: Optional[int] = None) -> int:
        """Stop pooled and per-DC sessions unused for longer than *idle_timeout* seconds; the main session is never stopped."""
        if idle_timeout is None:
            idle_timeout = self.MEDIA_SESSION_IDLE_TIMEOUT

        # T9: a session that just finished a transfer stays warm at least
        # VEKGRAM_MEDIA_WARM_GRACE seconds even when idle_timeout is set lower,
        # so a burst of files pays the auth handshake once (teleproto keeps
        # download sessions warm 60 s after a file finishes)
        idle_timeout = max(idle_timeout, int(env_float("VEKGRAM_MEDIA_WARM_GRACE", 60)))

        now = time.monotonic()
        reaped = 0

        for dc_id in list(self.media_session_pools):
            if self._media_pool_users.get(dc_id):
                continue  # a transfer is drawing from this pool right now
            reaped += await self._reap_session_pool(
                self.media_session_pools, self._media_sessions_locks, dc_id, now, idle_timeout
            )

        for dc_id in list(getattr(self, "cdn_session_pools", {})):
            reaped += await self._reap_session_pool(
                self.cdn_session_pools, self._cdn_sessions_locks, dc_id, now, idle_timeout
            )

        for sessions, is_media in ((self.media_sessions, True), (self.sessions, False)):
            for dc_id, session in list(sessions.items()):
                if session is self.session:
                    continue

                lock = self._session_locks.setdefault((dc_id, is_media), asyncio.Lock())

                async with lock:
                    if (
                        sessions.get(dc_id) is not session
                        or session.results
                        or now - session.last_used < idle_timeout
                    ):
                        continue

                    sessions.pop(dc_id, None)

                    try:
                        await session.stop()
                    except Exception:
                        log.exception("Error stopping idle media session")

                    reaped += 1

        if reaped:
            log.info("Reaped %s idle media session(s)", reaped)

        return reaped

    async def authorize(self) -> User:
        if self.bot_token:
            return await self.sign_in_bot(self.bot_token)

        print(rf"$$\      $$\            $$$$$$\                                   ")
        print(rf"$$ | $\  $$ |          $$  __$$\                                  ")
        print(rf"$$ |$$$\ $$ |$$$$$$$$\ $$ /  \__| $$$$$$\  $$$$$$\  $$$$$$\$$$$\  ")
        print(rf"$$ $$ $$\$$ |\____$$  |$$ |$$$$\ $$  __$$\ \____$$\ $$  _$$  _$$\ ")
        print(rf"$$$$  _$$$$ |  $$$$ _/ $$ |\_$$ |$$ |  \__|$$$$$$$ |$$ / $$ / $$ |")
        print(rf"$$$  / \$$$ | $$  _/   $$ |  $$ |$$ |     $$  __$$ |$$ | $$ | $$ |")
        print(rf"$$  /   \$$ |$$$$$$$$\ \$$$$$$  |$$ |     \$$$$$$$ |$$ | $$ | $$ |")
        print(rf"\__/     \__|\________| \______/ \__|      \_______|\__| \__| \__|")
        print(f"  vekgram v{__version__}")
        print()

        while True:
            try:
                if not self.phone_number:
                    while True:
                        value = await ainput("Enter phone number or bot token: ")

                        if not value:
                            continue

                        confirm = await ainput(f'Is "{value}" correct? (y/N): ')

                        if confirm.lower() == "y":
                            break

                    if ":" in value:
                        self.bot_token = value
                        return await self.sign_in_bot(value)
                    else:
                        self.phone_number = value

                sent_code = await self.send_phone_number_code(self.phone_number)
            except BadRequest as e:
                print(e.MESSAGE)
                self.phone_number = None
                self.bot_token = None
            else:
                break

        if sent_code.type == enums.SentCodeType.SETUP_EMAIL_REQUIRED:
            print("Setup email required for authorization")

            while True:
                try:
                    while True:
                        email = await ainput("Enter email: ")

                        if not email:
                            continue

                        confirm = await ainput(f'Is "{email}" correct? (y/N): ')

                        if confirm.lower() == "y":
                            break

                    await self.invoke(
                        raw.functions.account.SendVerifyEmailCode(
                            purpose=raw.types.EmailVerifyPurposeLoginSetup(
                                phone_number=self.phone_number,
                                phone_code_hash=sent_code.phone_code_hash,
                            ),
                            email=email,
                        )
                    )

                    email_code = await ainput("Enter confirmation code: ")

                    email_sent_code = await self.invoke(
                        raw.functions.account.VerifyEmail(
                            purpose=raw.types.EmailVerifyPurposeLoginSetup(
                                phone_number=self.phone_number,
                                phone_code_hash=sent_code.phone_code_hash,
                            ),
                            verification=raw.types.EmailVerificationCode(code=email_code),
                        )
                    )

                    if isinstance(email_sent_code, raw.types.account.EmailVerifiedLogin):
                        if isinstance(email_sent_code.sent_code, raw.types.auth.SentCodePaymentRequired):
                            # TODO: Call raw.functions.auth.CheckPaidAuth (requires premium payment support)
                            raise Unauthorized(
                                f"You need to pay {email_sent_code.sent_code.amount}{email_sent_code.sent_code.currency} or purchase premium to continue authorization "
                                "process, which is currently not supported by vekgram."
                            )
                except BadRequest as e:
                    print(e.MESSAGE)
                else:
                    break
        else:
            sent_code_descriptions = {
                enums.SentCodeType.APP: "Telegram app",
                enums.SentCodeType.SMS: "SMS",
                enums.SentCodeType.CALL: "phone call",
                enums.SentCodeType.FLASH_CALL: "phone flash call",
                enums.SentCodeType.FRAGMENT_SMS: "Fragment",
                enums.SentCodeType.EMAIL_CODE: "email code"
            }

            print(f"The confirmation code has been sent via {sent_code_descriptions.get(sent_code.type, sent_code.type)}")

        while True:
            if not self.phone_code:
                self.phone_code = await ainput("Enter confirmation code: ")

            try:
                signed_in = await self.sign_in(self.phone_number, sent_code.phone_code_hash, self.phone_code)
            except BadRequest as e:
                print(e.MESSAGE)
                self.phone_code = None
            except SessionPasswordNeeded as e:
                print(e.MESSAGE)

                while True:
                    print("Password hint: {}".format(await self.get_password_hint()))

                    if not self.password:
                        self.password = await ainput("Enter 2FA password (empty to recover): ", hide=self.hide_password)

                    try:
                        if not self.password:
                            confirm = await ainput("Confirm password recovery (y/N): ")

                            if confirm.lower() == "y":
                                email_pattern = await self.send_recovery_code()
                                print(f"The recovery code has been sent to {email_pattern}")

                                while True:
                                    recovery_code = await ainput("Enter recovery code: ")

                                    try:
                                        return await self.recover_password(recovery_code)
                                    except BadRequest as e:
                                        print(e.MESSAGE)
                                    except Exception as e:
                                        log.exception(e)
                                        raise
                            else:
                                self.password = None
                                self.phone_code = None
                        else:
                            return await self.check_password(self.password)
                    except BadRequest as e:
                        print(e.MESSAGE)
                        self.password = None
            else:
                break

        if isinstance(signed_in, User):
            return signed_in

        while True:
            first_name = await ainput("Enter first name: ")
            last_name = await ainput("Enter last name (empty to skip): ")

            try:
                signed_up = await self.sign_up(
                    self.phone_number,
                    sent_code.phone_code_hash,
                    first_name,
                    last_name
                )
            except BadRequest as e:
                print(e.MESSAGE)
            else:
                break

        if isinstance(signed_in, TermsOfService):
            print("\n" + signed_in.text + "\n")
            await self.accept_terms_of_service(signed_in.id)

        return signed_up

    async def authorize_qr(self, except_ids: Optional[List[int]] = None) -> "User":
        from qrcode import QRCode

        qr_login = QRLogin(self, except_ids)
        await qr_login.recreate()

        qr = QRCode(version=1)

        while True:
            try:
                print(
                    "\x1b[2J\n"
                    f"Welcome to vekgram (version {__version__})\n"
                    "vekgram is free software and comes with ABSOLUTELY NO WARRANTY. Licensed\n"
                    f"under the terms of the {__license__}.\n"
                    "Scan the QR code below to login\n"
                    "Settings -> Privacy and Security -> Active Sessions -> Scan QR Code.",
                    flush=True
                )

                qr.clear()
                qr.add_data(qr_login.url)
                qr.print_ascii(tty=True)
                log.info("Waiting for QR code being scanned.")

                signed_in = await qr_login.wait()

                if signed_in:
                    log.info(f"Logged in successfully as {signed_in.full_name}")
                    return signed_in
            except asyncio.TimeoutError:
                log.info("Recreating QR code.")
                await qr_login.recreate()
            except AuthTokenExpired:
                log.info("Auth token expired. Recreating QR code.")
                await qr_login.recreate()
            except SessionPasswordNeeded as e:
                print(e.MESSAGE)

                while True:
                    print("Password hint: {}".format(await self.get_password_hint()))

                    if not self.password:
                        self.password = await ainput("Enter 2FA password (empty to recover): ", hide=self.hide_password)

                    try:
                        if not self.password:
                            confirm = await ainput("Confirm password recovery (y/N): ")

                            if confirm.lower() == "y":
                                email_pattern = await self.send_recovery_code()
                                print(f"The recovery code has been sent to {email_pattern}")

                                while True:
                                    recovery_code = await ainput("Enter recovery code: ")

                                    try:
                                        return await self.recover_password(recovery_code)
                                    except BadRequest as e:
                                        print(e.MESSAGE)
                                    except Exception as e:
                                        log.exception(e)
                                        raise
                            else:
                                self.password = None
                        else:
                            return await self.check_password(self.password)
                    except BadRequest as e:
                        print(e.MESSAGE)
                        self.password = None
            else:
                break

    def set_parse_mode(self, parse_mode: Optional["enums.ParseMode"]):
        """Set the parse mode to be used globally by the client.

        When setting the parse mode with this method, all other methods having a *parse_mode* parameter will follow the
        global value by default.

        Parameters:
            parse_mode (:obj:`~pyrogram.enums.ParseMode`):
                By default, texts are parsed using both Markdown and HTML styles.
                You can combine both syntaxes together.

        Example:
            .. code-block:: python

                from vekgram import enums

                # Default combined mode: Markdown + HTML
                await app.send_message("me", "1. **markdown** and <i>html</i>")

                # Force Markdown-only, HTML is disabled
                app.set_parse_mode(enums.ParseMode.MARKDOWN)
                await app.send_message("me", "2. **markdown** and <i>html</i>")

                # Force HTML-only, Markdown is disabled
                app.set_parse_mode(enums.ParseMode.HTML)
                await app.send_message("me", "3. **markdown** and <i>html</i>")

                # Disable the parser completely
                app.set_parse_mode(enums.ParseMode.DISABLED)
                await app.send_message("me", "4. **markdown** and <i>html</i>")

                # Bring back the default combined mode
                app.set_parse_mode(enums.ParseMode.DEFAULT)
                await app.send_message("me", "5. **markdown** and <i>html</i>")
        """

        self.parse_mode = parse_mode

    async def fetch_peers(
        self,
        peers: List[Union[raw.types.User, raw.types.Chat, raw.types.Channel, raw.types.Community]]
    ) -> bool:
        is_min = False
        parsed_peers = []
        parsed_usernames = []

        for peer in peers:
            if getattr(peer, "min", False):
                is_min = True
                continue

            usernames = []
            phone_number = None

            if isinstance(peer, raw.types.User):
                peer_id = peer.id
                access_hash = peer.access_hash
                phone_number = peer.phone
                peer_type = "bot" if peer.bot else "user"

                if peer.username:
                    usernames.append(peer.username.lower())
                elif peer.usernames:
                    usernames.extend(username.username.lower() for username in peer.usernames)
            elif isinstance(peer, (raw.types.Chat, raw.types.ChatForbidden)):
                peer_id = -peer.id
                access_hash = 0
                peer_type = "group"
            elif isinstance(peer, raw.types.Channel):
                peer_id = utils.get_channel_id(peer.id)
                access_hash = peer.access_hash
                peer_type = "direct" if peer.monoforum else "channel" if peer.broadcast else "forum" if peer.forum else "supergroup"

                if peer.username:
                    usernames.append(peer.username.lower())
                elif peer.usernames:
                    usernames.extend(username.username.lower() for username in peer.usernames)
            elif isinstance(peer, raw.types.ChannelForbidden):
                peer_id = utils.get_channel_id(peer.id)
                access_hash = peer.access_hash
                peer_type = "channel" if peer.broadcast else "supergroup"
            elif isinstance(peer, (raw.types.Community, raw.types.CommunityForbidden)):
                if peer.access_hash is None:
                    continue

                peer_id = utils.get_channel_id(peer.id)
                access_hash = peer.access_hash
                peer_type = "community"
            else:
                continue

            parsed_peers.append((peer_id, access_hash, peer_type, phone_number))

            if usernames:
                parsed_usernames.append((peer_id, usernames))

        await self.storage.update_peers(parsed_peers)

        if parsed_usernames:
            await self.storage.update_usernames(parsed_usernames)

        return is_min

    async def _save_update_state(self, state):
        if isinstance(state, int):
            self._state_marks.pop(state, None)
            await self.storage.update_state(state)
            return

        state_id, pts, qts = state[:3]
        known_pts, known_qts = self._state_marks.get(state_id, (None, None))

        if pts is not None and known_pts is not None and pts < known_pts:
            pts = None

        if qts is not None and known_qts is not None and qts < known_qts:
            qts = None

        if pts is None and qts is None and (state[1] is not None or state[2] is not None):
            return

        self._state_marks[state_id] = (
            known_pts if pts is None else pts,
            known_qts if qts is None else qts,
        )

        await self.storage.update_state((state_id, pts, qts) + tuple(state[3:]))

    async def handle_updates(self, updates):
        # the session moves itself to the loop it is called on; its updates then
        # arrive here first and the workers that dispatch them have to follow
        self._rebuild_loop_bound_state()

        # the datetime is what callers read; the watchdog measures a duration and
        # a host clock that steps backwards must not stall it for the step
        self.last_update_time = datetime.now()
        self._last_update_monotonic = time.monotonic()

        if isinstance(updates, (raw.types.Updates, raw.types.UpdatesCombined)):
            is_min = any((
                await self.fetch_peers(updates.users),
                await self.fetch_peers(updates.chats),
            ))

            users = {u.id: u for u in updates.users}
            chats = {c.id: c for c in updates.chats}

            # one write per peer per batch rather than per update: each costs a
            # thread hand-off into aiosqlite, and only the highest pts matters
            pending_states = {}
            too_long = {}

            for update in updates.updates:
                channel_id = getattr(
                    getattr(
                        getattr(
                            update, "message", None
                        ), "peer_id", None
                    ), "channel_id", None
                ) or getattr(update, "channel_id", None)

                pts = getattr(update, "pts", None)
                pts_count = getattr(update, "pts_count", None)
                qts = getattr(update, "qts", None)

                if isinstance(update, raw.types.UpdateChannelTooLong):
                    too_long[utils.get_channel_id(channel_id)] = pts
                elif pts:
                    key = utils.get_channel_id(channel_id) if channel_id else 0
                    known = pending_states.get(key, (key, None, None, updates.date, updates.seq))

                    if known[1] is None or pts > known[1]:
                        pending_states[key] = (key, pts) + known[2:]

                if qts:
                    known = pending_states.get(0, (0, None, None, updates.date, updates.seq))

                    if known[2] is None or qts > known[2]:
                        pending_states[0] = known[:2] + (qts,) + known[3:]

                if isinstance(update, raw.types.UpdateNewChannelMessage) and is_min:
                    message = update.message

                    if not isinstance(message, raw.types.MessageEmpty):
                        try:
                            diff = await self.invoke(
                                raw.functions.updates.GetChannelDifference(
                                    channel=utils.input_peer_to_input_channel(
                                        await self.resolve_peer(utils.get_channel_id(channel_id))
                                    ),
                                    filter=raw.types.ChannelMessagesFilter(
                                        ranges=[raw.types.MessageRange(
                                            min_id=update.message.id,
                                            max_id=update.message.id
                                        )]
                                    ),
                                    pts=pts - pts_count,
                                    limit=pts,
                                    force=False
                                )
                            )
                        # a flooded difference fetch is best-effort like the rest:
                        # letting it raise would drop every update after this one
                        # in the batch, and the saved pts makes the next gap
                        # recovery re-fetch whatever was missed anyway
                        except (ChannelPrivate, PersistentTimestampOutdated, PersistentTimestampInvalid, Flood, TimeoutError):
                            pass
                        except (OSError, InternalServerError, ServiceUnavailable, Flood, FloodWait) as e:
                            # one failed lookup must not drop the rest of the batch
                            log.warning(
                                '[%s] Could not fetch the channel difference for %s: %s',
                                self.name, channel_id, e,
                            )
                        else:
                            if not isinstance(diff, raw.types.updates.ChannelDifferenceEmpty):
                                await self.fetch_peers(diff.users)
                                await self.fetch_peers(diff.chats)
                                users.update({u.id: u for u in diff.users})
                                chats.update({c.id: c for c in diff.chats})

                await self.dispatcher.enqueue_update(update, users, chats)

            for state in pending_states.values():
                await self._save_update_state(state)

            # tdlib repairs update gaps the moment they are seen
            # (UpdatesManager::repair_pts_gap / fill_gap): a seq jump in a live
            # batch means updates were lost, so recover the difference in the
            # background instead of waiting for the watchdog or UpdatesTooLong
            seq = getattr(updates, "seq", None)
            if seq:
                if self._last_seq is not None and seq > self._last_seq + 1:
                    self._recover_seq_gap()
                self._last_seq = seq

            for key, pts in too_long.items():
                self._recover_too_long(key, pts)
        elif isinstance(updates, (raw.types.UpdateShortMessage, raw.types.UpdateShortChatMessage)):
            await self._save_update_state(
                (
                    0,
                    updates.pts,
                    None,
                    updates.date,
                    None
                )
            )

            # the pts was already saved above, so a flooded or timed-out
            # difference is simply retried by the next short update
            try:
                diff = await self.invoke(
                    raw.functions.updates.GetDifference(
                        pts=updates.pts - updates.pts_count,
                        date=updates.date,
                        qts=-1
                    )
                )
            except (Flood, TimeoutError):
                pass
            except (RPCError, OSError) as e:
                # the pts was already saved above, so the batch keeps going and
                # only this message misses its difference
                log.warning('[%s] Could not fetch the difference for a short message: %s', self.name, e)
                return
            else:
                if diff.new_messages:
                    await self.dispatcher.enqueue_update(
                        raw.types.UpdateNewMessage(
                            message=diff.new_messages[0],
                            pts=updates.pts,
                            pts_count=updates.pts_count
                        ),
                        {u.id: u for u in diff.users},
                        {c.id: c for c in diff.chats}
                    )
                else:
                    if diff.other_updates:  # The other_updates list can be empty
                        await self.dispatcher.enqueue_update(diff.other_updates[0], {}, {})
        elif isinstance(updates, raw.types.UpdateShort):
            await self.dispatcher.enqueue_update(updates.update, {}, {})

            qts = getattr(updates.update, "qts", None)

            if qts:
                await self._save_update_state((0, None, qts, updates.date, None))
        elif isinstance(updates, raw.types.UpdatesTooLong):
            self._recover_too_long(0, None)

    def _recover_too_long(self, key, pts):
        if key in self._recovering:
            return

        known_pts = self._state_marks.get(key, (None, None))[0]

        if pts is not None and known_pts is not None and known_pts >= pts:
            return

        self._recovering.add(key)
        utils.run_in_background(self._recover_too_long_state(key, pts))

    async def _recover_too_long_state(self, key, pts):
        try:
            if key in self._state_marks:
                await self.recover_gaps(key)
            elif key == 0:
                state = await self.invoke(raw.functions.updates.GetState())
                await self._save_update_state((0, state.pts, state.qts, state.date, state.seq))
            elif pts is not None:
                await self._save_update_state((key, pts, None, None, None))
        except Exception:
            log.exception("Recovery after too long update failed for %s", key)
        finally:
            self._recovering.discard(key)

    def _recover_seq_gap(self):
        # one background recovery at a time; the watchdog stays the backstop
        if 0 in self._recovering:
            return

        self._recovering.add(0)
        utils.run_in_background(self._recover_seq_gap_state(), self.loop)

    async def _recover_seq_gap_state(self):
        try:
            await self.recover_gaps(0)
        except Exception:
            log.exception("Recovery after a seq gap failed")
        finally:
            self._recovering.discard(0)

    async def load_session(self):
        self._rebuild_loop_bound_state()
        self._state_marks = {}
        self._last_seq = None
        await self.storage.open()

        session_empty = any([
            await self.storage.test_mode() is None,
            await self.storage.auth_key() is None,
            await self.storage.user_id() is None,
            await self.storage.is_bot() is None
        ])

        if session_empty:
            if not self.api_id or not self.api_hash:
                raise AttributeError("The API key is required for new authorizations. "
                                     "More info: https://vekgram.com/start/auth")

            await self.storage.api_id(self.api_id)

            await self.storage.dc_id(2)

            if self.test_mode:
                await self.storage.server_address("2001:67c:4e8:f002::e" if self.ipv6 else "149.154.167.40")
                await self.storage.port(80)
            else:
                await self.storage.server_address("2001:67c:4e8:f002::a" if self.ipv6 else "149.154.167.51")
                await self.storage.port(443)

            await self.storage.date(0)

            await self.storage.test_mode(self.test_mode)
            await self.storage.auth_key(
                await Auth(
                    self,
                    await self.storage.dc_id(),
                    await self.storage.test_mode()
                ).create()
            )
            await self.storage.user_id(None)
            await self.storage.is_bot(None)
        else:
            # Needed for migration from storage v2 to v3
            if not await self.storage.api_id():
                if self.api_id:
                    await self.storage.api_id(self.api_id)
                else:
                    while True:
                        try:
                            value = int(await ainput("Enter the api_id part of the API key: "))

                            if value <= 0:
                                print("Invalid value")
                                continue

                            confirm = await ainput(f'Is "{value}" correct? (y/N): ')

                            if confirm.lower() == "y":
                                await self.storage.api_id(value)
                                break
                        except EOFError:
                            raise AttributeError(
                                "This session predates the stored api_id and there is "
                                "no terminal to read one from. Pass api_id to Client()."
                            ) from None
                        except Exception as e:
                            print(e)

    def load_plugins(self):
        if self.plugins:
            plugins = self.plugins.copy()

            for option in ["include", "exclude"]:
                if plugins.get(option, []):
                    plugins[option] = [
                        (i.split()[0], i.split()[1:] or None)
                        for i in self.plugins[option]
                    ]
        else:
            return

        if plugins.get("enabled", True):
            root = plugins["root"]
            include = plugins.get("include", [])
            exclude = plugins.get("exclude", [])

            count = 0

            if not include:
                for path in sorted(Path(root.replace(".", "/")).rglob("*.py")):
                    module_path = '.'.join(path.parent.parts + (path.stem,))
                    module = import_module(module_path)

                    for name in list(vars(module)):
                        for handler, group in _plugin_handlers(getattr(module, name)) or ():
                            if not isinstance(group, int):
                                log.warning('[%s] [LOAD] Ignoring %s("%s") from "%s": the group must be an int, got %r',
                                            self.name, type(handler).__name__, name, module_path, group)
                                continue

                            self.add_handler(handler, group)

                            log.info('[{}] [LOAD] {}("{}") in group {} from "{}"'.format(
                                self.name, type(handler).__name__, name, group, module_path))

                            count += 1
            else:
                for path, handlers in include:
                    module_path = root + "." + path
                    warn_non_existent_functions = True

                    try:
                        module = import_module(module_path)
                    except ImportError:
                        log.warning('[%s] [LOAD] Ignoring non-existent module "%s"', self.name, module_path)
                        continue

                    if "__path__" in dir(module):
                        log.warning('[%s] [LOAD] Ignoring namespace "%s"', self.name, module_path)
                        continue

                    if handlers is None:
                        handlers = vars(module).keys()
                        warn_non_existent_functions = False

                    for name in list(handlers):
                        pairs = _plugin_handlers(getattr(module, name, None))

                        if pairs is None:
                            if warn_non_existent_functions:
                                log.warning('[{}] [LOAD] Ignoring non-existent function "{}" from "{}"'.format(
                                    self.name, name, module_path))
                            continue

                        for handler, group in pairs:
                            if not isinstance(group, int):
                                log.warning('[%s] [LOAD] Ignoring %s("%s") from "%s": the group must be an int, got %r',
                                            self.name, type(handler).__name__, name, module_path, group)
                                continue

                            self.add_handler(handler, group)

                            log.info('[{}] [LOAD] {}("{}") in group {} from "{}"'.format(
                                self.name, type(handler).__name__, name, group, module_path))

                            count += 1

            if exclude:
                for path, handlers in exclude:
                    module_path = root + "." + path
                    warn_non_existent_functions = True

                    try:
                        module = import_module(module_path)
                    except ImportError:
                        log.warning('[%s] [UNLOAD] Ignoring non-existent module "%s"', self.name, module_path)
                        continue

                    if "__path__" in dir(module):
                        log.warning('[%s] [UNLOAD] Ignoring namespace "%s"', self.name, module_path)
                        continue

                    if handlers is None:
                        handlers = vars(module).keys()
                        warn_non_existent_functions = False

                    for name in list(handlers):
                        pairs = _plugin_handlers(getattr(module, name, None))

                        if pairs is None:
                            if warn_non_existent_functions:
                                log.warning('[{}] [UNLOAD] Ignoring non-existent function "{}" from "{}"'.format(
                                    self.name, name, module_path))
                            continue

                        for handler, group in pairs:
                            if not isinstance(group, int):
                                continue

                            self.remove_handler(handler, group)

                            log.info('[{}] [UNLOAD] {}("{}") from group {} in "{}"'.format(
                                self.name, type(handler).__name__, name, group, module_path))

                            count -= 1

            if count > 0:
                log.info('[{}] Successfully loaded {} plugin{} from "{}"'.format(
                    self.name, count, "s" if count > 1 else "", root))
            else:
                log.warning('[%s] No plugin loaded from "%s"', self.name, root)

    async def handle_download(self, packet):
        file_id, directory, file_name, in_memory, file_size, progress, progress_args = packet[:7]
        priority = packet[7] if len(packet) > 7 else 0

        loop = asyncio.get_running_loop()
        resume_offsets = None
        record_fd = None

        # human-like workload jitter: a short think-time, plus a rare heavy
        # pause between files - only ever adds delay, never speeds anything up
        await asyncio.sleep(think_time() + workload_pause())

        if not in_memory:
            directory = resolve_download_dir(directory)
            temp_file_path = os.path.abspath(re.sub("\\\\", "/", os.path.join(directory, file_name))) + ".temp"
            sidecar_path = temp_file_path + ".parts"

            if file_size > 0:
                # chunk offsets already on disk from an interrupted attempt; the
                # sidecar makes the resume survive a process restart
                if os.path.exists(sidecar_path):
                    try:
                        with open(sidecar_path, "rb") as sidecar:
                            data = sidecar.read()
                        resume_offsets = {
                            struct.unpack_from("<Q", data, at)[0]
                            for at in range(0, len(data) - 7, 8)
                        }
                    except OSError:
                        resume_offsets = set()

            if resume_offsets is not None and os.path.exists(temp_file_path):
                # resuming an interrupted attempt: reopen the pre-sized temp file
                opening = loop.run_in_executor(self.executor, _open_existing_download_file, temp_file_path, file_size)
            else:
                # a sidecar without its temp file records chunks that are not on
                # disk: resuming from it would leave holes, so start over instead
                resume_offsets = None
                opening = loop.run_in_executor(
                    self.executor, open_download_file, directory, temp_file_path, file_size
                )

            try:
                file = await asyncio.shield(opening)
            except asyncio.CancelledError:
                # the open goes on in its thread; whatever it opens is dropped there
                def discard_opened(done):
                    if not done.cancelled() and done.exception() is None:
                        self.executor.submit(discard_download_file, done.result(), temp_file_path)

                opening.add_done_callback(discard_opened)
                raise

            if file_size > 0:
                # the directory exists now (open_download_file created it), so the
                # sidecar can be opened; it records the offsets already on disk
                record_fd = os.open(sidecar_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        else:
            temp_file_path = os.path.abspath(re.sub("\\\\", "/", os.path.join(directory, file_name))) + ".temp"
            file = BytesIO()

        def _record(offset: int) -> None:
            if record_fd is not None:
                try:
                    os.write(record_fd, struct.pack("<Q", offset))
                except OSError:
                    pass

        # the temp file is pre-sized, so its length says nothing about what
        # arrived: on disk get_file counts what it writes, in memory every
        # chunk is counted here
        written = [0]

        try:
            # cap how many files stream from this DC at once, by size class
            # (file_id is None for a few in-memory downloads; those share DC 0)
            _dc_id = file_id.dc_id if file_id is not None else 0
            _slot = self._dc_file_slot(_dc_id, file_size)
            _wp = self.wire_profile
            _kind = "large" if file_size > self.small_file_bytes else "small"

            if _wp is not None:
                _wp.record_dc_file(_dc_id, _kind, +1)

            try:
                async with _slot:
                    # closed here and not whenever the generator is collected: a write that
                    # fails mid-download would otherwise keep the transfer slot and its
                    # read-ahead running past the error
                    async with contextlib.aclosing(
                        self.get_file(file_id, file_size, 0, 0, progress, progress_args, priority=priority, _write_file=None if in_memory else file, _resume=resume_offsets, _record=None if in_memory else _record, _written=None if in_memory else written)
                    ) as chunks:
                        async for chunk in chunks:
                            if in_memory:
                                file.write(chunk)
                                written[0] += len(chunk)
            finally:
                if _wp is not None:
                    _wp.record_dc_file(_dc_id, _kind, -1)

            if 0 < file_size and written[0] < file_size:
                raise IncompleteDownload(file_size, written[0])
        except BaseException as e:
            if not isinstance(e, (pyrogram.StopTransmission, asyncio.CancelledError)):
                self.transfer_metrics.add("errors")

            if record_fd is not None:
                os.close(record_fd)
                record_fd = None

            if not in_memory:
                # a preallocated temp file plus its sidecar is a resumable download:
                # keep both so the next attempt continues where this one stopped —
                # except when the server itself ended the file short (or the size
                # is unknown): there is nothing left to resume, so the partial is
                # removed, off the loop thread and shielded against a second cancel
                if file_size <= 0 or isinstance(e, IncompleteDownload):
                    await asyncio.shield(
                        loop.run_in_executor(self.executor, discard_download_file, file, temp_file_path)
                    )
                else:
                    file.close()

            if isinstance(e, pyrogram.StopTransmission):
                return None

            raise e
        else:
            if record_fd is not None:
                os.close(record_fd)
                record_fd = None

            if in_memory:
                file.name = file_name
                return file
            else:
                file_path = os.path.splitext(temp_file_path)[0]
                # close plus the rename of a multi-GiB temp file, off the loop
                # thread: both can block on a slow disk and the loop should not
                # pay for them
                await loop.run_in_executor(
                    self.executor, finish_download_file, file, temp_file_path, file_path
                )
                return file_path

    async def get_file(
        self,
        file_id: FileId,
        file_size: int = 0,
        limit: int = 0,
        offset: int = 0,
        progress: Optional[Callable] = None,
        progress_args: tuple = (),
        priority: int = 0,
        _write_file: object = None,
        _resume: Optional[set] = None,
        _record: Optional[Callable] = None,
        _written: Optional[List[int]] = None,
    ) -> AsyncGenerator[bytes, None]:
        sem = self.get_file_semaphore
        # a plain asyncio.Semaphore injected in place of ours takes no priority
        queue_started = time.monotonic()
        async with (sem.acquire(priority) if isinstance(sem, PrioritySemaphore) else sem):
            self.transfer_metrics.add(
                "download_queue_wait_seconds", time.monotonic() - queue_started
            )
            file_type = file_id.file_type

            if file_type == FileType.CHAT_PHOTO:
                if file_id.chat_id > 0:
                    peer = raw.types.InputPeerUser(
                        user_id=file_id.chat_id,
                        access_hash=file_id.chat_access_hash
                    )
                else:
                    if file_id.chat_access_hash == 0:
                        peer = raw.types.InputPeerChat(
                            chat_id=-file_id.chat_id
                        )
                    else:
                        peer = raw.types.InputPeerChannel(
                            channel_id=utils.get_channel_id(file_id.chat_id),
                            access_hash=file_id.chat_access_hash
                        )

                location = raw.types.InputPeerPhotoFileLocation(
                    peer=peer,
                    photo_id=file_id.media_id,
                    big=file_id.thumbnail_source in (
                        ThumbnailSource.CHAT_PHOTO_BIG,
                        ThumbnailSource.CHAT_PHOTO_BIG_LEGACY
                    )
                )
            elif file_type == FileType.PHOTO:
                location = raw.types.InputPhotoFileLocation(
                    id=file_id.media_id,
                    access_hash=file_id.access_hash,
                    file_reference=file_id.file_reference,
                    thumb_size=file_id.thumbnail_size
                )
            else:
                location = raw.types.InputDocumentFileLocation(
                    id=file_id.media_id,
                    access_hash=file_id.access_hash,
                    file_reference=file_id.file_reference,
                    thumb_size=file_id.thumbnail_size
                )

            current = 0
            total = abs(limit) or (1 << 31) - 1
            chunk_size = 1024 * 1024
            offset_bytes = abs(offset) * chunk_size
            _last_progress_time = 0.0
            _last_reported = -1

            async def _report(sent: int) -> None:
                nonlocal _last_reported

                if not progress:
                    return

                sent = min(sent, file_size) if file_size else sent

                if not progress_due(sent, file_size, _last_reported, chunk_size):
                    return

                _last_reported = sent

                func = functools.partial(
                    progress,
                    sent,
                    file_size,
                    *progress_args
                )

                try:
                    if inspect.iscoroutinefunction(progress):
                        await func()
                    else:
                        await asyncio.get_running_loop().run_in_executor(self.executor, func)
                except pyrogram.StopTransmission:
                    raise
                except Exception as e:
                    log.warning(f"Download progress callback error: {e}")

            dc_id = file_id.dc_id
            pool_lease = contextlib.AsyncExitStack()
            cdn_lease = contextlib.AsyncExitStack()
            _paced_early = False
            _active_key = None

            try:
                _is_bot = self.me.is_bot if hasattr(self.me, 'is_bot') else False
                _is_premium = self.me.is_premium if hasattr(self.me, 'is_premium') else False

                dl_pool_size, dl_workers_per_session, dl_rate, dl_burst = _download_tier_params(
                    _is_bot, _is_premium
                )

                total_chunks = math.ceil((file_size - offset_bytes) / chunk_size)
                # vary the per-file pool by ±1: exact pool sizes are a fingerprint
                pool_size = pool_size_jitter(min(dl_pool_size, total_chunks))
                needs_pool = min(total, total_chunks) > 1
                _paced_early = _is_bot or not _is_premium
                pool_has_aux = False

                if needs_pool:
                    if _paced_early:
                        # leave the sessions already demanded by transfers that
                        # are running on this DC, so a new file does not crowd
                        # them out of the pool cap
                        pool_size = max(0, pool_size - self._media_pool_demand.get(dc_id, 0))

                    pool_task = await pool_lease.enter_async_context(
                        self._media_pool(dc_id, pool_size)
                    )

                    # aux sources: other accounts shard the same file's parts, so
                    # each account runs a modest per-session rate (human-like)
                    # while the aggregate throughput scales with the account count
                    for other in getattr(self, "aux_sources", None) or []:
                        try:
                            extra = await other._get_media_session_pool(dc_id, pool_size)
                        except Exception:
                            continue

                        for extra_session in extra or []:
                            if all(extra_session is not x for x in await pool_task):
                                pool_task = _as_task(list(await pool_task) + [extra_session])
                                pool_has_aux = True

                session = await self.get_session(dc_id, is_media=True)

                _write_mode = _write_file is not None and file_size > 0
                _write_fd = _write_file.fileno() if _write_mode else -1
                # resume only makes sense when chunks land on disk at known offsets
                _resume = _resume if _write_mode else None
                if _written is not None and _resume:
                    # chunks a previous attempt already put on disk count as written
                    _written[0] += sum(
                        min(chunk_size, file_size - at) if file_size > 0 else chunk_size
                        for at in _resume
                    )
                data_ready = asyncio.Event()
                # paced transfers each own two read-ahead slots outside the
                # shared budget and hold at most a quarter of it, so one paused
                # stream cannot starve the others
                buffer_slots = ReadAhead(
                    self.read_ahead_slots,
                    max(ReadAhead.OWN_SLOTS, self.MAX_READ_AHEAD_CHUNKS // 4)
                    if _paced_early and not _write_mode else None,
                    ReadAhead.OWN_SLOTS if _paced_early else 0,
                )
                # write-mode downloads draw from the tighter disk budget: a
                # chunk stays resident until its offloaded pwrite completes
                disk_slots = ReadAhead(self.disk_write_slots)
                received = {}
                work = asyncio.Queue()
                tasks = []
                # chunk writes offloaded to the executor; awaited before the
                # generator exits so no write/record is lost on cancellation
                _pending_writes = set()
                _done_count = 0
                _total_chunks = 0
                # bots and plain users are paced; premium users have the
                # bandwidth and are left unpaced
                _paced = _is_bot or not _is_premium
                if _paced:
                    # one pacer per (client, DC): parallel transfers on the same
                    # DC share the quota instead of multiplying it into a flood
                    # herd, while different DCs stay isolated - a pacer shared
                    # across DCs would let one DC's floods drag every other DC's
                    # rate down (this is what made DC 5/1 files crawl)
                    _getfile_rate = self._transfer_shared.setdefault(
                        ("download_pacer", dc_id),
                        AdaptiveBucket(rate=dl_rate, ceiling=max(dl_rate, 150), burst=dl_burst),
                    )
                    # T4: adaptive per-DC in-flight window (tdesktop
                    # download_manager_mtproto style: grows on success, halves on
                    # flood/timeout) instead of a fixed semaphore when enabled
                    if env_flag("VEKGRAM_DL_ADAPTIVE_WINDOW", True):
                        _window = self._transfer_shared.setdefault(
                            ("download_window", dc_id),
                            AdaptiveWindow(
                                dl_pool_size * dl_workers_per_session,
                                int(env_float("VEKGRAM_DL_WINDOW_MAX", 24)),
                            ),
                        )
                        _in_flight = None
                    else:
                        _window = None
                        _in_flight = self._transfer_shared.setdefault(
                            "download_in_flight",
                            asyncio.Semaphore(max(1, dl_pool_size * dl_workers_per_session)),
                        )
                    # T3: count active paced files on this DC so each gets a fair
                    # share of the window instead of the first file taking all
                    _active_key = ("dl_active", dc_id)
                    self._transfer_shared[_active_key] = self._transfer_shared.get(_active_key, 0) + 1
                    _active_dc_files = self._transfer_shared[_active_key]
                else:
                    _getfile_rate = AdaptiveBucket(
                        rate=dl_rate, ceiling=max(dl_rate, 150), burst=dl_burst
                    )
                    _in_flight = None
                    _window = None
                    _active_dc_files = 1
                # fresh per file: one file's flood episode must not mute or
                # delay another file's logging/ pacing state
                _dl_flood_gate = FloodWaitGate()

                def _chunk_timeout(offset: int) -> float:
                    # T6: the last two chunks of a known-size file get a short
                    # deadline - the finish must not wait a full media timeout
                    # on one straggler
                    if file_size > 0 and offset >= file_size - 2 * chunk_size:
                        return min(tail_timeout_s(), Session.MEDIA_WAIT_TIMEOUT)

                    return Session.MEDIA_WAIT_TIMEOUT

                async def _invoke_chunk(offset: int, session, at: int, retries: int, timeout: float, pool):
                    """One GetFile, speculatively re-issued on another pool session if
                    it stays slow past VEKGRAM_PART_SLOW_S (T1) - a stalled tail
                    chunk must not block the file's finish (teleproto
                    requestDeadlineMs, gotd #2051, tdlib part restart)."""
                    query = raw.functions.upload.GetFile(
                        location=location, offset=offset, limit=chunk_size,
                        cdn_supported=True,
                    )
                    slow = part_slow_s()

                    if slow <= 0 or len(pool) <= 1:
                        return await session.invoke(
                            query, retries=retries, timeout=timeout, sleep_threshold=0
                        )

                    loop = asyncio.get_running_loop()
                    deadline = loop.time() + timeout
                    tasks = {
                        asyncio.ensure_future(
                            session.invoke(query, retries=retries, timeout=timeout, sleep_threshold=0)
                        )
                    }
                    speculated = 0
                    done = set()

                    while True:
                        remaining = deadline - loop.time()

                        if remaining <= 0:
                            break

                        wait_s = min(slow, remaining) if speculated == 0 else remaining
                        done, _ = await asyncio.wait(
                            tasks, timeout=wait_s, return_when=asyncio.FIRST_COMPLETED
                        )

                        if done:
                            break

                        if speculated < 2:
                            speculated += 1
                            other = pool[(at + speculated) % len(pool)]

                            if other is session and len(pool) > 1:
                                other = pool[(at + speculated + 1) % len(pool)]

                            tasks.add(
                                asyncio.ensure_future(
                                    other.invoke(
                                        query, retries=1,
                                        timeout=max(1.0, remaining), sleep_threshold=0
                                    )
                                )
                            )

                    winner = next(iter(done)) if done else None

                    for t in tasks:
                        if t is not winner:
                            t.cancel()

                    if winner is None:
                        raise TimeoutError("Request timed out")

                    return winner.result()

                async def _worker(pool, at):
                    nonlocal _done_count
                    session = pool[at % len(pool)]
                    # a chunk bound for disk stays resident until its offloaded
                    # pwrite completes, so write-mode draws the tighter budget
                    slots = disk_slots if _write_mode else buffer_slots
                    while True:
                        await slots.acquire()

                        try:
                            offset = work.get_nowait()
                        except asyncio.QueueEmpty:
                            slots.release()
                            return

                        try:
                            flood_retries = 0
                            busy = 0
                            slept = 0.0
                            drops = 0
                            retries = 1
                            short_retries = 0
                            migrated = 0

                            while True:
                                if _paced:
                                    await _getfile_rate.acquire()

                                try:
                                    if _window is not None:
                                        await _window.acquire()

                                    try:
                                        # T6: a tail chunk gets one attempt at its short
                                        # deadline - the worker loop (with session
                                        # rotation) drives the retries, so invoke's own
                                        # exponential backoff cannot park the finish
                                        t_timeout = _chunk_timeout(offset)
                                        t_retries = 1 if t_timeout < Session.MEDIA_WAIT_TIMEOUT else retries
                                        r = await _invoke_chunk(
                                            offset, session, at, t_retries, t_timeout, pool
                                        )
                                    finally:
                                        if _window is not None:
                                            await _window.release()

                                    if _window is not None:
                                        await _window.on_success()

                                    # T5: a short read before the known end of the file is
                                    # a server hiccup, not EOF - retry the same chunk
                                    # (teleproto: "a short intermediate response triggers a
                                    # retry, not a silently truncated output file")
                                    if (
                                        isinstance(r, raw.types.upload.File)
                                        and file_size > 0
                                        and 0 < len(r.bytes) < chunk_size
                                        and offset + len(r.bytes) < file_size
                                        and short_retries < 2
                                    ):
                                        short_retries += 1
                                        continue

                                    break
                                except (FileMigrate, NetworkMigrate) as e:
                                    # T7: the file moved to another DC - re-issue this
                                    # chunk on a media session of the new DC and keep
                                    # the progress made so far (core.telegram.org/api/files)
                                    new_dc = int(getattr(e, "value", 0) or 0)

                                    if new_dc and new_dc != session.dc_id and migrated < 3:
                                        migrated += 1
                                        log.info(
                                            '[%s] File moved to DC %s, continuing there',
                                            self.name, new_dc,
                                        )
                                        session = await self.get_session(new_dc, is_media=True)
                                        continue

                                    raise
                                except (InternalServerError, ServiceUnavailable) as e:
                                    # the DC is busy: cut this DC's shared pacer and
                                    # back off 1, 2, 4, ... 30 s, for up to
                                    # 30 * MAX_RETRIES s per part, instead of letting
                                    # one 503 end the whole file after the retries
                                    amount = min(2 ** busy, 30)

                                    if slept + amount > 30 * Session.MAX_RETRIES:
                                        raise

                                    busy += 1
                                    slept += amount
                                    _getfile_rate.on_flood()

                                    if _window is not None:
                                        await _window.on_flood()

                                    log.warning(
                                        '[%s] Retrying "upload.GetFile" in %s seconds due to: %s',
                                        self.name, amount, e,
                                    )
                                    await asyncio.sleep(amount + flood_wait_jitter(amount))
                                except (OSError, TimeoutError) as e:
                                    if _window is not None and isinstance(e, TimeoutError):
                                        await _window.on_flood()

                                    if not _paced:
                                        if retries > 1:
                                            raise

                                        retries = Session.MAX_RETRIES
                                        continue

                                    drops += 1

                                    if drops >= Session.MAX_RETRIES:
                                        raise

                                    # a dropped connection is retried on another
                                    # session of the pool, with a small retry budget
                                    # per drop so it is not reset for good
                                    retries = 2
                                    session = pool[(at + drops) % len(pool)]
                                    continue
                                except (FloodWait, FloodPremiumWait) as e:
                                    amount = e.value

                                    if flood_retries >= Session.MAX_RETRIES:
                                        raise

                                    flood_retries += 1
                                    if _paced and len(pool) > 1:
                                        # re-fire the retry on another session of the
                                        # pool so flooded workers do not pile onto one
                                        session = pool[(at + flood_retries) % len(pool)]
                                    self.transfer_metrics.add("flood_waits")
                                    self.transfer_metrics.add("flood_wait_seconds", amount)
                                    self.transfer_metrics.add("retries")
                                    _getfile_rate.on_flood()

                                    if _window is not None:
                                        await _window.on_flood()

                                    # the pacer's on_flood already cut the rate and
                                    # every worker re-acquires it before the retry,
                                    # so the re-fire is paced, not a herd. The gate's
                                    # arm() only keeps the log to one warning per
                                    # episode. wzgram sleeps exactly the server-asked
                                    # amount - a shared deadline plus jitter only
                                    # adds delay on top of the full wait.
                                    warn = await _dl_flood_gate.arm(amount)
                                    (log.warning if warn else log.debug)(
                                        '[%s] Waiting for %s seconds before continuing (required by "upload.GetFile")',
                                        self.name, amount,
                                    )
                                    await asyncio.sleep(amount + flood_wait_jitter(amount))
                        except BaseException:
                            slots.release()
                            raise

                        _getfile_rate.on_success()
                        chunk_data = r.bytes
                        self.transfer_metrics.add("download_bytes", len(chunk_data))
                        r = None

                        if _write_mode:
                            # off the loop thread: a blocking pwrite would stall
                            # every other session on a slow disk; the sidecar
                            # record rides along inside the same unit
                            await _offload_write(self.loop, self.executor, _write_fd, chunk_data, offset, record=_record, pending=_pending_writes)
                            slots.release()

                            if _written is not None:
                                _written[0] += len(chunk_data)
                        else:
                            received[offset] = chunk_data

                        _done_count += 1
                        data_ready.set()

                        chunk_len = len(chunk_data)
                        chunk_data = None

                        if chunk_len < chunk_size:
                            return

                async def _launch(start):
                    nonlocal _total_chunks, _done_count
                    chunks_needed = min(
                        total - 1,
                        math.ceil((file_size - start) / chunk_size),
                    )

                    if chunks_needed <= 0:
                        return []

                    pool = await pool_task

                    if _paced and not pool_has_aux:
                        pool = pool[:dl_pool_size]

                    n_sessions = len(pool)

                    if not n_sessions:
                        return []

                    _total_chunks = chunks_needed

                    # T3: fair share - with N paced files active on this DC, each
                    # file gets base//N workers (min 2), so one big file's herd
                    # cannot starve the others' tails (tdlib ResourceManager
                    # priorities, gotd #1878 scheduler)
                    base_workers = dl_pool_size * dl_workers_per_session

                    if _paced and env_flag("VEKGRAM_DL_FAIR_SHARE", True):
                        fair_workers = max(2, base_workers // max(1, _active_dc_files))
                    else:
                        fair_workers = base_workers

                    n_workers = min(fair_workers, chunks_needed)

                    pending = []

                    for i in range(chunks_needed):
                        at = start + i * chunk_size

                        if _resume is not None and at in _resume:
                            # already on disk from an earlier attempt: count it done,
                            # never ask the server for it again
                            _done_count += 1
                        else:
                            pending.append(at)

                    # T2: when the file is about one or two windows big, ask for the
                    # LAST chunks first - the finish must not queue behind
                    # mid-file stragglers (head-of-line blocking at the tail)
                    if (
                        env_flag("VEKGRAM_TAIL_FIRST", True)
                        and 0 < len(pending) <= 2 * n_workers
                    ):
                        k = min(n_workers, max(1, len(pending) - 1))
                        pending = pending[-k:] + pending[:-k]

                    for at in pending:
                        work.put_nowait(at)

                    started = [
                        asyncio.ensure_future(_worker(pool, i))
                        for i in range(n_workers)
                    ]

                    for t in started:
                        t.add_done_callback(lambda _: data_ready.set())

                    return started

                _prefetch = (
                    asyncio.ensure_future(_launch(offset_bytes + chunk_size))
                    if needs_pool and file_size > 0 and total > 1
                    else None
                )

                async def _drop_prefetch():
                    nonlocal _prefetch

                    if _prefetch is None:
                        return

                    pending, _prefetch = _prefetch, None
                    pending.cancel()
                    outcome = (await asyncio.gather(pending, return_exceptions=True))[0]
                    started = outcome if isinstance(outcome, list) else []

                    for t in started:
                        t.cancel()

                    if started:
                        await asyncio.gather(*started, return_exceptions=True)

                    if _pending_writes:
                        await asyncio.gather(*list(_pending_writes), return_exceptions=True)

                    buffer_slots.release_all()
                    disk_slots.release_all()

                _resumed_first = _resume is not None and offset_bytes in _resume

                if _write_mode and not _resumed_first:
                    # the first chunk is fetched outside the worker pool; it draws
                    # a disk slot itself so resident chunks stay inside the shared
                    # budget no matter how many transfers run at once (released
                    # after its write, or by release_all on any drop path)
                    await disk_slots.acquire()

                try:
                    if _resumed_first:
                        # the first chunk is already on disk: no request, no rewrite
                        r = raw.types.upload.File(
                            type=raw.types.storage.FilePartial(),
                            mtime=0,
                            bytes=b"",
                        )
                    else:
                        first_flood_retries = 0
                        first_short = 0
                        first_migrated = 0
                        while True:
                            if _paced:
                                await _getfile_rate.acquire()

                            try:
                                r = await session.invoke(
                                    raw.functions.upload.GetFile(
                                        location=location,
                                        offset=offset_bytes,
                                        limit=chunk_size,
                                        cdn_supported=True,
                                    ),
                                    timeout=_chunk_timeout(offset_bytes),
                                    sleep_threshold=0
                                )

                                # T5: short read before the known end is a hiccup, retry
                                if (
                                    isinstance(r, raw.types.upload.File)
                                    and file_size > 0
                                    and 0 < len(r.bytes) < chunk_size
                                    and offset_bytes + len(r.bytes) < file_size
                                    and first_short < 2
                                ):
                                    first_short += 1
                                    continue

                                _getfile_rate.on_success()
                                break
                            except (FileMigrate, NetworkMigrate) as e:
                                # T7: continue the first chunk on a session of the new DC
                                new_dc = int(getattr(e, "value", 0) or 0)

                                if new_dc and new_dc != session.dc_id and first_migrated < 3:
                                    first_migrated += 1
                                    session = await self.get_session(new_dc, is_media=True)
                                    continue

                                raise
                            except (FloodWait, FloodPremiumWait) as e:
                                if first_flood_retries >= Session.MAX_RETRIES:
                                    raise
                                first_flood_retries += 1
                                self.transfer_metrics.add("flood_waits")
                                self.transfer_metrics.add("flood_wait_seconds", e.value)
                                self.transfer_metrics.add("retries")
                                _getfile_rate.on_flood()
                                amount = e.value
                                warn = await _dl_flood_gate.arm(amount)
                                (log.warning if warn else log.debug)(
                                    '[%s] Waiting for %s seconds before continuing (required by "upload.GetFile")',
                                    self.name, amount,
                                )
                                await asyncio.sleep(amount + flood_wait_jitter(amount))
                except BaseException:
                    await _drop_prefetch()
                    raise

                if isinstance(r, raw.types.upload.File):
                    first_chunk = r.bytes
                    self.transfer_metrics.add("download_bytes", len(first_chunk))
                    r = None

                    try:
                        yield first_chunk
                        if _write_file is not None and not _resumed_first:
                            if _write_mode:
                                # write at this chunk's offset, before it advances
                                await _offload_write(self.loop, self.executor, _write_fd, first_chunk, offset_bytes, pending=_pending_writes)
                                disk_slots.release()

                                if _written is not None:
                                    _written[0] += len(first_chunk)
                            else:
                                _write_file.seek(0)
                                _write_file.write(first_chunk)

                                if _written is not None:
                                    _written[0] += len(first_chunk)
                        current += 1
                        offset_bytes += chunk_size

                        first_len = min(chunk_size, file_size) if _resumed_first else len(first_chunk)
                        first_chunk = None

                        await _report(offset_bytes)
                    except BaseException:
                        await _drop_prefetch()
                        raise

                    if not first_len or first_len < chunk_size or current >= total:
                        # T5: short first chunk before the known end = truncated
                        # stream, fail loudly in memory mode (disk mode is checked
                        # by handle_download's IncompleteDownload)
                        if (
                            first_len
                            and first_len < chunk_size
                            and file_size > 0
                            and offset_bytes - chunk_size + first_len < file_size
                            and not _write_mode
                        ):
                            await _drop_prefetch()
                            raise IncompleteDownload(file_size, offset_bytes - chunk_size + first_len)

                        await _drop_prefetch()
                        return

                    # Sequential fallback when file size is unknown
                    if file_size <= 0:
                        while current < total:
                            r = await session.invoke(
                                raw.functions.upload.GetFile(
                                    location=location,
                                    offset=offset_bytes,
                                    limit=chunk_size,
                                    cdn_supported=True,
                                ),
                                timeout=Session.MEDIA_WAIT_TIMEOUT,
                                sleep_threshold=30,
                            )
                            chunk = r.bytes
                            if not chunk:
                                return
                            yield chunk
                            if _write_file is not None:
                                await _offload_write(self.loop, self.executor, _write_file.fileno(), chunk, offset_bytes, pending=_pending_writes)

                                if _written is not None:
                                    _written[0] += len(chunk)
                            current += 1
                            offset_bytes += chunk_size

                            await _report(offset_bytes)

                            if len(chunk) < chunk_size or current >= total:
                                return
                        return

                    if _prefetch is not None:
                        pending, _prefetch = _prefetch, None
                        tasks = await pending
                    else:
                        tasks = await _launch(offset_bytes)

                    _reported_count = -1
                    _last_done = _done_count
                    _last_progress = time.monotonic()

                    def _watchdog() -> None:
                        # T10: fail only on zero progress - a part may overrun its
                        # own deadline while the transfer as a whole still moves
                        nonlocal _last_done, _last_progress

                        if _done_count != _last_done:
                            _last_done = _done_count
                            _last_progress = time.monotonic()
                            return

                        limit = stall_s()

                        if limit > 0 and time.monotonic() - _last_progress > limit:
                            raise TimeoutError(
                                f"Download stalled: no chunk completed for {limit:.0f}s"
                            )

                    try:
                        while current < total:
                            if _write_mode:
                                if _done_count >= _total_chunks:
                                    await _report(offset_bytes + _done_count * chunk_size)
                                    return
                                for t in tasks:
                                    if t.done() and not t.cancelled():
                                        exc = t.exception()
                                        if exc is not None:
                                            raise exc
                                if all(t.done() for t in tasks):
                                    return
                                try:
                                    await asyncio.wait_for(data_ready.wait(), 0.5)
                                except asyncio.TimeoutError:
                                    pass
                                data_ready.clear()
                                _watchdog()

                                if _done_count != _reported_count:
                                    _reported_count = _done_count
                                    await _report(offset_bytes + _done_count * chunk_size)

                                yield b""
                            else:
                                while offset_bytes not in received:
                                    for t in tasks:
                                        if t.done() and not t.cancelled():
                                            exc = t.exception()
                                            if exc is not None:
                                                raise exc
                                    if all(t.done() for t in tasks):
                                        # T5: every worker exited but the expected offset
                                        # never arrived - with a known size that is a
                                        # truncated file, fail loudly instead of ending
                                        # the stream short
                                        if file_size > 0 and offset_bytes < file_size:
                                            raise IncompleteDownload(file_size, offset_bytes)

                                        return
                                    try:
                                        await asyncio.wait_for(data_ready.wait(), 1.0)
                                    except asyncio.TimeoutError:
                                        pass
                                    data_ready.clear()
                                    _watchdog()

                                chunk = received.pop(offset_bytes)
                                buffer_slots.release()
                                yield chunk
                                current += 1
                                offset_bytes += chunk_size

                                await _report(offset_bytes)

                                if len(chunk) < chunk_size or current >= total:
                                    # T5: a short chunk before the known end means the
                                    # stream is truncated - say so, don't return quietly
                                    if (
                                        len(chunk) < chunk_size
                                        and file_size > 0
                                        and offset_bytes - chunk_size + len(chunk) < file_size
                                    ):
                                        raise IncompleteDownload(
                                            file_size, offset_bytes - chunk_size + len(chunk)
                                        )

                                    return
                    finally:
                        for t in tasks:
                            if not t.done():
                                t.cancel()
                        if tasks:
                            await asyncio.gather(*tasks, return_exceptions=True)
                        if _pending_writes:
                            # let writes already in the executor finish (and
                            # record) before the file/sidecar are closed
                            await asyncio.gather(*list(_pending_writes), return_exceptions=True)
                        buffer_slots.release_all()
                        disk_slots.release_all()

                elif isinstance(r, raw.types.upload.FileCdnRedirect):
                    await _drop_prefetch()

                    # a fresh flat token bucket per file: the CDN path never
                    # ramps above the tier's base rate (no climb-into-flood),
                    # and being per-file it is never dragged down by floods on
                    # other DCs' files
                    _cdn_rate = TokenBucket(rate=dl_rate, burst=dl_burst)
                    _cdn_flood_gate = FloodWaitGate()  # fresh per file, like the CDN pacer
                    _report_tasks = set()
                    _stop_requested = False
                    _cdn_hashes = {h.offset: h for h in r.file_hashes}
                    _hashes_lock = asyncio.Lock()

                    async def _hashes_covering(start: int, length: int) -> list:
                        covering = []
                        at = start

                        while at < start + length:
                            h = _cdn_hashes.pop(at, None)

                            if h is None:
                                # parallel workers race for the same missing span;
                                # one fetches it, the rest reuse what landed
                                async with _hashes_lock:
                                    h = _cdn_hashes.pop(at, None)

                                    if h is None:
                                        for fetched in await session.invoke(
                                            raw.functions.upload.GetCdnFileHashes(
                                                file_token=r.file_token,
                                                offset=at
                                            )
                                        ):
                                            _cdn_hashes[fetched.offset] = fetched

                                        h = _cdn_hashes.pop(at, None)

                                CDNFileHashMismatch.check(
                                    h is not None,
                                    f"the CDN returned no hash covering offset {at}"
                                )

                            covering.append(h)
                            at = h.offset + h.limit

                        return covering

                    # One GetCdnFile per round trip caps a CDN download at one
                    # chunk per RTT; when the size is known, fetch the remaining
                    # chunks on parallel workers, the way the direct path above
                    # does. The CDN session's own in-flight cap and _cdn_rate
                    # still bound how many requests are actually on the wire.
                    cdn_chunks = (
                        min(total, math.ceil((file_size - offset_bytes) / chunk_size))
                        if file_size > 0 else 0
                    )
                    cdn_tasks = []

                    # One CDN connection caps in-flight GetCdnFile at MAX_INFLIGHT_MEDIA;
                    # spread the workers over a pool of CDN sessions. The pool is kept
                    # per DC across transfers: every session costs a full auth-key
                    # handshake, which a per-file pool would pay again on every download.
                    # _cdn_rate still bounds the total request rate.
                    cdn_pool_n = min(dl_pool_size, cdn_chunks) if cdn_chunks > 1 else 1
                    cdn_pool_task = await cdn_lease.enter_async_context(
                        self._cdn_pool(r.dc_id, cdn_pool_n)
                    )
                    cdn_pool = await cdn_pool_task

                    if not cdn_pool:
                        raise OSError(f"No CDN session available for DC {r.dc_id}")

                    cdn_session = cdn_pool[0]

                    # Prefetch the hash windows up front instead of letting the first
                    # worker of every span fetch them under a lock mid-transfer.
                    if file_size > 0 and not r.file_hashes:
                        at = offset_bytes

                        while at < file_size:
                            fetched = await session.invoke(
                                raw.functions.upload.GetCdnFileHashes(
                                    file_token=r.file_token,
                                    offset=at
                                )
                            )

                            if not fetched:
                                break

                            for h in fetched:
                                _cdn_hashes[h.offset] = h

                            nxt = fetched[-1].offset + fetched[-1].limit

                            if nxt <= at:
                                break

                            at = nxt

                    try:
                        if cdn_chunks > 1:
                            cdn_work = asyncio.Queue()
                            cdn_received = {}
                            cdn_ready = asyncio.Event()
                            _cdn_done = 0
                            _reupload_lock = asyncio.Lock()
                            _reupload_done = asyncio.Event()
                            _reupload_done.set()

                            for i in range(cdn_chunks):
                                at = offset_bytes + i * chunk_size

                                if _resume is not None and at in _resume:
                                    _cdn_done += 1
                                else:
                                    cdn_work.put_nowait(at)

                            async def _cdn_worker(sess):
                                nonlocal _cdn_done
                                slots = disk_slots if _write_mode else buffer_slots

                                while True:
                                    await slots.acquire()

                                    try:
                                        at = cdn_work.get_nowait()
                                    except asyncio.QueueEmpty:
                                        slots.release()
                                        return

                                    try:
                                        flood_retries = 0

                                        while True:
                                            await _reupload_done.wait()
                                            await _cdn_rate.acquire()

                                            try:
                                                r2 = await sess.invoke(
                                                    raw.functions.upload.GetCdnFile(
                                                        file_token=r.file_token,
                                                        offset=at,
                                                        limit=chunk_size
                                                    ),
                                                    timeout=Session.MEDIA_WAIT_TIMEOUT,
                                                    sleep_threshold=0,
                                                )
                                            except (FloodWait, FloodPremiumWait) as e:
                                                amount = e.value

                                                if flood_retries >= Session.MAX_RETRIES:
                                                    raise

                                                flood_retries += 1
                                                self.transfer_metrics.add("flood_waits")
                                                self.transfer_metrics.add(
                                                    "flood_wait_seconds", amount
                                                )
                                                self.transfer_metrics.add("retries")
                                                # a flat token bucket has no rate to cut on
                                                # flood; arm() only keeps the log to one
                                                # warning per episode, and the sleep is the
                                                # plain server-asked amount
                                                warn = await _cdn_flood_gate.arm(amount)
                                                (log.warning if warn else log.debug)(
                                                    '[%s] Waiting for %s seconds before continuing (required by "upload.GetCdnFile")',
                                                    self.name, amount,
                                                )
                                                await asyncio.sleep(amount + flood_wait_jitter(amount))
                                                continue

                                            if isinstance(r2, raw.types.upload.CdnFileReuploadNeeded):
                                                # one worker reuploads while the rest wait on the event
                                                async with _reupload_lock:
                                                    _reupload_done.clear()
                                                    try:
                                                        try:
                                                            await session.invoke(
                                                                raw.functions.upload.ReuploadCdnFile(
                                                                    file_token=r.file_token,
                                                                    request_token=r2.request_token
                                                                )
                                                            )
                                                        except VolumeLocNotFound:
                                                            return
                                                    finally:
                                                        _reupload_done.set()
                                                continue

                                            # a flat token bucket never ramps, so
                                            # there is no success hook to call
                                            break

                                        chunk = r2.bytes
                                        r2 = None

                                        # https://core.telegram.org/cdn#decrypting-files
                                        decrypted_chunk = await asyncio.get_running_loop().run_in_executor(
                                            self.crypto_executor,
                                            aes.ctr256_decrypt,
                                            chunk,
                                            r.encryption_key,
                                            bytearray(r.encryption_iv[:-4] + (at // 16).to_bytes(4, "big"))
                                        )

                                        hashes = await _hashes_covering(at, len(decrypted_chunk))

                                        # https://core.telegram.org/cdn#verifying-files
                                        def _check_all_hashes():
                                            for h in hashes:
                                                rel = h.offset - at
                                                cdn_chunk = decrypted_chunk[rel: rel + h.limit]
                                                CDNFileHashMismatch.check(
                                                    h.hash == sha256(cdn_chunk).digest(),
                                                    "h.hash == sha256(cdn_chunk).digest()"
                                                )

                                        try:
                                            await asyncio.get_running_loop().run_in_executor(self.crypto_executor, _check_all_hashes)
                                        except CDNFileHashMismatch:
                                            # T8: one bad CDN chunk is re-fetched from the
                                            # master DC once (cdn_supported=False) instead
                                            # of failing a large file at 99% - tdlib
                                            # restarts the part off-CDN the same way
                                            log.warning(
                                                '[%s] CDN chunk at %s failed its hash, re-fetching from the master DC',
                                                self.name, at,
                                            )
                                            r3 = await session.invoke(
                                                raw.functions.upload.GetFile(
                                                    location=location,
                                                    offset=at,
                                                    limit=chunk_size,
                                                    cdn_supported=False,
                                                ),
                                                timeout=Session.MEDIA_WAIT_TIMEOUT,
                                                sleep_threshold=0,
                                            )
                                            decrypted_chunk = r3.bytes
                                            r3 = None
                                            self.transfer_metrics.add("retries")
                                            # still bad after the master re-fetch -> fail
                                            await asyncio.get_running_loop().run_in_executor(self.crypto_executor, _check_all_hashes)

                                        self.transfer_metrics.add(
                                            "download_bytes", len(decrypted_chunk)
                                        )
                                    except BaseException:
                                        slots.release()
                                        raise

                                    if _write_mode:
                                        await _offload_write(self.loop, self.executor, _write_fd, decrypted_chunk, at, record=_record, pending=_pending_writes)
                                        slots.release()

                                        if _written is not None:
                                            _written[0] += len(decrypted_chunk)
                                    else:
                                        cdn_received[at] = decrypted_chunk

                                    _cdn_done += 1
                                    cdn_ready.set()

                                    if len(chunk) < chunk_size:
                                        return

                            cdn_tasks = [
                                asyncio.ensure_future(_cdn_worker(cdn_pool[i % len(cdn_pool)]))
                                for i in range(min(dl_pool_size * dl_workers_per_session, cdn_chunks))
                            ]

                            for t in cdn_tasks:
                                t.add_done_callback(lambda _: cdn_ready.set())

                            _reported_count = -1

                            try:
                                while current < total:
                                    if _write_mode:
                                        if _cdn_done >= cdn_chunks:
                                            await _report(offset_bytes + _cdn_done * chunk_size)
                                            return
                                        for t in cdn_tasks:
                                            if t.done() and not t.cancelled():
                                                exc = t.exception()
                                                if exc is not None:
                                                    raise exc
                                        if all(t.done() for t in cdn_tasks):
                                            return
                                        try:
                                            await asyncio.wait_for(cdn_ready.wait(), 0.5)
                                        except asyncio.TimeoutError:
                                            pass
                                        cdn_ready.clear()

                                        if _cdn_done != _reported_count:
                                            _reported_count = _cdn_done
                                            await _report(offset_bytes + _cdn_done * chunk_size)

                                        yield b""
                                    else:
                                        while offset_bytes not in cdn_received:
                                            for t in cdn_tasks:
                                                if t.done() and not t.cancelled():
                                                    exc = t.exception()
                                                    if exc is not None:
                                                        raise exc
                                            if all(t.done() for t in cdn_tasks):
                                                return
                                            await cdn_ready.wait()
                                            cdn_ready.clear()

                                        chunk = cdn_received.pop(offset_bytes)
                                        buffer_slots.release()
                                        yield chunk
                                        current += 1
                                        offset_bytes += chunk_size

                                        await _report(offset_bytes)

                                        if len(chunk) < chunk_size or current >= total:
                                            return
                            finally:
                                for t in cdn_tasks:
                                    if not t.done():
                                        t.cancel()
                                if _pending_writes:
                                    await asyncio.gather(*list(_pending_writes), return_exceptions=True)
                            return

                        while True:
                            if _resume is not None and offset_bytes in _resume:
                                current += 1
                                offset_bytes += chunk_size
                                await _report(offset_bytes)

                                if (file_size and offset_bytes >= file_size) or current >= total:
                                    break

                                continue

                            await _cdn_rate.acquire()
                            r2 = await cdn_session.invoke(
                                raw.functions.upload.GetCdnFile(
                                    file_token=r.file_token,
                                    offset=offset_bytes,
                                    limit=chunk_size
                                ),
                                timeout=Session.MEDIA_WAIT_TIMEOUT
                            )

                            if isinstance(r2, raw.types.upload.CdnFileReuploadNeeded):
                                try:
                                    await session.invoke(
                                        raw.functions.upload.ReuploadCdnFile(
                                            file_token=r.file_token,
                                            request_token=r2.request_token
                                        )
                                    )
                                except VolumeLocNotFound:
                                    break
                                else:
                                    continue

                            chunk = r2.bytes

                            # https://core.telegram.org/cdn#decrypting-files
                            decrypted_chunk = await asyncio.get_running_loop().run_in_executor(
                                self.crypto_executor,
                                aes.ctr256_decrypt,
                                chunk,
                                r.encryption_key,
                                bytearray(r.encryption_iv[:-4] + (offset_bytes // 16).to_bytes(4, "big"))
                            )

                            hashes = await _hashes_covering(
                                offset_bytes, len(decrypted_chunk)
                            )

                            # https://core.telegram.org/cdn#verifying-files
                            def _check_all_hashes():
                                for h in hashes:
                                    at = h.offset - offset_bytes
                                    cdn_chunk = decrypted_chunk[at: at + h.limit]
                                    CDNFileHashMismatch.check(
                                        h.hash == sha256(cdn_chunk).digest(),
                                        "h.hash == sha256(cdn_chunk).digest()"
                                    )

                            await asyncio.get_running_loop().run_in_executor(self.crypto_executor, _check_all_hashes)

                            if _stop_requested:
                                raise pyrogram.StopTransmission

                            if _write_file is not None:
                                _write_file.write(decrypted_chunk)

                                if _written is not None:
                                    _written[0] += len(decrypted_chunk)

                            yield decrypted_chunk

                            current += 1
                            offset_bytes += chunk_size

                            if progress:
                                _now = time.monotonic()
                                if _now - _last_progress_time >= 0.1:
                                    _last_progress_time = _now

                                    _sent = min(offset_bytes, file_size) if file_size != 0 else offset_bytes
                                    _total = file_size

                                    async def report(_sent=_sent, _total=_total):
                                        nonlocal _stop_requested
                                        try:
                                            if inspect.iscoroutinefunction(progress):
                                                await progress(_sent, _total, *progress_args)
                                            else:
                                                await asyncio.get_running_loop().run_in_executor(
                                                    self.executor,
                                                    functools.partial(
                                                        progress, _sent, _total, *progress_args
                                                    ),
                                                )
                                        except pyrogram.StopTransmission:
                                            _stop_requested = True
                                        except Exception as e:
                                            log.warning(f"CDN download progress callback error: {e}")

                                    _t = asyncio.ensure_future(report())
                                    _report_tasks.add(_t)
                                    _t.add_done_callback(_report_tasks.discard)

                            if len(chunk) < chunk_size or current >= total:
                                break
                    finally:
                        if cdn_tasks:
                            await asyncio.gather(*cdn_tasks, return_exceptions=True)
                            buffer_slots.release_all()
                            disk_slots.release_all()
                        else:
                            for _t in list(_report_tasks):
                                if not _t.done():
                                    _t.cancel()
                        # the CDN sessions stay in their per-DC pool for the next
                        # transfer; the reaper closes the ones that go idle
            except Exception:
                raise
            finally:
                if _paced_early and _active_key is not None:
                    active = self._transfer_shared.get(_active_key, 1)
                    self._transfer_shared[_active_key] = max(0, active - 1)

                await pool_lease.aclose()
                await cdn_lease.aclose()

    async def get_session(
        self,
        dc_id: Optional[int] = None,
        is_media: Optional[bool] = False,
        is_cdn: Optional[bool] = False,
        business_connection_id: Optional[str] = None,
        export_authorization: Optional[bool] = True,
        server_address: Optional[str] = None,
        port: Optional[int] = None,
        temporary: Optional[bool] = False,
        adopt_as_main: Optional[bool] = False
    ) -> "Session":
        """Get existing session or create a new one.

        Parameters:
            dc_id (``int``, *optional*):
                Datacenter identifier.

            is_media (``bool``, *optional*):
                Pass True to get or create a media session.

            is_cdn (``bool``, *optional*):
                Pass True to get or create a cdn session.

            business_connection_id (``str``, *optional*):
                Business connection identifier.

            export_authorization (``bool``, *optional*):
                Pass True to export authorization after creating the session.
                Used only when creating a new session.

            server_address (``str``, *optional*):
                Custom server address to connect to.
                Used only when creating a new session.

            port (``int``, *optional*):
                Custom port to connect to.
                Used only when creating a new session.

            temporary (``bool``, *optional*):
                Create temporary session instead of getting from storage.
                Used only when uploading/downloading and don't forget to stop it.

            adopt_as_main (``bool``, *optional*):
                Pass True to make the new session the client's main one before it
                connects, so a datacenter migration announces the new connection.
        """
        if not dc_id:
            dc_id = await self.storage.dc_id()

        if business_connection_id:
            dc_id = self.business_connections.get(business_connection_id)

            if dc_id is None:
                connection = await self.session.invoke(
                    raw.functions.account.GetBotBusinessConnection(
                        connection_id=business_connection_id
                    )
                )

                if not connection.updates:
                    raise ValueError(f"Empty updates in GetBotBusinessConnection response for {business_connection_id}")
                dc_id = self.business_connections[business_connection_id] = connection.updates[0].connection.dc_id

                while len(self.business_connections) > self.MAX_BUSINESS_CONNECTIONS:
                    self.business_connections.popitem(last=False)

        is_current_dc = await self.storage.dc_id() == dc_id

        if not temporary and is_current_dc and not is_media:
            if getattr(self.session, "auth_key_rejected", False):
                # the DC forgot the main session's auth key (-404 x
                # KEY_REJECTIONS): build a fresh key, persist it and swap the
                # session in, so the client recovers on its own instead of
                # looping on refusals until the process is restarted
                await self._recreate_main_session(dc_id)
            return self.session

        sessions = self.media_sessions if is_media else self.sessions

        # a session whose auth key the DC forgot (-404 x KEY_REJECTIONS) is
        # dropped here, along with every cached session for this DC sharing that
        # key, so the next request creates a fresh one with a new key
        for cached in (self.media_sessions.get(dc_id), self.sessions.get(dc_id)):
            if cached is not None and getattr(cached, "auth_key_rejected", False):
                for known in (self.media_sessions, self.sessions):
                    if known.get(dc_id) is not None and known[dc_id].auth_key == cached.auth_key:
                        utils.run_in_background(known.pop(dc_id).stop())

        if not temporary and sessions.get(dc_id):
            sessions[dc_id].last_used = time.monotonic()
            return sessions[dc_id]

        # Concurrent exports for one DC invalidate each other: AUTH_BYTES_INVALID.
        lock = self._session_locks.setdefault((dc_id, bool(is_media)), asyncio.Lock())

        async with lock:
            if not temporary and sessions.get(dc_id):
                sessions[dc_id].last_used = time.monotonic()
                return sessions[dc_id]

            if not server_address or not port:
                dc_option = await self.get_dc_option(dc_id, is_media=is_media, ipv6=self.ipv6, is_cdn=is_cdn)

                server_address = server_address or dc_option.ip_address
                port = port or dc_option.port

            if is_cdn:
                async with self._session_creation_gate:
                    auth_key = await Auth(
                        self,
                        dc_id,
                        await self.storage.test_mode(),
                        server_address=server_address,
                        port=port
                    ).create()
                export_authorization = False
            elif is_media:
                auth_key = (await self.get_session(dc_id)).auth_key
                export_authorization = False
            else:
                if not is_current_dc:
                    async with self._session_creation_gate:
                        auth_key = await Auth(
                            self,
                            dc_id,
                            await self.storage.test_mode(),
                            server_address=server_address,
                            port=port
                        ).create()
                else:
                    auth_key = await self.storage.auth_key()

            session = Session(
                self,
                dc_id,
                auth_key,
                await self.storage.test_mode(),
                is_media=is_media,
                is_cdn=is_cdn,
                server_address=server_address,
                port=port,
                crypto_executor=self.crypto_executor,
            )

            if adopt_as_main:
                self.session = session

            async with self._session_creation_gate:
                await session.start(max_attempts=Session.MAX_RETRIES)

            if not is_current_dc and export_authorization:
                for _ in range(3):
                    exported_auth = await self.invoke(
                        raw.functions.auth.ExportAuthorization(
                            dc_id=dc_id
                        )
                    )

                    try:
                        await session.invoke(
                            raw.functions.auth.ImportAuthorization(
                                id=exported_auth.id,
                                bytes=exported_auth.bytes
                            )
                        )
                    except AuthBytesInvalid:
                        await asyncio.sleep(1)
                        continue
                    else:
                        break
                else:
                    await session.stop()
                    raise AuthBytesInvalid

            if not temporary:
                sessions[dc_id] = session

            return session

    async def _recreate_main_session(self, dc_id: int) -> None:
        """Replace the main session after its auth key was refused (-404) on this DC."""
        lock = self._session_locks.setdefault((dc_id, False), asyncio.Lock())

        async with lock:
            if not getattr(self.session, "auth_key_rejected", False):
                return  # another caller already rebuilt it

            old = self.session
            server_address = await self.storage.server_address()
            port = await self.storage.port()

            async with self._session_creation_gate:
                auth_key = await Auth(
                    self,
                    dc_id,
                    await self.storage.test_mode(),
                    server_address=server_address,
                    port=port
                ).create()

            # persist before anyone can use it, so a crash right after keeps
            # the working key rather than a refused one
            await self.storage.auth_key(auth_key)

            session = Session(
                self,
                dc_id,
                auth_key,
                await self.storage.test_mode(),
                server_address=server_address,
                port=port,
                crypto_executor=self.crypto_executor,
            )
            self.session = session
            utils.run_in_background(old.stop())

            async with self._session_creation_gate:
                await session.start(max_attempts=Session.MAX_RETRIES)

    def _transfer_server_error_gate(self, dc_id: int) -> FloodWaitGate:
        return transfer_server_error_gate(self, dc_id)

    def wire_profile_summary(self) -> Optional[dict]:
        """The wire-shape profile recorded so far, or None when VEKGRAM_WIRE_PROFILE is off.

        Returns:
            A dict with outbound packet-size buckets, inter-packet gap buckets,
            keepalive count/intervals and per-DC file fan-out (current/peak), or
            None when the profile is disabled.
        """
        return self.wire_profile.summary() if self.wire_profile is not None else None

    def _dc_file_slot(self, dc_id: int, file_size: int) -> asyncio.Semaphore:
        """Per-DC semaphore capping how many files of one size class stream in
        parallel from that DC (official clients: small/large queue limits)."""
        kind = "large" if file_size > self.small_file_bytes else "small"
        cap = self.dc_large_file_cap if kind == "large" else self.dc_small_file_cap
        slot = self._dc_file_slots.get((dc_id, kind))

        if slot is None:
            slot = asyncio.Semaphore(cap)
            self._dc_file_slots[(dc_id, kind)] = slot

        return slot

    async def _make_media_session(
        self,
        dc_id: int,
        auth_key: bytes,
        server_address: Optional[str] = None,
        port: Optional[int] = None
    ) -> "Session":
        session = Session(
            self, dc_id, auth_key, await self.storage.test_mode(), is_media=True,
            server_address=server_address, port=port,
            crypto_executor=self.crypto_executor,
        )
        await session.start(max_attempts=Session.MAX_RETRIES)
        return session

    @contextlib.asynccontextmanager
    async def _media_pool(self, dc_id: int, n: int):
        self._media_pool_demand[dc_id] = self._media_pool_demand.get(dc_id, 0) + n
        self._media_pool_users[dc_id] = self._media_pool_users.get(dc_id, 0) + 1
        task = asyncio.ensure_future(
            self._get_media_session_pool(
                dc_id, min(self._media_pool_demand[dc_id], self.MEDIA_POOL_CAP)
            )
        )
        task.add_done_callback(lambda t: t.cancelled() or t.exception())

        try:
            yield task
        finally:
            self._media_pool_users[dc_id] -= 1
            remaining = self._media_pool_demand.get(dc_id, n) - n

            if remaining > 0:
                self._media_pool_demand[dc_id] = remaining
            else:
                self._media_pool_demand.pop(dc_id, None)

    async def _get_media_session_pool(self, dc_id: int, n: int) -> list:
        lock = self._media_sessions_locks.setdefault(dc_id, asyncio.Lock())
        async with lock:
            pool = []

            for session in self.media_session_pools.get(dc_id, []):
                if not getattr(session, "auth_key_rejected", False) and (
                    session.is_started.is_set() or session.is_restarting
                ):
                    session.last_used = time.monotonic()
                    pool.append(session)
                else:
                    # dropping it here puts it out of the reaper's reach, and its
                    # socket, ping task and receive task outlive the client
                    utils.run_in_background(session.stop())

            needed = n - len(pool)
            if needed > 0:
                media = await self.get_session(dc_id, is_media=True)

                while needed > 0:
                    chunk = min(needed, 3)
                    async with self._session_creation_gate:
                        results = await asyncio.gather(*(
                            self._make_media_session(
                                dc_id, media.auth_key, media.server_address, media.port
                            )
                            for _ in range(chunk)
                        ), return_exceptions=True)

                    failed = [r for r in results if isinstance(r, BaseException)]
                    pool.extend(r for r in results if not isinstance(r, BaseException))

                    if failed:
                        if not pool:
                            raise failed[0]

                        log.warning(
                            "Media pool for DC %s is short by %d session(s): %s",
                            dc_id, needed - (chunk - len(failed)),
                            str(failed[0]) or type(failed[0]).__name__,
                        )
                        break

                    needed -= chunk
            self.media_session_pools[dc_id] = pool
            return list(pool)

    @contextlib.asynccontextmanager
    async def _cdn_pool(self, dc_id: int, n: int):
        self._cdn_pool_demand[dc_id] = self._cdn_pool_demand.get(dc_id, 0) + n
        task = asyncio.ensure_future(
            self._get_cdn_session_pool(
                dc_id, min(self._cdn_pool_demand[dc_id], self.MEDIA_POOL_CAP)
            )
        )
        task.add_done_callback(lambda t: t.cancelled() or t.exception())

        try:
            yield task
        finally:
            remaining = self._cdn_pool_demand.get(dc_id, n) - n

            if remaining > 0:
                self._cdn_pool_demand[dc_id] = remaining
            else:
                self._cdn_pool_demand.pop(dc_id, None)

    async def _get_cdn_session_pool(self, dc_id: int, n: int) -> list:
        lock = self._cdn_sessions_locks.setdefault(dc_id, asyncio.Lock())
        async with lock:
            pool = []

            for session in self.cdn_session_pools.get(dc_id, []):
                if session.is_started.is_set() or session.is_restarting:
                    session.last_used = time.monotonic()
                    pool.append(session)
                else:
                    # dropping it here puts it out of the reaper's reach, and its
                    # socket, ping task and receive task outlive the client
                    utils.run_in_background(session.stop())

            needed = n - len(pool)
            if needed > 0:
                while needed > 0:
                    chunk = min(needed, 3)
                    async with self._session_creation_gate:
                        results = await asyncio.gather(*(
                            self.get_session(dc_id, is_media=True, is_cdn=True, temporary=True)
                            for _ in range(chunk)
                        ), return_exceptions=True)

                    failed = [r for r in results if isinstance(r, BaseException)]

                    for r in results:
                        if not isinstance(r, BaseException) and all(r is not x for x in pool):
                            pool.append(r)

                    if failed:
                        if not pool:
                            raise failed[0]

                        log.warning(
                            "CDN pool for DC %s is short by %d session(s): %s",
                            dc_id, needed - (chunk - len(failed)),
                            str(failed[0]) or type(failed[0]).__name__,
                        )
                        break

                    needed -= chunk
            self.cdn_session_pools[dc_id] = pool
            return list(pool)

    async def get_dc_option(
        self,
        dc_id: Optional[int] = None,
        is_media: bool = False,
        is_cdn: bool = False,
        ipv6: bool = False
    ) -> "raw.types.DcOption":
        self.__config = await self.invoke(raw.functions.help.GetConfig())

        if dc_id is None:
            dc_id = self.__config.this_dc

        options = [dc for dc in self.__config.dc_options if dc.id == dc_id and dc.ipv6 == ipv6] # type: List[raw.types.DcOption]

        if not options:
            raise ValueError(f"DC{dc_id} not found")

        if is_cdn:
            cdn_options = [dc for dc in options if dc.cdn]

            if cdn_options:
                return cdn_options[0]

            log.debug(
                "No CDN datacenter found for DC%s, falling back to media DC",
                dc_id
            )

            is_media = True

        if is_media:
            media_options = [dc for dc in options if dc.media_only]

            if media_options:
                return media_options[0]

            log.debug(
                "No media datacenter found for DC%s, falling back to prod DC",
                dc_id
            )

        prod_options = [dc for dc in options if not dc.media_only]

        if prod_options:
            return prod_options[0]

        raise ValueError("No suitable DC found")

    async def set_dc(
        self,
        dc_id: Optional[int] = None,
        server_address: Optional[str] = None,
        port: Optional[int] = None
    ):
        """Set configuration for the specified datacenter.

        .. note::

            Be careful with this method, you can easily break your session.

        Parameters:
            dc_id (``int``, *optional*):
                Datacenter identifier.
                Defaults to the current datacenter.

            server_address (``str``, *optional*):
                Custom server address.

            port (``int``, *optional*):
                Custom port.
        """
        if not self.__config:
            self.__config = await self.invoke(raw.functions.help.GetConfig())

        dc_id = dc_id or self.__config.this_dc
        dc_option = await self.get_dc_option(dc_id, ipv6=self.ipv6)

        server_address = server_address or dc_option.ip_address
        port = port or dc_option.port

        await self.storage.dc_id(dc_id)
        await self.storage.server_address(server_address)
        await self.storage.port(port)

        if self.session.server_address != server_address or self.session.port != port:
            self.session.server_address = server_address
            self.session.port = port

            await self.session.restart()
            log.info("Changed session DC%s address to %s:%s", dc_id, server_address, port)
        else:
            log.info("Session DC%s address is already %s:%s", dc_id, server_address, port)

    @property
    def server_time(self) -> float:
        return MsgId.now()

    def guess_mime_type(self, filename: Union[str, BytesIO]) -> Optional[str]:
        if hasattr(filename, "read"):
            filename = getattr(filename, "name", "")

        if not isinstance(filename, (str, os.PathLike)):
            return None

        result = self.mimetypes.guess_type(filename)

        return result[0] if result else None

    def guess_extension(self, mime_type: str) -> Optional[str]:
        return self.mimetypes.guess_extension(mime_type)


class Cache:
    def __init__(self, capacity: int):
        self.capacity = capacity
        self.store: "OrderedDict" = OrderedDict()

    def __getitem__(self, key):
        value = self.store.pop(key, None)
        if value is not None:
            self.store[key] = value
        return value

    def get(self, key, default=None):
        value = self.__getitem__(key)
        return value if value is not None else default

    def pop(self, key, default=None):
        return self.store.pop(key, default)

    def __setitem__(self, key, value):
        if key in self.store:
            del self.store[key]

        self.store[key] = value

        if len(self.store) > self.capacity:
            self.store.popitem(last=False)

