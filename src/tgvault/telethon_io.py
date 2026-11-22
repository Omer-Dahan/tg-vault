"""
telethon_io.py — the real Telethon-backed implementations of the two seams
the rest of tgvault only ever talks to through a Protocol: `login.LoginClient`
(the login wizard) and `store.Transport`/`archive.py`'s transport (send a
file, download a file, iterate a chat's messages).

Every other module is tested against a fake; this is the one place that
actually imports telethon and touches the network, so importing it must
never require a live connection — connecting happens lazily, on first use.
"""
from __future__ import annotations

import asyncio
import fcntl
import os
import time
from contextlib import AsyncExitStack, asynccontextmanager, nullcontext, suppress
from copy import copy
from io import BytesIO
from pathlib import Path
from typing import Any, AsyncIterator

from telethon import TelegramClient as BaseTelegramClient, functions, types, utils
from telethon.errors import (
    AuthKeyDuplicatedError, AuthKeyInvalidError, AuthKeyUnregisteredError,
    FloodError, MultiError, PeerFloodError, SessionExpiredError, SessionRevokedError,
    UserDeactivatedBanError, UserDeactivatedError,
)
from telethon.errors import SessionPasswordNeededError as TelethonSessionPasswordNeededError
from telethon.network import MTProtoSender
from telethon.sessions import StringSession
from telethon.tl.alltlobjects import LAYER

from . import limits
from .oplog import operation, ops_logger
from .limits import Blocked, FloodPolicy, Settings
from .login import SessionExpired, SessionBusy, SessionPasswordNeededError, retire_session
from .message_range import MAX_MESSAGE_ID
from .parallel_download import PART_SIZE, choose_strategy, download_ranges


_FLOOD_ERRORS = (FloodError, PeerFloodError)
RPC_TIMEOUT_SECONDS = 15
CONNECT_TIMEOUT_SECONDS = 25
SLOW_CONNECT_SECONDS = 5
DISCONNECT_TIMEOUT_SECONDS = 3


def _observe_reply(reply: asyncio.Task) -> None:
    # Telethon ignores keepalive replies and can stop awaiting a failed batch.
    if not reply.cancelled():
        reply.exception()


# File parts move at connection speed; only message-level requests are paced.
_TRANSFER_PARTS = (
    functions.upload.SaveFilePartRequest, functions.upload.SaveBigFilePartRequest,
    functions.upload.GetFileRequest, functions.upload.GetCdnFileRequest,
)


def _needs_pacing(request) -> bool:
    if utils.is_list_like(request):
        return any(_needs_pacing(item) for item in request)
    return not isinstance(request, _TRANSFER_PARTS)


class _PacedSender:
    """Preserve Telethon's single and batched sender return shapes."""

    def __init__(self, send, policy: FloodPolicy) -> None:
        self._send = send
        self._policy = policy

    def send(self, request, *, ordered=False):
        async def submit():
            if not _needs_pacing(request):
                return self._send(request, ordered=ordered)
            settings = self._policy.settings
            pacing_budget = settings.flood_wait_max_s + settings.delay_max_s + RPC_TIMEOUT_SECONDS
            try:
                async with asyncio.timeout(pacing_budget):
                    await self._policy.pace()
            except TimeoutError as exc:
                raise TimeoutError(f"Telegram pacing stalled for {type(request).__name__}") from exc
            return self._send(request, ordered=ordered)

        async def receive(reply, rpc):
            try:
                async with asyncio.timeout(RPC_TIMEOUT_SECONDS):
                    result = await reply
            except TimeoutError as exc:
                raise TimeoutError(f"Telegram did not answer {type(rpc).__name__}") from exc
            progress = limits.telegram_progress.get()
            if progress is not None:
                progress(0)
            return result

        def schedule(result):
            task = asyncio.create_task(result)
            task.add_done_callback(_observe_reply)
            return task

        if not utils.is_list_like(request):
            async def result():
                reply = await submit()
                return await receive(reply, request)

            return schedule(result())

        submitted = schedule(submit())

        async def result_at(index):
            replies = await submitted
            return await receive(replies[index], request[index])

        return [schedule(result_at(index)) for index in range(len(request))]


class TelegramClient(BaseTelegramClient):
    def __init__(self, session: StringSession, api_id: int, api_hash: str, *,
                 settings: Settings | None = None) -> None:
        super().__init__(session, api_id, api_hash, flood_sleep_threshold=0)
        self.flood_policy = FloodPolicy(settings if settings is not None else Settings())
        # Telethon sends layer negotiation directly on the primary sender.
        self._sender.send = _PacedSender(self._sender.send, self.flood_policy).send

    async def _with_flood_policy(self, operation):
        async def request():
            try:
                return await operation()
            except PeerFloodError as exc:
                raise limits.PeerFloodError() from exc
            except FloodError as exc:
                seconds = getattr(exc, "seconds", None)
                if seconds is not None:
                    raise limits.FloodWait(seconds) from exc
                raise Blocked("טלגרם הגבילה את הפעילות וסירבה לבקשה. יש לבדוק את מצב החשבון.") from exc
            except MultiError as exc:
                # Some requests in a batch may already have succeeded.
                if any(isinstance(error, _FLOOD_ERRORS) for error in exc.exceptions):
                    raise Blocked("טלגרם הגבילה אוסף בקשות. הריצה נעצרה לאחר ביצוע חלקי.") from exc
                raise

        return await self.flood_policy.call(request)

    async def _call(self, sender, request, ordered=False, flood_sleep_threshold=None):
        # Retry the same RPC, preserving upload IDs, pagination and download offsets.
        call = super()._call
        if not isinstance(getattr(sender.send, "__self__", None), _PacedSender):
            sender = _PacedSender(sender.send, self.flood_policy)
        return await self._with_flood_policy(
            lambda: call(sender, request, ordered=ordered, flood_sleep_threshold=0)
        )

    async def _on_login(self, user):
        # Archive work never consumes updates. Telethon's default sends GetState
        # and GetDifference here, which after a long idle means replaying a large
        # backlog (or timing out on it) before the first real request.
        self._mb_entity_cache.set_self_user(user.id, user.bot, user.access_hash)
        self._authorized = True
        return user

    async def _update_loop(self):
        # No update state is ever loaded, so there is nothing to catch up on.
        return None

    async def connect(self):
        # The initial layer negotiation goes directly through the sender.
        connect = super().connect

        async def negotiate():
            started = time.monotonic()
            try:
                async with asyncio.timeout(CONNECT_TIMEOUT_SECONDS):
                    result = await connect()
            except TimeoutError as exc:
                raise TimeoutError(
                    f"Telegram handshake did not finish within {CONNECT_TIMEOUT_SECONDS}s"
                ) from exc
            except (*_FLOOD_ERRORS, Blocked):
                with suppress(Exception):
                    await _disconnect(self)
                raise
            elapsed = time.monotonic() - started
            if elapsed >= SLOW_CONNECT_SECONDS:
                ops_logger.warning("telegram handshake was slow: %.1fs", elapsed)
            return result

        return await self._with_flood_policy(negotiate)

    async def _disconnect_coro(self):
        # Telethon shields this coroutine inside disconnect(). Time out the
        # cleanup itself before releasing the session lease.
        async with asyncio.timeout(DISCONNECT_TIMEOUT_SECONDS):
            await super()._disconnect_coro()

    async def _create_exported_sender(self, dc_id):
        # Telethon sends ImportAuthorization directly on a newly connected DC.
        # Keep a failed import from leaking the new sender before a retry.
        dc = await self._get_dc(dc_id)
        sender = MTProtoSender(None, loggers=self._log)
        try:
            async with asyncio.timeout(CONNECT_TIMEOUT_SECONDS):
                await sender.connect(self._connection(
                    dc.ip_address, dc.port, dc.id, loggers=self._log,
                    proxy=self._proxy, local_addr=self._local_addr,
                ))
            auth = await self(functions.auth.ExportAuthorizationRequest(dc_id))
            # Simultaneous downloads can import authorization on different DCs.
            init_request = copy(self._init_request)
            init_request.query = functions.auth.ImportAuthorizationRequest(id=auth.id, bytes=auth.bytes)
            request = functions.InvokeWithLayerRequest(LAYER, init_request)
            sender.send = _PacedSender(sender.send, self.flood_policy).send
            await self._with_flood_policy(lambda: sender.send(request))
        except BaseException:
            with suppress(Exception):
                async with asyncio.timeout(DISCONNECT_TIMEOUT_SECONDS):
                    await sender.disconnect()
            raise
        return sender


class ConfigError(Exception):
    """Raised when TGVAULT_API_ID/TGVAULT_API_HASH are not set."""


def _api_credentials() -> tuple[int, str]:
    api_id = os.environ.get("TGVAULT_API_ID")
    api_hash = os.environ.get("TGVAULT_API_HASH")
    if not api_id or not api_hash:
        raise ConfigError(
            "TGVAULT_API_ID and TGVAULT_API_HASH must be set to use a real Telegram "
            "account (get a pair at https://my.telegram.org)"
        )
    return int(api_id), api_hash


class TelethonLoginClient:
    """Wraps a fresh `TelegramClient` for the phone -> code -> password wizard.

    `login.LoginManager` only ever drives this through the `LoginClient`
    protocol and never reads or writes `session_path` itself — it starts
    from a blank `StringSession` and hands the finished one back through
    `session_string()` for the manager to persist to disk.
    """

    def __init__(self, session_path: str, *, settings: Settings | None = None) -> None:
        api_id, api_hash = _api_credentials()
        self._client = TelegramClient(StringSession(), api_id, api_hash, settings=settings)

    async def connect(self) -> None:
        await self._client.connect()

    async def send_code_request(self, phone: str) -> None:
        await self._client.send_code_request(phone)

    async def sign_in(self, phone: str | None = None, code: str | None = None,
                       password: str | None = None) -> None:
        try:
            if password is not None:
                await self._client.sign_in(password=password)
            else:
                await self._client.sign_in(phone, code)
        except TelethonSessionPasswordNeededError as exc:
            raise SessionPasswordNeededError() from exc

    def session_string(self) -> str:
        return self._client.session.save()

    async def disconnect(self) -> None:
        await _disconnect(self._client)


async def _disconnect(client: TelegramClient) -> None:
    # Keep the lease held until Telethon finishes even if the caller disconnects.
    closing = asyncio.ensure_future(client.disconnect())
    try:
        await asyncio.shield(closing)
    except asyncio.CancelledError:
        await closing
        raise


class SavedSessionClient:
    def __init__(self, session_path: str, *, settings: Settings | None = None) -> None:
        api_id, api_hash = _api_credentials()
        self._path = Path(session_path).resolve()
        self._lease = None
        self.expired = False
        self._session_string = self._path.read_text()
        self.client = TelegramClient(StringSession(self._session_string), api_id, api_hash, settings=settings)

    @asynccontextmanager
    async def guard(self) -> AsyncIterator[None]:
        if self.expired:
            raise SessionExpired()
        try:
            yield
        except (
            AuthKeyDuplicatedError, AuthKeyInvalidError, AuthKeyUnregisteredError,
            SessionExpiredError, SessionRevokedError, UserDeactivatedBanError, UserDeactivatedError,
        ) as exc:
            self._retire()
            raise SessionExpired() from exc

    def _retire(self) -> None:
        self.expired = True
        retire_session(self._path, self._session_string)

    async def connect(self) -> None:
        # Lock the stable pathname even if login replaces the session file.
        lease = self._path.with_suffix(".session.lock").open("a")
        try:
            fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            lease.close()
            raise SessionBusy() from exc
        except BaseException:
            lease.close()
            raise
        self._lease = lease
        try:
            if not self._path.is_file() or self._path.read_text() != self._session_string:
                raise SessionExpired()
            async with self.guard():
                await self.client.connect()
        except BaseException:
            with suppress(Exception):
                await self.disconnect()
            raise

    async def disconnect(self) -> None:
        if self._lease is None:
            return
        try:
            await _disconnect(self.client)
        finally:
            self._lease.close()
            self._lease = None

    async def get_me(self) -> Any:
        async with self.guard():
            me = await self.client.get_me()
            # Telethon returns None when get_me encounters an unauthorized key.
            if me is None:
                self._retire()
                raise SessionExpired()
            return me

    async def iter_dialogs(self) -> AsyncIterator:
        async with self.guard():
            async for dialog in self.client.iter_dialogs():
                yield dialog


class SavedSessionPool:
    """Own saved clients and their leases on the server's event loop."""

    def __init__(self) -> None:
        self._clients: dict[Path, SavedSessionClient] = {}
        self._lock = asyncio.Lock()
        self._loop: asyncio.AbstractEventLoop | None = None

    def _check_loop(self) -> None:
        loop = asyncio.get_running_loop()
        if self._loop is None:
            self._loop = loop
        elif self._loop is not loop:
            raise RuntimeError("חיבור הטלגרם שייך ללולאת אירועים אחרת. יש להפעיל מחדש את השרת.")

    async def connect(self, path: Path, settings: Settings | None) -> tuple[SavedSessionClient, float]:
        self._check_loop()
        path = path.resolve()
        async with self._lock:
            saved = self._clients.get(path)
            if saved is not None:
                try:
                    unchanged = path.read_text() == saved._session_string
                except FileNotFoundError:
                    unchanged = False
                is_connected = getattr(saved.client, "is_connected", None)
                if unchanged and not saved.expired and (is_connected is None or is_connected()):
                    policy = getattr(saved.client, "flood_policy", None)
                    if policy is None:
                        return saved, 0.0
                    if settings is not None:
                        policy.settings = settings
                    return saved, policy.wait_seconds
                if not unchanged:
                    saved.expired = True
                await saved.disconnect()
                del self._clients[path]
            try:
                saved = SavedSessionClient(str(path), settings=settings)
            except FileNotFoundError as exc:
                raise SessionExpired() from exc
            await saved.connect()
            self._clients[path] = saved
            return saved, 0.0

    async def discard_expired(self, saved: SavedSessionClient) -> None:
        self._check_loop()
        if not saved.expired:
            return
        async with self._lock:
            if self._clients.get(saved._path) is saved:
                await saved.disconnect()
                del self._clients[saved._path]

    async def close(self) -> None:
        self._check_loop()
        async with self._lock, AsyncExitStack() as cleanup:
            for saved in self._clients.values():
                cleanup.push_async_callback(saved.disconnect)
            self._clients.clear()


_SERVER_FILTERS = {
    frozenset({"photo", "video"}): types.InputMessagesFilterPhotoVideo,
    frozenset({"photo"}): types.InputMessagesFilterPhotos,
    frozenset({"video"}): types.InputMessagesFilterVideo,
    frozenset({"audio"}): types.InputMessagesFilterMusic,
    frozenset({"voice"}): types.InputMessagesFilterVoice,
    frozenset({"document"}): types.InputMessagesFilterDocument,
}


def _server_filter(kinds) -> Any:
    """The one Telegram search filter that matches exactly `kinds`, else None.

    Telegram takes a single filter, so other mixes fetch unfiltered history and
    the archive loop drops unwanted kinds before any download.
    """
    return _SERVER_FILTERS.get(frozenset(kinds)) if kinds else None


class TelethonTransport:
    """Wraps an already-authorized `TelegramClient` for archive/scan/restore.

    `send_file` defaults to the bound chunk-storage channel. Manifest
    uploads explicitly select the index channel. `download_media` acts on `chat` when one
    is bound — the *source* chat archiving/scanning read from, which is
    generally not the storage channel — falling back to `channel` when it
    isn't, which is the restore/verify path's download of its own
    previously-sent chunks. `iter_messages` takes its chat explicitly for the
    same reason. The caller closes the transport when the operation ends.
    """

    def __init__(self, client: TelegramClient | None, *, channel: int | str | None = None,
                 chat: int | str | None = None, saved_session: SavedSessionClient | None = None,
                 session_pool: SavedSessionPool | None = None, session_path: Path | None = None,
                 settings: Settings | None = None) -> None:
        self._client = client
        self._session_guard = saved_session.guard if saved_session is not None else nullcontext
        self._channel = channel
        self._chat = chat
        self._saved_session = saved_session
        self._session_pool = session_pool
        self._session_path = session_path
        self._settings = settings
        self._wait_at_connect = 0.0
        self._connected = False
        self._peers: dict[int | str, Any] = {}
        self._dialog_peers: dict[int, Any] | None = None

    @classmethod
    def from_session_string(cls, session_string: str, *, channel: int | str | None = None,
                             chat: int | str | None = None,
                             settings: Settings | None = None) -> "TelethonTransport":
        api_id, api_hash = _api_credentials()
        client = TelegramClient(StringSession(session_string), api_id, api_hash, settings=settings)
        return cls(client, channel=channel, chat=chat)

    @classmethod
    def from_session_file(cls, session_path: str, *, channel: int | str | None = None,
                           chat: int | str | None = None,
                           settings: Settings | None = None,
                           session_pool: SavedSessionPool | None = None) -> "TelethonTransport":
        if session_pool is not None:
            return cls(None, channel=channel, chat=chat, session_pool=session_pool,
                       session_path=Path(session_path), settings=settings)
        saved = SavedSessionClient(session_path, settings=settings)
        return cls(saved.client, channel=channel, chat=chat, saved_session=saved)

    @property
    def flood_wait_seconds(self) -> float:
        policy = getattr(self._client, "flood_policy", None)
        return policy.wait_seconds - self._wait_at_connect if policy is not None else 0.0

    def _require_channel(self) -> int | str:
        if self._channel is None:
            raise ConfigError("this transport has no storage channel bound to it")
        return self._channel

    async def connect(self) -> None:
        if self._connected:
            return
        with operation("telegram.connect"):
            if self._session_pool is not None:
                assert self._session_path is not None
                self._saved_session, self._wait_at_connect = await self._session_pool.connect(
                    self._session_path, self._settings,
                )
                self._client = self._saved_session.client
                self._session_guard = self._saved_session.guard
            elif self._saved_session is not None:
                await self._saved_session.connect()
            else:
                try:
                    await self._client.connect()
                except BaseException:
                    with suppress(Exception):
                        await _disconnect(self._client)
                    raise
        self._connected = True

    async def disconnect(self) -> None:
        if self._connected:
            try:
                if self._session_pool is not None:
                    assert self._saved_session is not None
                    await self._session_pool.discard_expired(self._saved_session)
                elif self._saved_session is not None:
                    await self._saved_session.disconnect()
                else:
                    await _disconnect(self._client)
            finally:
                self._connected = False
                self._peers.clear()
                self._dialog_peers = None

    async def get_me(self) -> Any:
        assert self._saved_session is not None
        return await self._saved_session.get_me()

    async def iter_dialogs(self) -> AsyncIterator:
        assert self._saved_session is not None
        async for dialog in self._saved_session.iter_dialogs():
            yield dialog

    async def _resolve_peer(self, chat: int | str) -> Any:
        if chat in self._peers:
            return self._peers[chat]
        if self._dialog_peers is not None and chat in self._dialog_peers:
            peer = self._dialog_peers[chat]
        else:
            try:
                peer = await self._client.get_input_entity(chat)
            except ValueError:
                if not isinstance(chat, int):
                    raise
                if self._dialog_peers is None:
                    dialogs = await self._client.get_dialogs(limit=None)
                    self._dialog_peers = {dialog.id: dialog.input_entity for dialog in dialogs}
                if chat not in self._dialog_peers:
                    raise
                peer = self._dialog_peers[chat]
        self._peers[chat] = peer
        return peer

    def set_storage_channel(self, channel: int) -> None:
        self._channel = channel

    async def download_storage_media(self, message_id: int) -> bytes:
        return await self._download_media(self._require_channel(), message_id)

    async def download_storage_range(self, message_id: int, offset: int, length: int) -> bytes:
        """Only bytes [offset, offset+length) of a stored chunk, fetched in aligned parts."""
        await self.connect()
        with operation("telegram.download_range", message_id=message_id, offset=offset, bytes=length):
            async with self._session_guard():
                peer = await self._resolve_peer(self._require_channel())
                message = await self._client.get_messages(peer, ids=message_id)
                first, last = offset // PART_SIZE, (offset + length - 1) // PART_SIZE
                parts = [piece async for piece in self._client.iter_download(
                    message.document, offset=first * PART_SIZE, limit=last - first + 1,
                    request_size=PART_SIZE, file_size=message.file.size)]
                skip = offset - first * PART_SIZE
                return b"".join(parts)[skip: skip + length]

    async def download_media_to(self, message_id: int, path: Path) -> None:
        """Stream a source message's media straight to `path` without holding it in memory."""
        target = self._chat if self._chat is not None else self._require_channel()
        await self.connect()
        with operation("telegram.download_media", chat=target, message_id=message_id, to_disk=True):
            async with self._session_guard():
                peer = await self._resolve_peer(target)
                message = await self._client.get_messages(peer, ids=message_id)
                size = getattr(getattr(message, "file", None), "size", None)
                strategy = choose_strategy(size, bool(getattr(message, "document", None)))
                if strategy == "parallel":
                    await download_ranges(self._segment_fetcher(message), size, path,
                                          label=f"message_id={message_id}")
                    return
                started = time.monotonic()
                # Telethon appends the media's extension to a name that has none and
                # returns where it really wrote; move that file onto the scratch path.
                written_to = await self._client.download_media(message, file=str(path))
                if written_to is None:
                    raise RuntimeError(f"message {message_id} has no downloadable media")
                if isinstance(written_to, (str, os.PathLike)) and Path(written_to) != path:
                    os.replace(written_to, path)
                elapsed = max(time.monotonic() - started, 1e-6)
                written = path.stat().st_size if path.exists() else 0
                ops_logger.info("download message_id=%s strategy=plain bytes=%d seconds=%.2f bytes_per_second=%d",
                                  message_id, written, elapsed, written / elapsed)

    def _segment_fetcher(self, message: Any):
        size = message.file.size

        def fetch(offset: int, parts: int):
            return self._client.iter_download(message.document, offset=offset, limit=parts,
                                              request_size=PART_SIZE, file_size=size)
        return fetch

    async def send_file(self, data: bytes, filename: str, caption: str, *,
                        channel: int | None = None) -> int:
        await self.connect()
        target = self._require_channel() if channel is None else channel
        with operation("telegram.send_file", channel=target, filename=filename, bytes=len(data)):
            async with self._session_guard():
                buf = BytesIO(data)
                buf.name = filename
                message = await self._client.send_file(
                    await self._resolve_peer(target),
                    buf, caption=caption, force_document=True,
                )
                return message.id

    async def delete_messages(self, message_ids: list[int], *, channel: int | None = None) -> None:
        await self.connect()
        target = self._require_channel() if channel is None else channel
        with operation("telegram.delete_messages", channel=target, count=len(message_ids)):
            async with self._session_guard():
                await self._client.delete_messages(await self._resolve_peer(target), message_ids)

    async def download_media(self, message_id: int) -> bytes:
        target = self._chat if self._chat is not None else self._require_channel()
        return await self._download_media(target, message_id)

    async def download_thumbnail(self, message_id: int) -> bytes | None:
        """The preview Telegram keeps on a source message; never fetches the media itself."""
        target = self._chat if self._chat is not None else self._require_channel()
        await self.connect()
        with operation("telegram.download_thumbnail", chat=target, message_id=message_id):
            async with self._session_guard():
                peer = await self._resolve_peer(target)
                message = await self._client.get_messages(peer, ids=message_id)
                if message is None or not (getattr(message, "photo", None) or getattr(message, "document", None)):
                    return None
                document = getattr(message, "document", None)
                if document is not None and not getattr(document, "thumbs", None):
                    return None
                data = await self._client.download_media(message, file=bytes, thumb=-1)
                return data or None

    async def _download_media(self, target: int | str, message_id: int) -> bytes:
        await self.connect()
        with operation("telegram.download_media", chat=target, message_id=message_id):
            async with self._session_guard():
                peer = await self._resolve_peer(target)
                message = await self._client.get_messages(peer, ids=message_id)
                return await self._client.download_media(message, file=bytes)

    async def iter_messages(self, chat: int, min_id: int | None = None,
                             max_id: int | None = None, **kwargs: Any) -> AsyncIterator:
        await self.connect()
        with operation("telegram.iter_messages", chat=chat, min_id=min_id, max_id=max_id):
            async with self._session_guard():
                # Telethon uses exclusive bounds. At the ID ceiling, omit the upper
                # bound because its exclusive offset would overflow a signed int.
                call_kwargs = dict(
                    min_id=max(0, min_id - 1) if min_id is not None else 0,
                    max_id=(max_id + 1) if max_id is not None and max_id != MAX_MESSAGE_ID else 0,
                    **kwargs,
                )
                call_kwargs.setdefault("wait_time", 0)
                # Oldest first, so a run moves forward from the id the owner gave.
                call_kwargs.setdefault("reverse", True)
                server_filter = _server_filter(call_kwargs.pop("media_kinds", None))
                if server_filter is not None:
                    # Server-side filter: messages of other kinds are never sent.
                    call_kwargs["filter"] = server_filter
                peer = await self._resolve_peer(chat)
                async for message in self._client.iter_messages(peer, **call_kwargs):
                    yield message
