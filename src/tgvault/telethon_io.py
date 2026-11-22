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

import os
from contextlib import asynccontextmanager, nullcontext, suppress
from io import BytesIO
from pathlib import Path
from typing import Any, AsyncIterator

from telethon import TelegramClient as BaseTelegramClient
from telethon.errors import (
    AuthKeyDuplicatedError, AuthKeyInvalidError, AuthKeyUnregisteredError,
    FloodError, MultiError, PeerFloodError, SessionExpiredError, SessionRevokedError,
    UserDeactivatedBanError, UserDeactivatedError,
)
from telethon.errors import SessionPasswordNeededError as TelethonSessionPasswordNeededError
from telethon.sessions import StringSession

from . import accounts as accounts_mod
from .limits import Blocked, FloodPolicy, Settings
from .login import SessionExpired, SessionPasswordNeededError, retire_session
from .message_range import MAX_MESSAGE_ID


_FLOOD_ERRORS = (FloodError, PeerFloodError)


class TelegramClient(BaseTelegramClient):
    def __init__(self, session: StringSession, api_id: int, api_hash: str, *,
                 settings: Settings | None = None) -> None:
        super().__init__(session, api_id, api_hash, flood_sleep_threshold=0)
        self.flood_policy = FloodPolicy(settings if settings is not None else Settings())

    async def _with_flood_policy(self, operation):
        async def request():
            try:
                return await operation()
            except PeerFloodError as exc:
                raise accounts_mod.PeerFloodError() from exc
            except FloodError as exc:
                seconds = getattr(exc, "seconds", None)
                if seconds is not None:
                    raise accounts_mod.FloodWait(seconds) from exc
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
        return await self._with_flood_policy(
            lambda: call(sender, request, ordered=ordered, flood_sleep_threshold=0)
        )

    async def connect(self):
        # The initial layer negotiation goes directly through the sender.
        connect = super().connect

        async def negotiate():
            try:
                return await connect()
            except (*_FLOOD_ERRORS, Blocked):
                with suppress(Exception):
                    await self.disconnect()
                raise

        return await self._with_flood_policy(negotiate)

    async def _create_exported_sender(self, dc_id):
        # Authorization import for cross-DC downloads also bypasses _call.
        create = super()._create_exported_sender
        return await self._with_flood_policy(lambda: create(dc_id))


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
        await self._client.disconnect()


class SavedSessionClient:
    def __init__(self, session_path: str, *, settings: Settings | None = None) -> None:
        api_id, api_hash = _api_credentials()
        self._path = Path(session_path)
        self._session_string = self._path.read_text()
        self.client = TelegramClient(StringSession(self._session_string), api_id, api_hash, settings=settings)

    @asynccontextmanager
    async def guard(self) -> AsyncIterator[None]:
        try:
            yield
        except (
            AuthKeyDuplicatedError, AuthKeyInvalidError, AuthKeyUnregisteredError,
            SessionExpiredError, SessionRevokedError, UserDeactivatedBanError, UserDeactivatedError,
        ) as exc:
            retire_session(self._path, self._session_string)
            with suppress(Exception):
                await self.client.disconnect()
            raise SessionExpired() from exc

    async def connect(self) -> None:
        async with self.guard():
            await self.client.connect()

    async def disconnect(self) -> None:
        await self.client.disconnect()

    async def get_me(self) -> Any:
        async with self.guard():
            me = await self.client.get_me()
            # Telethon returns None when get_me encounters an unauthorized key.
            if me is None:
                retire_session(self._path, self._session_string)
                raise SessionExpired()
            return me

    async def iter_dialogs(self) -> AsyncIterator:
        async with self.guard():
            async for dialog in self.client.iter_dialogs():
                yield dialog


class TelethonTransport:
    """Wraps an already-authorized `TelegramClient` for archive/scan/restore.

    `send_file` defaults to the bound chunk-storage channel. Manifest
    uploads explicitly select the index channel. `download_media` acts on `chat` when one
    is bound — the *source* chat archiving/scanning read from, which is
    generally not the storage channel — falling back to `channel` when it
    isn't, which is the restore/verify path's download of its own
    previously-sent chunks. `iter_messages` takes its chat explicitly for the
    same reason. Every method connects the underlying client first —
    `connect()` is a no-op once already connected — so building a transport
    never needs its own event loop.
    """

    def __init__(self, client: TelegramClient, *, channel: int | str | None = None,
                 chat: int | str | None = None, saved_session: SavedSessionClient | None = None) -> None:
        self._client = client
        self._session_guard = saved_session.guard if saved_session is not None else nullcontext
        self._channel = channel
        self._chat = chat
        self._entities_loaded = False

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
                           settings: Settings | None = None) -> "TelethonTransport":
        saved = SavedSessionClient(session_path, settings=settings)
        return cls(saved.client, channel=channel, chat=chat, saved_session=saved)

    @property
    def flood_wait_seconds(self) -> float:
        policy = getattr(self._client, "flood_policy", None)
        return policy.wait_seconds if policy is not None else 0.0

    def _require_channel(self) -> int | str:
        if self._channel is None:
            raise ConfigError("this transport has no storage channel bound to it")
        return self._channel

    async def connect(self) -> None:
        async with self._session_guard():
            await self._client.connect()
            await self._ensure_entities()

    async def disconnect(self) -> None:
        await self._client.disconnect()

    async def _ensure_entities(self, force: bool = False) -> None:
        """Warms the client's entity cache from the dialog list.

        A `StringSession` carries the auth key but no entity cache, so a
        fresh client can't resolve a bare chat/user id into an
        `InputPeer` (Telethon raises `ValueError` on "Could not find the
        input entity"). Walking the dialog list populates that cache.
        """
        if self._entities_loaded and not force:
            return
        await self._client.get_dialogs(limit=None)
        self._entities_loaded = True

    @staticmethod
    def _is_entity_error(exc: ValueError) -> bool:
        return "input entity" in str(exc).lower()

    async def send_file(self, data: bytes, filename: str, caption: str, *,
                        channel: int | None = None) -> int:
        await self.connect()
        async with self._session_guard():
            buf = BytesIO(data)
            buf.name = filename
            message = await self._client.send_file(
                self._require_channel() if channel is None else channel,
                buf, caption=caption, force_document=True,
            )
            return message.id

    async def download_media(self, message_id: int) -> bytes:
        await self.connect()
        async with self._session_guard():
            target_chat = self._chat if self._chat is not None else self._require_channel()
            try:
                message = await self._client.get_messages(target_chat, ids=message_id)
            except ValueError as exc:
                if not self._is_entity_error(exc):
                    raise
                await self._ensure_entities(force=True)
                message = await self._client.get_messages(target_chat, ids=message_id)
            data = await self._client.download_media(message, file=bytes)
            return data

    async def iter_messages(self, chat: int, min_id: int | None = None,
                             max_id: int | None = None, **kwargs: Any) -> AsyncIterator:
        await self.connect()
        async with self._session_guard():
            # Telethon uses exclusive bounds. At the ID ceiling, omit the upper
            # bound because its exclusive offset would overflow a signed int.
            call_kwargs = dict(
                min_id=max(0, min_id - 1) if min_id is not None else 0,
                max_id=(max_id + 1) if max_id is not None and max_id != MAX_MESSAGE_ID else 0,
                **kwargs,
            )
            try:
                async for message in self._client.iter_messages(chat, **call_kwargs):
                    file = getattr(message, "file", None)
                    message.filename = getattr(file, "name", None) if file is not None else None
                    yield message
            except ValueError as exc:
                if not self._is_entity_error(exc):
                    raise
                await self._ensure_entities(force=True)
                async for message in self._client.iter_messages(chat, **call_kwargs):
                    file = getattr(message, "file", None)
                    message.filename = getattr(file, "name", None) if file is not None else None
                    yield message
