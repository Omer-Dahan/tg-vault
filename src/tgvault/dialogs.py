"""
dialogs.py — fetches the list of chats a logged-in account can archive from,
for the `/api/dialogs` endpoint `api.py` already serves. Mirrors `login.py`'s
split: a `DialogsClient` protocol so `fetch_dialogs` is tested against a fake
with no network, and `DialogsCache` as the piece `cli.py` wires to a real
Telethon client for `tgvault serve`, refreshing in the background so the
(synchronous) `dialogs_provider` callable `api.py` calls never blocks on the
network itself.
"""
from __future__ import annotations

import asyncio
import threading
from typing import Any, AsyncIterator, Callable, Protocol


class DialogsClient(Protocol):
    """What `fetch_dialogs` needs from a Telegram client. Tests implement a
    fake; a real implementation wraps Telethon's `TelegramClient`."""

    async def connect(self) -> None: ...

    async def get_me(self) -> Any: ...

    def iter_dialogs(self) -> AsyncIterator[Any]: ...


async def fetch_dialogs(client: DialogsClient) -> list[dict[str, Any]]:
    """Connects `client` and returns every dialog as a plain dict, shaped for
    `/api/dialogs` and `web/components/Sidebar.tsx`'s `DialogInfo`."""
    await client.connect()
    me = await client.get_me()
    me_id = getattr(me, "id", None)
    dialogs: list[dict[str, Any]] = []
    async for dialog in client.iter_dialogs():
        entity = dialog.entity
        is_bot = bool(getattr(entity, "bot", False))
        if is_bot:
            chat_type = "bot"
        elif getattr(dialog, "is_channel", False):
            chat_type = "channel"
        elif getattr(dialog, "is_group", False):
            chat_type = "group"
        else:
            chat_type = "user"
        is_admin = bool(getattr(entity, "creator", False)) or getattr(entity, "admin_rights", None) is not None
        dialogs.append({
            "id": dialog.id,
            "title": dialog.name or str(dialog.id),
            "is_mine": entity is not None and getattr(entity, "id", None) == me_id,
            "is_bot": is_bot,
            "type": chat_type,
            "is_admin": is_admin,
            "media_out": int(getattr(entity, "media_out", 0) or 0),
            "media_in": int(getattr(entity, "media_in", 0) or 0),
        })
    return dialogs


class DialogsCache:
    """Refreshes `fetch_dialogs` on a background thread with its own asyncio
    loop (Telethon clients are loop-bound) and serves the last good snapshot
    synchronously, so `provider` is safe to call from `api.py`'s event loop."""

    def __init__(self, client_factory: Callable[[], DialogsClient | None], *,
                 refresh_interval: float = 30.0) -> None:
        self._client_factory = client_factory
        self._refresh_interval = refresh_interval
        self._dialogs: list[dict[str, Any]] = []
        self._lock = threading.Lock()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self) -> None:
        asyncio.run(self._loop())

    async def _loop(self) -> None:
        # The factory is re-polled every time `client` is still None, so a
        # session created after `start()` (e.g. via the login wizard, or a
        # fresh vault's first login) is picked up without a server restart.
        client: DialogsClient | None = None
        while True:
            try:
                if client is None:
                    client = self._client_factory()
                if client is not None:
                    dialogs = await fetch_dialogs(client)
                    with self._lock:
                        self._dialogs = dialogs
            except Exception:  # noqa: BLE001 - keep serving the last good snapshot
                pass
            await asyncio.sleep(self._refresh_interval)

    def provider(self) -> list[dict[str, Any]]:
        with self._lock:
            return list(self._dialogs)
