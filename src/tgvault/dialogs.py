"""
dialogs.py — fetches the list of chats a logged-in account can archive from,
for the `/api/dialogs` endpoint `api.py` already serves. Mirrors `login.py`'s
split: a `DialogsClient` protocol so `fetch_dialogs` is tested against a fake
with no network, and `DialogsCache` as the piece `cli.py` wires to a real
Telethon client for `tgvault serve`.

`DialogsCache` fetches once on `start()` and otherwise only on demand via
`refresh()` — it never polls Telegram on a timer unless a caller opts
into one by passing `refresh_interval`. The last good snapshot is persisted
to disk so a restart has chats to show before any network call is made.
"""
from __future__ import annotations

import asyncio
import json
import logging
import threading
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, AsyncIterator, Callable, Protocol

from .limits import Blocked, OutsideWindow, QuotaExceeded
from .login import SessionBusy, SessionExpired

DEFAULT_STORAGE_PATH = Path.home() / ".tgvault" / "dialogs.json"
MIN_REFRESH_INTERVAL = 1800.0

logger = logging.getLogger(__name__)


class DialogsClient(Protocol):
    """What `fetch_dialogs` needs from a Telegram client. Tests implement a
    fake; a real implementation wraps Telethon's `TelegramClient`."""

    async def connect(self) -> None: ...

    async def disconnect(self) -> None: ...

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


DESTINATION_KINDS = ("channel", "saved", "user")


def manifest_destinations(dialogs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The chats the sealed manifest can be sent to, from a dialogs snapshot.

    A channel, the account's own Saved Messages, or a one-to-one chat with a
    regular user. Bots and groups are not offered. `kind` tells the screen what
    to say about who can see the message; `shared` is true when another person
    is in the chat. Channels come first, then Saved Messages, then people.
    """
    kinds = {"channel": 0, "saved": 1, "user": 2}
    found: list[dict[str, Any]] = []
    for dialog in dialogs:
        if dialog.get("is_bot") or dialog.get("type") in ("bot", "group"):
            continue
        if dialog.get("type") == "channel":
            kind = "channel"
        elif dialog.get("type") == "user":
            kind = "saved" if dialog.get("is_mine") else "user"
        else:
            continue
        found.append({
            "id": dialog["id"],
            "title": dialog.get("title") or str(dialog["id"]),
            "kind": kind,
            "shared": kind == "user",
        })
    found.sort(key=lambda d: kinds[d["kind"]])
    return found


class DialogsCache:
    """Serves the last fetched dialogs list synchronously while fetches run
    as tasks on the server's own event loop. Telethon clients are loop-bound
    and the saved-session pool refuses a foreign loop, so no fetch may ever
    run on a loop or thread of its own.

    With the default `refresh_interval` of `None`, Telegram is only touched
    once on `start()` and then only when `refresh()` is awaited — no
    polling. Passing a `refresh_interval` additionally re-fetches on that
    cadence, floored at `MIN_REFRESH_INTERVAL` to keep accidental fast
    polling off the account.
    """

    def __init__(self, client_factory: Callable[[], DialogsClient | None], *,
                 refresh_interval: float | None = None,
                 storage_path: str | Path | None = None) -> None:
        self._client_factory = client_factory
        self._refresh_interval = (
            max(refresh_interval, MIN_REFRESH_INTERVAL) if refresh_interval is not None else None
        )
        self._storage_path = Path(storage_path) if storage_path is not None else DEFAULT_STORAGE_PATH
        self._dialogs: list[dict[str, Any]] = self._load_snapshot()
        self._fetching = False
        self._refresh_task: asyncio.Task[None] | None = None
        self._background: list[asyncio.Task[None]] = []
        self._lock = threading.Lock()

    @asynccontextmanager
    async def lifespan(self):
        self.start()
        try:
            yield
        finally:
            await self.stop()

    def start(self) -> None:
        """Schedule the first fetch (and the optional cadence) on the running loop."""
        if self._background:
            return
        loop = asyncio.get_running_loop()
        self._background.append(loop.create_task(self._initial_refresh()))
        if self._refresh_interval is not None:
            self._background.append(loop.create_task(self._periodic()))

    async def stop(self) -> None:
        tasks, self._background = self._background, []
        if self._refresh_task is not None:
            tasks.append(self._refresh_task)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self._refresh_task = None

    async def refresh(self) -> None:
        if self._refresh_task is None or self._refresh_task.done():
            self._refresh_task = asyncio.create_task(self._refresh_coro(report_expired=True))
        await asyncio.shield(self._refresh_task)

    async def _initial_refresh(self) -> None:
        await self._quiet_refresh()

    async def _quiet_refresh(self) -> None:
        try:
            await self.refresh()
        except SessionBusy as exc:
            logger.warning("%s", exc)
        except (SessionExpired, Blocked, QuotaExceeded, OutsideWindow, TimeoutError):
            pass

    async def _periodic(self) -> None:
        while True:
            await asyncio.sleep(self._refresh_interval)
            await self._quiet_refresh()

    async def _refresh_coro(self, *, report_expired: bool = False) -> None:
        try:
            client = self._client_factory()
        except Exception:  # noqa: BLE001 - keep serving the last good snapshot
            return
        if client is None:
            return
        try:
            await self._do_fetch(client)
        except SessionBusy as exc:
            if report_expired:
                raise
            logger.warning("%s", exc)
        except (SessionExpired, Blocked, QuotaExceeded, OutsideWindow, TimeoutError):
            if report_expired:
                raise

    async def _do_fetch(self, client: DialogsClient) -> None:
        with self._lock:
            if self._fetching:
                return
            self._fetching = True
        try:
            dialogs = await fetch_dialogs(client)
            with self._lock:
                self._dialogs = dialogs
            self._save_snapshot(dialogs)
        except (SessionBusy, SessionExpired, Blocked, QuotaExceeded, OutsideWindow, TimeoutError):
            raise
        except Exception:  # noqa: BLE001 - keep serving the last good snapshot
            pass
        finally:
            try:
                await client.disconnect()
            except Exception:  # noqa: BLE001
                pass
            finally:
                with self._lock:
                    self._fetching = False

    def provider(self) -> list[dict[str, Any]]:
        with self._lock:
            return list(self._dialogs)

    def _load_snapshot(self) -> list[dict[str, Any]]:
        try:
            data = json.loads(self._storage_path.read_text())
        except (OSError, ValueError):
            return []
        return data if isinstance(data, list) else []

    def _save_snapshot(self, dialogs: list[dict[str, Any]]) -> None:
        try:
            self._storage_path.parent.mkdir(parents=True, exist_ok=True)
            self._storage_path.write_text(json.dumps(dialogs))
            self._storage_path.chmod(0o600)
        except OSError:
            pass
