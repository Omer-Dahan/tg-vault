"""
login.py — account login wizard: phone, then code, then an optional 2FA
password. This is the only path that gets a Telegram account usable by
`archive.py`/`api.py` into a fresh install; there is no other way to produce
a session file.

Mirrors Telethon's own three-call login (`send_code_request`, `sign_in`,
`sign_in(password=...)` on `SessionPasswordNeededError`), but the pending
client is kept in memory only, keyed by a random login id handed back from
`start()`. The phone code and the 2FA password are never logged and never
written to disk; only a finished, already-authorized client's session string
is persisted, and only after sign-in actually succeeds — a wrong code aborts
the pending login without ever touching the filesystem.
"""
from __future__ import annotations

import asyncio
import secrets
from pathlib import Path
from tempfile import NamedTemporaryFile
from threading import Lock
from typing import Any, Callable, Protocol

from .limits import Blocked

_session_lock = Lock()

SESSIONS_DIR = Path.home() / ".tgvault" / "sessions"


SESSION_EXPIRED_MESSAGE = "חיבור הטלגרם אינו תקף עוד. יש להתחבר מחדש לטלגרם."


class SessionBusy(Exception):
    def __init__(self) -> None:
        super().__init__("חיבור הטלגרם כבר בשימוש בתוכנה אחרת או במופע אחר של TGVault. יש לסגור אותו ולנסות שוב.")


class SessionExpired(Exception):
    """Telegram rejected a saved account session."""

    def __init__(self) -> None:
        super().__init__(SESSION_EXPIRED_MESSAGE)


def retire_session(path: Path, session_string: str) -> None:
    with _session_lock:
        try:
            # A late failure from an old client must leave a fresh login alone.
            if path.read_text() == session_string:
                path.replace(path.with_suffix(".session.revoked"))
        except FileNotFoundError:
            pass


class LoginError(Exception):
    """Raised for user-facing login failures (wrong code, wrong password, ...)."""


class SessionPasswordNeededError(Exception):
    """Raised by a client's `sign_in(code=...)` when the account has 2FA enabled."""


class LoginClient(Protocol):
    """What the wizard needs from a Telegram client. Tests implement a fake so
    no call ever touches the network; a real implementation wraps Telethon's
    `TelegramClient`."""

    async def connect(self) -> None: ...

    async def send_code_request(self, phone: str) -> None: ...

    async def sign_in(self, phone: str | None = None, code: str | None = None,
                       password: str | None = None) -> None: ...

    def session_string(self) -> str:
        """Only called after `sign_in` has succeeded."""
        ...

    async def disconnect(self) -> None: ...


def _write_session(session_path: Path, data: str) -> None:
    session_path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(mode="w", dir=session_path.parent, delete=False) as f:
        temp_path = Path(f.name)
        try:
            f.write(data)
            f.close()
            with _session_lock:
                temp_path.replace(session_path)
        finally:
            temp_path.unlink(missing_ok=True)


class LoginManager:
    """Runs the phone -> code -> password wizard; one pending client per login id."""

    def __init__(self, client_factory: Callable[[str], LoginClient], *,
                 sessions_dir: Path | None = None) -> None:
        self._client_factory = client_factory
        self._sessions_dir = sessions_dir or SESSIONS_DIR
        self._pending: dict[str, dict[str, Any]] = {}

    async def start(self, name: str, phone: str) -> dict[str, Any]:
        """Step 1: send the login code to `phone`. Returns a login id to pass
        to `submit_code`."""
        login_id = secrets.token_urlsafe(16)
        session_path = self._sessions_dir / f"{name}.session"
        client = self._client_factory(str(session_path))
        try:
            await client.connect()
            await client.send_code_request(phone)
        except (asyncio.CancelledError, Blocked):
            await client.disconnect()
            raise
        except Exception as exc:
            await client.disconnect()
            raise LoginError("שליחת קוד התחברות למספר הטלפון (phone) נכשלה") from exc
        self._pending[login_id] = {
            "client": client, "name": name, "phone": phone, "session_path": session_path,
        }
        return {"login_id": login_id, "status": "code_sent"}

    async def submit_code(self, login_id: str, code: str) -> dict[str, Any]:
        """Step 2: submit the code Telegram sent. Either finishes the login
        or, for a 2FA account, asks for the password next."""
        pending = self._require_pending(login_id)
        client = pending["client"]
        try:
            await client.sign_in(phone=pending["phone"], code=code)
        except SessionPasswordNeededError:
            return {"login_id": login_id, "status": "password_needed"}
        except (asyncio.CancelledError, Blocked):
            await self._abort(login_id)
            raise
        except Exception as exc:
            await self._abort(login_id)
            raise LoginError("קוד ההתחברות (code) אינו תקין") from exc
        return await self._finish(login_id)

    async def submit_password(self, login_id: str, password: str) -> dict[str, Any]:
        """Step 3 (2FA accounts only): submit the cloud password."""
        pending = self._require_pending(login_id)
        client = pending["client"]
        try:
            await client.sign_in(password=password)
        except (asyncio.CancelledError, Blocked):
            await self._abort(login_id)
            raise
        except Exception as exc:
            await self._abort(login_id)
            raise LoginError("סיסמת הטלגרם (password) אינה תקינה") from exc
        return await self._finish(login_id)

    async def close(self) -> None:
        for login_id in list(self._pending):
            await self._abort(login_id)

    def _require_pending(self, login_id: str) -> dict[str, Any]:
        pending = self._pending.get(login_id)
        if pending is None:
            raise LoginError("מזהה ההתחברות (login_id) אינו מוכר או שפג תוקפו")
        return pending

    async def _finish(self, login_id: str) -> dict[str, Any]:
        pending = self._pending.pop(login_id)
        client = pending["client"]
        try:
            data = client.session_string()
        finally:
            await client.disconnect()
        _write_session(Path(pending["session_path"]), data)
        return {"login_id": login_id, "status": "done", "name": pending["name"]}

    async def _abort(self, login_id: str) -> None:
        pending = self._pending.pop(login_id, None)
        if pending is not None:
            await pending["client"].disconnect()
