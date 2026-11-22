"""
accounts.py — per-account pacing and parking, ported from MirrioX's
`app/worker/rate_limiter.py` (the RateLimiter class) and the account-capping
logic in `app/worker/userbot_manager.py`.

Archiving a vault can run several Telegram accounts in parallel, each
uploading chunks. FloodWait, PeerFlood and a spent daily cap are all facts
about *one* account, not the job: MirrioX's rule is that a capped or
flood-blocked userbot stops claiming "while other accounts keep working",
never the whole worker. `AccountPool` applies the same rule here — parking a
single `Account` removes it from `pick()` without touching its peers.
"""
from __future__ import annotations

import asyncio
import random
import time
from dataclasses import dataclass, field

# PeerFlood carries no retry-after from Telegram, unlike FloodWait. MirrioX's
# own convention for an unspecified cooldown is to hold the account back a
# full day before touching it again.
_PEER_FLOOD_PARK_S = 86400.0

# Random jitter added on top of the FloodWait Telegram actually asked for, so
# accounts recovering from the same error don't all retry in lockstep.
_DEFAULT_FLOOD_BUFFER_MIN_S = 5.0
_DEFAULT_FLOOD_BUFFER_MAX_S = 10.0


class PeerFloodError(Exception):
    """Raised by the caller when Telegram returns a PeerFlood for an account."""


class FloodWait(Exception):
    """Raised by a transport when Telegram asks to wait `seconds` before sending again."""

    def __init__(self, seconds: float) -> None:
        super().__init__(f"FloodWait({seconds})")
        self.seconds = seconds


class RateLimiter:
    """Per-account pacing: a random delay between sends, and a FloodWait sleep."""

    def __init__(
        self,
        min_s: float = 2.0,
        max_s: float = 5.0,
        flood_buffer_min_s: float = _DEFAULT_FLOOD_BUFFER_MIN_S,
        flood_buffer_max_s: float = _DEFAULT_FLOOD_BUFFER_MAX_S,
    ) -> None:
        self.min_s = min_s
        self.max_s = max_s
        self.flood_buffer_min_s = flood_buffer_min_s
        self.flood_buffer_max_s = flood_buffer_max_s

    async def wait(self) -> None:
        """Random delay before the next send from this account."""
        await asyncio.sleep(random.uniform(self.min_s, self.max_s))  # nosec B311

    async def handle_flood_wait(self, seconds: float) -> float:
        """Sleep exactly Telegram's requested seconds, plus a jitter buffer.

        Returns the total slept, so callers/tests can see what was actually
        charged against this account without re-deriving the jitter.
        """
        buffer = random.uniform(self.flood_buffer_min_s, self.flood_buffer_max_s)  # nosec B311
        total = seconds + buffer
        await asyncio.sleep(total)
        return total


@dataclass
class Account:
    """One Telegram account's identity, pacing state and daily quota."""

    id: str
    daily_cap: int
    rate_limiter: RateLimiter = field(default_factory=RateLimiter)
    sent_today: int = 0
    parked_until: float | None = None
    parked_reason: str | None = None

    def is_parked(self, *, now: float | None = None) -> bool:
        """True while this account is sitting out. Clears itself once the park expires."""
        if self.parked_until is None:
            return False
        if (time.monotonic() if now is None else now) >= self.parked_until:
            self.parked_until = None
            self.parked_reason = None
            return False
        return True

    def park(self, seconds: float, *, reason: str) -> None:
        self.parked_until = time.monotonic() + seconds
        self.parked_reason = reason

    def has_cap_left(self) -> bool:
        return self.sent_today < self.daily_cap


class AccountPool:
    """Rotates work across accounts, parking whichever one trips a limit.

    Mirrors MirrioX's claim loop: every account is tried in turn, a capped or
    flood-blocked one is skipped (parked, not removed), and the pool only
    reports exhaustion when every account is unavailable.
    """

    def __init__(self, accounts: list[Account]) -> None:
        if not accounts:
            raise ValueError("AccountPool needs at least one account")
        self._accounts = accounts
        self._next = 0

    @property
    def accounts(self) -> list[Account]:
        return list(self._accounts)

    def pick(self) -> Account | None:
        """Return the next account with budget left, round-robin; None if all are out."""
        n = len(self._accounts)
        for offset in range(n):
            idx = (self._next + offset) % n
            account = self._accounts[idx]
            if account.is_parked():
                continue
            if not account.has_cap_left():
                account.park(86400.0, reason="daily cap spent")
                continue
            self._next = (idx + 1) % n
            return account
        return None

    def record_send(self, account: Account, count: int = 1) -> None:
        """Charge a successful send against the account, parking it if that spends the cap."""
        account.sent_today += count
        if not account.has_cap_left():
            account.park(86400.0, reason="daily cap spent")

    async def handle_flood_wait(self, account: Account, seconds: float) -> float:
        """Sleep off a FloodWait on just this account; its peers are unaffected."""
        return await account.rate_limiter.handle_flood_wait(seconds)

    def handle_peer_flood(self, account: Account) -> None:
        """Park just this account after a PeerFlood; its peers keep working."""
        account.park(_PEER_FLOOD_PARK_S, reason="peer flood")
