import asyncio

import pytest

from tgvault.accounts import Account, AccountPool, RateLimiter


@pytest.mark.asyncio
async def test_flood_wait_sleeps_exactly_requested_seconds_plus_jitter(monkeypatch):
    slept = []

    async def fake_sleep(seconds):
        slept.append(seconds)

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    monkeypatch.setattr("random.uniform", lambda lo, hi: 7.5)

    limiter = RateLimiter(flood_buffer_min_s=5, flood_buffer_max_s=10)
    total = await limiter.handle_flood_wait(30)

    assert total == 30 + 7.5
    assert slept == [37.5]


@pytest.mark.asyncio
async def test_peer_flood_parks_only_that_account():
    a = Account(id="a", daily_cap=100)
    b = Account(id="b", daily_cap=100)
    pool = AccountPool([a, b])

    pool.handle_peer_flood(a)

    assert a.is_parked()
    assert a.parked_reason == "peer flood"
    assert not b.is_parked()
    assert pool.pick() is b


def test_spent_daily_cap_parks_only_that_account():
    a = Account(id="a", daily_cap=2)
    b = Account(id="b", daily_cap=2)
    pool = AccountPool([a, b])

    pool.record_send(a, 2)

    assert a.is_parked()
    assert a.parked_reason == "daily cap spent"
    assert not b.is_parked()
    assert pool.pick() is b


def test_two_accounts_interleave_without_exceeding_either_cap():
    a = Account(id="a", daily_cap=3)
    b = Account(id="b", daily_cap=3)
    pool = AccountPool([a, b])

    picks = []
    while True:
        account = pool.pick()
        if account is None:
            break
        picks.append(account.id)
        pool.record_send(account)

    assert a.sent_today == 3
    assert b.sent_today == 3
    assert picks.count("a") == 3
    assert picks.count("b") == 3
    # round-robin: neither account is picked twice before the other is tried
    assert picks == ["a", "b", "a", "b", "a", "b"]


def test_pool_requires_at_least_one_account():
    with pytest.raises(ValueError):
        AccountPool([])
