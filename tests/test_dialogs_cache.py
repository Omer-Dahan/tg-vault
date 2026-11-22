import asyncio

import pytest

from tgvault.dialogs import DialogsCache


class FakeEntity:
    def __init__(self, id, *, bot=False):
        self.id = id
        self.bot = bot


class FakeDialog:
    def __init__(self, id, name, entity):
        self.id = id
        self.name = name
        self.entity = entity


class FakeMe:
    def __init__(self, id):
        self.id = id


class FakeDialogsClient:
    """Loop-bound like Telethon: its futures belong to the loop that built it,
    so using it from any other loop hangs instead of failing."""

    def __init__(self, *, me_id, dialogs, finished):
        self.me_id = me_id
        self.dialogs = dialogs
        self.finished = finished
        self.home = asyncio.get_running_loop()

    async def _on_home_loop(self):
        if asyncio.get_running_loop() is not self.home:
            await asyncio.Event().wait()

    async def connect(self):
        await self._on_home_loop()

    async def disconnect(self):
        self.finished.set()

    async def get_me(self):
        await self._on_home_loop()
        return FakeMe(self.me_id)

    async def iter_dialogs(self):
        await self._on_home_loop()
        for dialog in self.dialogs:
            yield dialog


@pytest.fixture
async def started_cache(tmp_path):
    calls = {"count": 0}
    finished = asyncio.Event()
    dialogs = [FakeDialog(1, "Saved Messages", FakeEntity(1))]

    def factory():
        # Built where the server builds it, on the running loop.
        calls["count"] += 1
        return FakeDialogsClient(me_id=1, dialogs=dialogs, finished=finished)

    cache = DialogsCache(factory, storage_path=tmp_path / "dialogs.json")
    cache.start()
    try:
        # Disconnect runs after the snapshot has finished writing. A client
        # driven from another loop would never get here, so bound the wait.
        await asyncio.wait_for(finished.wait(), 2)
        yield cache, calls
    finally:
        await cache.stop()


def test_default_cache_uses_the_test_home(tmp_path):
    snapshot = tmp_path / "home" / ".tgvault" / "dialogs.json"
    snapshot.parent.mkdir(parents=True)
    snapshot.write_text('[{"id": 42, "title": "Test snapshot"}]')

    cache = DialogsCache(lambda: None)

    assert cache.provider() == [{"id": 42, "title": "Test snapshot"}]


async def test_fetch_runs_on_the_server_loop_and_does_not_hang(started_cache):
    cache, calls = started_cache

    # A client bound to the server loop only answers on that loop. Reaching
    # this point means the fetch ran there; a separate thread loop would hang.
    assert calls["count"] == 1
    assert [d["id"] for d in cache.provider()] == [1]
    assert not hasattr(cache, "refresh_now")
    await asyncio.wait_for(cache.refresh(), 2)
    assert calls["count"] == 2


async def test_start_fetches_once_and_never_again_by_default(started_cache):
    cache, calls = started_cache
    await asyncio.sleep(0.2)
    assert calls["count"] == 1
    assert cache.provider() == [
        {"id": 1, "title": "Saved Messages", "is_mine": True, "is_bot": False,
         "type": "user", "is_admin": False, "media_out": 0, "media_in": 0},
    ]


async def test_refresh_adds_exactly_one_fetch(started_cache):
    cache, calls = started_cache
    await asyncio.wait_for(cache.refresh(), 2)

    assert calls["count"] == 2


async def test_provider_does_not_trigger_a_fetch(started_cache):
    cache, calls = started_cache
    cache.provider()
    cache.provider()

    assert calls["count"] == 1


async def test_new_instance_reads_persisted_snapshot_without_a_call(tmp_path, started_cache):
    storage_path = tmp_path / "dialogs.json"

    def never_called():
        raise AssertionError("should not be called")

    second = DialogsCache(never_called, storage_path=storage_path)
    assert second.provider() == [
        {"id": 1, "title": "Saved Messages", "is_mine": True, "is_bot": False,
         "type": "user", "is_admin": False, "media_out": 0, "media_in": 0},
    ]


async def test_failing_fetch_keeps_previous_snapshot(started_cache):
    cache, calls = started_cache
    snapshot = cache.provider()

    def failing_factory():
        calls["count"] += 1
        raise RuntimeError("boom")

    cache._client_factory = failing_factory
    await asyncio.wait_for(cache.refresh(), 2)

    assert calls["count"] == 2
    assert cache.provider() == snapshot
