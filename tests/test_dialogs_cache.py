import time
from threading import Event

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
    def __init__(self, *, me_id, dialogs, finished):
        self.me_id = me_id
        self.dialogs = dialogs
        self.finished = finished

    async def connect(self):
        pass

    async def disconnect(self):
        self.finished.set()

    async def get_me(self):
        return FakeMe(self.me_id)

    async def iter_dialogs(self):
        for dialog in self.dialogs:
            yield dialog


@pytest.fixture
def started_cache(tmp_path):
    calls = {"count": 0}
    finished = Event()
    dialogs = [FakeDialog(1, "Saved Messages", FakeEntity(1))]

    def factory():
        calls["count"] += 1
        return FakeDialogsClient(me_id=1, dialogs=dialogs, finished=finished)

    cache = DialogsCache(factory, storage_path=tmp_path / "dialogs.json")
    cache.start()
    try:
        # Disconnect runs after the snapshot has finished writing.
        assert finished.wait(timeout=2)
        yield cache, calls
    finally:
        cache.stop()


def test_default_cache_uses_the_test_home(tmp_path):
    snapshot = tmp_path / "home" / ".tgvault" / "dialogs.json"
    snapshot.parent.mkdir(parents=True)
    snapshot.write_text('[{"id": 42, "title": "Test snapshot"}]')

    cache = DialogsCache(lambda: None)

    assert cache.provider() == [{"id": 42, "title": "Test snapshot"}]


def test_start_fetches_once_and_never_again_by_default(started_cache):
    cache, calls = started_cache
    time.sleep(0.2)
    assert calls["count"] == 1
    assert cache.provider() == [
        {"id": 1, "title": "Saved Messages", "is_mine": True, "is_bot": False,
         "type": "user", "is_admin": False, "media_out": 0, "media_in": 0},
    ]


def test_refresh_now_adds_exactly_one_fetch(started_cache):
    cache, calls = started_cache
    future = cache.refresh_now()
    assert future is not None
    future.result(timeout=2)

    assert calls["count"] == 2


def test_provider_does_not_trigger_a_fetch(started_cache):
    cache, calls = started_cache
    cache.provider()
    cache.provider()

    assert calls["count"] == 1


def test_new_instance_reads_persisted_snapshot_without_a_call(tmp_path, started_cache):
    storage_path = tmp_path / "dialogs.json"

    def never_called():
        raise AssertionError("should not be called")

    second = DialogsCache(never_called, storage_path=storage_path)
    assert second.provider() == [
        {"id": 1, "title": "Saved Messages", "is_mine": True, "is_bot": False,
         "type": "user", "is_admin": False, "media_out": 0, "media_in": 0},
    ]


def test_failing_fetch_keeps_previous_snapshot(started_cache):
    cache, calls = started_cache
    snapshot = cache.provider()

    def failing_factory():
        calls["count"] += 1
        raise RuntimeError("boom")

    cache._client_factory = failing_factory
    future = cache.refresh_now()
    future.result(timeout=2)

    assert calls["count"] == 2
    assert cache.provider() == snapshot
