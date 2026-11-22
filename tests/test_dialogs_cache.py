import time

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
    def __init__(self, *, me_id, dialogs, on_connect=None):
        self.me_id = me_id
        self.dialogs = dialogs
        self.connected = False
        self.disconnected = False
        self._on_connect = on_connect

    async def connect(self):
        if self._on_connect is not None:
            self._on_connect()
        self.connected = True

    async def disconnect(self):
        self.disconnected = True

    async def get_me(self):
        return FakeMe(self.me_id)

    async def iter_dialogs(self):
        for dialog in self.dialogs:
            yield dialog


def _counting_factory(dialogs, *, me_id=1, fail=False):
    calls = {"count": 0}

    def factory():
        calls["count"] += 1
        if fail:
            raise RuntimeError("boom")
        return FakeDialogsClient(me_id=me_id, dialogs=dialogs)

    return factory, calls


def _wait_for(predicate, timeout=2.0):
    deadline = time.monotonic() + timeout
    while not predicate() and time.monotonic() < deadline:
        time.sleep(0.01)
    return predicate()


def test_start_fetches_once_and_never_again_by_default(tmp_path):
    factory, calls = _counting_factory([FakeDialog(1, "Saved Messages", FakeEntity(1))])
    cache = DialogsCache(factory, storage_path=tmp_path / "dialogs.json")

    cache.start()
    assert _wait_for(lambda: calls["count"] == 1)

    time.sleep(0.2)
    assert calls["count"] == 1
    assert cache.provider() == [
        {"id": 1, "title": "Saved Messages", "is_mine": True, "is_bot": False,
         "type": "user", "is_admin": False, "media_out": 0, "media_in": 0},
    ]


def test_refresh_now_adds_exactly_one_fetch(tmp_path):
    factory, calls = _counting_factory([FakeDialog(1, "Saved Messages", FakeEntity(1))])
    cache = DialogsCache(factory, storage_path=tmp_path / "dialogs.json")
    cache.start()
    assert _wait_for(lambda: calls["count"] == 1)

    future = cache.refresh_now()
    assert future is not None
    future.result(timeout=2)

    assert calls["count"] == 2


def test_provider_does_not_trigger_a_fetch(tmp_path):
    factory, calls = _counting_factory([FakeDialog(1, "Saved Messages", FakeEntity(1))])
    cache = DialogsCache(factory, storage_path=tmp_path / "dialogs.json")
    cache.start()
    assert _wait_for(lambda: calls["count"] == 1)

    cache.provider()
    cache.provider()

    assert calls["count"] == 1


def test_new_instance_reads_persisted_snapshot_without_a_call(tmp_path):
    storage_path = tmp_path / "dialogs.json"
    factory, calls = _counting_factory([FakeDialog(1, "Saved Messages", FakeEntity(1))])
    first = DialogsCache(factory, storage_path=storage_path)
    first.start()
    assert _wait_for(lambda: calls["count"] == 1)
    assert _wait_for(lambda: storage_path.exists())

    def never_called():
        raise AssertionError("should not be called")

    second = DialogsCache(never_called, storage_path=storage_path)
    assert second.provider() == [
        {"id": 1, "title": "Saved Messages", "is_mine": True, "is_bot": False,
         "type": "user", "is_admin": False, "media_out": 0, "media_in": 0},
    ]


def test_failing_fetch_keeps_previous_snapshot(tmp_path):
    storage_path = tmp_path / "dialogs.json"
    factory, calls = _counting_factory([FakeDialog(1, "Saved Messages", FakeEntity(1))])
    cache = DialogsCache(factory, storage_path=storage_path)
    cache.start()
    assert _wait_for(lambda: calls["count"] == 1)
    snapshot = cache.provider()

    def failing_factory():
        calls["count"] += 1
        raise RuntimeError("boom")

    cache._client_factory = failing_factory
    future = cache.refresh_now()
    future.result(timeout=2)

    assert calls["count"] == 2
    assert cache.provider() == snapshot
