from tgvault.dialogs import DialogsCache, fetch_dialogs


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
    def __init__(self, *, me_id, dialogs):
        self.me_id = me_id
        self.dialogs = dialogs
        self.connected = False

    async def connect(self):
        self.connected = True

    async def get_me(self):
        return FakeMe(self.me_id)

    async def iter_dialogs(self):
        for dialog in self.dialogs:
            yield dialog


async def test_fetch_dialogs_shapes_is_mine_and_is_bot():
    client = FakeDialogsClient(
        me_id=1,
        dialogs=[
            FakeDialog(1, "Saved Messages", FakeEntity(1)),
            FakeDialog(2, "A Friend", FakeEntity(2)),
            FakeDialog(3, "Some Bot", FakeEntity(3, bot=True)),
        ],
    )

    dialogs = await fetch_dialogs(client)

    assert client.connected is True
    assert dialogs == [
        {"id": 1, "title": "Saved Messages", "is_mine": True, "is_bot": False,
         "type": "user", "is_admin": False, "media_out": 0, "media_in": 0},
        {"id": 2, "title": "A Friend", "is_mine": False, "is_bot": False,
         "type": "user", "is_admin": False, "media_out": 0, "media_in": 0},
        {"id": 3, "title": "Some Bot", "is_mine": False, "is_bot": True,
         "type": "bot", "is_admin": False, "media_out": 0, "media_in": 0},
    ]


async def test_fetch_dialogs_falls_back_to_id_for_missing_title():
    client = FakeDialogsClient(me_id=1, dialogs=[FakeDialog(5, "", FakeEntity(5))])

    dialogs = await fetch_dialogs(client)

    assert dialogs == [{"id": 5, "title": "5", "is_mine": False, "is_bot": False,
                         "type": "user", "is_admin": False, "media_out": 0, "media_in": 0}]


def test_dialogs_cache_provider_starts_empty_and_picks_up_refresh():
    client = FakeDialogsClient(me_id=1, dialogs=[FakeDialog(1, "Saved Messages", FakeEntity(1))])
    cache = DialogsCache(lambda: client, refresh_interval=0.01)

    assert cache.provider() == []

    cache.start()
    import time

    deadline = time.monotonic() + 2
    while cache.provider() == [] and time.monotonic() < deadline:
        time.sleep(0.01)

    assert cache.provider() == [
        {"id": 1, "title": "Saved Messages", "is_mine": True, "is_bot": False,
         "type": "user", "is_admin": False, "media_out": 0, "media_in": 0},
    ]
