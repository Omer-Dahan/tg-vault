"""The manifest destination picker: its source data, a one-to-one user chat as
the destination, and restore from whichever place holds the manifest."""
import hashlib
import os
from types import SimpleNamespace

import httpx
import pytest

from tgvault import chunker, cli, dialogs, limits, manifest, restore, store
from tgvault.api import create_app

TOKEN = "s3cr3t"
PASSPHRASE = "a very long passphrase"
TARGET = -1001111111111
CHANNEL = -1002222222222
FRIEND = 777
SAVED = 42
BOT = 900
GROUP = -4455

DIALOGS = [
    {"id": CHANNEL, "title": "Index", "type": "channel", "is_mine": False, "is_bot": False},
    {"id": FRIEND, "title": "Dana", "type": "user", "is_mine": False, "is_bot": False},
    {"id": SAVED, "title": "Me", "type": "user", "is_mine": True, "is_bot": False},
    {"id": BOT, "title": "SomeBot", "type": "bot", "is_mine": False, "is_bot": True},
    {"id": GROUP, "title": "Family", "type": "group", "is_mine": False, "is_bot": False},
]


class ChatTransport:
    """In-memory Telegram: chunks in the storage channel, manifests per chat."""

    def __init__(self):
        self.chunks: dict[int, bytes] = {}
        self.chats: dict[int, list] = {}
        self._chunk_id = 5000
        self._media: dict[int, bytes] = {}

    async def send_file(self, data, filename, caption, *, channel=None):
        if channel is None:
            self._chunk_id += 1
            self.chunks[self._chunk_id] = data
            return self._chunk_id
        messages = self.chats.setdefault(channel, [])
        message = SimpleNamespace(id=len(messages) + 1, raw_text=caption, document=True,
                                  file=SimpleNamespace(name=filename))
        messages.append(message)
        self._media[(channel, message.id)] = data
        return message.id

    async def download_media(self, message_id):
        return self.chunks[message_id]

    async def iter_messages(self, chat, **kwargs):
        for message in reversed(self.chats.get(chat, [])):
            yield message

    def reader(self, chat):
        """A transport bound to `chat`, as the restore command builds it."""
        outer = self

        class Reader(ChatTransport):
            chunks = outer.chunks

            async def download_media(self, message_id):
                if message_id in outer.chunks:
                    return outer.chunks[message_id]
                return outer._media[(chat, message_id)]

            async def iter_messages(self, chat_id, **kwargs):
                async for message in outer.iter_messages(chat_id, **kwargs):
                    yield message

        return Reader()


@pytest.fixture()
def conn(tmp_path, monkeypatch):
    monkeypatch.setattr(chunker, "CHUNK_SIZE", 4096)
    conn = store.connect(tmp_path / "index.db")
    limits.Settings(window_enabled=False, delay_min_s=0, delay_max_s=0).save(conn)
    return conn


def test_picker_offers_channels_saved_messages_and_one_to_one_users():
    found = dialogs.manifest_destinations(DIALOGS)
    assert [(d["id"], d["kind"], d["shared"]) for d in found] == [
        (CHANNEL, "channel", False), (SAVED, "saved", False), (FRIEND, "user", True),
    ]
    assert BOT not in {d["id"] for d in found} and GROUP not in {d["id"] for d in found}


@pytest.mark.asyncio
async def test_picker_source_is_the_real_dialog_fetch():
    class Client:
        async def connect(self): ...
        async def disconnect(self): ...
        async def get_me(self): return SimpleNamespace(id=SAVED)

        async def iter_dialogs(self):
            for chat_id, name, bot, channel in (
                (FRIEND, "Dana", False, False), (BOT, "SomeBot", True, False), (CHANNEL, "Index", False, True),
            ):
                yield SimpleNamespace(
                    id=chat_id, name=name, is_channel=channel, is_group=False,
                    entity=SimpleNamespace(id=chat_id, bot=bot, creator=channel, admin_rights=None),
                )

    found = dialogs.manifest_destinations(await dialogs.fetch_dialogs(Client()))
    assert [(d["id"], d["kind"]) for d in found] == [(CHANNEL, "channel"), (FRIEND, "user")]


def make_app(conn, provider=lambda: DIALOGS):
    return create_app(conn=conn, token=TOKEN, dialogs_provider=provider, master_key=None, approve=True)


def headers():
    return {"Authorization": f"Bearer {TOKEN}"}


@pytest.mark.asyncio
async def test_destinations_endpoint_lists_user_chats_and_needs_the_token(conn):
    transport = httpx.ASGITransport(app=make_app(conn))
    async with httpx.AsyncClient(transport=transport, base_url="http://t") as client:
        assert (await client.get("/api/manifest-destinations")).status_code == 401
        body = (await client.get("/api/manifest-destinations", headers=headers())).json()
    assert [d["kind"] for d in body["destinations"]] == ["channel", "saved", "user"]


@pytest.mark.asyncio
async def test_vault_can_be_created_with_a_user_chat_but_not_a_bot(conn):
    transport = httpx.ASGITransport(app=make_app(conn))
    async with httpx.AsyncClient(transport=transport, base_url="http://t") as client:
        for chat in (BOT, GROUP):
            resp = await client.post("/api/init", headers=headers(), json={
                "passphrase": PASSPHRASE, "target_channel": TARGET, "index_channel": chat})
            assert resp.status_code == 400
        assert store.meta_get(conn, "kdf_salt") is None
        resp = await client.post("/api/init", headers=headers(), json={
            "passphrase": PASSPHRASE, "target_channel": TARGET, "index_channel": FRIEND})
        assert resp.status_code == 200
    assert store.meta_get(conn, "index_channel") == str(FRIEND)


async def _archive_to(conn, tmp_path, index_chat, telegram):
    key = store.initialize_vault(conn, passphrase=PASSPHRASE, target_channel=TARGET,
                                 index_channel=index_chat)
    originals = {}
    for i in range(3):
        data = os.urandom(5000 + i)
        path = tmp_path / f"f{i}.bin"
        path.write_bytes(data)
        await store.store_file(conn, telegram, path, key, channel_id=TARGET,
                               source_chat=100, source_msg_id=i)
        originals[str(i + 1)] = hashlib.sha256(data).hexdigest()
    publisher = manifest.ManifestPublisher(conn, telegram, TARGET, limits.Settings.load(conn), key)
    await publisher.publish(final=True)
    return originals


@pytest.mark.asyncio
async def test_manifest_goes_to_the_chosen_user_chat_only(conn, tmp_path):
    telegram = ChatTransport()
    await _archive_to(conn, tmp_path, FRIEND, telegram)
    assert list(telegram.chats) == [FRIEND]
    [message] = telegram.chats[FRIEND]
    assert message.raw_text == manifest.MANIFEST_CAPTION


@pytest.mark.asyncio
@pytest.mark.parametrize("chat", [CHANNEL, FRIEND, SAVED], ids=["channel", "user-chat", "saved"])
async def test_restore_from_the_chat_that_holds_the_manifest(conn, tmp_path, chat):
    telegram = ChatTransport()
    originals = await _archive_to(conn, tmp_path, chat, telegram)

    reader = telegram.reader(chat)
    data = await manifest.fetch_latest_manifest(reader, chat)
    opened, key = manifest.open_manifest(data, PASSPHRASE)
    paths = await restore.restore(opened, reader, key, tmp_path / "out")
    assert {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in paths} == originals


@pytest.mark.asyncio
async def test_restore_from_a_local_manifest_file(conn, tmp_path):
    telegram = ChatTransport()
    originals = await _archive_to(conn, tmp_path, FRIEND, telegram)
    exported = tmp_path / "manifest.bin"
    exported.write_bytes(telegram._media[(FRIEND, 1)])

    opened, key = cli._open_manifest_file(str(exported), PASSPHRASE)
    paths = await restore.restore(opened, telegram.reader(FRIEND), key, tmp_path / "out")
    assert {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in paths} == originals
