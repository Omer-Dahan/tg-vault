import logging
import re
from contextlib import closing
from unittest.mock import Mock

import httpx
import pytest

from tgvault import store
from tgvault.api import create_app

RANGE = {"source_chat": -1001234567890, "min_id": 1, "max_id": 10}
SETTINGS = {
    "delay_min_s": 3, "delay_max_s": 8, "bytes_per_day": 20 * 1024**3,
    "messages_per_day": 2000, "window_start": "01:00", "window_end": "08:00",
    "flood_wait_max_s": 300,
}
REQUESTS = [
    ("POST", "/api/init", {"passphrase": "valid passphrase", "target_channel": 2, "index_channel": 3}, "target_channel", "2"),
    ("POST", "/api/unlock", {"passphrase": "valid passphrase"}, "passphrase", 123),
    ("PUT", "/api/settings", SETTINGS, "messages_per_day", "2000"),
    ("POST", "/api/range/preview", RANGE, "source_chat", True),
    ("POST", "/api/demo", {**RANGE, "target_channel": 2}, "target_channel", []),
    ("POST", "/api/job/start", {**RANGE, "target_channel": 2}, "target_channel", {}),
    ("POST", "/api/login/start", {"name": "alice", "phone": "+15551111"}, "phone", 15551111),
    ("POST", "/api/login/code", {"login_id": "pending", "code": "12345"}, "code", 12345),
    ("POST", "/api/login/password", {"login_id": "pending", "password": "secret"}, "password", False),
]


@pytest.fixture
async def api(tmp_path):
    telegram = Mock(side_effect=AssertionError("Unexpected Telegram call"))
    with closing(store.connect(tmp_path / "vault.db")) as conn:
        app = create_app(
            conn=conn, token="test", approve=True, master_key=b"x" * 32,
            transport_factory=telegram, login_client_factory=telegram,
            session_provider=telegram,
        )
        transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://test",
            headers={"Authorization": "Bearer test"},
        ) as client:
            yield client, app, telegram


def assert_rejected(response, field, telegram):
    assert response.status_code == 400
    detail = response.json()["detail"]
    assert field in detail
    assert re.search(r"[א-ת]", detail)
    telegram.assert_not_called()


@pytest.mark.parametrize(("method", "path", "valid_body", "field", "wrong_type"), REQUESTS)
@pytest.mark.parametrize("invalid", ["missing", "wrong_type", "empty", "unknown", "null", "shape"])
async def test_body_validation(api, method, path, valid_body, field, wrong_type, invalid):
    client, _, telegram = api
    body = valid_body.copy()
    if invalid == "missing":
        del body[field]
    elif invalid == "unknown":
        field = "unexpected"
        body[field] = 42
    elif invalid == "shape":
        body, field = [], "body"
    else:
        body[field] = {"wrong_type": wrong_type, "empty": "", "null": None}[invalid]

    response = await client.request(method, path, json=body)

    assert_rejected(response, field, telegram)


@pytest.mark.parametrize(("method", "path", "body", "field"), [
    ("POST", "/api/range/preview", {**RANGE, "sender_id": None}, "sender_id"),
    ("POST", "/api/range/preview", {**RANGE, "target_channel": 2}, "target_channel"),
    ("POST", "/api/range/preview", {**RANGE, "source_chat": 2**63}, "source_chat"),
    ("POST", "/api/range/preview", {**RANGE, "source_chat": 0}, "source_chat"),
    ("POST", "/api/login/start", {"name": "../alice", "phone": "+15551111"}, "name"),
    ("POST", "/api/login/start", {"name": "א" * 124, "phone": "+15551111"}, "name"),
    ("POST", "/api/login/start", {"name": "alice", "phone": "invalid"}, "phone"),
    ("POST", "/api/login/code", {"login_id": "pending", "code": "invalid"}, "code"),
    ("POST", "/api/unlock", {"passphrase": "   "}, "passphrase"),
    ("PUT", "/api/settings", {**SETTINGS, "window_enabled": None}, "window_enabled"),
    ("PUT", "/api/settings", {**SETTINGS, "delay_min_s": 10**400}, "delay_min_s"),
])
async def test_invalid_field_values(api, method, path, body, field):
    client, _, telegram = api
    response = await client.request(method, path, json=body)
    assert_rejected(response, field, telegram)


@pytest.mark.parametrize("payload", [b"", b"null", b"{", b"\xff"])
async def test_unreadable_request_body(api, payload):
    client, _, telegram = api
    response = await client.post(
        "/api/init", content=payload, headers={"Content-Type": "application/json"},
    )
    assert_rejected(response, "body", telegram)


async def test_unpaired_surrogate_in_passphrase(api):
    client, _, telegram = api
    response = await client.post(
        "/api/init",
        content=br'{"passphrase":"valid passphrase\ud800","target_channel":2,"index_channel":3}',
        headers={"Content-Type": "application/json"},
    )
    assert_rejected(response, "passphrase", telegram)


async def test_unexpected_failure_is_logged_and_localized(api, caplog):
    client, app, _ = api
    app.state.dialogs_provider = Mock(side_effect=RuntimeError("internal diagnostics"))
    with caplog.at_level(logging.ERROR, logger="tgvault.api"):
        response = await client.get("/api/dialogs")

    assert response.status_code == 500
    assert re.search(r"[א-ת]", response.json()["detail"])
    assert "internal diagnostics" not in response.text
    assert any(record.exc_info and isinstance(record.exc_info[1], RuntimeError)
               for record in caplog.records)
