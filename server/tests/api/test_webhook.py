"""Webhook endpoint tests — happy path + error paths."""

import uuid
from datetime import datetime, timezone
from unittest.mock import AsyncMock, patch

import pytest
from httpx import ASGITransport, AsyncClient

from app.api.main import app
from app.api.dependencies import get_db
from app.config import settings


@pytest.fixture
def webhook_headers():
    return {
        "Authorization": f"Bearer {settings.WEBHOOK_SECRET}",
        "X-Timestamp": datetime.now(timezone.utc).isoformat(),
    }


def sms_body():
    return {
        "sender": "HDFCBK",
        "body": "HDFC Bank: Rs.500 debited from a/c **1234 at AMAZON on 15-01-25.",
        "received_at": datetime.now(timezone.utc).isoformat(),
    }


async def test_webhook_sms_returns_202_accepted(webhook_headers):
    fake_id = uuid.uuid4()
    with patch("app.api.routers.webhook.InboxCommands") as mock_cmd_cls:
        mock_cmd = AsyncMock()
        mock_cmd.save_raw_sms = AsyncMock(return_value=fake_id)
        mock_cmd_cls.return_value = mock_cmd

        with patch("app.api.routers.webhook.get_db") as _:
            from unittest.mock import MagicMock
            mock_session = MagicMock()
            mock_session.begin = MagicMock(
                return_value=AsyncMock(__aenter__=AsyncMock(return_value=mock_session),
                                      __aexit__=AsyncMock(return_value=False))
            )
            app.dependency_overrides[get_db] = lambda: mock_session

            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
                resp = await c.post("/webhook/sms", headers=webhook_headers, json=sms_body())

    app.dependency_overrides.clear()
    assert resp.status_code == 202
    data = resp.json()
    assert data["status"] == "accepted"
    assert "inbox_id" in data


async def test_webhook_sms_invalid_token_returns_401():
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        resp = await c.post("/webhook/sms",
                            headers={"Authorization": "Bearer wrong", "X-Timestamp": datetime.now(timezone.utc).isoformat()},
                            json=sms_body())
    assert resp.status_code == 401


async def test_webhook_sms_missing_token_returns_401():
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        resp = await c.post("/webhook/sms",
                            headers={"X-Timestamp": datetime.now(timezone.utc).isoformat()},
                            json=sms_body())
    assert resp.status_code == 401


async def test_webhook_sms_stale_timestamp_returns_400(webhook_headers):
    headers = {**webhook_headers, "X-Timestamp": "2020-01-01T00:00:00+00:00"}
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        resp = await c.post("/webhook/sms", headers=headers, json=sms_body())
    assert resp.status_code == 400


async def test_webhook_sms_saves_to_inbox(webhook_headers):
    """Verify InboxCommands.save_raw_sms is called once with correct sender."""
    fake_id = uuid.uuid4()
    from unittest.mock import MagicMock
    mock_session = MagicMock()
    mock_session.begin = MagicMock(
        return_value=AsyncMock(__aenter__=AsyncMock(return_value=mock_session),
                               __aexit__=AsyncMock(return_value=False))
    )

    with patch("app.api.routers.webhook.InboxCommands") as mock_cmd_cls:
        mock_cmd = AsyncMock()
        mock_cmd.save_raw_sms = AsyncMock(return_value=fake_id)
        mock_cmd_cls.return_value = mock_cmd
        app.dependency_overrides[get_db] = lambda: mock_session

        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
            await c.post("/webhook/sms", headers=webhook_headers, json=sms_body())

    app.dependency_overrides.clear()
    mock_cmd.save_raw_sms.assert_called_once()
    call_input = mock_cmd.save_raw_sms.call_args[0][0]
    assert call_input.sender == "HDFCBK"
