"""API test helpers — fake session dependency override."""

import uuid
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock

import pytest
from httpx import ASGITransport, AsyncClient

from app.api.main import app
from app.api.dependencies import get_db
from app.config import settings


def make_fake_session():
    """Return a mock session that records calls."""
    session = MagicMock()
    session.begin = MagicMock(return_value=AsyncMock(__aenter__=AsyncMock(return_value=session),
                                                     __aexit__=AsyncMock(return_value=False)))
    session.flush = AsyncMock()
    session.get = AsyncMock(return_value=None)
    session.execute = AsyncMock(return_value=MagicMock(scalar_one_or_none=MagicMock(return_value=None),
                                                       scalars=MagicMock(return_value=MagicMock(all=MagicMock(return_value=[])))))
    session.add = MagicMock()
    return session


@pytest.fixture
def fake_session():
    return make_fake_session()


@pytest.fixture
def client(fake_session):
    app.dependency_overrides[get_db] = lambda: fake_session
    yield  # client created per test
    app.dependency_overrides.clear()


@pytest.fixture
def webhook_headers():
    return {
        "Authorization": f"Bearer {settings.WEBHOOK_SECRET}",
        "X-Timestamp": datetime.now(timezone.utc).isoformat(),
    }
