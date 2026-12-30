"""Fixtures shared by the feed transparency endpoint tests."""

from __future__ import annotations

from collections.abc import Generator
from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi.testclient import TestClient

from ...main import app


@pytest.fixture
def block_statuses(monkeypatch):
    lookup = AsyncMock(side_effect=lambda _viewer, authors: dict.fromkeys(authors, "clear"))
    monkeypatch.setattr("app.routers.feed_transparency.get_author_block_statuses", lookup)
    return lookup


@pytest.fixture
def client(block_statuses) -> Generator[TestClient]:
    """Client with Firebase auth bypassed and Firestore mocked on app state."""
    from ...lib.firebase_auth import verify_firebase_auth

    app.dependency_overrides[verify_firebase_auth] = lambda: "test-user"
    app.state.firestore = MagicMock()
    app.state.id_resolver = MagicMock()
    client = TestClient(app)
    yield client
    app.dependency_overrides.pop(verify_firebase_auth, None)
