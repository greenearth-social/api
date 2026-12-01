"""Partner exclusions combine persisted history with one owned slate session."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi.testclient import TestClient

from ..documents import ApiKeyDocument, FeedCacheDocument
from ..lib.api_keys import generate_key
from ..lib.feed_cache import FirestoreFeedCache, InMemoryFeedCache
from ..main import app
from .slate import require_user_config_scope
from .xrpc import user_exclusions

USER_DID = "did:plc:exclusionsuser"
FEED_NAME = "partner-feed"
KEY_ID = "exclusions-key"
SESSION_ID = "previous-slate"

client = TestClient(app)


@pytest.fixture(autouse=True)
def state(monkeypatch):
    monkeypatch.setitem(app.dependency_overrides, require_user_config_scope, lambda: KEY_ID)
    db = AsyncMock()
    cache = InMemoryFeedCache()
    monkeypatch.setattr(app.state, "firestore", db, raising=False)
    monkeypatch.setattr(app.state, "feed_cache", cache, raising=False)
    seen = AsyncMock(return_value=[])
    discarded = AsyncMock(return_value=[])
    monkeypatch.setattr("app.routers.xrpc.get_recent_seen_uris", seen)
    monkeypatch.setattr("app.routers.xrpc.get_recent_discarded_uris", discarded)
    return SimpleNamespace(db=db, cache=cache, seen=seen, discarded=discarded)


def _post(**overrides):
    return client.post(
        "/slate/exclusions",
        json={"user_did": USER_DID, "feed_name": FEED_NAME, **overrides},
        headers={"X-API-Key": "test-key"},
    )


def _session(**overrides):
    return FeedCacheDocument.model_validate(
        {
            "items": ["at://post/cached"],
            "expires_at": datetime.now(UTC) + timedelta(minutes=10),
            "user_did": USER_DID,
            "feed_name": FEED_NAME,
            "api_key_id": KEY_ID,
            "mode": "api",
            **overrides,
        }
    )


def _store_session(state, **overrides):
    document = _session(**overrides)
    asyncio.run(state.cache.store_document(SESSION_ID, document))
    return document


def test_history_is_deduplicated_without_reading_a_session(state, monkeypatch):
    state.seen.return_value = ["at://post/seen", "at://post/shared", "at://post/seen"]
    state.discarded.return_value = ["at://post/shared", "at://post/discarded"]
    read_session = AsyncMock(side_effect=AssertionError("No session was requested"))
    monkeypatch.setattr(state.cache, "retrieve_document", read_session)

    response = _post()

    assert response.status_code == 200, response.text
    assert response.json() == {
        "exclude_uris": ["at://post/seen", "at://post/shared", "at://post/discarded"],
        "session_status": "not_requested",
    }
    state.seen.assert_awaited_once_with(state.db, USER_DID)
    state.discarded.assert_awaited_once_with(state.db, USER_DID)
    read_session.assert_not_awaited()


def test_empty_history_returns_an_empty_list():
    response = _post()

    assert response.status_code == 200
    assert response.json() == {"exclude_uris": [], "session_status": "not_requested"}


def test_each_lookup_reads_newly_recorded_history(state):
    first = _post()
    state.seen.return_value = ["at://post/newly-seen"]

    second = _post()

    assert first.status_code == second.status_code == 200
    assert first.json()["exclude_uris"] == []
    assert second.json()["exclude_uris"] == ["at://post/newly-seen"]
    assert state.seen.await_count == 2
    assert state.discarded.await_count == 2


def test_includes_the_whole_cached_slate_and_preserves_history_order(state):
    state.seen.return_value = ["at://post/seen"]
    state.discarded.return_value = ["at://post/discarded"]
    document = _store_session(
        state,
        items=["at://post/seen", "at://post/first-page", "at://post/later-page"],
    )
    original = document.model_dump()

    response = _post(request_id=SESSION_ID)

    assert response.status_code == 200, response.text
    assert response.json() == {
        "exclude_uris": [
            "at://post/seen",
            "at://post/discarded",
            "at://post/first-page",
            "at://post/later-page",
        ],
        "session_status": "included",
    }
    assert document.model_dump() == original


def test_a_preview_handed_to_a_feed_is_an_api_session(state):
    _store_session(state, served_from="preview")

    response = _post(request_id=SESSION_ID)

    assert response.status_code == 200
    assert response.json() == {
        "exclude_uris": ["at://post/cached"],
        "session_status": "included",
    }


def test_missing_session_still_returns_persisted_history(state):
    state.seen.return_value = ["at://post/seen"]

    response = _post(request_id="missing-session")

    assert response.status_code == 200
    assert response.json() == {
        "exclude_uris": ["at://post/seen"],
        "session_status": "unavailable",
    }


def test_expired_firestore_session_is_unavailable_even_before_ttl_deletion(state, monkeypatch):
    state.seen.return_value = ["at://post/seen"]
    expired = _session(expires_at=datetime.now(UTC) - timedelta(seconds=1))
    snapshot = MagicMock()
    snapshot.exists = True
    snapshot.to_dict.return_value = expired.model_dump()
    db = MagicMock()
    reference = AsyncMock()
    reference.get.return_value = snapshot
    db.collection.return_value.document.return_value = reference
    monkeypatch.setattr(app.state, "feed_cache", FirestoreFeedCache(db))

    response = _post(request_id=SESSION_ID)

    assert response.status_code == 200
    assert response.json() == {
        "exclude_uris": ["at://post/seen"],
        "session_status": "unavailable",
    }
    reference.set.assert_not_awaited()
    reference.update.assert_not_awaited()
    reference.delete.assert_not_awaited()


@pytest.mark.parametrize(
    "overrides",
    [
        {"user_did": "did:plc:someoneelse"},
        {"feed_name": "other-feed"},
        {"api_key_id": "other-key"},
        {"mode": "served"},
        {"mode": "accepted"},
        {"mode": "preview"},
        {"api_key_id": None},
    ],
)
def test_rejects_sessions_outside_the_served_partner_context(state, overrides):
    _store_session(state, **overrides)

    response = _post(request_id=SESSION_ID)

    assert response.status_code == 400
    assert response.json() == {"detail": "Invalid session"}


@pytest.mark.parametrize("source", ["seen", "discarded"])
def test_history_read_failures_are_not_reported_as_successful_empty_results(state, source):
    getattr(state, source).side_effect = RuntimeError("database unavailable")

    response = _post()

    assert response.status_code == 503
    assert response.json() == {"detail": "Exclusions unavailable"}


def test_cache_read_failure_is_not_reported_as_an_expired_session(state, monkeypatch):
    monkeypatch.setattr(
        state.cache, "retrieve_document", AsyncMock(side_effect=RuntimeError("cache unavailable"))
    )

    response = _post(request_id=SESSION_ID)

    assert response.status_code == 503
    assert response.json() == {"detail": "Exclusions unavailable"}


@pytest.mark.parametrize("dependency", ["firestore", "feed_cache"])
def test_missing_dependency_returns_unavailable(monkeypatch, dependency):
    monkeypatch.setattr(app.state, dependency, None)

    response = _post(request_id=SESSION_ID)

    assert response.status_code == 503
    assert response.json() == {"detail": "Exclusions unavailable"}


def test_normal_generation_history_helper_still_fails_soft(state):
    state.seen.side_effect = RuntimeError("seen history unavailable")
    state.discarded.return_value = ["at://post/discarded"]

    result = asyncio.run(
        user_exclusions(state.db, USER_DID, include_seen=True, include_discarded=True)
    )

    assert result == ["at://post/discarded"]


def test_lookup_does_not_generate_a_slate_or_write_user_history(state, monkeypatch):
    pipeline = AsyncMock()
    seen_write = AsyncMock()
    discard_write = AsyncMock()
    save_slate = AsyncMock()
    monkeypatch.setattr("app.routers.slate.run_pipeline_capturing_with_timeout", pipeline)
    monkeypatch.setattr("app.routers.xrpc.record_seen_posts", seen_write)
    monkeypatch.setattr("app.routers.slate._record_discarded", discard_write)
    monkeypatch.setattr("app.routers.slate.save_api_slate", save_slate)
    _store_session(state)

    response = _post(request_id=SESSION_ID)

    assert response.status_code == 200
    pipeline.assert_not_awaited()
    seen_write.assert_not_awaited()
    discard_write.assert_not_awaited()
    save_slate.assert_not_awaited()
    assert state.db.mock_calls == []


@pytest.mark.parametrize(
    "overrides",
    [
        {"feed_name": ""},
        {"feed_name": "not a feed"},
        {"user_did": ""},
        {"request_id": ""},
        {"request_id": "parent/child"},
        {"request_id": "x" * 129},
        {"unexpected": True},
    ],
)
def test_invalid_requests_are_rejected_without_history_reads(state, overrides):
    response = _post(**overrides)

    assert response.status_code == 422
    state.seen.assert_not_awaited()
    state.discarded.assert_not_awaited()


class TestAuth:
    @pytest.fixture(autouse=True)
    def real_auth(self, state, monkeypatch):
        monkeypatch.delitem(app.dependency_overrides, require_user_config_scope)
        key_id, raw_key, key_hash = generate_key()
        document = ApiKeyDocument(
            key_id=key_id,
            key_hash=key_hash,
            email="partner@example.com",
            scopes=["user-config"],
        )
        monkeypatch.setattr("app.lib.api_keys.get_api_key_doc", AsyncMock(return_value=document))
        db = MagicMock()
        db.collection.return_value.document.return_value = AsyncMock()
        monkeypatch.setattr(app.state, "firestore", db)
        return SimpleNamespace(document=document, raw_key=raw_key)

    def _post(self, raw_key=None, **overrides):
        return client.post(
            "/slate/exclusions",
            json={"user_did": USER_DID, "feed_name": FEED_NAME, **overrides},
            headers={"X-API-Key": raw_key} if raw_key else {},
        )

    def test_missing_key_is_401(self, state):
        response = self._post()

        assert response.status_code == 401
        state.seen.assert_not_awaited()
        state.discarded.assert_not_awaited()

    @pytest.mark.parametrize("is_admin", [False, True])
    def test_user_config_scope_is_required_even_for_admin_keys(self, real_auth, state, is_admin):
        real_auth.document.scopes.remove("user-config")
        real_auth.document.is_admin = is_admin

        response = self._post(real_auth.raw_key)

        assert response.status_code == 403
        assert response.json() == {"detail": "API key missing required scope: user-config"}
        state.seen.assert_not_awaited()
        state.discarded.assert_not_awaited()

    def test_scoped_key_can_read_its_own_session(self, real_auth, state):
        _store_session(state, api_key_id=real_auth.document.key_id)

        response = self._post(real_auth.raw_key, request_id=SESSION_ID)

        assert response.status_code == 200, response.text
        assert response.json() == {
            "exclude_uris": ["at://post/cached"],
            "session_status": "included",
        }
