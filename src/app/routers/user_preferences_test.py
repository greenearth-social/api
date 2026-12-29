"""Service preference endpoints use explicit user selection and scoped API keys."""

from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi.testclient import TestClient

from ..documents import (
    ApiKeyDocument,
    FeedCacheDocument,
    FeedPreferencesDocument,
    UserDocument,
)
from ..lib.api_keys import generate_key, get_usage_meter
from ..lib.firebase_auth import verify_firebase_auth
from ..main import app
from ..models_feed_transparency import (
    AcceptedFeedPreviewResponse,
    FeedDetailResponse,
    FeedListResponse,
    FeedPreferences,
    FeedPreviewResponse,
)

USER_DID = "did:plc:target-user"
PREFERENCES_URL = f"/users/{USER_DID}/feeds/preferences"


@pytest.fixture
def key_credentials():
    return generate_key()


@pytest.fixture
def key_doc(key_credentials):
    key_id, _, key_hash = key_credentials
    return ApiKeyDocument(key_id=key_id, key_hash=key_hash, email="service@example.com")


@pytest.fixture
def key_lookup(key_doc, monkeypatch):
    lookup = AsyncMock(return_value=key_doc)
    monkeypatch.setattr("app.lib.api_keys.get_api_key_doc", lookup)
    return lookup


@pytest.fixture
def client(key_lookup, monkeypatch):
    db = MagicMock()
    db.collection.return_value.document.return_value = AsyncMock()
    monkeypatch.setitem(app.state._state, "firestore", db)
    # Exercise the registered service routes and real scope/authentication checks.
    # Removing the global Firebase override proves an API key alone is sufficient.
    previous_auth = app.dependency_overrides.pop(verify_firebase_auth, None)
    yield TestClient(app)
    if previous_auth is not None:
        app.dependency_overrides[verify_firebase_auth] = previous_auth
    else:
        app.dependency_overrides.pop(verify_firebase_auth, None)


NOW = datetime(2026, 12, 1, tzinfo=UTC)
DETAIL = FeedDetailResponse(request_id="req-1", generated_at=NOW, items=[])


@pytest.fixture
def preferences_io(monkeypatch):
    io = MagicMock()
    io.read = AsyncMock(return_value=None)
    io.save = AsyncMock(return_value=FeedPreferencesDocument(freshness=4, purpose=0.65))
    io.clear_seen = AsyncMock()
    monkeypatch.setattr("app.lib.user_preferences.get_user", io.read)
    monkeypatch.setattr("app.lib.user_preferences.patch_user_feed_preferences", io.save)
    monkeypatch.setattr("app.lib.user_preferences.delete_most_recent_seen_bucket", io.clear_seen)
    # The preview and history routes share their implementation with the
    # Firebase routes; here only that they're reached, and for whom, matters.
    io.list_feeds = AsyncMock(return_value=FeedListResponse(feeds=[]))
    io.feed_detail = AsyncMock(return_value=DETAIL)
    io.create_preview = AsyncMock(
        return_value=FeedPreviewResponse(
            request_id="preview-1",
            feed_name="your-feed",
            generated_at=NOW,
            expires_at=NOW + timedelta(minutes=10),
        )
    )
    io.get_preview = AsyncMock(return_value=DETAIL)
    io.accept_preview = AsyncMock(
        return_value=AcceptedFeedPreviewResponse(
            request_id="preview-1", preferences=FeedPreferences(freshness=4)
        )
    )
    routes = "app.routers.user_preferences"
    monkeypatch.setattr(f"{routes}.list_feeds_for_user", io.list_feeds)
    monkeypatch.setattr(f"{routes}.get_feed_detail_for_user", io.feed_detail)
    monkeypatch.setattr(f"{routes}.create_preview_for_user", io.create_preview)
    monkeypatch.setattr(f"{routes}.get_preview_for_user", io.get_preview)
    monkeypatch.setattr(f"{routes}.accept_preview_for_user", io.accept_preview)
    return io


@pytest.fixture
def scoped_headers(key_doc, key_credentials):
    key_doc.scopes.append("user-config")
    return {"X-API-Key": key_credentials[1]}


@pytest.fixture(
    params=[
        {"method": "GET", "url": PREFERENCES_URL},
        {
            "method": "PATCH",
            "url": f"{PREFERENCES_URL}/your-feed",
            "json": {"freshness": 4},
        },
        {"method": "GET", "url": f"/users/{USER_DID}/feeds"},
        {"method": "GET", "url": f"/users/{USER_DID}/feeds/loads/req-1"},
        {
            "method": "POST",
            "url": f"/users/{USER_DID}/feeds/your-feed/preview",
            "json": {"freshness": 4},
        },
        {"method": "GET", "url": f"/users/{USER_DID}/feeds/previews/preview-1"},
        {
            "method": "POST",
            "url": f"/users/{USER_DID}/feeds/your-feed/previews/preview-1/accept",
            "json": {"preferences": {"freshness": 4}, "displayed_item_uris": []},
        },
    ],
    ids=["read", "write", "list-loads", "load", "preview", "get-preview", "accept-preview"],
)
def preference_request(request):
    return request.param


@pytest.mark.parametrize("reason", ["missing", "malformed", "unknown", "revoked", "wrong-secret"])
def test_rejects_missing_or_invalid_key(
    client, key_credentials, key_doc, key_lookup, preferences_io, preference_request, reason
):
    headers = {"X-API-Key": key_credentials[1]}
    if reason == "missing":
        headers = {}
    elif reason == "malformed":
        headers["X-API-Key"] = "invalid"
    elif reason == "unknown":
        key_lookup.return_value = None
    elif reason == "revoked":
        key_doc.is_active = False
    else:
        key_doc.key_hash = "wrong-hash"

    response = client.request(**preference_request, headers=headers)

    assert response.status_code == 401
    assert response.json() == {"detail": "Invalid or missing API key"}
    assert preferences_io.mock_calls == []


@pytest.mark.parametrize("is_admin", [False, True])
@pytest.mark.parametrize("additional_scopes", [[], ["other-scope"]])
def test_requires_explicit_user_config_scope(
    client,
    key_credentials,
    key_doc,
    preferences_io,
    preference_request,
    is_admin,
    additional_scopes,
):
    key_doc.is_admin = is_admin
    key_doc.scopes.extend(additional_scopes)

    response = client.request(**preference_request, headers={"X-API-Key": key_credentials[1]})

    assert response.status_code == 403
    assert response.json() == {"detail": "API key missing required scope: user-config"}
    assert preferences_io.mock_calls == []


def test_firebase_auth_does_not_replace_service_key(client, preferences_io, preference_request):
    app.dependency_overrides[verify_firebase_auth] = lambda: "target-user"

    response = client.request(**preference_request, headers={"Authorization": "Bearer token"})

    assert response.status_code == 401
    assert preferences_io.mock_calls == []


@pytest.mark.parametrize("stored_user", [False, True])
def test_read_matches_firebase_preferences_for_target_user(
    client, scoped_headers, preferences_io, stored_user
):
    if stored_user:
        preferences_io.read.return_value = UserDocument(
            user_did=USER_DID,
            username="target.bsky.social",
            feed_preferences={"random": FeedPreferencesDocument(freshness=2)},
        )

    response = client.get(PREFERENCES_URL, headers=scoped_headers)

    assert response.status_code == 200
    preferences_io.read.assert_awaited_once_with(app.state.firestore, USER_DID)
    assert response.json()["feeds"]["random"] == {"freshness": 2 if stored_user else 5}
    assert set(response.json()["feeds"]) == {"your-feed", "best-of-friends", "random"}
    preferences_io.save.assert_not_awaited()
    preferences_io.clear_seen.assert_not_awaited()

    app.dependency_overrides[verify_firebase_auth] = lambda: "target-user"
    firebase_response = client.get("/api/feeds/preferences")
    assert firebase_response.status_code == 200
    assert response.json() == firebase_response.json()


@pytest.mark.parametrize("is_admin", [False, True])
def test_patch_saves_target_user_then_clears_seen_history(
    client, scoped_headers, key_doc, key_lookup, preferences_io, is_admin
):
    key_doc.is_admin = is_admin

    async def clear_seen(db, user_did):
        # Cleanup must follow the committed save, for the same explicit user.
        preferences_io.save.assert_awaited_once_with(
            db, user_did, "best-of-friends", FeedPreferencesDocument(freshness=4)
        )

    preferences_io.clear_seen.side_effect = clear_seen
    response = client.patch(
        f"{PREFERENCES_URL}/best-of-friends", headers=scoped_headers, json={"freshness": 4}
    )

    assert response.status_code == 200
    assert response.json() == {"freshness": 4, "purpose": 0.65}
    preferences_io.save.assert_awaited_once_with(
        app.state.firestore, USER_DID, "best-of-friends", FeedPreferencesDocument(freshness=4)
    )
    preferences_io.clear_seen.assert_awaited_once_with(app.state.firestore, USER_DID)
    key_lookup.assert_awaited_once_with(app.state.firestore, key_doc.key_id)
    # The key's use is counted, and written later in the background.
    assert get_usage_meter().pending_uses(key_doc.key_id) == 1
    app.state.firestore.collection.return_value.document.return_value.update.assert_not_awaited()


def test_patch_succeeds_when_seen_cleanup_fails(client, scoped_headers, preferences_io):
    preferences_io.clear_seen.side_effect = RuntimeError("cleanup unavailable")

    response = client.patch(
        f"{PREFERENCES_URL}/best-of-friends", headers=scoped_headers, json={"freshness": 4}
    )

    assert response.status_code == 200
    assert response.json() == {"freshness": 4, "purpose": 0.65}
    preferences_io.save.assert_awaited_once()
    preferences_io.clear_seen.assert_awaited_once_with(app.state.firestore, USER_DID)


def test_failed_save_does_not_clear_seen_history(client, scoped_headers, preferences_io):
    preferences_io.save.side_effect = RuntimeError("save unavailable")

    with pytest.raises(RuntimeError, match="save unavailable"):
        client.patch(f"{PREFERENCES_URL}/your-feed", headers=scoped_headers, json={"freshness": 4})

    preferences_io.clear_seen.assert_not_awaited()


@pytest.mark.parametrize(
    ("feed_name", "body", "status_code"),
    [
        ("nope", {"freshness": 2}, 404),
        ("cold-start", {"freshness": 2}, 404),
        ("your-feed", {}, 422),
        ("your-feed", {"freshness": None}, 422),
        ("your-feed", {"freshness": 10}, 422),
        ("your-feed", {"politics": -0.01}, 422),
        ("your-feed", {"purpose": 1.01}, 422),
        ("your-feed", {"author_penalty": -0.01}, 422),
        ("your-feed", {"topic_penalty": 1.01}, 422),
        ("your-feed", {"source_weights": {"following": 0.5}}, 422),
        ("your-feed", {"socialRadius": 3}, 422),
        ("random", {"purpose": 0.8}, 422),
    ],
)
def test_patch_validation_matches_firebase_endpoint(
    client, scoped_headers, preferences_io, feed_name, body, status_code
):
    response = client.patch(f"{PREFERENCES_URL}/{feed_name}", headers=scoped_headers, json=body)
    app.dependency_overrides[verify_firebase_auth] = lambda: "target-user"
    firebase_response = client.patch(f"/api/feeds/preferences/{feed_name}", json=body)

    assert response.status_code == status_code
    assert firebase_response.status_code == status_code
    assert response.json() == firebase_response.json()
    assert preferences_io.mock_calls == []


@pytest.mark.parametrize(
    "user_did", ["target-user", "did:plc:", "did:PLC:target", "did:plc:bad user"]
)
def test_rejects_invalid_target_did(
    client, scoped_headers, preferences_io, preference_request, user_did
):
    request_kwargs = dict(preference_request)
    request_kwargs["url"] = request_kwargs["url"].replace(USER_DID, user_did)

    response = client.request(**request_kwargs, headers=scoped_headers)

    assert response.status_code == 422
    assert preferences_io.mock_calls == []


def test_list_and_load_detail_are_for_the_target_user(client, scoped_headers, preferences_io):
    listed = client.get(f"/users/{USER_DID}/feeds", headers=scoped_headers)
    detail = client.get(f"/users/{USER_DID}/feeds/loads/req-1", headers=scoped_headers)

    assert listed.status_code == 200
    assert listed.json() == {"feeds": []}
    preferences_io.list_feeds.assert_awaited_once_with(app.state.firestore, USER_DID)
    assert detail.status_code == 200
    assert detail.json()["request_id"] == "req-1"
    assert detail.headers["Cache-Control"] == "private, no-store"
    preferences_io.feed_detail.assert_awaited_once_with(app.state.firestore, USER_DID, "req-1")


def test_preview_routes_are_for_the_target_user(client, scoped_headers, preferences_io):
    created = client.post(
        f"/users/{USER_DID}/feeds/your-feed/preview",
        headers=scoped_headers,
        json={"freshness": 4},
    )
    fetched = client.get(f"/users/{USER_DID}/feeds/previews/preview-1", headers=scoped_headers)
    accepted = client.post(
        f"/users/{USER_DID}/feeds/your-feed/previews/preview-1/accept",
        headers=scoped_headers,
        json={"preferences": {"freshness": 4}, "displayed_item_uris": ["at://a/b/c"]},
    )

    assert created.status_code == 200
    assert created.json()["request_id"] == "preview-1"
    assert preferences_io.create_preview.await_args.args[1:3] == (USER_DID, "your-feed")
    assert fetched.status_code == 200
    assert fetched.headers["Cache-Control"] == "private, no-store"
    assert preferences_io.get_preview.await_args.args[1:] == (USER_DID, "preview-1")
    assert accepted.status_code == 200
    assert accepted.json()["preferences"] == {"freshness": 4}
    args = preferences_io.accept_preview.await_args.args
    assert args[1:4] == (USER_DID, "your-feed", "preview-1")
    assert args[4].displayed_item_uris == ["at://a/b/c"]


def _preview_cache(user_did: str, *, api_key_id: str | None = None) -> MagicMock:
    cache = MagicMock()
    cache.retrieve_document = AsyncMock(
        return_value=FeedCacheDocument(
            items=["at://did:plc:author/app.bsky.feed.post/1"],
            expires_at=NOW + timedelta(minutes=10),
            mode="preview",
            user_did=user_did,
            feed_name="your-feed",
            generated_at=NOW,
            api_key_id=api_key_id,
        )
    )
    return cache


@pytest.mark.parametrize(
    ("owner", "api_key_id"),
    [("did:plc:someone-else", None), (USER_DID, "slate-partner-key")],
    ids=["another-user", "slate-api-preview"],
)
def test_service_cannot_read_previews_it_does_not_own(
    client, scoped_headers, monkeypatch, owner, api_key_id
):
    monkeypatch.setitem(
        app.state._state, "feed_cache", _preview_cache(owner, api_key_id=api_key_id)
    )

    response = client.get(f"/users/{USER_DID}/feeds/previews/preview-1", headers=scoped_headers)

    assert response.status_code == 404


def test_service_reads_the_target_users_preview(client, scoped_headers, monkeypatch):
    monkeypatch.setitem(app.state._state, "feed_cache", _preview_cache(USER_DID))
    hydrate = AsyncMock(return_value=DETAIL)
    monkeypatch.setattr("app.routers.feed_transparency._hydrate_snapshot", hydrate)

    response = client.get(f"/users/{USER_DID}/feeds/previews/preview-1", headers=scoped_headers)

    assert response.status_code == 200
    assert hydrate.await_args is not None
    assert hydrate.await_args.args[2] == USER_DID


def test_service_preview_read_records_the_preview_duration(client, scoped_headers, monkeypatch):
    records: list[tuple[str, float, dict[str, str]]] = []

    class _Collector:
        def record(self, name, value, **attrs):
            records.append((name, value, attrs))

    monkeypatch.setattr("app.lib.metrics.get_metric_collector", _Collector)
    monkeypatch.setitem(app.state._state, "feed_cache", _preview_cache(USER_DID))
    monkeypatch.setattr(
        "app.routers.feed_transparency._hydrate_snapshot", AsyncMock(return_value=DETAIL)
    )

    response = client.get(f"/users/{USER_DID}/feeds/previews/preview-1", headers=scoped_headers)

    assert response.status_code == 200
    durations = [attrs for name, _value, attrs in records if name == "feed.preview.duration_ms"]
    assert durations == [
        {"phase": "detail", "path": "full", "feed_name": "your-feed", "outcome": "success"}
    ]


@pytest.mark.parametrize(
    ("feed_name", "body", "status_code"),
    [
        ("nope", {"freshness": 2}, 404),
        ("cold-start", {"freshness": 2}, 404),
        ("your-feed", {"freshness": None}, 422),
        ("random", {"purpose": 0.8}, 422),
    ],
)
def test_preview_validation_matches_firebase_endpoint(
    client, scoped_headers, monkeypatch, feed_name, body, status_code
):
    generate = AsyncMock()
    monkeypatch.setattr("app.routers.feed_transparency.generate_feed_preview", generate)

    response = client.post(
        f"/users/{USER_DID}/feeds/{feed_name}/preview", headers=scoped_headers, json=body
    )
    app.dependency_overrides[verify_firebase_auth] = lambda: "target-user"
    firebase_response = client.post(f"/api/feeds/{feed_name}/preview", json=body)

    assert response.status_code == status_code
    assert firebase_response.status_code == status_code
    assert response.json() == firebase_response.json()
    generate.assert_not_awaited()


# ---------------------------------------------------------------------------
# Presets (frontend#144): service routes behave exactly like the Firebase routes
# ---------------------------------------------------------------------------


def _calmer(**changes) -> FeedPreferencesDocument:
    from ..feed_presets import preset_definition

    definition = preset_definition("your-feed", "calmer")
    assert definition is not None
    return definition.model_copy(update=changes)


@pytest.mark.parametrize(
    ("saved", "expected"),
    [(_calmer(preset="calmer"), "calmer"), (_calmer(freshness=5, preset="calmer"), None)],
    ids=["matching", "changed"],
)
def test_read_reports_preset_like_firebase_endpoint(
    client, scoped_headers, preferences_io, saved, expected
):
    preferences_io.read.return_value = UserDocument(
        user_did=USER_DID, feed_preferences={"your-feed": saved}
    )

    response = client.get(PREFERENCES_URL, headers=scoped_headers)
    app.dependency_overrides[verify_firebase_auth] = lambda: "target-user"
    firebase_response = client.get("/api/feeds/preferences")

    assert response.status_code == 200
    assert response.json()["feeds"]["your-feed"].get("preset") == expected
    assert response.json() == firebase_response.json()
    preferences_io.save.assert_not_awaited()


@pytest.mark.parametrize(
    ("feed_name", "body", "status_code"),
    [
        ("your-feed", {"preset": "calmer"}, 422),
        ("your-feed", {"preset": None}, 422),
        ("your-feed", {"freshness": 2, "preset": "nope"}, 422),
        ("random", {"freshness": 2, "preset": "calmer"}, 422),
        ("your-feed", {"freshness": 2, "preset": "calmer"}, 200),
        ("your-feed", {"freshness": 2, "preset": None}, 200),
        ("your-feed", {"freshness": 2}, 200),
    ],
)
def test_patch_preset_matches_firebase_endpoint(
    client, scoped_headers, preferences_io, feed_name, body, status_code
):
    response = client.patch(f"{PREFERENCES_URL}/{feed_name}", headers=scoped_headers, json=body)
    app.dependency_overrides[verify_firebase_auth] = lambda: "target-user"
    firebase_response = client.patch(f"/api/feeds/preferences/{feed_name}", json=body)

    assert response.status_code == status_code
    assert firebase_response.status_code == status_code
    assert response.json() == firebase_response.json()
    if status_code == 422:
        preferences_io.save.assert_not_awaited()
    else:
        expected = FeedPreferencesDocument.model_validate(
            {key: value for key, value in body.items() if value is not None}
        )
        assert [call.args[1:] for call in preferences_io.save.await_args_list] == [
            (USER_DID, feed_name, expected),
            (USER_DID, feed_name, expected),
        ]


def test_patch_response_reports_preset_like_firebase_endpoint(
    client, scoped_headers, preferences_io
):
    preferences_io.save.return_value = _calmer(preset="calmer")
    body = {**_calmer().model_dump(mode="json", exclude_none=True), "preset": "calmer"}

    response = client.patch(f"{PREFERENCES_URL}/your-feed", headers=scoped_headers, json=body)
    app.dependency_overrides[verify_firebase_auth] = lambda: "target-user"
    firebase_response = client.patch("/api/feeds/preferences/your-feed", json=body)

    assert response.status_code == 200
    assert response.json() == body
    assert response.json() == firebase_response.json()


@pytest.mark.parametrize(
    ("feed_name", "body"),
    [("your-feed", {"freshness": 2, "preset": "nope"}), ("random", {"preset": "calmer"})],
)
def test_preview_preset_validation_matches_firebase_endpoint(
    client, scoped_headers, monkeypatch, feed_name, body
):
    generate = AsyncMock()
    monkeypatch.setattr("app.routers.feed_transparency.generate_feed_preview", generate)

    response = client.post(
        f"/users/{USER_DID}/feeds/{feed_name}/preview", headers=scoped_headers, json=body
    )
    app.dependency_overrides[verify_firebase_auth] = lambda: "target-user"
    firebase_response = client.post(f"/api/feeds/{feed_name}/preview", json=body)

    assert response.status_code == 422
    assert firebase_response.status_code == 422
    assert response.json() == firebase_response.json()
    generate.assert_not_awaited()
