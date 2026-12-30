"""Tests for creating, reading and accepting settings previews."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import HTTPException

from ...documents import (
    FeedCacheDocument,
    FeedPreferencesDocument,
    FeedSnapshotDocument,
    GeneratorDiagnostic,
    GeneratorMeta,
    PipelineItemMeta,
)
from ...lib.firestore_feed_settings import StaleFeedPreviewError
from ...main import app
from .support import _snapshot_doc


@patch("app.routers.feed_transparency.generate_feed_preview", new_callable=AsyncMock)
@pytest.mark.parametrize("purpose", [0.0, 0.65, 1.0])
def test_create_feed_preview_accepts_unsaved_preferences(mock_generate, purpose, client):
    snapshot = _snapshot_doc(request_id="preview-1")
    mock_generate.return_value = snapshot

    response = client.post(
        "/api/feeds/your-feed/preview",
        json={"freshness": 2, "purpose": purpose},
    )

    assert response.status_code == 200
    assert response.json()["request_id"] == "preview-1"
    mock_generate.assert_awaited_once()
    assert mock_generate.await_args.args[1:3] == ("did:plc:test-user", "your-feed")
    patch_doc = mock_generate.await_args.args[3]
    assert patch_doc.freshness == 2
    assert patch_doc.purpose == purpose


@pytest.mark.parametrize(
    "source_weights",
    [
        {"following": 1, "network_likes": 0, "authors_topics": 0, "popular": 0, "llm": 0},
        {"following": 0, "network_likes": 1, "authors_topics": 0, "popular": 0, "llm": 0},
        {"following": 0, "network_likes": 0, "authors_topics": 0, "popular": 0, "llm": 1},
    ],
)
@patch("app.routers.feed_transparency.generate_feed_preview", new_callable=AsyncMock)
def test_create_feed_preview_preserves_100_percent_source_weights(
    mock_generate, client, source_weights
):
    mock_generate.return_value = _snapshot_doc(request_id="preview-100")

    response = client.post(
        "/api/feeds/your-feed/preview",
        json={"source_weights": source_weights},
    )

    assert response.status_code == 200
    patch_doc = mock_generate.await_args.args[3]
    assert patch_doc.source_weights is not None
    assert patch_doc.source_weights.model_dump() == source_weights


@patch("app.routers.feed_transparency.generate_feed_preview", new_callable=AsyncMock)
def test_create_feed_preview_accepts_empty_baseline_patch(mock_generate, client):
    mock_generate.return_value = _snapshot_doc(request_id="preview-baseline")

    response = client.post("/api/feeds/random/preview", json={})

    assert response.status_code == 200
    assert mock_generate.await_args.args[3].model_dump(exclude_none=True) == {}


@pytest.mark.parametrize(
    ("feed_name", "body", "expected_status"),
    [
        ("unknown", {}, 404),
        ("random", {"purpose": 0.65}, 422),
        ("your-feed", {"freshness": None}, 422),
    ],
)
def test_create_feed_preview_validates_feed_controls(client, feed_name, body, expected_status):
    response = client.post(f"/api/feeds/{feed_name}/preview", json=body)

    assert response.status_code == expected_status


# ---------------------------------------------------------------------------
# feed.preview.duration_ms
# ---------------------------------------------------------------------------


class _RecordingCollector:
    def __init__(self):
        self.records: list[tuple[str, float, dict[str, str]]] = []

    def record(self, name, value, **attrs):
        self.records.append((name, value, attrs))

    def durations(self) -> list[tuple[float, dict[str, str]]]:
        return [(v, a) for n, v, a in self.records if n == "feed.preview.duration_ms"]


@pytest.fixture
def preview_metrics(monkeypatch) -> _RecordingCollector:
    """Collector seen by timed(), which looks it up in lib.metrics on each exit."""
    collector = _RecordingCollector()
    monkeypatch.setattr("app.lib.metrics.get_metric_collector", lambda: collector)
    return collector


def _owned_preview_cache(feed_name: str = "your-feed") -> MagicMock:
    snapshot = _snapshot_doc(request_id="preview-1", feed_name=feed_name)
    cache = MagicMock()
    cache.retrieve_document = AsyncMock(
        return_value=FeedCacheDocument(
            items=snapshot.items,
            items_meta=snapshot.items_meta,
            user_did="did:plc:test-user",
            feed_name=feed_name,
            generated_at=snapshot.generated_at,
            expires_at=datetime.now(UTC) + timedelta(minutes=10),
            mode="preview",
        )
    )
    return cache


@patch("app.routers.feed_transparency.generate_feed_preview", new_callable=AsyncMock)
def test_create_feed_preview_records_its_duration(mock_generate, client, preview_metrics):
    mock_generate.return_value = _snapshot_doc(request_id="preview-1")

    response = client.post("/api/feeds/your-feed/preview", json={"purpose": 0.65})

    assert response.status_code == 200
    [(value, attrs)] = preview_metrics.durations()
    assert value >= 0
    assert attrs == {
        "phase": "create",
        "path": "full",
        "feed_name": "your-feed",
        "outcome": "success",
    }


@patch("app.routers.feed_transparency.generate_feed_preview", new_callable=AsyncMock)
def test_create_feed_preview_records_a_failed_generation(mock_generate, client, preview_metrics):
    mock_generate.side_effect = HTTPException(status_code=504, detail="Feed generation timed out")

    response = client.post("/api/feeds/your-feed/preview", json={"purpose": 0.65})

    assert response.status_code == 504
    [(_value, attrs)] = preview_metrics.durations()
    assert attrs["phase"] == "create"
    assert attrs["outcome"] == "error"


@patch("app.routers.feed_transparency.generate_feed_preview", new_callable=AsyncMock)
def test_rejected_preview_request_records_no_duration(mock_generate, client, preview_metrics):
    response = client.post("/api/feeds/random/preview", json={"purpose": 0.65})

    assert response.status_code == 422
    mock_generate.assert_not_awaited()
    assert preview_metrics.durations() == []


@patch("app.routers.feed_transparency.hydrate_posts", new_callable=AsyncMock)
def test_get_feed_preview_records_its_duration_with_the_cached_feed(
    mock_hydrate, client, preview_metrics, monkeypatch
):
    monkeypatch.setitem(app.state._state, "feed_cache", _owned_preview_cache("your-feed"))
    mock_hydrate.return_value = {}

    response = client.get("/api/feeds/previews/preview-1")

    assert response.status_code == 200
    [(value, attrs)] = preview_metrics.durations()
    assert value >= 0
    assert attrs == {
        "phase": "detail",
        "path": "full",
        "feed_name": "your-feed",
        "outcome": "success",
    }


@patch("app.routers.feed_transparency.read_block_statuses", new_callable=AsyncMock)
@patch("app.routers.feed_transparency.hydrate_posts", new_callable=AsyncMock)
def test_a_cache_document_without_a_path_reads_as_full_and_is_checked_live(
    mock_hydrate, mock_read, client, preview_metrics, block_statuses, monkeypatch
):
    cache = _owned_preview_cache()
    stored = cache.retrieve_document.return_value.model_dump()
    del stored["preview_path"]  # written before the field existed
    cache.retrieve_document.return_value = FeedCacheDocument.model_validate(stored)
    monkeypatch.setitem(app.state._state, "feed_cache", cache)
    mock_hydrate.return_value = {}

    response = client.get("/api/feeds/previews/preview-1")

    assert response.status_code == 200
    [(_value, attrs)] = preview_metrics.durations()
    assert attrs["path"] == "full"
    mock_read.assert_not_awaited()
    block_statuses.assert_awaited_once_with("did:plc:test-user", ["did:plc:author"])


def test_get_missing_preview_records_an_unknown_feed_error(client, preview_metrics, monkeypatch):
    cache = MagicMock()
    cache.retrieve_document = AsyncMock(return_value=None)
    monkeypatch.setitem(app.state._state, "feed_cache", cache)

    response = client.get("/api/feeds/previews/missing")

    assert response.status_code == 404
    [(_value, attrs)] = preview_metrics.durations()
    assert attrs == {
        "phase": "detail",
        "path": "full",
        "feed_name": "unknown",
        "outcome": "error",
    }


@patch("app.routers.feed_transparency.hydrate_posts", new_callable=AsyncMock)
@pytest.mark.parametrize("cache_mode", ["preview", "accepted"])
def test_get_feed_preview_reads_owned_preview_cache(mock_hydrate, client, cache_mode):
    snapshot = _snapshot_doc(request_id="preview-1")
    cache = MagicMock()
    cache.retrieve_document = AsyncMock(
        return_value=FeedCacheDocument(
            items=snapshot.items,
            items_meta=snapshot.items_meta,
            generator_diagnostics=snapshot.generator_diagnostics,
            user_did="did:plc:test-user",
            feed_name="your-feed",
            generated_at=snapshot.generated_at,
            api_release_sha=snapshot.api_release_sha,
            expires_at=datetime.now(UTC) + timedelta(minutes=10),
            mode=cache_mode,
        )
    )
    app.state.feed_cache = cache
    uri = snapshot.items[0]
    mock_hydrate.return_value = {
        uri: {
            "author": {"handle": "alice.test", "display_name": "Alice", "avatar_url": None},
            "content": "Preview post",
            "created_at": datetime.now(UTC),
            "media": {},
            "engagement": {},
        }
    }

    response = client.get("/api/feeds/previews/preview-1")

    assert response.status_code == 200
    assert response.headers["Cache-Control"] == "private, no-store"
    assert response.json()["items"][0]["content"] == "Preview post"


@patch("app.routers.feed_transparency.hydrate_posts", new_callable=AsyncMock)
def test_get_feed_preview_preserves_ranked_items_when_hydration_is_unavailable(
    mock_hydrate, client
):
    uris = [
        "at://did:plc:first/app.bsky.feed.post/one",
        "at://did:plc:second/app.bsky.feed.post/two",
    ]
    snapshot = _snapshot_doc(
        request_id="preview-partial",
        items=uris,
        items_meta=[
            PipelineItemMeta(
                at_uri=uri,
                rank=index,
                generators=[GeneratorMeta(name="followed_users", score=0.8)],
            )
            for index, uri in enumerate(uris, start=1)
        ],
        generator_diagnostics=[
            GeneratorDiagnostic(
                name="followed_users",
                weight=1.0,
                requested_count=100,
                returned_count=2,
                contributed_count=2,
            )
        ],
    )
    app.state.feed_cache = MagicMock(
        retrieve_document=AsyncMock(
            return_value=FeedCacheDocument(
                items=snapshot.items,
                items_meta=snapshot.items_meta,
                generator_diagnostics=snapshot.generator_diagnostics,
                user_did="did:plc:test-user",
                feed_name="your-feed",
                generated_at=snapshot.generated_at,
                expires_at=datetime.now(UTC) + timedelta(minutes=10),
                mode="preview",
            )
        )
    )
    mock_hydrate.return_value = {}

    response = client.get("/api/feeds/previews/preview-partial")

    assert response.status_code == 200
    data = response.json()
    assert [item["at_uri"] for item in data["items"]] == uris
    assert all(item["is_partial"] for item in data["items"])
    assert data["items"][0]["post_url"].endswith("/profile/did:plc:first/post/one")
    assert data["stored_item_count"] == 2
    assert data["displayed_item_count"] == 2
    assert data["unavailable_count"] == 2
    assert data["partial_item_count"] == 2
    assert data["generator_diagnostics"][0]["name"] == "followed_users"


@patch("app.routers.feed_transparency.hydrate_posts", new_callable=AsyncMock)
def test_preview_omits_blocked_and_unverified_partial_cards(mock_hydrate, client, block_statuses):
    uris = [
        "at://did:plc:blocked/app.bsky.feed.post/one",
        "at://did:plc:unknown/app.bsky.feed.post/two",
        "at://clear.test/app.bsky.feed.post/three",
    ]
    app.state.feed_cache = MagicMock(
        retrieve_document=AsyncMock(
            return_value=FeedCacheDocument(
                items=uris,
                items_meta=[PipelineItemMeta(at_uri=uris[2], author_did="did:plc:clear", rank=3)],
                user_did="did:plc:test-user",
                feed_name="your-feed",
                generated_at=datetime.now(UTC),
                expires_at=datetime.now(UTC) + timedelta(minutes=10),
                mode="preview",
            )
        )
    )
    block_statuses.side_effect = None
    block_statuses.return_value = {"did:plc:blocked": "blocked", "did:plc:clear": "clear"}
    mock_hydrate.return_value = {}

    response = client.get("/api/feeds/previews/preview-partial")

    assert response.status_code == 200
    data = response.json()
    assert data["stored_item_count"] == 3
    assert data["blocked_item_count"] == 1
    assert data["block_check_unavailable_count"] == 1
    assert data["partial_item_count"] == 1
    assert [(item["at_uri"], item["rank"]) for item in data["items"]] == [(uris[2], 3)]
    mock_hydrate.assert_awaited_once_with(app.state.firestore, [uris[2]])
    block_statuses.assert_awaited_once_with(
        "did:plc:test-user", ["did:plc:blocked", "did:plc:unknown", "did:plc:clear"]
    )

    block_statuses.return_value = {}
    response = client.get("/api/feeds/previews/preview-partial")
    assert response.status_code == 200
    assert response.json()["items"] == []
    assert response.json()["block_check_unavailable_count"] == 3


def test_get_feed_preview_hides_wrong_owner(client):
    cache = MagicMock()
    cache.retrieve_document = AsyncMock(
        return_value=FeedCacheDocument(
            items=[],
            user_did="did:plc:someone-else",
            feed_name="your-feed",
            generated_at=datetime.now(UTC),
            expires_at=datetime.now(UTC) + timedelta(minutes=10),
            mode="preview",
        )
    )
    app.state.feed_cache = cache

    response = client.get("/api/feeds/previews/private-preview")

    assert response.status_code == 404


def test_get_feed_preview_hides_slate_api_previews(client):
    """A partner's preview for the same user is not readable through our Settings API."""
    cache = MagicMock()
    cache.retrieve_document = AsyncMock(
        return_value=FeedCacheDocument(
            items=["at://partner/1"],
            user_did="did:plc:test-user",
            feed_name="your-feed",
            generated_at=datetime.now(UTC),
            expires_at=datetime.now(UTC) + timedelta(minutes=10),
            mode="preview",
            api_key_id="partnerkey",
        )
    )
    app.state.feed_cache = cache

    response = client.get("/api/feeds/previews/partner-preview")

    assert response.status_code == 404


@patch("app.routers.feed_transparency.accept_feed_preview", new_callable=AsyncMock)
def test_accept_preview_rejects_slate_api_previews(mock_accept, client):
    app.state.feed_cache = MagicMock(
        retrieve_document=AsyncMock(
            return_value=FeedCacheDocument(
                items=["at://partner/1"],
                user_did="did:plc:test-user",
                feed_name="your-feed",
                generated_at=datetime.now(UTC),
                expires_at=datetime.now(UTC) + timedelta(minutes=5),
                mode="preview",
                api_key_id="partnerkey",
                preference_patch=FeedPreferencesDocument(freshness=2),
            )
        )
    )

    response = client.post(
        "/api/feeds/your-feed/previews/partner-preview/accept",
        json={"preferences": {"freshness": 2}, "displayed_item_uris": ["at://partner/1"]},
    )

    assert response.status_code == 404
    mock_accept.assert_not_awaited()


def test_get_feed_preview_hides_served_cache_entries(client):
    cache = MagicMock()
    cache.retrieve_document = AsyncMock(
        return_value=FeedCacheDocument(
            items=[],
            user_did="did:plc:test-user",
            feed_name="your-feed",
            generated_at=datetime.now(UTC),
            expires_at=datetime.now(UTC) + timedelta(minutes=10),
        )
    )
    app.state.feed_cache = cache

    response = client.get("/api/feeds/previews/served-request")

    assert response.status_code == 404


@patch("app.routers.feed_transparency.accept_feed_preview", new_callable=AsyncMock)
@pytest.mark.parametrize("cache_mode", ["preview", "accepted"])
def test_accept_preview_persists_the_exact_visible_slate(mock_accept, client, cache_mode):
    snapshot = _snapshot_doc(request_id="preview-accept")
    uri = snapshot.items[0]
    app.state.feed_cache = MagicMock(
        retrieve_document=AsyncMock(
            return_value=FeedCacheDocument(
                items=snapshot.items,
                items_meta=snapshot.items_meta,
                user_did="did:plc:test-user",
                feed_name="your-feed",
                generated_at=snapshot.generated_at,
                expires_at=datetime.now(UTC) + timedelta(minutes=5),
                mode=cache_mode,
                preference_patch=FeedPreferencesDocument(freshness=2),
            )
        )
    )
    mock_accept.return_value = (
        FeedPreferencesDocument(freshness=2, purpose=0.5),
        None,
    )

    response = client.post(
        "/api/feeds/your-feed/previews/preview-accept/accept",
        json={"preferences": {"freshness": 2}, "displayed_item_uris": [uri]},
    )

    assert response.status_code == 200
    assert response.json()["request_id"] == "preview-accept"
    assert response.json()["preferences"] == {"freshness": 2, "purpose": 0.5}
    assert response.json().get("accepted_until") is None
    mock_accept.assert_awaited_once()
    assert mock_accept.await_args.args[1:6] == (
        "did:plc:test-user",
        "your-feed",
        "preview-accept",
        FeedPreferencesDocument(freshness=2),
        [uri],
    )


@patch("app.routers.feed_transparency.accept_feed_preview", new_callable=AsyncMock)
def test_accept_preview_can_stage_a_genuinely_empty_visible_slate(mock_accept, client):
    snapshot = _snapshot_doc(request_id="preview-changed")
    app.state.feed_cache = MagicMock(
        retrieve_document=AsyncMock(
            return_value=FeedCacheDocument(
                items=snapshot.items,
                items_meta=snapshot.items_meta,
                user_did="did:plc:test-user",
                feed_name="your-feed",
                generated_at=snapshot.generated_at,
                expires_at=datetime.now(UTC) + timedelta(minutes=5),
                mode="preview",
                preference_patch=FeedPreferencesDocument(freshness=2),
            )
        )
    )
    mock_accept.return_value = (FeedPreferencesDocument(freshness=2, purpose=0.5), None)

    response = client.post(
        "/api/feeds/your-feed/previews/preview-changed/accept",
        json={"preferences": {"freshness": 2}, "displayed_item_uris": []},
    )

    assert response.status_code == 200
    assert mock_accept.await_args.args[5] == []


@patch(
    "app.routers.feed_transparency.accept_feed_preview",
    new_callable=AsyncMock,
    side_effect=StaleFeedPreviewError,
)
def test_accept_preview_maps_stale_preferences_to_conflict(mock_accept, client):
    snapshot = _snapshot_doc(request_id="preview-stale")
    app.state.feed_cache = MagicMock(
        retrieve_document=AsyncMock(
            return_value=FeedCacheDocument(
                items=snapshot.items,
                items_meta=snapshot.items_meta,
                user_did="did:plc:test-user",
                feed_name="your-feed",
                generated_at=snapshot.generated_at,
                expires_at=datetime.now(UTC) + timedelta(minutes=5),
                mode="preview",
                preference_patch=FeedPreferencesDocument(freshness=2),
            )
        )
    )

    response = client.post(
        "/api/feeds/your-feed/previews/preview-stale/accept",
        json={"preferences": {"freshness": 2}, "displayed_item_uris": snapshot.items},
    )

    assert response.status_code == 409
    assert "Settings changed" in response.json()["detail"]
    mock_accept.assert_awaited_once()


def test_saved_preview_acceptance_mysky_and_waist_share_one_organic_slate(client, monkeypatch):
    """Exercise the public lifecycle without devctl's synthetic feed path."""
    from ...documents import SourceWeightsDocument, UserDocument
    from ...lib.initial_requests import _clear_initial_request_cache

    request_id = "lifecycle-preview-request"
    organic_uris = [
        "at://did:plc:author/app.bsky.feed.post/one",
        "at://did:plc:author/app.bsky.feed.post/two",
    ]
    preferences = FeedPreferencesDocument(
        source_weights=SourceWeightsDocument(
            following=1.0,
            network_likes=0.0,
            authors_topics=0.0,
            popular=0.0,
        ),
        freshness=3,
        purpose=0.65,
    )
    generated_at = datetime.now(UTC)
    preview_snapshot = FeedSnapshotDocument(
        request_id=request_id,
        items=organic_uris,
        feed_name="your-feed",
        generated_at=generated_at,
        expires_at=generated_at + timedelta(minutes=10),
        items_meta=[
            PipelineItemMeta(
                at_uri=uri,
                generators=[GeneratorMeta(name="followed_users", score=1.0)],
            )
            for uri in organic_uris
        ],
        generator_diagnostics=[
            GeneratorDiagnostic(
                name="followed_users",
                weight=1.0,
                requested_count=30,
                returned_count=2,
                contributed_count=2,
            )
        ],
    )
    cache_docs: dict[str, FeedCacheDocument] = {}
    waist_snapshots: dict[str, FeedSnapshotDocument] = {}
    cache = MagicMock()
    cache.retrieve_document = AsyncMock(side_effect=lambda key: cache_docs.get(key))

    async def generate_preview(_request, user_did, feed_name, patch_doc):
        assert patch_doc == preferences
        cache_docs[request_id] = FeedCacheDocument(
            items=organic_uris,
            items_meta=preview_snapshot.items_meta,
            generator_diagnostics=preview_snapshot.generator_diagnostics,
            user_did=user_did,
            feed_name=feed_name,
            generated_at=generated_at,
            expires_at=generated_at + timedelta(minutes=10),
            mode="preview",
            preference_patch=patch_doc,
            effective_preferences=preferences,
            preference_fingerprint="lifecycle-fingerprint",
        )
        return preview_snapshot

    async def accept_preview(_db, _did, _feed, accepted_id, _patch, displayed, **_kwargs):
        cached = cache_docs[accepted_id]
        cache_docs[accepted_id] = cached.model_copy(update={"items": displayed, "mode": "accepted"})
        return preferences, None

    async def write_snapshot(_db, _did, written_id, snapshot, **_kwargs):
        waist_snapshots[written_id] = snapshot

    async def hydrate(_db, uris):
        return {
            uri: {
                "author": {
                    "handle": "author.test",
                    "display_name": "Author",
                    "avatar_url": None,
                },
                "content": uri,
                "created_at": generated_at,
                "media": {},
                "engagement": {},
            }
            for uri in uris
        }

    app.state.feed_cache = cache
    monkeypatch.setenv("GE_FEED_CONTEXT_SECRET", "lifecycle-secret")
    _clear_initial_request_cache()
    user = UserDocument(
        user_did="did:plc:test-user",
        feed_preferences={"your-feed": preferences},
    )

    with (
        patch(
            "app.lib.user_preferences.patch_user_feed_preferences",
            new_callable=AsyncMock,
            return_value=preferences,
        ),
        patch(
            "app.lib.user_preferences.delete_most_recent_seen_bucket",
            new_callable=AsyncMock,
        ),
        patch(
            "app.routers.feed_transparency.generate_feed_preview",
            new_callable=AsyncMock,
            side_effect=generate_preview,
        ),
        patch(
            "app.routers.feed_transparency.accept_feed_preview",
            new_callable=AsyncMock,
            side_effect=accept_preview,
        ),
        patch(
            "app.routers.feed_transparency.hydrate_posts",
            new_callable=AsyncMock,
            side_effect=hydrate,
        ),
        patch(
            "app.routers.xrpc.verify_auth_header",
            new_callable=AsyncMock,
            return_value="did:plc:test-user",
        ),
        patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=user),
        patch(
            "app.routers.xrpc.claim_accepted_feed_slate",
            new_callable=AsyncMock,
            return_value=request_id,
        ),
        patch(
            "app.routers.xrpc._write_feed_snapshot_background",
            new_callable=AsyncMock,
            side_effect=write_snapshot,
        ),
        patch("app.lib.feed_load_records.upsert_user", new_callable=AsyncMock),
        patch("app.lib.feed_load_records.upsert_feed_activity", new_callable=AsyncMock),
        patch("app.routers.xrpc.get_posthog_client", return_value=None),
        patch(
            "app.routers.feed_transparency.get_recent_feed_snapshots",
            new_callable=AsyncMock,
            side_effect=lambda *_args, **_kwargs: list(waist_snapshots.values()),
        ),
        patch(
            "app.routers.feed_transparency.get_feed_snapshot",
            new_callable=AsyncMock,
            side_effect=lambda _db, _did, rid: waist_snapshots.get(rid),
        ),
    ):
        saved = client.patch(
            "/api/feeds/preferences/your-feed",
            json={
                "source_weights": {
                    "following": 1.0,
                    "network_likes": 0.0,
                    "authors_topics": 0.0,
                    "popular": 0.0,
                },
                "freshness": 3,
                "purpose": 0.65,
            },
        )
        created = client.post(
            "/api/feeds/your-feed/preview",
            json={
                "source_weights": {
                    "following": 1.0,
                    "network_likes": 0.0,
                    "authors_topics": 0.0,
                    "popular": 0.0,
                },
                "freshness": 3,
                "purpose": 0.65,
            },
        )
        hydrated_preview = client.get(f"/api/feeds/previews/{request_id}")
        accepted = client.post(
            f"/api/feeds/your-feed/previews/{request_id}/accept",
            json={
                "preferences": {
                    "source_weights": {
                        "following": 1.0,
                        "network_likes": 0.0,
                        "authors_topics": 0.0,
                        "popular": 0.0,
                    },
                    "freshness": 3,
                    "purpose": 0.65,
                },
                "displayed_item_uris": organic_uris,
            },
        )
        mysky = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={
                "feed": "at://did:web:api-stage.greenearth.social/app.bsky.feed.generator/your-feed",
                "limit": 10,
            },
        )
        waist_list = client.get("/api/feeds")
        waist_detail = client.get(f"/api/feeds/{request_id}")

    assert saved.status_code == 200
    assert created.json()["request_id"] == request_id
    assert [item["at_uri"] for item in hydrated_preview.json()["items"]] == organic_uris
    assert accepted.json()["request_id"] == request_id
    served = [item["post"] for item in mysky.json()["feed"]]
    assert served[1:] == organic_uris  # MySky's configured pin remains presentation-only.
    assert waist_list.json()["feeds"][0]["request_id"] == request_id
    assert waist_detail.json()["request_id"] == request_id
    assert [item["at_uri"] for item in waist_detail.json()["items"]] == organic_uris
