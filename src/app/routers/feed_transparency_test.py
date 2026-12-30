"""Tests for feed-transparency API endpoints."""

from __future__ import annotations

from collections.abc import Generator
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient

from ..documents import (
    DiversificationMeta,
    FeedCacheDocument,
    FeedPreferencesDocument,
    FeedSnapshotDocument,
    GeneratorDiagnostic,
    GeneratorMeta,
    ModelScoreMeta,
    PipelineItemMeta,
    PoliticsAdjustmentMeta,
    UserDocument,
)
from ..lib.firestore import StaleFeedPreviewError
from ..main import app

# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def block_statuses(monkeypatch):
    lookup = AsyncMock(side_effect=lambda _viewer, authors: dict.fromkeys(authors, "clear"))
    monkeypatch.setattr("app.routers.feed_transparency.get_author_block_statuses", lookup)
    return lookup


@pytest.fixture
def client(block_statuses) -> Generator[TestClient]:
    """Client with Firebase auth bypassed and Firestore mocked on app state."""
    from ..lib.firebase_auth import verify_firebase_auth

    app.dependency_overrides[verify_firebase_auth] = lambda: "test-user"
    app.state.firestore = MagicMock()
    app.state.id_resolver = MagicMock()
    client = TestClient(app)
    yield client
    app.dependency_overrides.pop(verify_firebase_auth, None)


def test_settings_visit_is_authenticated_and_only_tracks_the_first_visit(client):
    with (
        patch(
            "app.routers.feed_transparency.mark_settings_visited", side_effect=[True, False]
        ) as mark,
        patch("app.routers.feed_transparency.record_feed_settings_state") as track,
    ):
        for _ in range(2):
            response = client.post("/api/feeds/settings-visit")
            assert response.status_code == 204
            assert response.content == b""

    assert mark.await_count == 2
    mark.assert_awaited_with(app.state.firestore, "did:plc:test-user")
    track.assert_awaited_once_with(app.state.firestore, "did:plc:test-user")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _snapshot_doc(
    request_id: str = "req-abc",
    feed_name: str = "your-feed",
    generated_at: datetime | None = None,
    items_meta: list[PipelineItemMeta] | None = None,
    generator_legend: list[GeneratorMeta] | None = None,
    ranker_model: str | None = "heavy_ranker",
    diversify: bool = True,
    **overrides,
) -> FeedSnapshotDocument:
    now = generated_at or datetime(2026, 7, 12, 15, 30, tzinfo=UTC)
    meta = items_meta or [
        PipelineItemMeta(
            at_uri="at://did:plc:author/app.bsky.feed.post/post1",
            rank=1,
            rank_score=0.92,
            after_rank_position=1,
            generators=[GeneratorMeta(name="two_tower", score=0.85)],
            model_scores=[ModelScoreMeta(name="heavy_ranker", weight=1.0, score=0.92)],
            diversification=DiversificationMeta(
                relevance=0.95, score=0.80, author_penalty=0.0, content_penalty=0.0
            ),
        )
    ]
    legend = generator_legend or [GeneratorMeta(name="two_tower", weight=1.0)]

    defaults = dict(
        request_id=request_id,
        items=[m.at_uri for m in meta],
        feed_name=feed_name,
        generated_at=now,
        expires_at=now + timedelta(minutes=15),
        ranker_model=ranker_model,
        diversify=diversify,
        generator_legend=legend,
        items_meta=meta,
    )
    defaults.update(overrides)
    return FeedSnapshotDocument(**defaults)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# GET /api/feeds
# ---------------------------------------------------------------------------


@patch("app.routers.feed_transparency.get_recent_feed_snapshots")
def test_list_feeds_returns_summaries(mock_query, client):
    mock_query.return_value = [
        _snapshot_doc(
            request_id="req-1",
            api_release_sha="api-sha-1",
            generated_at=datetime.now(UTC),
            items=["at://a"],
            items_meta=[
                PipelineItemMeta(at_uri="at://a", rank=1, rank_score=1.0, after_rank_position=1)
            ],
        ),
        _snapshot_doc(
            request_id="req-2",
            generated_at=datetime.now(UTC) - timedelta(minutes=5),
            items=["at://b"],
            items_meta=[
                PipelineItemMeta(at_uri="at://b", rank=1, rank_score=1.0, after_rank_position=1)
            ],
        ),
    ]

    response = client.get("/api/feeds")
    assert response.status_code == 200
    data = response.json()
    assert len(data["feeds"]) == 2
    assert data["feeds"][0]["request_id"] == "req-1"
    assert data["feeds"][0]["feed_name"] == "your-feed"
    assert data["feeds"][0]["api_release_sha"] == "api-sha-1"


@patch("app.routers.feed_transparency.get_recent_feed_snapshots")
def test_list_feeds_queries_last_24_hours_with_100_document_limit(mock_query, client):
    mock_query.return_value = []
    earliest_cutoff = datetime.now(UTC) - timedelta(hours=24)

    response = client.get("/api/feeds")

    latest_cutoff = datetime.now(UTC) - timedelta(hours=24)
    assert response.status_code == 200
    assert mock_query.await_args is not None
    assert earliest_cutoff <= mock_query.await_args.kwargs["cutoff"] <= latest_cutoff
    assert mock_query.await_args.kwargs["limit"] == 100
    assert mock_query.await_args.kwargs["raise_on_error"] is True


@patch("app.routers.feed_transparency.get_recent_feed_snapshots")
def test_list_feeds_does_not_report_query_failures_as_empty_history(mock_query, client):
    mock_query.side_effect = RuntimeError("query unavailable")

    with pytest.raises(RuntimeError, match="query unavailable"):
        client.get("/api/feeds")


@patch("app.routers.feed_transparency.get_recent_feed_snapshots")
def test_list_feeds_returns_public_feeds_without_a_query_filter(mock_query, client):
    """The broad query is filtered to the public observability pages in memory."""
    now = datetime.now(UTC)
    mock_query.return_value = [
        _snapshot_doc(
            request_id="req-1", generated_at=now, items=["at://a"], feed_name="your-feed"
        ),
        _snapshot_doc(
            request_id="req-2",
            generated_at=now - timedelta(minutes=1),
            items=["at://b"],
            feed_name="popularity",
        ),
    ]

    response = client.get("/api/feeds")

    assert response.status_code == 200
    assert [f["feed_name"] for f in response.json()["feeds"]] == ["your-feed"]
    # No feed_name filter reaches the query.
    assert "feed_name" not in mock_query.call_args.kwargs


@patch("app.routers.feed_transparency.get_recent_feed_snapshots")
def test_list_feeds_maps_published_rkeys_to_public_feed_pages(mock_query, client):
    now = datetime.now(UTC)
    mock_query.return_value = [
        _snapshot_doc(request_id="req-1", generated_at=now, items=["at://a"], feed_name="a0-yf"),
        _snapshot_doc(
            request_id="req-2",
            generated_at=now - timedelta(minutes=1),
            items=["at://b"],
            feed_name="fd-bof",
        ),
        _snapshot_doc(
            request_id="req-3",
            generated_at=now - timedelta(minutes=2),
            items=["at://c"],
            feed_name="67-r",
        ),
    ]

    response = client.get("/api/feeds")

    assert response.status_code == 200
    assert [f["feed_name"] for f in response.json()["feeds"]] == [
        "your-feed",
        "best-of-friends",
        "random",
    ]


@patch("app.routers.feed_transparency.get_recent_feed_snapshots")
def test_list_feeds_empty(mock_query, client):
    mock_query.return_value = []

    response = client.get("/api/feeds")
    assert response.status_code == 200
    assert response.json()["feeds"] == []


def test_list_feeds_returns_401_without_auth():
    from ..lib.firebase_auth import verify_firebase_auth

    app.dependency_overrides.pop(verify_firebase_auth, None)
    try:
        client = TestClient(app)
        response = client.get("/api/feeds")
        assert response.status_code == 401
    finally:
        app.dependency_overrides.setdefault(verify_firebase_auth, lambda: "test-user")


@patch("app.routers.feed_transparency.get_recent_feed_snapshots")
def test_list_feeds_collapses_identical_snapshots_and_keeps_newest(mock_query, client):
    now = datetime.now(UTC)
    newer = _snapshot_doc(
        request_id="req-1",
        generated_at=now,
        items=["at://a", "at://b"],
        items_meta=[
            PipelineItemMeta(at_uri="at://a", rank=1, rank_score=1.0, after_rank_position=1),
            PipelineItemMeta(at_uri="at://b", rank=2, rank_score=0.9, after_rank_position=2),
        ],
    )
    older = _snapshot_doc(
        request_id="req-2",
        generated_at=now - timedelta(minutes=5),
        items=["at://a", "at://b"],
        items_meta=[
            PipelineItemMeta(at_uri="at://a", rank=1, rank_score=1.0, after_rank_position=1),
            PipelineItemMeta(at_uri="at://b", rank=2, rank_score=0.9, after_rank_position=2),
        ],
    )
    mock_query.return_value = [newer, older]

    response = client.get("/api/feeds")
    data = response.json()
    assert [feed["request_id"] for feed in data["feeds"]] == ["req-1"]


@patch("app.routers.feed_transparency.get_recent_feed_snapshots")
def test_list_feeds_hides_empty_bootstrap_until_first_populated_snapshot(mock_query, client):
    now = datetime.now(UTC)
    mock_query.return_value = [
        _snapshot_doc(
            request_id="empty-new",
            generated_at=now,
            items=[],
            items_meta=[],
        ),
        _snapshot_doc(
            request_id="empty-old",
            generated_at=now - timedelta(minutes=5),
            items=[],
            items_meta=[],
        ),
    ]

    response = client.get("/api/feeds")

    assert response.status_code == 200
    assert response.json()["feeds"] == []


@patch("app.routers.feed_transparency.get_recent_feed_snapshots")
def test_list_feeds_replaces_bootstrap_empty_with_first_populated_snapshot(mock_query, client):
    now = datetime.now(UTC)
    mock_query.return_value = [
        _snapshot_doc(
            request_id="first-populated",
            generated_at=now,
            items=["at://first/post"],
        ),
        _snapshot_doc(
            request_id="bootstrap-empty",
            generated_at=now - timedelta(minutes=5),
            items=[],
            items_meta=[],
            generator_diagnostics=[
                GeneratorDiagnostic(
                    name="two_tower",
                    weight=1,
                    requested_count=100,
                    returned_count=10,
                    contributed_count=0,
                    status="empty",
                    reason="ranking_removed_all",
                )
            ],
        ),
    ]

    response = client.get("/api/feeds")

    assert response.status_code == 200
    assert [feed["request_id"] for feed in response.json()["feeds"]] == ["first-populated"]


@patch("app.routers.feed_transparency.get_recent_feed_snapshots")
def test_list_feeds_hides_empty_refresh_after_first_populated_snapshot(mock_query, client):
    now = datetime.now(UTC)
    mock_query.return_value = [
        _snapshot_doc(
            request_id="real-empty",
            generated_at=now,
            items=[],
            items_meta=[],
        ),
        _snapshot_doc(
            request_id="first-populated",
            generated_at=now - timedelta(minutes=5),
            items=["at://first/post"],
        ),
        _snapshot_doc(
            request_id="bootstrap-empty",
            generated_at=now - timedelta(minutes=10),
            items=[],
            items_meta=[],
        ),
    ]

    response = client.get("/api/feeds")

    assert response.status_code == 200
    assert [feed["request_id"] for feed in response.json()["feeds"]] == ["first-populated"]


@patch("app.routers.feed_transparency.get_recent_feed_snapshots")
def test_list_feeds_preserves_same_posts_in_different_order(mock_query, client):
    now = datetime.now(UTC)
    mock_query.return_value = [
        _snapshot_doc(
            request_id="req-1",
            generated_at=now,
            items=["at://a", "at://b"],
        ),
        _snapshot_doc(
            request_id="req-2",
            generated_at=now - timedelta(minutes=5),
            items=["at://b", "at://a"],
        ),
    ]

    response = client.get("/api/feeds")

    assert [feed["request_id"] for feed in response.json()["feeds"]] == [
        "req-1",
        "req-2",
    ]


@patch("app.routers.feed_transparency.get_recent_feed_snapshots")
def test_list_feeds_preserves_identical_posts_from_different_feeds(mock_query, client):
    now = datetime.now(UTC)
    mock_query.return_value = [
        _snapshot_doc(
            request_id="req-1",
            generated_at=now,
            feed_name="your-feed",
            items=["at://a", "at://b"],
        ),
        _snapshot_doc(
            request_id="req-2",
            generated_at=now - timedelta(minutes=5),
            feed_name="best-of-friends",
            items=["at://a", "at://b"],
        ),
    ]

    response = client.get("/api/feeds")

    assert [feed["request_id"] for feed in response.json()["feeds"]] == [
        "req-1",
        "req-2",
    ]


@patch("app.routers.feed_transparency.get_recent_feed_snapshots")
def test_list_feeds_newest_first_order(mock_query, client):
    now = datetime.now(UTC)
    newest = _snapshot_doc(
        request_id="req-3",
        generated_at=now,
        items=["at://c"],
        items_meta=[
            PipelineItemMeta(at_uri="at://c", rank=1, rank_score=1.0, after_rank_position=1)
        ],
    )
    middle = _snapshot_doc(
        request_id="req-2",
        generated_at=now - timedelta(minutes=3),
        items=["at://b"],
        items_meta=[
            PipelineItemMeta(at_uri="at://b", rank=1, rank_score=1.0, after_rank_position=1)
        ],
    )
    oldest = _snapshot_doc(
        request_id="req-1",
        generated_at=now - timedelta(minutes=6),
        items=["at://a"],
        items_meta=[
            PipelineItemMeta(at_uri="at://a", rank=1, rank_score=1.0, after_rank_position=1)
        ],
    )
    mock_query.return_value = [newest, middle, oldest]

    response = client.get("/api/feeds")
    data = response.json()
    assert len(data["feeds"]) == 3
    assert data["feeds"][0]["request_id"] == "req-3"
    assert data["feeds"][1]["request_id"] == "req-2"
    assert data["feeds"][2]["request_id"] == "req-1"


@patch("app.routers.feed_transparency.get_recent_feed_snapshots")
def test_list_feeds_preserves_fully_overlapping_middle_snapshot(mock_query, client):
    now = datetime.now(UTC)
    newest = _snapshot_doc(
        request_id="req-3",
        generated_at=now,
        items=["at://a", "at://b", "at://c"],
        items_meta=[
            PipelineItemMeta(at_uri="at://a", rank=1, rank_score=1.0, after_rank_position=1),
            PipelineItemMeta(at_uri="at://b", rank=2, rank_score=0.9, after_rank_position=2),
            PipelineItemMeta(at_uri="at://c", rank=3, rank_score=0.8, after_rank_position=3),
        ],
    )
    middle = _snapshot_doc(
        request_id="req-2",
        generated_at=now - timedelta(minutes=3),
        items=["at://a", "at://b"],
        items_meta=[
            PipelineItemMeta(at_uri="at://a", rank=1, rank_score=1.0, after_rank_position=1),
            PipelineItemMeta(at_uri="at://b", rank=2, rank_score=0.9, after_rank_position=2),
        ],
    )
    oldest = _snapshot_doc(
        request_id="req-1",
        generated_at=now - timedelta(minutes=6),
        items=["at://d"],
        items_meta=[
            PipelineItemMeta(at_uri="at://d", rank=1, rank_score=1.0, after_rank_position=1)
        ],
    )
    mock_query.return_value = [newest, middle, oldest]

    response = client.get("/api/feeds")
    data = response.json()
    assert len(data["feeds"]) == 3
    assert data["feeds"][0]["request_id"] == "req-3"
    assert data["feeds"][1]["request_id"] == "req-2"
    assert data["feeds"][2]["request_id"] == "req-1"


# ---------------------------------------------------------------------------
# GET /api/feeds/{request_id}
# ---------------------------------------------------------------------------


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


@patch("app.routers.feed_transparency.read_block_statuses", new_callable=AsyncMock)
@patch("app.routers.feed_transparency.hydrate_posts", new_callable=AsyncMock)
@patch("app.routers.feed_transparency.get_feed_snapshot", new_callable=AsyncMock)
def test_get_feed_detail_never_reuses_block_statuses(
    mock_get_snapshot, mock_hydrate, mock_read, client, block_statuses
):
    mock_get_snapshot.return_value = _snapshot_doc()
    mock_hydrate.return_value = {}

    assert client.get("/api/feeds/req-abc").status_code == 200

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


@patch("app.routers.feed_transparency.get_feed_snapshot", new_callable=AsyncMock)
@patch("app.lib.post_hydration.get_cached_hydrated_posts", new_callable=AsyncMock)
def test_detail_rechecks_blocks_for_each_viewer_on_cache_hits(
    mock_cached, mock_snapshot, client, block_statuses
):
    from ..lib.firebase_auth import verify_firebase_auth

    author = "did:plc:author"
    snapshot = _snapshot_doc()
    uri = snapshot.items[0]
    mock_snapshot.return_value = snapshot
    mock_cached.return_value = (_hydrated(uri), [])
    block_statuses.side_effect = [
        {author: "clear"},
        {author: "blocked"},
        {author: "clear"},
        {author: "clear"},
    ]

    assert len(client.get("/api/feeds/req-abc").json()["items"]) == 1
    response = client.get("/api/feeds/req-abc")
    assert response.json()["items"] == []
    assert response.json()["blocked_item_count"] == 1
    with patch.dict(app.dependency_overrides, {verify_firebase_auth: lambda: "other-viewer"}):
        assert len(client.get("/api/feeds/req-abc").json()["items"]) == 1
    assert len(client.get("/api/feeds/req-abc").json()["items"]) == 1
    assert mock_cached.await_count == 3
    assert [call.args[0] for call in block_statuses.await_args_list] == [
        "did:plc:test-user",
        "did:plc:test-user",
        "did:plc:other-viewer",
        "did:plc:test-user",
    ]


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
    from ..documents import SourceWeightsDocument, UserDocument
    from ..lib.initial_requests import _clear_initial_request_cache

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


@patch("app.routers.feed_transparency.hydrate_posts")
@patch("app.routers.feed_transparency.get_feed_snapshot")
def test_get_feed_detail_returns_merged_data(mock_get_snapshot, mock_hydrate, client):
    uri = "at://did:plc:author/app.bsky.feed.post/post1"
    doc = _snapshot_doc(api_release_sha="api-sha-detail")
    mock_get_snapshot.return_value = doc
    mock_hydrate.return_value = {
        uri: {
            "author": {
                "handle": "alice.bsky.social",
                "display_name": "Alice Chen",
                "avatar_url": "https://cdn.bsky.app/avatar.jpg",
            },
            "content": "Hello world",
            "created_at": datetime(2026, 7, 12, 10, 0, tzinfo=UTC),
            "media": {
                "image_urls": [],
                "video_url": None,
                "video_thumbnail_url": None,
                "link_card_url": None,
                "link_card_title": None,
                "link_card_description": None,
                "labels": ["1 image"],
            },
            "engagement": {"reply_count": 3, "repost_count": 12, "like_count": 47},
        }
    }

    response = client.get("/api/feeds/req-abc")
    assert response.status_code == 200
    data = response.json()
    assert data["request_id"] == "req-abc"
    assert data["api_release_sha"] == "api-sha-detail"
    assert len(data["items"]) == 1

    item = data["items"][0]
    assert item["at_uri"] == uri
    assert item["rank"] == 1
    assert item["rank_score"] == 0.92
    assert item["author"]["handle"] == "alice.bsky.social"
    assert item["author"]["display_name"] == "Alice Chen"
    assert item["content"] == "Hello world"
    assert item["post_url"] == "https://bsky.app/profile/alice.bsky.social/post/post1"
    assert item["engagement"]["reply_count"] == 3
    assert len(item["generators"]) == 1
    assert item["generators"][0]["name"] == "two_tower"
    assert item["generators"][0]["score"] == 0.85
    assert len(item["model_scores"]) == 1
    assert item["model_scores"][0]["name"] == "heavy_ranker"
    assert item["model_scores"][0]["score"] == 0.92
    assert item["politics_adjustment"] is None
    assert item["diversification"]["relevance"] == 0.95
    assert item["media"]["video_thumbnail_url"] is None


@patch("app.routers.feed_transparency.hydrate_posts")
@patch("app.routers.feed_transparency.get_feed_snapshot")
def test_get_feed_detail_returns_video_thumbnail_url(mock_get_snapshot, mock_hydrate, client):
    uri = "at://did:plc:author/app.bsky.feed.post/post1"
    mock_get_snapshot.return_value = _snapshot_doc()
    mock_hydrate.return_value = {
        uri: {
            "author": {"handle": "alice.bsky.social", "display_name": None, "avatar_url": None},
            "content": "a video",
            "created_at": None,
            "media": {
                "image_urls": [],
                "video_url": "https://video.bsky.app/hls/playlist.m3u8",
                "video_thumbnail_url": "https://video.bsky.app/hls/thumbnail.jpg",
                "link_card_url": None,
                "link_card_title": None,
                "link_card_description": None,
                "labels": ["video"],
            },
            "engagement": {"reply_count": 0, "repost_count": 0, "like_count": 0},
        }
    }

    response = client.get("/api/feeds/req-abc")
    assert response.status_code == 200
    media = response.json()["items"][0]["media"]
    assert media["video_url"] == "https://video.bsky.app/hls/playlist.m3u8"
    assert media["video_thumbnail_url"] == "https://video.bsky.app/hls/thumbnail.jpg"


@pytest.mark.parametrize("partial_preview", [False, True])
@pytest.mark.parametrize(
    ("setting", "topic_score", "multiplier", "score_after"),
    [(0.0, 1.0, 0.0, 0.0), (2.0, 1.0, 2.0, 1.2), (0.0, None, 1.0, 0.6)],
)
@patch("app.routers.feed_transparency.hydrate_posts", new_callable=AsyncMock)
@patch("app.routers.feed_transparency.get_feed_snapshot", new_callable=AsyncMock)
def test_public_items_preserve_recorded_politics_adjustment(
    mock_get_snapshot,
    mock_hydrate,
    partial_preview,
    setting,
    topic_score,
    multiplier,
    score_after,
    client,
):
    uri = "at://did:plc:author/app.bsky.feed.post/post1"
    adjustment = {
        "setting": setting,
        "topic_score": topic_score,
        "score_multiplier": multiplier,
        "score_before": 0.6,
        "score_after": score_after,
    }
    snapshot = _snapshot_doc(
        items_meta=[
            PipelineItemMeta(
                at_uri=uri,
                rank=1,
                rank_score=score_after,
                model_scores=[ModelScoreMeta(name="heavy_ranker", weight=1.0, score=0.6)],
                politics_adjustment=PoliticsAdjustmentMeta.model_validate(adjustment),
            )
        ]
    )
    mock_get_snapshot.return_value = snapshot
    mock_hydrate.return_value = {} if partial_preview else _hydrated(uri)
    if partial_preview:
        app.state.feed_cache = MagicMock(
            retrieve_document=AsyncMock(
                return_value=FeedCacheDocument(
                    items=snapshot.items,
                    items_meta=snapshot.items_meta,
                    user_did="did:plc:test-user",
                    feed_name="your-feed",
                    generated_at=snapshot.generated_at,
                    expires_at=datetime.now(UTC) + timedelta(minutes=10),
                    mode="preview",
                )
            )
        )
        response = client.get("/api/feeds/previews/req-abc")
    else:
        response = client.get("/api/feeds/req-abc")

    assert response.status_code == 200
    item = response.json()["items"][0]
    assert item["rank_score"] == score_after
    assert item["model_scores"][0]["score"] == 0.6
    assert item["politics_adjustment"] == adjustment
    assert item["is_partial"] is partial_preview


@patch("app.routers.feed_transparency.get_feed_snapshot")
def test_get_feed_detail_not_found(mock_get_snapshot, client):
    mock_get_snapshot.return_value = None

    response = client.get("/api/feeds/nonexistent")
    assert response.status_code == 404


@patch("app.routers.feed_transparency.hydrate_posts")
@patch("app.routers.feed_transparency.get_feed_snapshot")
def test_get_feed_detail_uses_snake_case_keys(mock_get_snapshot, mock_hydrate, client):
    uri = "at://did:plc:author/app.bsky.feed.post/post1"
    doc = _snapshot_doc()
    mock_get_snapshot.return_value = doc
    mock_hydrate.return_value = {
        uri: {
            "author": {"handle": "alice.bsky.social", "display_name": None, "avatar_url": None},
            "content": "",
            "created_at": None,
            "media": {
                "image_urls": [],
                "video_url": None,
                "video_thumbnail_url": None,
                "link_card_url": None,
                "link_card_title": None,
                "link_card_description": None,
                "labels": [],
            },
            "engagement": {"reply_count": 0, "repost_count": 0, "like_count": 0},
        }
    }

    response = client.get("/api/feeds/req-abc")
    data = response.json()

    assert "request_id" in data
    assert "requestId" not in data
    item = data["items"][0]
    assert "at_uri" in item
    assert "rank_score" in item
    assert "after_rank_position" in item
    assert "model_scores" in item
    assert "post_url" in item
    assert "atUri" not in item


@patch("app.routers.feed_transparency.hydrate_posts")
@patch("app.routers.feed_transparency.get_feed_snapshot")
def test_get_feed_detail_diversification_null_when_absent(mock_get_snapshot, mock_hydrate, client):
    uri = "at://did:plc:author/app.bsky.feed.post/post1"
    doc = _snapshot_doc(
        diversify=False,
        items_meta=[
            PipelineItemMeta(
                at_uri=uri,
                rank=1,
                rank_score=None,
                after_rank_position=1,
                generators=[GeneratorMeta(name="two_tower", score=0.85)],
                model_scores=[],
                diversification=None,
            )
        ],
    )
    mock_get_snapshot.return_value = doc
    mock_hydrate.return_value = {
        uri: {
            "author": {"handle": "x", "display_name": None, "avatar_url": None},
            "content": "",
            "created_at": None,
            "media": {
                "image_urls": [],
                "video_url": None,
                "video_thumbnail_url": None,
                "link_card_url": None,
                "link_card_title": None,
                "link_card_description": None,
                "labels": [],
            },
            "engagement": {"reply_count": 0, "repost_count": 0, "like_count": 0},
        }
    }

    response = client.get("/api/feeds/req-abc")
    data = response.json()
    assert data["items"][0]["diversification"] is None


@patch("app.routers.feed_transparency.hydrate_posts")
@patch("app.routers.feed_transparency.get_feed_snapshot")
def test_get_feed_detail_multiple_items(mock_get_snapshot, mock_hydrate, client):
    uri1 = "at://did:plc:a/app.bsky.feed.post/p1"
    uri2 = "at://did:plc:b/app.bsky.feed.post/p2"

    doc = _snapshot_doc(
        items_meta=[
            PipelineItemMeta(
                at_uri=uri1,
                rank=1,
                rank_score=0.92,
                after_rank_position=1,
                generators=[GeneratorMeta(name="two_tower", score=0.85)],
                model_scores=[ModelScoreMeta(name="heavy_ranker", weight=1.0, score=0.92)],
            ),
            PipelineItemMeta(
                at_uri=uri2,
                rank=2,
                rank_score=0.88,
                after_rank_position=2,
                generators=[GeneratorMeta(name="two_tower", score=0.80)],
                model_scores=[ModelScoreMeta(name="heavy_ranker", weight=1.0, score=0.88)],
            ),
        ],
        items=[uri1, uri2],
    )
    mock_get_snapshot.return_value = doc
    mock_hydrate.return_value = {
        uri1: {
            "author": {"handle": "alice.bsky.social", "display_name": None, "avatar_url": None},
            "content": "first",
            "created_at": None,
            "media": {
                "image_urls": [],
                "video_url": None,
                "video_thumbnail_url": None,
                "link_card_url": None,
                "link_card_title": None,
                "link_card_description": None,
                "labels": [],
            },
            "engagement": {"reply_count": 0, "repost_count": 0, "like_count": 0},
        },
        uri2: {
            "author": {"handle": "bob.bsky.social", "display_name": None, "avatar_url": None},
            "content": "second",
            "created_at": None,
            "media": {
                "image_urls": [],
                "video_url": None,
                "video_thumbnail_url": None,
                "link_card_url": None,
                "link_card_title": None,
                "link_card_description": None,
                "labels": [],
            },
            "engagement": {"reply_count": 0, "repost_count": 0, "like_count": 0},
        },
    }

    response = client.get("/api/feeds/req-abc")
    data = response.json()
    assert len(data["items"]) == 2
    assert data["items"][0]["at_uri"] == uri1
    assert data["items"][0]["content"] == "first"
    assert data["items"][1]["at_uri"] == uri2
    assert data["items"][1]["content"] == "second"


# ---------------------------------------------------------------------------
# GET /api/feeds/preferences and PATCH /api/feeds/preferences/{feed_name}
# ---------------------------------------------------------------------------


@patch("app.lib.user_preferences.get_user")
def test_get_preferences_returns_default_for_new_user(mock_get_user, client):
    from ..documents import UserDocument

    mock_get_user.return_value = UserDocument(
        user_did="did:plc:test-user",
        username="test.bsky.social",
    )

    response = client.get("/api/feeds/preferences")
    assert response.status_code == 200
    assert response.json() == {
        "feeds": {
            "random": {"freshness": 5},
            "your-feed": {
                "source_weights": {
                    "following": 0.3,
                    "network_likes": 0.2,
                    "authors_topics": 0.25,
                    "popular": 0.25,
                    "llm": 0.0,
                },
                "freshness": 5,
                "politics": 0.5,
                "purpose": 0.5,
                "author_penalty": 0.7,
                "topic_penalty": 0.7,
            },
            "best-of-friends": {
                "freshness": 5,
                "purpose": 0.5,
                "politics": 0.5,
                "author_penalty": 0.7,
                "topic_penalty": 0.7,
            },
        }
    }


@patch("app.lib.user_preferences.get_user")
def test_get_preferences_returns_stored_value(mock_get_user, client):
    from ..documents import UserDocument

    mock_get_user.return_value = UserDocument(
        user_did="did:plc:test-user",
        username="test.bsky.social",
        social_radius=0,
        freshness=3,
        politics=1.25,
        purpose=0.65,
    )

    response = client.get("/api/feeds/preferences")
    assert response.status_code == 200
    assert response.json()["feeds"] == {
        "random": {"freshness": 3},
        "your-feed": {
            "source_weights": {
                "following": 1.0,
                "network_likes": 0.0,
                "authors_topics": 0.0,
                "popular": 0.0,
                "llm": 0.0,
            },
            "freshness": 3,
            "politics": 1.25,
            "purpose": 0.65,
            "author_penalty": 0.7,
            "topic_penalty": 0.7,
        },
        "best-of-friends": {
            "freshness": 3,
            "purpose": 0.65,
            "politics": 1.25,
            "author_penalty": 0.7,
            "topic_penalty": 0.7,
        },
    }


@patch("app.lib.user_preferences.delete_most_recent_seen_bucket")
@patch("app.lib.user_preferences.patch_user_feed_preferences")
@pytest.mark.parametrize("presumed_pinned", [False, True])
def test_patch_preferences_updates_only_selected_feed(
    mock_patch_prefs, mock_delete_seen, client, presumed_pinned
):
    mock_patch_prefs.return_value = FeedPreferencesDocument(
        freshness=4,
        purpose=0.65,
    )
    analytics = MagicMock()

    async def read_saved_user(_db, user_did):
        mock_patch_prefs.assert_awaited_once()
        return UserDocument(
            user_did=user_did,
            presumed_pinned=presumed_pinned,
            feed_preferences={"best-of-friends": mock_patch_prefs.return_value},
        )

    with (
        patch("app.lib.feed_settings_analytics.get_user", side_effect=read_saved_user),
        patch("app.lib.feed_settings_analytics.get_posthog_client", return_value=analytics),
    ):
        response = client.patch("/api/feeds/preferences/best-of-friends", json={"freshness": 4})

    if presumed_pinned:
        assert analytics.capture.call_args.kwargs["properties"]["has_saved_settings"] is True
    else:
        analytics.capture.assert_not_called()

    assert response.status_code == 200
    assert response.json() == {"freshness": 4, "purpose": 0.65}
    args = mock_patch_prefs.await_args.args
    assert args[1:3] == ("did:plc:test-user", "best-of-friends")
    assert args[3].model_dump(exclude_none=True) == {"freshness": 4}
    mock_delete_seen.assert_awaited_once()


@patch("app.lib.user_preferences.delete_most_recent_seen_bucket")
@patch("app.lib.user_preferences.patch_user_feed_preferences")
@pytest.mark.parametrize("politics", [0.0, 2.0])
def test_patch_preferences_updates_politics_for_your_feed(
    mock_patch_prefs, mock_delete_seen, politics, client
):
    mock_patch_prefs.return_value = FeedPreferencesDocument(politics=politics)

    response = client.patch(
        "/api/feeds/preferences/your-feed",
        json={"politics": politics},
    )

    assert response.status_code == 200
    assert response.json() == {"politics": politics}
    args = mock_patch_prefs.await_args.args
    assert args[1:3] == ("did:plc:test-user", "your-feed")
    assert args[3].model_dump(exclude_none=True) == {"politics": politics}
    mock_delete_seen.assert_awaited_once_with(app.state.firestore, "did:plc:test-user")


@patch("app.lib.user_preferences.delete_most_recent_seen_bucket")
@patch("app.lib.user_preferences.patch_user_feed_preferences")
@pytest.mark.parametrize("feed_name", ["your-feed", "best-of-friends"])
@pytest.mark.parametrize("field", ["author_penalty", "topic_penalty"])
@pytest.mark.parametrize("value", [0.0, 1.0])
def test_patch_preferences_accepts_penalty_boundaries(
    mock_patch_prefs, mock_delete_seen, feed_name, field, value, client
):
    mock_patch_prefs.return_value = FeedPreferencesDocument.model_validate({field: value})

    response = client.patch(
        f"/api/feeds/preferences/{feed_name}",
        json={field: value},
    )

    assert response.status_code == 200
    assert response.json() == {field: value}
    args = mock_patch_prefs.await_args.args
    assert args[1:3] == ("did:plc:test-user", feed_name)
    assert args[3].model_dump(exclude_none=True) == {field: value}
    mock_delete_seen.assert_awaited_once_with(app.state.firestore, "did:plc:test-user")


@patch("app.lib.user_preferences.delete_most_recent_seen_bucket")
@patch("app.lib.user_preferences.patch_user_feed_preferences")
@pytest.mark.parametrize("feed_name", ["your-feed", "best-of-friends"])
@pytest.mark.parametrize("purpose", [0.0, 1.0])
def test_patch_preferences_accepts_pure_purpose(
    mock_patch_prefs, mock_delete_seen, feed_name, purpose, client
):
    mock_patch_prefs.return_value = FeedPreferencesDocument(purpose=purpose)

    response = client.patch(
        f"/api/feeds/preferences/{feed_name}",
        json={"purpose": purpose},
    )

    assert response.status_code == 200
    assert response.json() == {"purpose": purpose}
    args = mock_patch_prefs.await_args.args
    assert args[1:3] == ("did:plc:test-user", feed_name)
    assert args[3].model_dump(exclude_none=True) == {"purpose": purpose}
    mock_delete_seen.assert_awaited_once_with(app.state.firestore, "did:plc:test-user")


@patch("app.lib.user_preferences.patch_user_feed_preferences")
@pytest.mark.parametrize("politics", [-0.01, 2.01])
def test_patch_preferences_rejects_out_of_range_politics(mock_patch_prefs, politics, client):
    response = client.patch(
        "/api/feeds/preferences/your-feed",
        json={"politics": politics},
    )

    assert response.status_code == 422
    mock_patch_prefs.assert_not_awaited()


@patch("app.lib.user_preferences.patch_user_feed_preferences")
@pytest.mark.parametrize("purpose", [-0.01, 1.01])
def test_patch_preferences_rejects_out_of_range_purpose(mock_patch_prefs, purpose, client):
    response = client.patch(
        "/api/feeds/preferences/your-feed",
        json={"purpose": purpose},
    )

    assert response.status_code == 422
    mock_patch_prefs.assert_not_awaited()


@patch("app.lib.user_preferences.delete_most_recent_seen_bucket")
@patch("app.lib.user_preferences.patch_user_feed_preferences")
def test_patch_preferences_succeeds_when_seen_cleanup_fails(
    mock_patch_prefs, mock_delete_seen, client
):
    mock_patch_prefs.return_value = FeedPreferencesDocument(freshness=4, purpose=0.65)
    mock_delete_seen.side_effect = RuntimeError("cleanup unavailable")

    response = client.patch(
        "/api/feeds/preferences/best-of-friends",
        json={"freshness": 4},
    )

    assert response.status_code == 200
    assert response.json() == {"freshness": 4, "purpose": 0.65}
    mock_delete_seen.assert_awaited_once()


@patch("app.lib.user_preferences.patch_user_feed_preferences")
def test_patch_preferences_rejects_out_of_range(mock_patch_prefs, client):
    response = client.patch(
        "/api/feeds/preferences/random",
        json={"freshness": 10},
    )
    assert response.status_code == 422
    mock_patch_prefs.assert_not_awaited()


@pytest.mark.parametrize(
    "weight_values",
    [
        {
            "following": 0.3,
            "network_likes": 0.2,
            "authors_topics": 0.25,
            "popular": 0.25,
        },
        {"following": 1.0, "network_likes": 0.0, "authors_topics": 0.0, "popular": 0.0},
        {"following": 0.0, "network_likes": 1.0, "authors_topics": 0.0, "popular": 0.0},
        {"following": 0.0, "network_likes": 0.0, "authors_topics": 1.0, "popular": 0.0},
        {"following": 0.0, "network_likes": 0.0, "authors_topics": 0.0, "popular": 1.0},
        {
            "following": 0.0,
            "network_likes": 0.0,
            "authors_topics": 0.0,
            "popular": 0.0,
            "llm": 1.0,
        },
    ],
)
@patch("app.lib.user_preferences.delete_most_recent_seen_bucket")
@patch("app.lib.user_preferences.patch_user_feed_preferences")
def test_patch_preferences_accepts_atomic_source_weights(
    mock_patch_prefs, mock_delete_seen, weight_values, client
):
    from ..documents import FeedPreferencesDocument, SourceWeightsDocument

    weights = SourceWeightsDocument(**weight_values)
    mock_patch_prefs.return_value = FeedPreferencesDocument(source_weights=weights)

    response = client.patch(
        "/api/feeds/preferences/your-feed",
        json={"source_weights": weights.model_dump()},
    )

    assert response.status_code == 200
    assert response.json() == {"source_weights": weights.model_dump()}
    assert mock_patch_prefs.await_args.args[3].source_weights == weights


@pytest.mark.parametrize(
    "weights",
    [
        {"following": 0.5, "authors_topics": 0.2},
        {"following": 0.5, "authors_topics": 0.2, "popular": 0.2},
        {"following": -0.1, "authors_topics": 0.4, "popular": 0.7},
        {"following": 0.0, "authors_topics": 1.1, "popular": -0.1},
    ],
)
@patch("app.lib.user_preferences.patch_user_feed_preferences")
def test_patch_preferences_rejects_invalid_source_weights(mock_patch_prefs, weights, client):
    response = client.patch(
        "/api/feeds/preferences/your-feed",
        json={"source_weights": weights},
    )
    assert response.status_code == 422
    mock_patch_prefs.assert_not_awaited()


@patch("app.lib.user_preferences.patch_user_feed_preferences")
def test_patch_preferences_rejects_unsupported_control(mock_patch_prefs, client):
    response = client.patch(
        "/api/feeds/preferences/random",
        json={"purpose": 0.8},
    )
    assert response.status_code == 422
    mock_patch_prefs.assert_not_awaited()


@pytest.mark.parametrize("body", [{}, {"freshness": None}, {"socialRadius": 3}])
@patch("app.lib.user_preferences.patch_user_feed_preferences")
def test_patch_preferences_rejects_invalid_body(mock_patch_prefs, body, client):
    response = client.patch(
        "/api/feeds/preferences/your-feed",
        json=body,
    )
    assert response.status_code == 422
    mock_patch_prefs.assert_not_awaited()


def test_patch_preferences_rejects_unknown_or_internal_feed(client):
    assert client.patch("/api/feeds/preferences/nope", json={"freshness": 2}).status_code == 404
    assert (
        client.patch("/api/feeds/preferences/cold-start", json={"freshness": 2}).status_code == 404
    )


# ---------------------------------------------------------------------------
# _at_uri_to_bsky_url
# ---------------------------------------------------------------------------


def test_at_uri_to_bsky_url():
    from .feed_transparency import _at_uri_to_bsky_url

    assert (
        _at_uri_to_bsky_url("at://did:plc:abc/app.bsky.feed.post/post1")
        == "https://bsky.app/profile/did:plc:abc/post/post1"
    )
    assert (
        _at_uri_to_bsky_url("at://did:plc:abc/app.bsky.feed.post/post1", "alice.bsky.social")
        == "https://bsky.app/profile/alice.bsky.social/post/post1"
    )
    assert _at_uri_to_bsky_url("at://did:plc:abc/app.bsky.feed.like/xyz") is None
    assert _at_uri_to_bsky_url("not-a-uri") is None


# ---------------------------------------------------------------------------
# GET /api/feeds/{request_id} — deduplication across newer snapshots
# ---------------------------------------------------------------------------


def _hydrated(uri: str, handle: str = "alice.bsky.social") -> dict:
    return {
        uri: {
            "author": {"handle": handle, "display_name": None, "avatar_url": None},
            "content": "",
            "created_at": None,
            "media": {
                "image_urls": [],
                "video_url": None,
                "video_thumbnail_url": None,
                "link_card_url": None,
                "link_card_title": None,
                "link_card_description": None,
                "labels": [],
            },
            "engagement": {"reply_count": 0, "repost_count": 0, "like_count": 0},
        }
    }


@patch("app.routers.feed_transparency.hydrate_posts")
@patch("app.routers.feed_transparency.get_feed_snapshot")
def test_get_feed_detail_preserves_items_seen_in_newer_snapshots(
    mock_get_snapshot, mock_hydrate, client
):
    uri1 = "at://did:plc:a/app.bsky.feed.post/p1"
    uri2 = "at://did:plc:b/app.bsky.feed.post/p2"
    doc = _snapshot_doc(
        items_meta=[
            PipelineItemMeta(
                at_uri=uri1,
                rank=1,
                rank_score=0.92,
                after_rank_position=1,
                generators=[GeneratorMeta(name="two_tower", score=0.85)],
                model_scores=[ModelScoreMeta(name="heavy_ranker", weight=1.0, score=0.92)],
            ),
            PipelineItemMeta(
                at_uri=uri2,
                rank=2,
                rank_score=0.88,
                after_rank_position=2,
                generators=[GeneratorMeta(name="popularity", score=0.80)],
                model_scores=[ModelScoreMeta(name="heavy_ranker", weight=1.0, score=0.88)],
            ),
        ],
        items=[uri1, uri2],
    )
    mock_get_snapshot.return_value = doc
    mock_hydrate.return_value = {**_hydrated(uri2, "bob.bsky.social")}

    response = client.get("/api/feeds/req-abc")
    data = response.json()

    assert response.status_code == 200
    assert len(data["items"]) == 1
    assert [item["at_uri"] for item in data["items"]] == [uri2]


@patch("app.routers.feed_transparency.hydrate_posts")
@patch("app.routers.feed_transparency.get_feed_snapshot")
def test_get_feed_detail_hides_unavailable_posts_but_preserves_valid_order(
    mock_get_snapshot, mock_hydrate, client
):
    unavailable = "at://did:plc:a/app.bsky.feed.post/deleted"
    first = "at://did:plc:b/app.bsky.feed.post/p1"
    second = "at://did:plc:c/app.bsky.feed.post/p2"
    mock_get_snapshot.return_value = _snapshot_doc(
        items=[unavailable, first, second],
        items_meta=[
            PipelineItemMeta(at_uri=unavailable),
            PipelineItemMeta(at_uri=first),
            PipelineItemMeta(at_uri=second),
        ],
    )
    mock_hydrate.return_value = {
        unavailable: {
            "author": {"handle": None, "display_name": None, "avatar_url": None},
            "content": None,
            "created_at": None,
            "media": {"image_urls": [], "labels": []},
            "engagement": {"reply_count": 0, "repost_count": 0, "like_count": 0},
        },
        **_hydrated(first, "first.bsky.social"),
        **_hydrated(second, "second.bsky.social"),
    }

    response = client.get("/api/feeds/req-abc")

    assert response.status_code == 200
    assert [item["at_uri"] for item in response.json()["items"]] == [first, second]
    assert response.json()["stored_item_count"] == 3
    assert response.json()["displayed_item_count"] == 2
    assert response.json()["publicly_filtered_count"] == 0
    assert response.json()["unavailable_count"] == 1


@patch("app.routers.feed_transparency.hydrate_posts")
@patch("app.routers.feed_transparency.get_feed_snapshot")
def test_get_feed_detail_filters_public_post_and_author_labels(
    mock_get_snapshot, mock_hydrate, client
):
    safe = "at://did:plc:a/app.bsky.feed.post/safe"
    labeled_post = "at://did:plc:b/app.bsky.feed.post/labeled"
    labeled_author = "at://did:plc:c/app.bsky.feed.post/author-labeled"
    mock_get_snapshot.return_value = _snapshot_doc(
        items=[safe, labeled_post, labeled_author],
        items_meta=[PipelineItemMeta(at_uri=uri) for uri in [safe, labeled_post, labeled_author]],
    )
    hydrated = {
        **_hydrated(safe, "safe.bsky.social"),
        **_hydrated(labeled_post, "post.bsky.social"),
        **_hydrated(labeled_author, "author.bsky.social"),
    }
    hydrated[safe]["moderation"] = {"post_labels": [], "author_labels": []}
    hydrated[labeled_post]["moderation"] = {"post_labels": ["graphic-media"], "author_labels": []}
    hydrated[labeled_author]["moderation"] = {"post_labels": [], "author_labels": ["porn"]}
    mock_hydrate.return_value = hydrated

    response = client.get("/api/feeds/req-abc")
    data = response.json()

    assert response.status_code == 200
    assert [item["at_uri"] for item in data["items"]] == [safe]
    assert data["stored_item_count"] == 3
    assert data["displayed_item_count"] == 1
    assert data["publicly_filtered_count"] == 2
    assert data["unavailable_count"] == 0


@patch("app.routers.feed_transparency.hydrate_posts")
@patch("app.routers.feed_transparency.get_feed_snapshot")
def test_get_feed_detail_returns_all_when_no_newer_snapshots(
    mock_get_snapshot, mock_hydrate, client
):
    uri1 = "at://did:plc:a/app.bsky.feed.post/p1"
    uri2 = "at://did:plc:b/app.bsky.feed.post/p2"
    doc = _snapshot_doc(
        items_meta=[
            PipelineItemMeta(
                at_uri=uri1,
                rank=1,
                rank_score=0.92,
                after_rank_position=1,
                generators=[GeneratorMeta(name="two_tower", score=0.85)],
                model_scores=[ModelScoreMeta(name="heavy_ranker", weight=1.0, score=0.92)],
            ),
            PipelineItemMeta(
                at_uri=uri2,
                rank=2,
                rank_score=0.88,
                after_rank_position=2,
                generators=[GeneratorMeta(name="popularity", score=0.80)],
                model_scores=[ModelScoreMeta(name="heavy_ranker", weight=1.0, score=0.88)],
            ),
        ],
        items=[uri1, uri2],
    )
    mock_get_snapshot.return_value = doc
    mock_hydrate.return_value = {**_hydrated(uri1), **_hydrated(uri2, "bob.bsky.social")}

    response = client.get("/api/feeds/req-abc")
    data = response.json()

    assert response.status_code == 200
    assert len(data["items"]) == 2


# ---------------------------------------------------------------------------
# GET /api/feeds/{request_id} — diverse pipeline metadata
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("has_hydration", [True, False])
def test_transparency_preserves_imputed_blend_contributions(has_hydration):
    from .feed_transparency import _build_items

    uri = "at://did:plc:author/app.bsky.feed.post/post1"
    snapshot = _snapshot_doc(items_meta=[PipelineItemMeta(
        at_uri=uri,
        rank_score=0.4,
        model_scores=[
            ModelScoreMeta(name="heavy_ranker", weight=1.0, score=0.6, raw_score=None),
            ModelScoreMeta(name="perspective", weight=1.0, score=0.2, raw_score=0.2),
        ],
    )])

    items, *_ = _build_items(
        snapshot,
        _hydrated(uri) if has_hydration else {},
        include_unavailable=True,
    )

    assert len(items) == 1
    assert items[0].rank_score == 0.4
    # The UI reconstructs the weighted blend from these effective scores,
    # including the heavy-ranker's median replacement.
    assert [score.model_dump() for score in items[0].model_scores] == [
        {"name": "heavy_ranker", "weight": 1.0, "score": 0.6},
        {"name": "perspective", "weight": 1.0, "score": 0.2},
    ]


@patch("app.routers.feed_transparency.hydrate_posts")
@patch("app.routers.feed_transparency.get_feed_snapshot")
def test_get_feed_detail_diverse_pipeline_metadata(mock_get_snapshot, mock_hydrate, client):
    uri = "at://did:plc:author/app.bsky.feed.post/post1"
    doc = _snapshot_doc(
        items_meta=[
            PipelineItemMeta(
                at_uri=uri,
                rank=1,
                rank_score=0.92,
                after_rank_position=1,
                generators=[
                    GeneratorMeta(name="two_tower", score=0.85),
                    GeneratorMeta(name="followed_users", score=0.70),
                    GeneratorMeta(name="popularity", score=0.60),
                ],
                model_scores=[
                    ModelScoreMeta(name="heavy_ranker", weight=1.0, score=0.92),
                    ModelScoreMeta(name="perspective", weight=1.0, score=0.425),
                ],
            )
        ],
        generator_legend=[
            GeneratorMeta(name="two_tower", weight=0.35),
            GeneratorMeta(name="followed_users", weight=0.35),
            GeneratorMeta(name="popularity", weight=0.3),
        ],
        ranker_model="heavy_ranker, perspective",
    )
    mock_get_snapshot.return_value = doc
    mock_hydrate.return_value = {
        uri: {
            "author": {"handle": "alice.bsky.social", "display_name": "Alice", "avatar_url": None},
            "content": "hello",
            "created_at": None,
            "media": {
                "image_urls": [],
                "video_url": None,
                "video_thumbnail_url": None,
                "link_card_url": None,
                "link_card_title": None,
                "link_card_description": None,
                "labels": [],
            },
            "engagement": {"reply_count": 0, "repost_count": 0, "like_count": 0},
        }
    }

    response = client.get("/api/feeds/req-abc")
    data = response.json()

    assert response.status_code == 200
    item = data["items"][0]

    gen_names = [g["name"] for g in item["generators"]]
    assert gen_names == ["two_tower", "followed_users", "popularity"]

    model_names = [m["name"] for m in item["model_scores"]]
    assert model_names == ["heavy_ranker", "perspective"]
    assert item["model_scores"][0]["weight"] == 1.0
    assert item["model_scores"][0]["score"] == 0.92
    assert item["model_scores"][1]["weight"] == 1.0
    assert item["model_scores"][1]["score"] == 0.425


# ---------------------------------------------------------------------------
# Presets (frontend#144)
# ---------------------------------------------------------------------------
#
# These run the real save and accept transactions against a small in-memory
# Firestore, so what is stored, cleared and reported is the code path users hit.

PRESET_USER_DOC = "test-user"
PRESET_PREVIEW_ID = "preset-preview"


class _FakeFirestore:
    """Just enough of AsyncClient for get_user, the save and the accept transactions."""

    def __init__(self) -> None:
        self.docs: dict[tuple[str, ...], dict] = {}

    def collection(self, name: str) -> _FakeCollection:
        return _FakeCollection(self, (name,))

    def transaction(self) -> _FakeTransaction:
        return _FakeTransaction()

    def write(self, path: tuple[str, ...], data: dict, merge: bool) -> None:
        import copy

        existing = self.docs.get(path)
        if not merge or existing is None:
            self.docs[path] = copy.deepcopy(data)
            return

        def deep_merge(target: dict, source: dict) -> None:
            for key, value in source.items():
                if isinstance(value, dict) and isinstance(target.get(key), dict):
                    deep_merge(target[key], value)
                else:
                    target[key] = copy.deepcopy(value)

        deep_merge(existing, data)

    def user_feed(self) -> dict:
        return self.docs[("users", PRESET_USER_DOC)]["feed_preferences"]["your-feed"]


class _FakeCollection:
    def __init__(self, db: _FakeFirestore, path: tuple[str, ...]) -> None:
        self.db, self.path = db, path

    def document(self, doc_id: str) -> _FakeRef:
        return _FakeRef(self.db, (*self.path, doc_id))


class _FakeRef:
    def __init__(self, db: _FakeFirestore, path: tuple[str, ...]) -> None:
        self.db, self.path = db, path

    def collection(self, name: str) -> _FakeCollection:
        return _FakeCollection(self.db, (*self.path, name))

    async def get(self, transaction=None) -> MagicMock:
        import copy

        data = self.db.docs.get(self.path)
        snapshot = MagicMock()
        snapshot.exists = data is not None
        snapshot.to_dict.return_value = copy.deepcopy(data)
        return snapshot

    async def delete(self) -> None:
        self.db.docs.pop(self.path, None)


class _FakeTransaction:
    def set(self, ref: _FakeRef, data: dict, merge: bool = False) -> None:
        ref.db.write(ref.path, data, merge)

    def delete(self, ref: _FakeRef) -> None:
        ref.db.docs.pop(ref.path, None)


def _preset_json(key: str = "calmer", **changes) -> dict:
    from ..feed_presets import preset_definition

    definition = preset_definition("your-feed", key)
    assert definition is not None
    return {**definition.model_dump(mode="json", exclude_none=True), **changes}


@pytest.fixture
def preset_db(client, monkeypatch) -> _FakeFirestore:
    db = _FakeFirestore()
    app.state.firestore = db
    monkeypatch.setattr("app.lib.firestore.async_transactional", lambda fn: fn)
    monkeypatch.setattr("app.lib.user_preferences.record_feed_settings_state", AsyncMock())
    return db


def _store_your_feed(db: _FakeFirestore, values: dict) -> None:
    db.docs[("users", PRESET_USER_DOC)] = {
        "user_did": "did:plc:test-user",
        "feed_preferences": {"your-feed": values},
    }


@pytest.fixture
def preset_preview(preset_db, monkeypatch) -> AsyncMock:
    """Generate a preview the way lib.feed_preview does, caching it in the fake Firestore."""
    from ..lib.feed_cache import FEED_CACHE_COLLECTION
    from ..lib.feed_generation_config import _configured_generation
    from ..lib.firestore import get_user

    async def generate(_request, user_did, feed_name, patch_doc):
        user = await get_user(preset_db, user_did)
        configured = _configured_generation(feed_name, user, preference_patch=patch_doc)
        now = datetime.now(UTC)
        preset_db.docs[(FEED_CACHE_COLLECTION, PRESET_PREVIEW_ID)] = FeedCacheDocument(
            items=[],
            user_did=user_did,
            feed_name=feed_name,
            generated_at=now,
            expires_at=now + timedelta(minutes=10),
            mode="preview",
            preference_patch=patch_doc,
            effective_preferences=configured.effective_preferences,
            preference_fingerprint=configured.preference_fingerprint,
        ).model_dump()
        return _snapshot_doc(request_id=PRESET_PREVIEW_ID, feed_name=feed_name)

    async def retrieve(key):
        data = preset_db.docs.get((FEED_CACHE_COLLECTION, key))
        return FeedCacheDocument.model_validate(data) if data is not None else None

    app.state.feed_cache = MagicMock(retrieve_document=AsyncMock(side_effect=retrieve))
    generate_mock = AsyncMock(side_effect=generate)
    monkeypatch.setattr("app.routers.feed_transparency.generate_feed_preview", generate_mock)
    return generate_mock


def test_preset_round_trips_preview_save_accept_and_get(client, preset_db, preset_preview):
    from ..lib.feed_cache import FEED_CACHE_COLLECTION

    picked = _preset_json(preset="calmer")

    created = client.post("/api/feeds/your-feed/preview", json=picked)
    assert created.status_code == 200
    cached = preset_db.docs[(FEED_CACHE_COLLECTION, PRESET_PREVIEW_ID)]
    assert cached["preference_patch"]["preset"] is None
    assert cached["effective_preferences"]["preset"] is None

    saved = client.patch("/api/feeds/preferences/your-feed", json=picked)
    assert saved.status_code == 200
    assert saved.json() == picked
    assert preset_db.user_feed()["preset"] == "calmer"

    accepted = client.post(
        f"/api/feeds/your-feed/previews/{PRESET_PREVIEW_ID}/accept",
        json={"preferences": picked, "displayed_item_uris": []},
    )
    assert accepted.status_code == 200
    assert accepted.json()["preferences"] == picked
    assert preset_db.user_feed()["preset"] == "calmer"

    read = client.get("/api/feeds/preferences")
    assert read.status_code == 200
    assert read.json()["feeds"]["your-feed"] == picked
    assert "preset" not in read.json()["feeds"]["random"]
    assert preset_db.user_feed()["preset"] == "calmer"


@pytest.mark.parametrize(
    "manual_change",
    [{"freshness": 5, "preset": None}, {"freshness": 5}],
    ids=["null", "older-client"],
)
def test_manual_change_clears_the_preset(client, preset_db, manual_change):
    _store_your_feed(preset_db, _preset_json(preset="calmer"))

    saved = client.patch("/api/feeds/preferences/your-feed", json=manual_change)

    assert saved.status_code == 200
    assert "preset" not in saved.json()
    assert saved.json()["freshness"] == 5
    assert "preset" in preset_db.user_feed() and preset_db.user_feed()["preset"] is None
    read = client.get("/api/feeds/preferences")
    assert "preset" not in read.json()["feeds"]["your-feed"]


def test_older_client_save_without_a_stored_preset_behaves_as_before(client, preset_db):
    saved = client.patch("/api/feeds/preferences/your-feed", json={"freshness": 4})
    read = client.get("/api/feeds/preferences")

    assert saved.status_code == 200
    assert "preset" not in saved.json()
    assert "preset" not in preset_db.user_feed()
    assert all("preset" not in feed for feed in read.json()["feeds"].values())


def test_non_matching_preset_is_stored_as_sent_but_not_reported(client, preset_db):
    saved = client.patch(
        "/api/feeds/preferences/your-feed", json=_preset_json(freshness=5, preset="calmer")
    )
    read = client.get("/api/feeds/preferences")

    assert saved.status_code == 200
    assert "preset" not in saved.json()
    assert "preset" not in read.json()["feeds"]["your-feed"]
    assert preset_db.user_feed()["preset"] == "calmer"


@pytest.mark.parametrize(
    ("stored", "expected"),
    [
        (_preset_json("people", preset="people"), "people"),
        (_preset_json("people", purpose=0.5 + 5e-7, preset="people"), "people"),
        (_preset_json("people", purpose=0.55, preset="people"), None),
        (_preset_json("people", preset="retired"), None),
    ],
    ids=["matching", "inside-tolerance", "changed", "retired-key"],
)
def test_get_preferences_reports_a_stored_preset_only_while_it_matches(
    client, preset_db, stored, expected
):
    _store_your_feed(preset_db, stored)

    read = client.get("/api/feeds/preferences")

    assert read.status_code == 200
    assert read.json()["feeds"]["your-feed"].get("preset") == expected
    assert preset_db.user_feed()["preset"] == stored["preset"]


def test_definition_change_hides_the_preset_for_earlier_pickers(client, preset_db, monkeypatch):
    from .. import feed_presets as presets_module

    _store_your_feed(preset_db, _preset_json(preset="calmer"))
    assert client.get("/api/feeds/preferences").json()["feeds"]["your-feed"]["preset"] == "calmer"

    retuned = FeedPreferencesDocument.model_validate(_preset_json(freshness=3))
    monkeypatch.setitem(
        presets_module._PRESETS,
        "your-feed",
        tuple(
            (key, retuned if key == "calmer" else bundle)
            for key, bundle in presets_module.feed_presets("your-feed")
        ),
    )

    read = client.get("/api/feeds/preferences")
    assert "preset" not in read.json()["feeds"]["your-feed"]
    assert preset_db.user_feed()["preset"] == "calmer"
    presets = client.get("/api/feeds/presets").json()["feeds"]["your-feed"]
    assert presets[0] == {"key": "calmer", "preferences": _preset_json(freshness=3)}


@pytest.mark.parametrize(
    ("feed_name", "body", "expected_status"),
    [
        ("your-feed", {"preset": "calmer"}, 422),
        ("your-feed", {"preset": None}, 422),
        ("your-feed", {"freshness": 2, "preset": "nope"}, 422),
        ("your-feed", {"freshness": 2, "preset": 3}, 422),
        ("random", {"freshness": 2, "preset": "calmer"}, 422),
        ("best-of-friends", {"freshness": 2, "preset": "balanced"}, 422),
        ("your-feed", {"freshness": 2, "preset": None}, 200),
        ("your-feed", {"freshness": 2, "preset": "calmer"}, 200),
        ("random", {"freshness": 2, "preset": None}, 200),
    ],
)
def test_patch_preferences_validates_preset(client, preset_db, feed_name, body, expected_status):
    response = client.patch(f"/api/feeds/preferences/{feed_name}", json=body)

    assert response.status_code == expected_status
    if expected_status == 422:
        assert ("users", PRESET_USER_DOC) not in preset_db.docs


def test_patch_preferences_preset_only_body_names_the_missing_control(client, preset_db):
    response = client.patch("/api/feeds/preferences/your-feed", json={"preset": "calmer"})

    assert response.json()["detail"] == "At least one control is required"


@pytest.mark.parametrize(
    ("feed_name", "body", "expected_status"),
    [
        ("your-feed", {"preset": "calmer"}, 200),
        ("your-feed", {"preset": None}, 200),
        ("your-feed", {"freshness": 2, "preset": "nope"}, 422),
        ("random", {"preset": "calmer"}, 422),
        ("random", {"preset": None}, 200),
    ],
)
@patch("app.routers.feed_transparency.generate_feed_preview", new_callable=AsyncMock)
def test_create_feed_preview_validates_preset_and_never_passes_it_on(
    mock_generate, client, feed_name, body, expected_status
):
    mock_generate.return_value = _snapshot_doc(request_id="preset-validation")

    response = client.post(f"/api/feeds/{feed_name}/preview", json=body)

    assert response.status_code == expected_status
    if expected_status == 200:
        patch_doc = mock_generate.await_args.args[3]
        assert patch_doc.preset is None
        assert "preset" not in patch_doc.model_fields_set
    else:
        mock_generate.assert_not_awaited()


@pytest.mark.parametrize(
    "preferences",
    [{"preset": "calmer"}, {"preset": None}, {"freshness": 2, "preset": "nope"}],
)
@patch("app.routers.feed_transparency.accept_feed_preview", new_callable=AsyncMock)
def test_accept_preview_validates_preset(mock_accept, client, preferences):
    response = client.post(
        "/api/feeds/your-feed/previews/any/accept",
        json={"preferences": preferences, "displayed_item_uris": []},
    )

    assert response.status_code == 422
    mock_accept.assert_not_awaited()


@patch("app.routers.feed_transparency.accept_feed_preview", new_callable=AsyncMock)
def test_accept_preview_strips_preset_so_it_cannot_cause_a_conflict(mock_accept, client):
    snapshot = _snapshot_doc(request_id="preview-preset")
    app.state.feed_cache = MagicMock(
        retrieve_document=AsyncMock(
            return_value=FeedCacheDocument(
                items=snapshot.items,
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
        "/api/feeds/your-feed/previews/preview-preset/accept",
        json={"preferences": {"freshness": 2, "preset": "calmer"}, "displayed_item_uris": []},
    )

    assert response.status_code == 200
    assert mock_accept.await_args.args[4] == FeedPreferencesDocument(freshness=2)
    assert "preset" not in mock_accept.await_args.args[4].model_fields_set
    assert "preset" not in response.json()["preferences"]


def test_get_presets_returns_the_four_definitions_in_display_order(client):
    with patch(
        "app.routers.feed_transparency.get_feed_snapshot", new_callable=AsyncMock
    ) as load_detail:
        response = client.get("/api/feeds/presets")

    assert response.status_code == 200
    assert response.headers["cache-control"] == "private, no-store"
    assert response.json() == {
        "feeds": {
            "your-feed": [
                {"key": key, "preferences": _preset_json(key)}
                for key in ("calmer", "people", "ideas", "balanced")
            ]
        }
    }
    load_detail.assert_not_awaited()


def test_get_presets_requires_sign_in(client):
    from ..lib.firebase_auth import verify_firebase_auth

    app.dependency_overrides.pop(verify_firebase_auth, None)

    response = client.get("/api/feeds/presets")

    assert response.status_code == 401
