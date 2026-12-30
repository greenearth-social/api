"""Tests for GET /api/feeds and the settings visit."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient

from ...documents import GeneratorDiagnostic, PipelineItemMeta
from ...main import app
from .support import _snapshot_doc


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
    from ...lib.firebase_auth import verify_firebase_auth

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
