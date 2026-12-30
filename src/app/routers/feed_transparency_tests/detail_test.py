"""Tests for GET /api/feeds/{request_id}."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from ...documents import (
    FeedCacheDocument,
    GeneratorMeta,
    ModelScoreMeta,
    PipelineItemMeta,
    PoliticsAdjustmentMeta,
)
from ...main import app
from .support import _hydrated, _snapshot_doc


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


@patch("app.routers.feed_transparency.get_feed_snapshot", new_callable=AsyncMock)
@patch("app.lib.post_hydration.get_cached_hydrated_posts", new_callable=AsyncMock)
def test_detail_rechecks_blocks_for_each_viewer_on_cache_hits(
    mock_cached, mock_snapshot, client, block_statuses
):
    from ...lib.firebase_auth import verify_firebase_auth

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
# _at_uri_to_bsky_url
# ---------------------------------------------------------------------------


def test_at_uri_to_bsky_url():
    from ..feed_transparency import _at_uri_to_bsky_url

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
    from ..feed_transparency import _build_items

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
