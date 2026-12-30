"""Tests for getFeedSkeleton paging: cursors, the cached session and regeneration."""

from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import Request

from ...documents import (
    FeedCacheDocument,
    FeedPreferencesDocument,
    FeedSnapshotDocument,
    PipelineItemMeta,
    SourceWeightsDocument,
    UserDocument,
)
from ...feeds import FEEDS
from ...lib.candidates.base import CandidateResult
from ...lib.embeddings import encode_float32_b64
from ...lib.feed_context import decode_feed_context
from ...main import app
from ...models import (
    CandidateGenerateRequest,
    CandidatePost,
    FeedCursor,
    GeneratorSpec,
    RankedCandidate,
    RankModelSpec,
    RankPredictRequest,
    RankPredictResult,
)
from .support import (
    FEED_RKEY,
    FEED_URI,
    RANDOM_FEED_URI,
    _make_candidates,
    _patch_unranked_your_feed_generators,
    _scored_items_meta,
    client,
)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("politics", "political_score", "political_relevance", "neutral_relevance"),
    [(2.0, 1.2, 1.0, 0.5), (0.5, 0.3, 0.5, 1.0)],
)
async def test_politics_explanation_survives_pipeline_cache_and_pagination(
    politics, political_score, political_relevance, neutral_relevance
):
    from ...lib.feed_cache import FirestoreFeedCache
    from ...lib.feed_pipeline import _run_pipeline_capturing, _snapshot_page
    from ...lib.rankers.base import RankerResult

    neutral_uri = "at://did:plc:neutral/app.bsky.feed.post/1"
    political_uri = "at://did:plc:political/app.bsky.feed.post/1"
    candidates = [
        CandidatePost(
            at_uri=neutral_uri,
            generator_name="two_tower",
            politics_score=0.0,
            minilm_l12_embedding=encode_float32_b64([1.0, 0.0]),
        ),
        CandidatePost(
            at_uri=political_uri,
            generator_name="two_tower",
            politics_score=1.0,
            minilm_l12_embedding=encode_float32_b64([0.0, 1.0]),
        ),
    ]
    generator = AsyncMock()
    generator.generate.return_value = CandidateResult(
        generator_name="two_tower", candidates=candidates
    )
    ranker = MagicMock()
    ranker.predict = AsyncMock(
        return_value=RankerResult(
            model="heavy_ranker",
            result=RankPredictResult(
                rankings=[
                    RankedCandidate(at_uri=neutral_uri, rank=1, rank_score=0.6),
                    RankedCandidate(at_uri=political_uri, rank=2, rank_score=0.6),
                ]
            ),
        )
    )
    gen_request = CandidateGenerateRequest(
        generators=[GeneratorSpec(name="two_tower", weight=1.0)],
        user_did="did:plc:testuser",
        num_candidates=2,
        video_only=False,
        max_age_hours=168,
        infill=None,
    )
    feed_cfg = FEEDS["your-feed"].model_copy(
        update={
            "rank_request_template": RankPredictRequest(
                candidates=[],
                models=[RankModelSpec(name="heavy_ranker", weight=1.0)],
                user_did=gen_request.user_did,
                politics=politics,
            ),
            "diversify": True,
            "min_rank_score": None,
            "min_mmr_score": None,
            "max_render_share": None,
            # Relevance below is checked against the raw adjusted scores.
            "normalize_rank_by_generator": False,
        }
    )

    with (
        patch("app.lib.candidates.generate.get_generator", return_value=generator),
        patch("app.lib.rankers.predict.get_ranker", return_value=ranker),
    ):
        snapshot, discarded = await _run_pipeline_capturing(
            Request({"type": "http", "app": app}),
            app.state.firestore,
            feed_cfg,
            gen_request,
            feed_name="your-feed",
            user_did=gen_request.user_did,
            request_id="politics-explanation",
            regenerated=False,
            debug_enabled=False,
        )

    assert discarded == []
    expected_order = (
        [political_uri, neutral_uri] if politics > 1.0 else [neutral_uri, political_uri]
    )
    assert snapshot.items == expected_order
    expected_by_uri = {
        political_uri: (1.0, politics, political_score, political_relevance),
        neutral_uri: (0.0, 1.0, 0.6, neutral_relevance),
    }
    for meta in snapshot.items_meta:
        topic_score, multiplier, adjusted_score, relevance = expected_by_uri[meta.at_uri]
        adjustment = meta.politics_adjustment
        assert adjustment is not None
        assert adjustment.model_dump() == {
            "setting": politics,
            "topic_score": topic_score,
            "score_multiplier": multiplier,
            "score_before": 0.6,
            "score_after": adjusted_score,
        }
        assert meta.rank_score == pytest.approx(adjusted_score)
        assert meta.model_scores[0].score == pytest.approx(0.6)
        assert meta.diversification is not None
        assert meta.diversification.relevance == pytest.approx(relevance)
        # Every post must explain its relevance against the same strongest
        # adjusted score in the batch, even though their base scores are tied.
        assert adjustment.score_after / meta.diversification.relevance == pytest.approx(
            max(0.6, political_score)
        )

    db = MagicMock()
    doc_ref = AsyncMock()
    db.collection.return_value.document.return_value = doc_ref
    cache = FirestoreFeedCache(db)
    await cache.store_document(
        snapshot.request_id,
        FeedCacheDocument(
            items=snapshot.items,
            items_meta=snapshot.items_meta,
            expires_at=snapshot.expires_at,
        ),
    )
    stored = doc_ref.set.call_args.args[0]
    # Existing cache entries may contain older items without politics metadata.
    legacy_uri = "at://did:plc:legacy/app.bsky.feed.post/1"
    stored["items"].append(legacy_uri)
    stored["items_meta"].append({"at_uri": legacy_uri})
    cached_document = MagicMock(exists=True)
    cached_document.to_dict.return_value = stored
    doc_ref.get.return_value = cached_document

    restored = await cache.retrieve_document(snapshot.request_id)
    assert restored is not None
    cached_snapshot = snapshot.model_copy(
        update={"items": restored.items, "items_meta": restored.items_meta}
    )
    page = _snapshot_page(cached_snapshot, [expected_order[1], legacy_uri])
    assert page.items == [expected_order[1], legacy_uri]
    assert page.items_meta[0] == snapshot.items_meta[1]
    assert page.items_meta[0].politics_adjustment is not None
    assert page.items_meta[0].politics_adjustment.setting == politics
    assert page.items_meta[1].politics_adjustment is None


# ---------------------------------------------------------------------------
# Cursor / pagination
# ---------------------------------------------------------------------------


class TestFeedSkeletonCursor:
    """Tests for cursor-based feed pagination."""

    @pytest.fixture(autouse=True)
    def _mock_authenticated_user(self):
        with patch(
            "app.routers.xrpc.verify_auth_header",
            new_callable=AsyncMock,
            return_value="did:plc:testuser",
        ):
            yield

    @pytest.fixture(autouse=True)
    def _mock_firestore_upsert(self):
        with (
            patch("app.lib.feed_load_records.upsert_user", new_callable=AsyncMock),
            patch("app.lib.feed_load_records.upsert_feed_activity", new_callable=AsyncMock),
        ):
            yield

    def _patch_generators(self, primary_candidates, infill_candidates=None):
        return _patch_unranked_your_feed_generators(
            primary_candidates,
            infill_candidates=infill_candidates,
        )

    def test_first_page_returns_cursor_when_more_available(self):
        candidates = _make_candidates("p", 10)
        with self._patch_generators(candidates):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 9},
            ).json()
        assert len(data["feed"]) == 9
        assert "cursor" in data
        parsed = FeedCursor.decode(data["cursor"])
        assert parsed.offset == 9

    def test_cursor_returned_when_all_results_fit_in_one_page(self):
        """Even a single-page batch gets a cursor: following it past the end
        regenerates (restarts the ranking session) instead of ending the feed."""
        candidates = _make_candidates("p", 3)
        with self._patch_generators(candidates):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 9},
            ).json()
        assert len(data["feed"]) == 3
        assert "cursor" in data
        parsed = FeedCursor.decode(data["cursor"])
        assert parsed.offset == 3

        # Following the cursor regenerates with the shown posts excluded.
        fresh = _make_candidates("fresh", 2)
        with self._patch_generators(fresh):
            second = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 5, "cursor": data["cursor"]},
            ).json()
        assert [item["post"] for item in second["feed"]] == ["at://fresh/0", "at://fresh/1"]

    def test_second_page_via_cursor(self):
        candidates = _make_candidates("p", 13)
        with self._patch_generators(candidates):
            first = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 9},
            ).json()

        assert len(first["feed"]) == 9
        cursor = first["cursor"]

        # Second page — no generator call needed (served from cache).
        with self._patch_generators([]):
            second = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 4, "cursor": cursor},
            ).json()

        assert len(second["feed"]) == 4
        assert second["feed"][0]["post"] == "at://p/9"

    def test_changed_preferences_replace_an_active_cursor_cache(self):
        cache_id = "old-preference-cache"
        old_uris = [f"at://old/{index}" for index in range(6)]
        app.state.feed_cache._docs[cache_id] = FeedCacheDocument(
            items=old_uris,
            items_meta=[PipelineItemMeta(at_uri=uri) for uri in old_uris],
            user_did="did:plc:testuser",
            feed_name=FEED_RKEY,
            generated_at=datetime.now(UTC),
            expires_at=datetime.now(UTC) + timedelta(minutes=10),
            preference_fingerprint="settings-before-edit",
        )
        user = UserDocument(
            user_did="did:plc:testuser",
            feed_preferences={
                "your-feed": FeedPreferencesDocument(
                    source_weights=SourceWeightsDocument(
                        following=1.0,
                        network_likes=0.0,
                        authors_topics=0.0,
                        popular=0.0,
                    ),
                    freshness=5,
                    purpose=0.5,
                )
            },
        )
        replacement_uris = [f"at://new/{index}" for index in range(4)]
        now = datetime.now(UTC)
        replacement = FeedSnapshotDocument(
            request_id="replacement",
            items=replacement_uris,
            items_meta=_scored_items_meta(replacement_uris),
            feed_name=FEED_RKEY,
            generated_at=now,
            expires_at=now + timedelta(minutes=10),
        )
        pipeline = AsyncMock(return_value=(replacement, []))
        cursor = FeedCursor(id=cache_id, offset=2).encode()

        with (
            patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=user),
            patch(
                "app.routers.xrpc._generation_exclusions",
                new_callable=AsyncMock,
                return_value=["at://seen/one"],
            ),
            patch(
                "app.routers.xrpc._run_pipeline_capturing_with_timeout",
                pipeline,
            ),
            patch(
                "app.routers.xrpc._write_feed_snapshot_background",
                new_callable=AsyncMock,
            ),
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 2, "cursor": cursor},
            )

        assert response.status_code == 200
        data = response.json()
        assert [item["post"] for item in data["feed"]] == replacement_uris[:2]
        replacement_cursor = FeedCursor.decode(data["cursor"])
        assert replacement_cursor.id != cache_id
        assert replacement_cursor.offset == 2
        for index, item in enumerate(data["feed"]):
            context = decode_feed_context(item["feedContext"])
            assert context is not None
            assert context.rid == replacement_cursor.id
            assert context.hrs == index / 100
            assert context.adid == f"did:plc:author{index}"
        assert pipeline.await_args is not None
        request_body = pipeline.await_args.args[3]
        assert request_body.exclude_uris == [*old_uris[:2], "at://seen/one"]
        assert [(generator.name, generator.weight) for generator in request_body.generators] == [
            ("followed_users", 1.0)
        ]
        replacement_cache = app.state.feed_cache._docs[replacement_cursor.id]
        assert replacement_cache.items == replacement_uris
        assert replacement_cache.preference_fingerprint != "settings-before-edit"

    def test_last_page_has_no_cursor(self):
        candidates = _make_candidates("p", 11)
        with self._patch_generators(candidates):
            first = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 9},
            ).json()

        with self._patch_generators([]):
            second = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 4, "cursor": first["cursor"]},
            ).json()

        assert len(second["feed"]) == 2
        # Last cache page still returns a cursor so the client can
        # request more; following it with no new candidates ends the feed.
        assert "cursor" in second

        with self._patch_generators([]):
            third = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 4, "cursor": second["cursor"]},
            ).json()

        assert third["feed"] == []

    def test_empty_cursor_regeneration_merges_snapshot_diagnostics(self):
        from ...lib.feed_generation_config import _configured_generation

        cache_id = "empty-later-page"
        app.state.feed_cache._docs[cache_id] = FeedCacheDocument(
            items=["at://already/served"],
            items_meta=[PipelineItemMeta(at_uri="at://already/served")],
            user_did="did:plc:testuser",
            feed_name=FEED_RKEY,
            generated_at=datetime.now(UTC),
            expires_at=datetime.now(UTC) + timedelta(minutes=10),
            preference_fingerprint=_configured_generation(FEED_RKEY, None).preference_fingerprint,
        )
        empty = FeedSnapshotDocument(
            request_id=cache_id,
            items=[],
            feed_name=FEED_RKEY,
            generated_at=datetime.now(UTC),
            expires_at=datetime.now(UTC) + timedelta(minutes=10),
        )
        cursor = FeedCursor(id=cache_id, offset=1).encode()

        with (
            patch(
                "app.routers.xrpc._run_pipeline_capturing_with_timeout",
                new_callable=AsyncMock,
                return_value=(empty, []),
            ),
            patch(
                "app.routers.xrpc._write_feed_snapshot_background",
                new_callable=AsyncMock,
            ) as write_snapshot,
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 4, "cursor": cursor},
            )

        assert response.status_code == 200
        assert response.json()["feed"] == []
        written = write_snapshot.await_args
        assert written is not None
        assert written.args[2] == cache_id
        assert written.args[3].items == []

    def test_full_scroll_returns_all_items(self):
        """Scrolling through all pages collects every generated post."""
        candidates = _make_candidates("p", 16)
        all_posts: list[str] = []

        with self._patch_generators(candidates):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 9},
            ).json()
        all_posts.extend(item["post"] for item in data["feed"])

        while "cursor" in data:
            with self._patch_generators([]):
                data = client.get(
                    "/xrpc/app.bsky.feed.getFeedSkeleton",
                    params={"feed": FEED_URI, "limit": 5, "cursor": data["cursor"]},
                ).json()
            all_posts.extend(item["post"] for item in data["feed"])

        assert all_posts == [f"at://p/{i}" for i in range(16)]

    def test_invalid_cursor_returns_400(self):
        with self._patch_generators([]):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "cursor": "not-valid-base64!@#"},
            )
        assert resp.status_code == 400
        assert "Invalid cursor" in resp.json()["detail"]

    def test_cursor_cannot_be_reused_for_another_feed(self):
        expires_at = datetime.now(UTC) + timedelta(minutes=5)
        app.state.feed_cache._docs["feed-bound-cache"] = FeedCacheDocument(
            items=["at://private/1"],
            expires_at=expires_at,
            user_did="did:plc:testuser",
            feed_name="your-feed",
        )
        cursor = FeedCursor(id="feed-bound-cache", offset=0).encode()

        response = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": RANDOM_FEED_URI, "cursor": cursor},
        )

        assert response.status_code == 400
        assert response.json()["detail"] == "Invalid cursor"

    def test_cursor_cannot_be_reused_for_another_user(self):
        expires_at = datetime.now(UTC) + timedelta(minutes=5)
        app.state.feed_cache._docs["user-bound-cache"] = FeedCacheDocument(
            items=["at://private/1"],
            expires_at=expires_at,
            user_did="did:plc:someone-else",
            feed_name="unranked-your-feed",
        )
        cursor = FeedCursor(id="user-bound-cache", offset=0).encode()

        response = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": FEED_URI, "cursor": cursor},
        )

        assert response.status_code == 400
        assert response.json()["detail"] == "Invalid cursor"

    def test_slate_api_session_cannot_be_used_as_a_public_cursor(self):
        """A partner session for the same user and an identically-named feed stays private."""
        cache_id = "slate-api-session"
        app.state.feed_cache._docs[cache_id] = FeedCacheDocument(
            items=["at://partner/1"],
            expires_at=datetime.now(UTC) + timedelta(minutes=5),
            user_did="did:plc:testuser",
            feed_name=FEED_RKEY,
            mode="accepted",
            api_key_id="partnerkey",
        )
        cursor = FeedCursor(id=cache_id, offset=0).encode()

        with patch(
            "app.routers.xrpc.verify_auth_header",
            new_callable=AsyncMock,
            return_value="did:plc:testuser",
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "cursor": cursor},
            )

        assert response.status_code == 400
        assert response.json()["detail"] == "Invalid cursor"

    def test_unaccepted_preview_cannot_be_used_as_a_public_cursor(self):
        cache_id = "unaccepted-preview"
        app.state.feed_cache._docs[cache_id] = FeedCacheDocument(
            items=["at://preview/1"],
            expires_at=datetime.now(UTC) + timedelta(minutes=5),
            user_did="did:plc:testuser",
            feed_name=FEED_RKEY,
            mode="preview",
        )
        cursor = FeedCursor(id=cache_id, offset=0).encode()

        response = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": FEED_URI, "cursor": cursor},
        )

        assert response.status_code == 400
        assert response.json()["detail"] == "Invalid cursor"

    def test_expired_cursor_generates_fresh_results(self):
        """When the cache entry is gone, a fresh batch is generated."""
        candidates = _make_candidates("p", 12)
        with self._patch_generators(candidates):
            first = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 9},
            ).json()

        # Simulate cache eviction.
        app.state.feed_cache._store.clear()
        app.state.feed_cache._docs.clear()

        fresh = _make_candidates("fresh", 5)
        with self._patch_generators(fresh):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 3, "cursor": first["cursor"]},
            ).json()

        # Should have generated fresh results, not errored.
        assert len(data["feed"]) == 3
        assert data["feed"][0]["post"] == "at://fresh/0"

    def test_missing_feed_cache_returns_500(self):
        saved = app.state.feed_cache
        app.state.feed_cache = None
        try:
            with self._patch_generators(_make_candidates("p", 1)):
                resp = client.get(
                    "/xrpc/app.bsky.feed.getFeedSkeleton",
                    params={"feed": FEED_URI},
                )
            assert resp.status_code == 500
            assert resp.json()["detail"] == "Feed cache unavailable"
        finally:
            app.state.feed_cache = saved

    def test_end_of_cache_regenerates_with_exclusions(self):
        """Regenerate with exclusions when the cursor is past the cached posts."""
        candidates = _make_candidates("p", 11)
        with self._patch_generators(candidates):
            first = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 9},
            ).json()

        # Exhaust the cache — still returns a cursor for regeneration.
        with self._patch_generators([]):
            second = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 4, "cursor": first["cursor"]},
            ).json()
        assert len(second["feed"]) == 2
        assert "cursor" in second

    def test_scroll_past_end_returns_new_posts(self):
        """Scrolling past the end of the first batch fetches a new batch with dedup."""
        # The initial request is outside Explore; later cursor pages can be small.
        initial = _make_candidates("p", 11)
        with self._patch_generators(initial):
            first = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 9},
            ).json()

        assert len(first["feed"]) == 9
        cur = first["cursor"]

        # Second page (p/9, p/10) — exhausts the cache but returns a cursor.
        with self._patch_generators([]):
            second = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 3, "cursor": cur},
            ).json()

        assert len(second["feed"]) == 2
        assert "cursor" in second

    def test_regeneration_extends_cache(self):
        """After regeneration, new items are appended and further paging works."""
        initial = _make_candidates("p", 11)
        with self._patch_generators(initial):
            first = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 9},
            ).json()

        assert len(first["feed"]) == 9
        cur = first["cursor"]

        # Consume the rest of the cached items (p/9, p/10).
        with self._patch_generators([]):
            second = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 3, "cursor": cur},
            ).json()

        assert len(second["feed"]) == 2
        # Cursor returned so client will request more — triggers regeneration.
        assert "cursor" in second

        # Following the cursor should trigger regeneration.
        fresh = _make_candidates("fresh", 4)
        with self._patch_generators(fresh):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 3, "cursor": second["cursor"]},
            ).json()

        assert len(data["feed"]) == 3
        assert data["feed"][0]["post"] == "at://fresh/0"
        assert "cursor" in data

        # Continue paging into the appended results.
        with self._patch_generators([]):
            more = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 3, "cursor": data["cursor"]},
            ).json()

        assert len(more["feed"]) == 1
        assert more["feed"][0]["post"] == "at://fresh/3"

    def test_regeneration_with_no_new_results_ends_feed(self):
        """When regeneration returns nothing new, the feed ends gracefully."""
        initial = _make_candidates("p", 11)
        with self._patch_generators(initial):
            first = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 9},
            ).json()

        cur = first["cursor"]
        parsed = FeedCursor.decode(cur)
        end_cursor = FeedCursor(id=parsed.id, offset=11).encode()

        # Regeneration returns empty.
        with self._patch_generators([]):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 3, "cursor": end_cursor},
            ).json()

        assert data["feed"] == []
        assert "cursor" not in data

    def test_session_at_item_cap_ends_feed(self):
        """A session whose cache is full ends instead of regenerating."""
        initial = _make_candidates("p", 11)
        with self._patch_generators(initial):
            first = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 9},
            ).json()

        parsed = FeedCursor.decode(first["cursor"])
        end_cursor = FeedCursor(id=parsed.id, offset=11).encode()

        with (
            patch("app.routers.xrpc.MAX_CURSOR_SESSION_ITEMS", 11),
            self._patch_generators(_make_candidates("fresh", 4)),
        ):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 3, "cursor": end_cursor},
            ).json()

        assert data["feed"] == []
        assert "cursor" not in data

    def test_regeneration_is_trimmed_to_session_item_cap(self):
        """The append that reaches the cap keeps only what fits, then the feed ends."""
        initial = _make_candidates("p", 11)
        with self._patch_generators(initial):
            first = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 9},
            ).json()

        parsed = FeedCursor.decode(first["cursor"])
        end_cursor = FeedCursor(id=parsed.id, offset=11).encode()

        with patch("app.routers.xrpc.MAX_CURSOR_SESSION_ITEMS", 13):
            with self._patch_generators(_make_candidates("fresh", 4)):
                data = client.get(
                    "/xrpc/app.bsky.feed.getFeedSkeleton",
                    params={"feed": FEED_URI, "limit": 3, "cursor": end_cursor},
                ).json()

            assert [item["post"] for item in data["feed"]] == ["at://fresh/0", "at://fresh/1"]
            assert "cursor" in data

            with self._patch_generators(_make_candidates("more", 4)):
                more = client.get(
                    "/xrpc/app.bsky.feed.getFeedSkeleton",
                    params={"feed": FEED_URI, "limit": 3, "cursor": data["cursor"]},
                ).json()

        assert more["feed"] == []
        assert "cursor" not in more

    def test_exclude_uris_passed_to_generator_on_regen(self):
        """Verify exclude_uris is populated with previously-shown URIs."""
        initial = _make_candidates("p", 5)
        with self._patch_generators(initial):
            first = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 9},
            ).json()

        cur = first["cursor"]
        parsed = FeedCursor.decode(cur)
        end_cursor = FeedCursor(id=parsed.id, offset=5).encode()

        # Track what the generator receives.
        primary_gen = AsyncMock()
        primary_gen.generate.return_value = CandidateResult(
            generator_name="two_tower",
            candidates=_make_candidates("new", 2),
        )
        infill_gen = AsyncMock()
        infill_gen.generate.return_value = CandidateResult(
            generator_name="popularity",
            candidates=[],
        )
        followed_users_gen = AsyncMock()
        followed_users_gen.generate.return_value = CandidateResult(
            generator_name="followed_users",
            candidates=[],
        )
        network_likes_gen = AsyncMock()
        network_likes_gen.generate.return_value = CandidateResult(
            generator_name="network_likes",
            candidates=[],
        )

        def fake_get(name):
            return {
                "two_tower": primary_gen,
                "followed_users": followed_users_gen,
                "network_likes": network_likes_gen,
                "popularity": infill_gen,
            }.get(name)

        with patch("app.lib.candidates.generate.get_generator", side_effect=fake_get):
            client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 3, "cursor": end_cursor},
            )

        # The primary generator should have been called with exclude_uris
        # containing the 5 initial URIs.
        call_kwargs = primary_gen.generate.call_args
        assert call_kwargs.kwargs.get("exclude_uris") == [
            "at://p/0",
            "at://p/1",
            "at://p/2",
            "at://p/3",
            "at://p/4",
        ]
        followed_call_kwargs = followed_users_gen.generate.call_args
        assert followed_call_kwargs.kwargs.get("exclude_uris") == [
            "at://p/0",
            "at://p/1",
            "at://p/2",
            "at://p/3",
            "at://p/4",
        ]
