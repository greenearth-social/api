"""Tests for ranked feeds and slate cutoffs through getFeedSkeleton."""

import asyncio
from unittest.mock import AsyncMock, patch

import pytest
from fastapi.testclient import TestClient

from ...documents import FeedPreferencesDocument, UserDocument
from ...feeds import FEEDS
from ...lib.candidates.base import CandidateResult
from ...main import app
from ...models import CandidatePost, FeedCursor, RankedCandidate, RankPredictResult
from .support import (
    BEST_OF_FRIENDS_FEED_URI,
    RANKED_FEED_URI,
    TEST_EMBEDDING,
    _make_candidates,
    client,
)

# ---------------------------------------------------------------------------
# Ranked feed
# ---------------------------------------------------------------------------


class TestRankedFeed:
    """Tests for feeds with a rank_request_template wired in."""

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

    @pytest.fixture(autouse=True)
    def _clear_pinned_post(self, monkeypatch):
        """Isolate ranking tests from the pinned post — that's tested in TestPinnedPost."""
        monkeypatch.setattr(FEEDS["your-feed"], "pinned_post_uri", None)

    @pytest.fixture(autouse=True)
    def _disable_slate_cutoffs(self, monkeypatch):
        """Isolate ranking tests from the slate cutoffs — tested in TestSlateCutoffs."""
        monkeypatch.setattr(FEEDS["your-feed"], "max_render_share", None)
        monkeypatch.setattr(FEEDS["your-feed"], "min_rank_score", None)
        monkeypatch.setattr(FEEDS["your-feed"], "min_mmr_score", None)

    def _patch_generators(self, candidates):
        primary_gen = AsyncMock()
        primary_gen.generate.return_value = CandidateResult(
            generator_name="two_tower", candidates=candidates
        )
        followed_gen = AsyncMock()
        followed_gen.generate.return_value = CandidateResult(
            generator_name="followed_users", candidates=[]
        )
        network_likes_gen = AsyncMock()
        network_likes_gen.generate.return_value = CandidateResult(
            generator_name="network_likes", candidates=[]
        )
        infill_gen = AsyncMock()
        infill_gen.generate.return_value = CandidateResult(
            generator_name="popularity", candidates=[]
        )

        def fake_get(name):
            return {
                "two_tower": primary_gen,
                "followed_users": followed_gen,
                "network_likes": network_likes_gen,
                "popularity": infill_gen,
            }.get(name)

        return patch("app.lib.candidates.generate.get_generator", side_effect=fake_get)

    def test_ranking_applied_to_candidates(self):
        """When ranking succeeds, posts are returned in ranked order."""
        candidates = _make_candidates("p", 3, with_embedding=True)
        # Ranker reverses the order: p/2, p/1, p/0
        reversed_rankings = [
            RankedCandidate(at_uri=f"at://p/{i}", rank=r + 1, rank_score=float(3 - r))
            for r, i in enumerate([2, 1, 0])
        ]
        rank_result = RankPredictResult(rankings=reversed_rankings)

        with (
            self._patch_generators(candidates),
            patch(
                "app.lib.slate_pipeline.run_predict",
                new_callable=AsyncMock,
                return_value=rank_result,
            ),
        ):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI},
            ).json()

        posts = [item["post"] for item in data["feed"]]
        assert posts == ["at://p/2", "at://p/1", "at://p/0"]

    def test_user_politics_preference_is_passed_to_ranker(self):
        candidates = [
            CandidatePost(
                at_uri="at://p/0",
                minilm_l12_embedding=TEST_EMBEDDING,
                politics_score=0.8,
                generator_name="two_tower",
            )
        ]
        user = UserDocument(
            user_did="did:plc:testuser",
            feed_preferences={
                "your-feed": FeedPreferencesDocument(politics=1.75),
            },
        )
        rank_result = RankPredictResult(
            rankings=[RankedCandidate(at_uri="at://p/0", rank=1, rank_score=1.0)]
        )

        with (
            self._patch_generators(candidates),
            patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=user),
            patch(
                "app.lib.slate_pipeline.run_predict",
                new_callable=AsyncMock,
                return_value=rank_result,
            ) as mock_run,
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI},
            )

        assert response.status_code == 200
        assert mock_run.await_args is not None
        rank_request = mock_run.await_args.args[0]
        assert rank_request.politics == 1.75
        assert rank_request.candidates[0].politics_score == 0.8

    def test_hydrates_lightweight_candidates_before_ranking(self):
        """Embedding-free generated candidates are hydrated before ranking."""
        candidates = _make_candidates("p", 1)
        rank_result = RankPredictResult(
            rankings=[
                RankedCandidate(at_uri="at://p/0", rank=1, rank_score=1.0),
            ]
        )

        with (
            self._patch_generators(candidates),
            patch(
                "app.lib.candidates.generate.fetch_post_embeddings_and_politics_scores",
                new_callable=AsyncMock,
                return_value=[("at://p/0", [1.0, 0.0, 0.0], 0.75)],
            ) as mock_fetch,
            patch(
                "app.lib.slate_pipeline.run_predict",
                new_callable=AsyncMock,
                return_value=rank_result,
            ) as mock_run,
        ):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI},
            ).json()

        mock_fetch.assert_awaited_once()
        assert mock_fetch.await_args
        assert mock_run.await_args
        assert mock_fetch.await_args.args[1] == ["at://p/0"]
        rank_req = mock_run.await_args.args[0]
        assert rank_req.candidates[0].minilm_l12_embedding == TEST_EMBEDDING
        assert rank_req.candidates[0].politics_score == 0.75
        assert [item["post"] for item in data["feed"]] == ["at://p/0"]

    def test_drops_candidates_missing_embeddings_before_ranking(self):
        """Candidates still missing embeddings after hydration are not sent to ranking."""
        candidates = [
            CandidatePost(
                at_uri="at://p/0",
                content=None,
                minilm_l12_embedding=TEST_EMBEDDING,
                score=None,
                generator_name="g",
            ),
            CandidatePost(
                at_uri="at://p/1",
                content=None,
                minilm_l12_embedding=None,
                score=None,
                generator_name="g",
            ),
        ]
        rank_result = RankPredictResult(
            rankings=[
                RankedCandidate(at_uri="at://p/0", rank=1, rank_score=1.0),
                RankedCandidate(at_uri="at://p/1", rank=2, rank_score=0.5),
            ]
        )

        with (
            self._patch_generators(candidates),
            patch(
                "app.lib.candidates.generate.hydrate_posts",
                new_callable=AsyncMock,
                return_value=candidates,
            ),
            patch(
                "app.lib.slate_pipeline.run_predict",
                new_callable=AsyncMock,
                return_value=rank_result,
            ) as mock_run,
        ):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI},
            ).json()

        assert mock_run.await_args
        rank_req = mock_run.await_args.args[0]
        assert [c.at_uri for c in rank_req.candidates] == ["at://p/0"]
        assert [item["post"] for item in data["feed"]] == ["at://p/0"]

    def test_mmr_uses_rank_score_not_generator_score(self):
        """MMR should weight by the model's rank_score, not the generator's ES score.

        Candidates are given generator scores that disagree with the ranker's
        ordering.  With identical embeddings, MMR's content penalty is tied, so
        the output order reveals which score is used.
        """
        # Generator scores: p/0 highest, p/1 middle, p/2 lowest.
        candidates = [
            CandidatePost(
                at_uri="at://p/0",
                score=3.0,
                content=None,
                minilm_l12_embedding=TEST_EMBEDDING,
                generator_name="g",
            ),
            CandidatePost(
                at_uri="at://p/1",
                score=2.0,
                content=None,
                minilm_l12_embedding=TEST_EMBEDDING,
                generator_name="g",
            ),
            CandidatePost(
                at_uri="at://p/2",
                score=1.0,
                content=None,
                minilm_l12_embedding=TEST_EMBEDDING,
                generator_name="g",
            ),
        ]
        # Ranker reverses the order: p/2 best, p/1 middle, p/0 worst.
        rank_result = RankPredictResult(
            rankings=[
                RankedCandidate(at_uri="at://p/2", rank=1, rank_score=3.0),
                RankedCandidate(at_uri="at://p/1", rank=2, rank_score=2.0),
                RankedCandidate(at_uri="at://p/0", rank=3, rank_score=1.0),
            ]
        )

        with (
            self._patch_generators(candidates),
            patch(
                "app.lib.slate_pipeline.run_predict",
                new_callable=AsyncMock,
                return_value=rank_result,
            ),
        ):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI},
            ).json()

        posts = [item["post"] for item in data["feed"]]
        # Should follow rank_score order (p/2 first), not generator score (p/0 first).
        assert posts == ["at://p/2", "at://p/1", "at://p/0"]

    def test_ranking_failure_soft_fails_to_unranked(self):
        """When ranking raises, the feed soft-fails and returns candidates in unranked order."""
        candidates = _make_candidates("p", 3, with_embedding=True)

        with (
            self._patch_generators(candidates),
            patch(
                "app.lib.slate_pipeline.run_predict",
                new_callable=AsyncMock,
                side_effect=RuntimeError("inference down"),
            ),
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI},
            )

        assert resp.status_code == 200
        posts = [item["post"] for item in resp.json()["feed"]]
        assert len(posts) == 3


# ---------------------------------------------------------------------------
# Slate cutoffs (max_render_share / min_rank_score / min_mmr_score)
# ---------------------------------------------------------------------------


class TestSlateCutoffs:
    """The quality gates cut the slate and drive session restarts + discards."""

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

    @pytest.fixture(autouse=True)
    def _reset_feed_config(self, monkeypatch):
        """Start each test from a clean your-feed: no pin, no cutoffs, no MMR.

        Individual tests re-enable exactly the gate under test.
        """
        monkeypatch.setattr(FEEDS["your-feed"], "pinned_post_uri", None)
        monkeypatch.setattr(FEEDS["your-feed"], "diversify", False)
        monkeypatch.setattr(FEEDS["your-feed"], "max_render_share", None)
        monkeypatch.setattr(FEEDS["your-feed"], "min_rank_score", None)
        monkeypatch.setattr(FEEDS["your-feed"], "min_mmr_score", None)

    def _patch_generators(self, candidates):
        primary_gen = AsyncMock()
        primary_gen.generate.return_value = CandidateResult(
            generator_name="two_tower", candidates=candidates
        )
        followed_gen = AsyncMock()
        followed_gen.generate.return_value = CandidateResult(
            generator_name="followed_users", candidates=[]
        )
        network_likes_gen = AsyncMock()
        network_likes_gen.generate.return_value = CandidateResult(
            generator_name="network_likes", candidates=[]
        )
        infill_gen = AsyncMock()
        infill_gen.generate.return_value = CandidateResult(
            generator_name="popularity", candidates=[]
        )

        def fake_get(name):
            return {
                "two_tower": primary_gen,
                "followed_users": followed_gen,
                "network_likes": network_likes_gen,
                "popularity": infill_gen,
            }.get(name)

        return (
            patch("app.lib.candidates.generate.get_generator", side_effect=fake_get),
            primary_gen,
        )

    @staticmethod
    def _rank_result(scores: list[float]) -> RankPredictResult:
        """Rank p/0..p/n-1 with the given scores, in descending-score order."""
        order = sorted(range(len(scores)), key=lambda i: -scores[i])
        return RankPredictResult(
            rankings=[
                RankedCandidate(at_uri=f"at://p/{i}", rank=r + 1, rank_score=scores[i])
                for r, i in enumerate(order)
            ]
        )

    def _get_feed(self, candidates, rank_result, discarded_mock=None):
        gen_patch, _ = self._patch_generators(candidates)
        discarded_mock = discarded_mock if discarded_mock is not None else AsyncMock()
        with (
            gen_patch,
            patch(
                "app.lib.slate_pipeline.run_predict",
                new_callable=AsyncMock,
                return_value=rank_result,
            ),
            patch("app.lib.exclusions.record_discarded_posts", discarded_mock),
        ):
            return client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI},
            ).json()

    def test_rank_floor_cuts_low_scores_and_records_discards(self, monkeypatch):
        """Sub-floor candidates are cut (boundary-equal kept) and persisted as discarded."""
        monkeypatch.setattr(FEEDS["your-feed"], "min_rank_score", 0.5)
        candidates = _make_candidates("p", 4, with_embedding=True)
        discarded = AsyncMock()

        data = self._get_feed(candidates, self._rank_result([0.8, 0.6, 0.5, 0.4]), discarded)

        posts = [item["post"] for item in data["feed"]]
        assert posts == ["at://p/0", "at://p/1", "at://p/2"]
        discarded.assert_awaited_once()
        assert discarded.await_args
        assert discarded.await_args.args[1] == "did:plc:testuser"
        assert discarded.await_args.args[2] == ["at://p/3"]
        # Real traffic writes to the real bucket.
        assert discarded.await_args.kwargs.get("load_test") is False

    def test_load_test_discards_routed_to_load_test_bucket(self, monkeypatch):
        """Discards are still written under load test (exercising the exclusion
        path) but routed to the user's separate load-test bucket."""
        monkeypatch.setenv("GE_LOAD_TEST_SECRET", "lt-secret")
        monkeypatch.setattr(FEEDS["your-feed"], "min_rank_score", 0.5)
        candidates = _make_candidates("p", 4, with_embedding=True)
        discarded = AsyncMock()

        gen_patch, _ = self._patch_generators(candidates)
        with (
            gen_patch,
            patch(
                "app.lib.slate_pipeline.run_predict",
                new_callable=AsyncMock,
                return_value=self._rank_result([0.8, 0.6, 0.5, 0.4]),
            ),
            patch("app.lib.exclusions.record_discarded_posts", discarded),
        ):
            client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI},
                headers={
                    "X-Load-Test-Secret": "lt-secret",
                    "X-Load-Test-DID": "did:plc:loadtestuser",
                },
            )

        discarded.assert_awaited_once()
        assert discarded.await_args is not None
        assert discarded.await_args.args[2] == ["at://p/3"]
        assert discarded.await_args.kwargs.get("load_test") is True

    def test_share_cap_limits_slate(self, monkeypatch):
        """At most max_render_share of the retrieved candidates are rendered."""
        monkeypatch.setattr(FEEDS["your-feed"], "max_render_share", 0.2)
        candidates = _make_candidates("p", 10, with_embedding=True)

        data = self._get_feed(candidates, self._rank_result([1.0 - i / 10 for i in range(10)]))

        posts = [item["post"] for item in data["feed"]]
        assert posts == ["at://p/0", "at://p/1"]
        # The shortened slate still cursors so paging restarts the session.
        parsed = FeedCursor.decode(data["cursor"])
        assert parsed.offset == 2

    def test_mmr_floor_cuts_slate(self, monkeypatch):
        """With diversify on, the slate stops at the first sub-floor MMR pick."""
        monkeypatch.setattr(FEEDS["your-feed"], "diversify", True)
        monkeypatch.setattr(FEEDS["your-feed"], "min_mmr_score", 0.0)
        # Same author + identical embeddings: pick 2 carries maximal author and
        # content penalties, dropping its MMR score below 0.
        candidates = [
            CandidatePost(
                at_uri=f"at://p/{i}",
                content=f"post {i}",
                minilm_l12_embedding=TEST_EMBEDDING,
                score=None,
                author_did="did:plc:same",
                generator_name="test",
            )
            for i in range(3)
        ]
        discarded = AsyncMock()

        data = self._get_feed(candidates, self._rank_result([1.0, 1.0, 1.0]), discarded)

        assert len(data["feed"]) == 1
        # MMR-cut posts are not discarded — they may fit a future slate.
        discarded.assert_not_awaited()

    def test_mmr_metrics_record_input_size_and_duration(self, monkeypatch):
        from opentelemetry.sdk.metrics.export import InMemoryMetricReader

        from ...lib.metrics import MetricCollector, set_metric_collector

        monkeypatch.setattr(FEEDS["your-feed"], "diversify", True)
        candidates = _make_candidates("p", 4, with_embedding=True)
        reader = InMemoryMetricReader()
        set_metric_collector(MetricCollector._from_reader(reader, service_name="t", env="test"))
        try:
            self._get_feed(candidates, self._rank_result([0.8, 0.7, 0.6, 0.5]))

            metrics = {}
            metrics_data = reader.get_metrics_data()
            assert metrics_data is not None
            for rm in metrics_data.resource_metrics:
                for sm in rm.scope_metrics:
                    for metric in sm.metrics:
                        metrics[metric.name] = metric

            input_size = metrics["feed.mmr.input_size"]
            (input_point,) = input_size.data.data_points
            assert input_point.count == 1
            assert input_point.sum == 4
            assert input_point.attributes["feed_name"] == "your-feed"
            assert input_point.attributes["traffic"] == "real"

            duration = metrics["feed.mmr.duration_ms"]
            (duration_point,) = duration.data.data_points
            assert duration_point.count == 1
            assert duration_point.sum >= 0
            assert duration_point.attributes["feed_name"] == "your-feed"
            assert duration_point.attributes["traffic"] == "real"
        finally:
            set_metric_collector(None)

    def test_fail_open_serves_precut_slate_when_everything_cut(self, monkeypatch):
        """If the gates reject everything retrieved, the pre-cutoff slate is served."""
        monkeypatch.setattr(FEEDS["your-feed"], "min_rank_score", 0.5)
        candidates = _make_candidates("p", 3, with_embedding=True)
        discarded = AsyncMock()

        data = self._get_feed(candidates, self._rank_result([0.4, 0.3, 0.2]), discarded)

        posts = [item["post"] for item in data["feed"]]
        assert posts == ["at://p/0", "at://p/1", "at://p/2"]
        # Still recorded as discarded so the next session stops retrieving them.
        discarded.assert_awaited_once()
        assert discarded.await_args
        assert discarded.await_args.args[2] == ["at://p/0", "at://p/1", "at://p/2"]

    def test_fail_closed_returns_empty_feed_when_constant_flipped(self, monkeypatch):
        from app.lib import slate_pipeline as pipeline_mod

        monkeypatch.setattr(pipeline_mod, "EMPTY_SLATE_FAIL_OPEN", False)
        monkeypatch.setattr(FEEDS["your-feed"], "min_rank_score", 0.5)
        candidates = _make_candidates("p", 3, with_embedding=True)

        data = self._get_feed(candidates, self._rank_result([0.4, 0.3, 0.2]))

        assert data["feed"] == []
        assert "cursor" not in data

    def test_discarded_uris_excluded_on_fresh_request(self, monkeypatch):
        """Feeds with a rank floor exclude previously-discarded posts from generation."""
        monkeypatch.setattr(FEEDS["your-feed"], "min_rank_score", 0.5)
        candidates = _make_candidates("p", 2, with_embedding=True)
        gen_patch, primary_gen = self._patch_generators(candidates)

        rank_result = self._rank_result([0.7, 0.6])
        with (
            gen_patch,
            patch(
                "app.lib.slate_pipeline.run_predict",
                new_callable=AsyncMock,
                return_value=rank_result,
            ),
            patch("app.lib.exclusions.record_discarded_posts", new_callable=AsyncMock),
            patch(
                "app.lib.exclusions.get_recent_seen_uris",
                new_callable=AsyncMock,
                return_value=["at://seen/1"],
            ),
            patch(
                "app.lib.exclusions.get_recent_discarded_uris",
                new_callable=AsyncMock,
                return_value=["at://disc/1"],
            ),
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton", params={"feed": RANKED_FEED_URI}
            )

        assert resp.status_code == 200
        assert primary_gen.generate.call_args.kwargs.get("exclude_uris") == [
            "at://seen/1",
            "at://disc/1",
        ]

    def test_missing_embedding_discard_is_excluded_on_next_cursor(self, monkeypatch):
        """Confirmed unrankable posts stop consuming slots on the next generation."""
        monkeypatch.setattr(FEEDS["your-feed"], "min_rank_score", 0.5)
        monkeypatch.setattr(FEEDS["your-feed"], "favorite_video_post_uri", None)
        monkeypatch.setattr(FEEDS["your-feed"], "survey_post_uri", None)
        invalid_uri = "at://unrankable/1"
        candidates = [
            CandidatePost(at_uri=invalid_uri, content="No stored embedding"),
            *[
                candidate.model_copy(update={"politics_score": 0.5})
                for candidate in _make_candidates("p", 2, with_embedding=True)
            ],
        ]
        gen_patch, primary_gen = self._patch_generators(candidates)
        persisted_discards: list[str] = []

        async def generate(**kwargs):
            excluded = set(kwargs.get("exclude_uris") or [])
            # A bounded source query must get past the unrankable result to
            # retrieve the next eligible post when this cursor regenerates.
            available = [candidate for candidate in candidates if candidate.at_uri not in excluded]
            return CandidateResult(generator_name="two_tower", candidates=available[:2])

        async def record_discards(_db, _user_did, uris, **_kwargs):
            persisted_discards.extend(uris)

        async def read_discards(_db, _user_did):
            return list(persisted_discards)

        async def rank(request, _es):
            return RankPredictResult(
                rankings=[
                    RankedCandidate(at_uri=candidate.at_uri, rank=index, rank_score=0.8)
                    for index, candidate in enumerate(request.candidates, start=1)
                ]
            )

        primary_gen.generate.side_effect = generate
        with (
            gen_patch,
            patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=None),
            patch(
                "app.lib.candidates.generate.fetch_post_embeddings_and_politics_scores",
                new_callable=AsyncMock,
                return_value=[],
            ) as hydrate,
            patch("app.lib.slate_pipeline.run_predict", side_effect=rank) as predict,
            patch("app.lib.exclusions.record_discarded_posts", side_effect=record_discards),
            patch("app.lib.exclusions.get_recent_discarded_uris", side_effect=read_discards),
            patch("app.lib.feed_load_records.merge_feed_snapshot", new_callable=AsyncMock),
            patch("app.lib.feed_load_records.stamp_feed_activity", new_callable=AsyncMock),
            patch(
                "app.lib.exclusions.get_recent_seen_uris",
                new_callable=AsyncMock,
                return_value=["at://seen/1"],
            ),
        ):
            first = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI, "limit": 30},
            )
            assert first.status_code == 200
            assert [item["post"] for item in first.json()["feed"]] == ["at://p/0"]
            assert persisted_discards == [invalid_uri]

            second = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI, "limit": 30, "cursor": first.json()["cursor"]},
            )

        assert second.status_code == 200
        assert [item["post"] for item in second.json()["feed"]] == ["at://p/1"]
        assert {invalid_uri, "at://seen/1", "at://p/0"}.issubset(
            primary_gen.generate.await_args_list[1].kwargs["exclude_uris"]
        )
        hydrate.assert_awaited_once()
        assert hydrate.await_args is not None
        assert hydrate.await_args.args[1] == [invalid_uri]
        assert [
            [candidate.at_uri for candidate in call.args[0].candidates]
            for call in predict.await_args_list
        ] == [["at://p/0"], ["at://p/1"]]
        assert persisted_discards == [invalid_uri]

    def test_discarded_not_fetched_without_rank_floor(self):
        """Feeds without a min_rank_score never pay for the discarded-posts read."""
        gen_patch, _ = self._patch_generators(_make_candidates("p", 2, with_embedding=True))

        rank_result = self._rank_result([0.5, 0.4])
        with (
            gen_patch,
            patch(
                "app.lib.slate_pipeline.run_predict",
                new_callable=AsyncMock,
                return_value=rank_result,
            ),
            patch(
                "app.lib.exclusions.get_recent_discarded_uris", new_callable=AsyncMock
            ) as discarded_fetch,
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton", params={"feed": RANKED_FEED_URI}
            )

        assert resp.status_code == 200
        discarded_fetch.assert_not_called()

    def test_cutoff_metrics_recorded(self, monkeypatch):
        """Hitting a gate emits feed.slate.cutoff_count and feed.slate.kept_share."""
        from opentelemetry.sdk.metrics.export import InMemoryMetricReader

        from ...lib.metrics import MetricCollector, set_metric_collector

        reader = InMemoryMetricReader()
        set_metric_collector(MetricCollector._from_reader(reader, service_name="t", env="test"))
        try:
            monkeypatch.setattr(FEEDS["your-feed"], "min_rank_score", 0.5)
            candidates = _make_candidates("p", 4, with_embedding=True)
            self._get_feed(candidates, self._rank_result([0.8, 0.6, 0.5, 0.4]))

            metrics = {}
            metrics_data = reader.get_metrics_data()
            assert metrics_data is not None
            for rm in metrics_data.resource_metrics:
                for sm in rm.scope_metrics:
                    for metric in sm.metrics:
                        metrics[metric.name] = metric

            cutoff = metrics["feed.slate.cutoff_count"]
            (point,) = cutoff.data.data_points
            assert point.value == 1
            assert point.attributes["feed_name"] == "your-feed"
            assert point.attributes["reason"] == "rank_score"

            kept = metrics["feed.slate.kept_share"]
            (kept_point,) = kept.data.data_points
            assert kept_point.sum == pytest.approx(3 / 4)

            assert "candidates.generate.retrieved_share" in metrics
            assert "feed.slate.exclusion_size" in metrics
        finally:
            set_metric_collector(None)


# ---------------------------------------------------------------------------
# Best-of-friends feed
# ---------------------------------------------------------------------------


class TestBestOfFriendsFeed:
    """Tests for the best-of-friends feed (followed_users candidates + personalized ranking)."""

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

    @pytest.fixture(autouse=True)
    def _clear_pinned_post(self, monkeypatch):
        """Isolate ranking tests from the pinned post — that's tested in TestPinnedPost."""
        monkeypatch.setattr(FEEDS["best-of-friends"], "pinned_post_uri", None)

    @pytest.fixture(autouse=True)
    def _disable_slate_cutoffs(self, monkeypatch):
        """Isolate ranking tests from the slate cutoffs — tested in TestSlateCutoffs."""
        monkeypatch.setattr(FEEDS["best-of-friends"], "max_render_share", None)
        monkeypatch.setattr(FEEDS["best-of-friends"], "min_rank_score", None)
        monkeypatch.setattr(FEEDS["best-of-friends"], "min_mmr_score", None)

    def _patch_generators(self, candidates):
        primary_gen = AsyncMock()
        primary_gen.generate.return_value = CandidateResult(
            generator_name="followed_users", candidates=candidates
        )

        def fake_get(name):
            return {"followed_users": primary_gen}.get(name)

        return patch("app.lib.candidates.generate.get_generator", side_effect=fake_get)

    def test_ranking_applied_to_candidates(self):
        """Candidates from followed_users are returned in ranked order."""
        candidates = _make_candidates("p", 3, with_embedding=True)
        reversed_rankings = [
            RankedCandidate(at_uri=f"at://p/{i}", rank=r + 1, rank_score=float(3 - r))
            for r, i in enumerate([2, 1, 0])
        ]
        rank_result = RankPredictResult(rankings=reversed_rankings)

        with (
            self._patch_generators(candidates),
            patch(
                "app.lib.slate_pipeline.run_predict",
                new_callable=AsyncMock,
                return_value=rank_result,
            ),
        ):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": BEST_OF_FRIENDS_FEED_URI},
            ).json()

        posts = [item["post"] for item in data["feed"]]
        assert posts == ["at://p/2", "at://p/1", "at://p/0"]

    def test_ranking_failure_soft_fails_to_unranked(self):
        """A ranking failure returns candidates in unranked order."""
        candidates = _make_candidates("p", 3, with_embedding=True)

        with (
            self._patch_generators(candidates),
            patch(
                "app.lib.slate_pipeline.run_predict",
                new_callable=AsyncMock,
                side_effect=RuntimeError("inference down"),
            ),
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": BEST_OF_FRIENDS_FEED_URI},
            )

        assert resp.status_code == 200
        posts = [item["post"] for item in resp.json()["feed"]]
        assert len(posts) == 3

    def test_pipeline_timeout_returns_504(self, monkeypatch):
        """When the pipeline exceeds GE_FEED_REQUEST_TIMEOUT_SEC, the feed
        returns HTTP 504 instead of hanging until the Cloud Run request
        timeout kills the connection."""
        monkeypatch.setenv("GE_FEED_REQUEST_TIMEOUT_SEC", "0.05")
        candidates = _make_candidates("p", 3, with_embedding=True)

        async def _slow_run_predict(*args, **kwargs):
            await asyncio.sleep(1)

        with (
            self._patch_generators(candidates),
            patch("app.lib.slate_pipeline.run_predict", side_effect=_slow_run_predict),
        ):
            resp = TestClient(app, raise_server_exceptions=False).get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": BEST_OF_FRIENDS_FEED_URI},
            )

        assert resp.status_code == 504
