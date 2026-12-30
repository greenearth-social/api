"""Tests for getFeedSkeleton metrics and the feed debug record."""

import asyncio
from datetime import timedelta
from typing import cast
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi.testclient import TestClient

from ...feeds import FEEDS
from ...lib.candidates.base import CandidateResult
from ...lib.metrics import MetricCollector, set_metric_collector
from ...main import app
from ...models import CandidatePost
from .support import (
    FEED_RKEY,
    FEED_URI,
    FEED_URI_FROM_APPVIEW,
    RANDOM_FEED_URI,
    RANKED_FEED_RKEY,
    RANKED_FEED_URI,
    SERVICE_DID,
    TEST_USERNAME,
    FakeMetricCollector,
    _make_candidates,
    _patch_unranked_your_feed_generators,
    client,
)

# ---------------------------------------------------------------------------
# Feed debug capture
# ---------------------------------------------------------------------------


class TestFeedDebugCapture:
    """getFeedSkeleton always writes a lightweight snapshot; full debug is gated on debug_feeds."""

    @pytest.fixture(autouse=True)
    def _mock_auth_and_session(self):
        with (
            patch(
                "app.routers.xrpc.verify_auth_header",
                new_callable=AsyncMock,
                return_value="did:plc:testuser",
            ),
            patch("app.lib.feed_load_records.upsert_user", new_callable=AsyncMock),
            patch("app.lib.feed_load_records.upsert_feed_activity", new_callable=AsyncMock),
        ):
            yield

    def _patch_generators(self, candidates):
        return _patch_unranked_your_feed_generators(candidates)

    def _user_doc(self, debug_feeds):
        from ...documents import UserDocument

        return UserDocument(
            user_did="did:plc:testuser", username=TEST_USERNAME, debug_feeds=debug_feeds
        )

    @staticmethod
    async def _drain(coros):
        for coro in coros:
            await coro

    @pytest.mark.asyncio
    async def test_empty_snapshot_is_written_to_firestore(self):
        from ...lib.feed_load_records import _write_feed_snapshot_background

        snapshot = MagicMock(items=[], feed_name="your-feed", generator_diagnostics=[])
        with patch(
            "app.lib.feed_load_records.merge_feed_snapshot", new_callable=AsyncMock, return_value=False
        ) as merge:
            await _write_feed_snapshot_background(
                MagicMock(), "did:plc:testuser", "r1", snapshot, limit=30
            )

        merge.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_truncated_snapshot_records_metric(self, caplog):
        from ...lib.feed_load_records import _write_feed_snapshot_background

        snapshot = MagicMock(items=["at://a"], feed_name="your-feed")
        collector = MagicMock()
        with (
            patch(
                "app.lib.feed_load_records.merge_feed_snapshot", new_callable=AsyncMock, return_value=True
            ),
            patch("app.lib.feed_load_records.get_metric_collector", return_value=collector),
        ):
            await _write_feed_snapshot_background(
                MagicMock(), "did:plc:testuser", "r1", snapshot, limit=30
            )

        collector.record.assert_any_call("feed.snapshot.truncated_count", 1, feed_name="your-feed")
        assert "reached item limit" in caplog.text

    @pytest.mark.asyncio
    async def test_posts_returned_count_metric_emitted(self):
        from ...lib.feed_load_records import _write_feed_snapshot_background

        snapshot = MagicMock(items=["at://a", "at://b", "at://c"], feed_name="your-feed")
        collector = MagicMock()
        with (
            patch(
                "app.lib.feed_load_records.merge_feed_snapshot", new_callable=AsyncMock, return_value=False
            ),
            patch("app.lib.feed_load_records.get_metric_collector", return_value=collector),
        ):
            await _write_feed_snapshot_background(
                MagicMock(), "did:plc:testuser", "r1", snapshot, limit=30
            )

        collector.record.assert_any_call(
            "feed.snapshot.posts_returned_count", 3, feed_name="your-feed"
        )

    @pytest.mark.asyncio
    async def test_posts_requested_count_metric_emitted(self):
        from ...lib.feed_load_records import _write_feed_snapshot_background

        snapshot = MagicMock(items=["at://a", "at://b", "at://c"], feed_name="your-feed")
        collector = MagicMock()
        with (
            patch(
                "app.lib.feed_load_records.merge_feed_snapshot", new_callable=AsyncMock, return_value=False
            ),
            patch("app.lib.feed_load_records.get_metric_collector", return_value=collector),
        ):
            await _write_feed_snapshot_background(
                MagicMock(), "did:plc:testuser", "r1", snapshot, limit=30
            )

        collector.record.assert_any_call(
            "feed.snapshot.posts_requested_count", 30, feed_name="your-feed"
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("requested_count", "returned_count", "injected_post_count", "expected_ratio"),
        [
            (30, 3, 0, 0.1),
            (30, 29, 1, 1.0),
            (30, 28, 2, 1.0),
            (30, 14, 2, 0.5),
            (30, 0, 1, 0.0),
            (1, 0, 1, 1.0),
        ],
    )
    async def test_posts_fulfilled_ratio_metric_emitted(
        self, requested_count, returned_count, injected_post_count, expected_ratio
    ):
        from ...lib.feed_load_records import _write_feed_snapshot_background

        snapshot = MagicMock(
            items=[f"at://post/{index}" for index in range(returned_count)],
            feed_name="your-feed",
        )
        collector = MagicMock()
        with (
            patch(
                "app.lib.feed_load_records.merge_feed_snapshot", new_callable=AsyncMock, return_value=False
            ) as merge,
            patch("app.lib.feed_load_records.get_metric_collector", return_value=collector),
        ):
            await _write_feed_snapshot_background(
                MagicMock(),
                "did:plc:testuser",
                "r1",
                snapshot,
                limit=requested_count,
                injected_post_count=injected_post_count,
            )

        merge.assert_awaited_once()
        collector.record.assert_any_call(
            "feed.snapshot.posts_fulfilled_ratio", expected_ratio, feed_name="your-feed"
        )
        collector.record.assert_any_call(
            "feed.snapshot.posts_requested_count", requested_count, feed_name="your-feed"
        )
        collector.record.assert_any_call(
            "feed.snapshot.posts_returned_count", returned_count, feed_name="your-feed"
        )

    @pytest.mark.asyncio
    async def test_posts_fulfilled_ratio_is_zero_on_empty_snapshot(self):
        from ...lib.feed_load_records import _write_feed_snapshot_background

        snapshot = MagicMock(items=[], feed_name="your-feed", generator_diagnostics=[])
        collector = MagicMock()
        with (
            patch(
                "app.lib.feed_load_records.merge_feed_snapshot", new_callable=AsyncMock, return_value=False
            ),
            patch("app.lib.feed_load_records.get_metric_collector", return_value=collector),
        ):
            await _write_feed_snapshot_background(
                MagicMock(), "did:plc:testuser", "r1", snapshot, limit=30
            )

        collector.record.assert_any_call(
            "feed.snapshot.posts_fulfilled_ratio", 0.0, feed_name="your-feed"
        )
        collector.record.assert_any_call(
            "feed.snapshot.posts_returned_count", 0, feed_name="your-feed"
        )
        collector.record.assert_any_call(
            "feed.snapshot.posts_requested_count", 30, feed_name="your-feed"
        )

    def test_snapshot_written_for_full_feed_without_debug(self):
        """Full feed snapshots are written regardless of debug flag."""
        with (
            self._patch_generators(_make_candidates("p", 3)),
            patch(
                "app.routers.xrpc.get_user",
                new_callable=AsyncMock,
                return_value=self._user_doc(False),
            ),
            patch(
                "app.lib.feed_load_records.merge_feed_snapshot", new_callable=AsyncMock, return_value=False
            ) as mock_snapshot,
            patch("app.lib.feed_pipeline.write_feed_debug", new_callable=AsyncMock) as mock_debug,
        ):
            resp = client.get("/xrpc/app.bsky.feed.getFeedSkeleton", params={"feed": FEED_URI})
            assert resp.status_code == 200

        mock_snapshot.assert_awaited_once()
        mock_debug.assert_not_awaited()

    def test_snapshot_contains_only_posts_returned_on_initial_page(self):
        candidates = _make_candidates("p", 15)
        with (
            self._patch_generators(candidates),
            patch(
                "app.routers.xrpc.get_user",
                new_callable=AsyncMock,
                return_value=self._user_doc(False),
            ),
            patch(
                "app.lib.feed_load_records.merge_feed_snapshot", new_callable=AsyncMock, return_value=False
            ) as mock_snapshot,
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 9},
            )

        returned = [item["post"] for item in response.json()["feed"]]
        assert mock_snapshot.await_args is not None
        snapshot = mock_snapshot.await_args.args[3]
        assert snapshot.items == returned
        assert snapshot.items == [f"at://p/{index}" for index in range(9)]
        assert [meta.at_uri for meta in snapshot.items_meta] == snapshot.items
        assert snapshot.expires_at - snapshot.generated_at == timedelta(hours=24)

    def test_full_debug_record_when_enabled(self):
        """Full debug record written in background when debug_feeds is on."""
        spawned: list = []
        with (
            self._patch_generators(_make_candidates("p", 3)),
            patch(
                "app.routers.xrpc.get_user",
                new_callable=AsyncMock,
                return_value=self._user_doc(True),
            ),
            patch(
                "app.routers.xrpc._spawn_background", side_effect=lambda coro: spawned.append(coro)
            ),
            patch("app.lib.feed_pipeline._spawn_background", side_effect=spawned.append),
            patch(
                "app.lib.feed_load_records.merge_feed_snapshot", new_callable=AsyncMock, return_value=False
            ) as mock_snapshot,
            patch("app.lib.feed_pipeline.write_feed_debug", new_callable=AsyncMock) as mock_debug,
        ):
            resp = client.get("/xrpc/app.bsky.feed.getFeedSkeleton", params={"feed": FEED_URI})
            assert resp.status_code == 200
            asyncio.run(self._drain(spawned))

        mock_snapshot.assert_awaited_once()
        mock_debug.assert_awaited_once()
        doc = mock_debug.call_args[0][1]
        assert doc.user_did == "did:plc:testuser"
        assert doc.feed_name == FEED_RKEY
        assert doc.final_order == ["at://p/0", "at://p/1", "at://p/2"]
        assert any(r.generator_name == "two_tower" for r in doc.generator_outputs)

    def test_flag_read_failure_is_non_fatal(self, caplog):
        """Snapshot still written even when user lookup fails."""
        with (
            self._patch_generators(_make_candidates("p", 2)),
            patch(
                "app.routers.xrpc.get_user",
                new_callable=AsyncMock,
                side_effect=RuntimeError("boom"),
            ),
            patch(
                "app.lib.feed_load_records.merge_feed_snapshot", new_callable=AsyncMock, return_value=False
            ) as mock_snapshot,
            patch("app.lib.feed_pipeline.write_feed_debug", new_callable=AsyncMock) as mock_debug,
        ):
            resp = client.get("/xrpc/app.bsky.feed.getFeedSkeleton", params={"feed": FEED_URI})
            assert resp.status_code == 200

        mock_snapshot.assert_awaited_once()
        mock_debug.assert_not_awaited()


# ---------------------------------------------------------------------------
# Diversity score metric
# ---------------------------------------------------------------------------


class TestDiversityScoreMetric:
    @pytest.fixture(autouse=True)
    def _mock_auth_and_session(self):
        with (
            patch(
                "app.routers.xrpc.verify_auth_header",
                new_callable=AsyncMock,
                return_value="did:plc:testuser",
            ),
            patch("app.lib.feed_load_records.upsert_user", new_callable=AsyncMock),
            patch("app.lib.feed_load_records.upsert_feed_activity", new_callable=AsyncMock),
        ):
            yield

    def _make_candidates(self, n: int) -> list[CandidatePost]:
        return [
            CandidatePost(
                at_uri=f"at://test/{i}",
                score=1.0 - i * 0.02,
                author_did=f"did:plc:{i}",
            )
            for i in range(n)
        ]

    def test_metric_emitted_on_initial_request(self):
        """The real MMR pipeline runs; the served page's mean similarity score
        (from items_meta) is emitted for batch 0."""
        collector = FakeMetricCollector()
        set_metric_collector(cast(MetricCollector, collector))

        candidates = self._make_candidates(35)
        with _patch_unranked_your_feed_generators(candidates):
            client = TestClient(app)
            resp = client.get(
                f"/xrpc/app.bsky.feed.getFeedSkeleton?feed={FEED_URI_FROM_APPVIEW}&limit=5"
            )

        set_metric_collector(None)
        assert resp.status_code == 200
        metric_calls = [c for c in collector.calls if c[0] == "feed.mean_similarity_score"]
        assert len(metric_calls) == 1
        _, value, attrs = metric_calls[0]
        assert attrs["feed_name"] == FEED_RKEY
        assert attrs["batch"] == "0"
        # Every candidate has a distinct author and no embedding, so no pick is
        # similar to anything selected before it.
        assert value == pytest.approx(0.0)

    def test_metric_emitted_on_cursor_request_from_cache_items_meta(self):
        """A cursor page served purely from FeedCache (no pipeline call) reads
        its similarity scores from items_meta already stored on the cache
        document, requiring no extra Firestore read."""
        collector = FakeMetricCollector()
        set_metric_collector(cast(MetricCollector, collector))

        candidates = self._make_candidates(35)
        with _patch_unranked_your_feed_generators(candidates):
            client = TestClient(app)
            resp1 = client.get(
                f"/xrpc/app.bsky.feed.getFeedSkeleton?feed={FEED_URI_FROM_APPVIEW}&limit=9"
            )
            assert resp1.status_code == 200
            cursor = resp1.json().get("cursor")
            assert cursor is not None

            resp2 = client.get(
                f"/xrpc/app.bsky.feed.getFeedSkeleton?feed={FEED_URI_FROM_APPVIEW}&limit=5&cursor={cursor}"
            )

        set_metric_collector(None)
        assert resp2.status_code == 200
        metric_calls = [c for c in collector.calls if c[0] == "feed.mean_similarity_score"]
        assert len(metric_calls) == 2
        batches = {c[2]["batch"] for c in metric_calls}
        assert batches == {"0", "1"}
        batch_1_value = next(v for _, v, attrs in metric_calls if attrs["batch"] == "1")
        # Distinct authors, no embeddings — nothing on this page is similar to
        # anything selected before it.
        assert batch_1_value == pytest.approx(0.0)

    def test_metric_not_emitted_when_no_scores(self):
        """When diversification is off, no items carry diversification info,
        so no metric fires."""
        collector = FakeMetricCollector()
        set_metric_collector(cast(MetricCollector, collector))

        # Use random feed — no diversification
        candidates = [
            CandidatePost(at_uri=f"at://test/{i}", score=float(i), author_did=f"did:plc:{i}")
            for i in range(5)
        ]
        random_gen = AsyncMock()
        random_gen.generate.return_value = CandidateResult(
            generator_name="random_posts", candidates=candidates
        )
        with patch("app.lib.candidates.generate.get_generator", return_value=random_gen):
            client = TestClient(app)
            resp = client.get(f"/xrpc/app.bsky.feed.getFeedSkeleton?feed={RANDOM_FEED_URI}&limit=5")

        set_metric_collector(None)
        assert resp.status_code == 200
        metric_calls = [c for c in collector.calls if c[0] == "feed.mean_similarity_score"]
        assert len(metric_calls) == 0

    def test_metric_excludes_pinned_post_from_mean(self):
        """The pinned post is forced to the front regardless of its similarity
        score, so it must not be averaged into the mean-similarity metric,
        even when it happens to also be one of the organically-generated
        candidates (and so does carry a real similarity score)."""

        from ...lib.diversify import mmr_rerank as real_mmr_rerank
        from ...lib.feed_debug import FeedDebugRecorder, feed_debug_scope

        collector = FakeMetricCollector()
        set_metric_collector(cast(MetricCollector, collector))

        pinned_uri = "at://did:plc:pinauthor/app.bsky.feed.post/pinnedpost"
        pinned_candidate = CandidatePost(at_uri=pinned_uri, score=1.0, author_did="did:plc:pin")
        others = [
            CandidatePost(at_uri=f"at://test/{i}", score=0.9 - i * 0.1, author_did="did:plc:same")
            for i in range(5)
        ]
        candidates = [pinned_candidate, *others]

        random_gen = AsyncMock()
        random_gen.generate.return_value = CandidateResult(
            generator_name="random_posts", candidates=candidates
        )

        def fake_get_generator(name):
            return random_gen if name == "random_posts" else None

        pinned_cfg = FEEDS["random"].model_copy(
            update={"pinned_post_uri": pinned_uri, "diversify": True}
        )
        patched_feeds = {"random": pinned_cfg, **{k: v for k, v in FEEDS.items() if k != "random"}}

        with (
            patch("app.lib.candidates.generate.get_generator", side_effect=fake_get_generator),
            patch.dict(FEEDS, patched_feeds),
        ):
            client = TestClient(app)
            resp = client.get(f"/xrpc/app.bsky.feed.getFeedSkeleton?feed={RANDOM_FEED_URI}&limit=5")

        set_metric_collector(None)
        assert resp.status_code == 200
        post_uris = [item["post"] for item in resp.json()["feed"]]
        assert post_uris[0] == pinned_uri
        assert len(post_uris) == 5

        # Ground truth: run the same production diversification independently
        # (same input, same order) to know each candidate's real similarity
        # score, then compute the expected mean over the served non-pinned
        # items only.
        ordered = sorted(candidates, key=lambda c: c.score or 0.0, reverse=True)
        rec = FeedDebugRecorder(feed_name="random", regenerated=False)
        with feed_debug_scope(rec):
            real_mmr_rerank(ordered)
        similarity_by_uri = {uri: s for uri, _, _, _, _, s in rec.diversification}

        non_pinned_scores = [similarity_by_uri[uri] for uri in post_uris[1:]]
        expected_mean = sum(non_pinned_scores) / len(non_pinned_scores)

        metric_calls = [c for c in collector.calls if c[0] == "feed.mean_similarity_score"]
        assert len(metric_calls) == 1
        _, value, attrs = metric_calls[0]
        assert attrs["batch"] == "0"
        assert value == pytest.approx(expected_mean)
        # Pinned is always the first MMR pick here (highest score), so its
        # own similarity score is 0.0 — distinct from the computed mean (the
        # rest share an author, so they score above 0), proving the exclusion
        # is actually doing something.
        assert similarity_by_uri[pinned_uri] == 0.0
        assert value > 0.0


class TestGetFeedSkeletonMetrics:
    """Feed renders emit exactly one success or failure counter."""

    @pytest.fixture(autouse=True)
    def _fake_metric_collector(self):
        from typing import cast

        self.mc = FakeMetricCollector()
        set_metric_collector(cast(MetricCollector, self.mc))
        yield
        set_metric_collector(None)

    @pytest.fixture(autouse=True)
    def _mock_firestore_upsert(self):
        with (
            patch("app.lib.feed_load_records.upsert_user", new_callable=AsyncMock),
            patch("app.lib.feed_load_records.upsert_feed_activity", new_callable=AsyncMock),
        ):
            yield

    def test_success_records_success_count(self):
        with (
            _patch_unranked_your_feed_generators(_make_candidates("p", 2)),
            patch(
                "app.routers.xrpc.verify_auth_header",
                new_callable=AsyncMock,
                return_value="did:plc:user",
            ),
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
            )

        assert response.status_code == 200
        success_calls = [call for call in self.mc.calls if call[0] == "feed.render.success_count"]
        assert len(success_calls) == 1
        assert success_calls[0][2]["feed_name"] == FEED_RKEY

    def test_degraded_render_records_primary_stage_and_component(self):
        candidates = [
            candidate.model_copy(update={"politics_score": 0.1})
            for candidate in _make_candidates("p", 3, with_embedding=True)
        ]

        with (
            _patch_unranked_your_feed_generators(candidates),
            patch(
                "app.lib.slate_pipeline.run_predict",
                new_callable=AsyncMock,
                side_effect=RuntimeError("inference down"),
            ),
            patch(
                "app.routers.xrpc.verify_auth_header",
                new_callable=AsyncMock,
                return_value="did:plc:user",
            ),
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI},
            )

        assert response.status_code == 200
        degraded_calls = [call for call in self.mc.calls if call[0] == "feed.render.degraded_count"]
        assert degraded_calls == [
            (
                "feed.render.degraded_count",
                1,
                {
                    "feed_name": RANKED_FEED_RKEY,
                    "stage": "rank",
                    "component": "RuntimeError",
                },
            )
        ]

    def test_unknown_feed_records_failure_count_400(self):
        response = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": f"at://{SERVICE_DID}/app.bsky.feed.generator/nonexistent"},
        )

        assert response.status_code == 400
        failure_calls = [call for call in self.mc.calls if call[0] == "feed.render.failure_count"]
        assert len(failure_calls) == 1
        assert failure_calls[0][2] == {
            "feed_name": "unknown",
            "status_code": "400",
        }

    def test_auth_failure_records_failure_count_401(self):
        with patch(
            "app.routers.xrpc.verify_auth_header",
            new_callable=AsyncMock,
            return_value=None,
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
            )

        assert response.status_code == 401
        failure_calls = [call for call in self.mc.calls if call[0] == "feed.render.failure_count"]
        assert len(failure_calls) == 1
        assert failure_calls[0][2] == {
            "feed_name": FEED_RKEY,
            "status_code": "401",
        }

    def test_logged_out_render_records_success_not_failure(self):
        """A public feed's explainer is a served feed, not a failed one — logged-out
        traffic must not read as a failure spike on the dashboards (issue #384)."""
        response = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": RANKED_FEED_URI},
        )

        assert response.status_code == 200
        assert not [call for call in self.mc.calls if call[0] == "feed.render.failure_count"]
        success_calls = [call for call in self.mc.calls if call[0] == "feed.render.success_count"]
        assert len(success_calls) == 1
        assert success_calls[0][2]["feed_name"] == RANKED_FEED_RKEY

    def test_pipeline_timeout_records_failure_count_504(self, monkeypatch):
        monkeypatch.setenv("GE_FEED_REQUEST_TIMEOUT_SEC", "0.05")

        async def _slow_generate(*args, **kwargs):
            await asyncio.sleep(1)

        with (
            patch(
                "app.lib.candidates.generate.get_generator",
                side_effect=lambda name: AsyncMock(generate=_slow_generate),
            ),
            patch(
                "app.routers.xrpc.verify_auth_header",
                new_callable=AsyncMock,
                return_value="did:plc:user",
            ),
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
            )

        assert response.status_code == 504
        failure_calls = [call for call in self.mc.calls if call[0] == "feed.render.failure_count"]
        assert len(failure_calls) == 1
        assert failure_calls[0][2] == {
            "feed_name": FEED_RKEY,
            "status_code": "504",
        }

    def test_failure_records_no_success_count(self):
        client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": f"at://{SERVICE_DID}/app.bsky.feed.generator/nonexistent"},
        )

        assert [call for call in self.mc.calls if call[0] == "feed.render.success_count"] == []

    def _request_calls(self):
        return [call for call in self.mc.calls if call[0] == "feed.request.duration_ms"]

    @pytest.mark.parametrize(
        ("params", "labels"),
        [
            ({}, {"page": "first", "surface": "feed", "status": "2xx"}),
            ({"limit": 8}, {"page": "first", "surface": "explore", "status": "2xx"}),
            ({"limit": 1}, {"page": "check", "surface": "feed", "status": "2xx"}),
            ({"cursor": "not-a-cursor"}, {"page": "cursor", "surface": "feed", "status": "4xx"}),
        ],
    )
    def test_request_duration_carries_request_shape(self, params, labels):
        with (
            _patch_unranked_your_feed_generators(_make_candidates("p", 2)),
            patch(
                "app.routers.xrpc.verify_auth_header",
                new_callable=AsyncMock,
                return_value="did:plc:user",
            ),
        ):
            client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, **params},
            )

        ((_, duration_ms, attrs),) = self._request_calls()
        assert duration_ms >= 0
        assert attrs == {"traffic": "real", **labels}

    def test_request_duration_excludes_auth(self):
        async def _slow_auth(*args, **kwargs):
            await asyncio.sleep(0.2)
            return "did:plc:user"

        with (
            _patch_unranked_your_feed_generators(_make_candidates("p", 2)),
            patch("app.routers.xrpc.verify_auth_header", side_effect=_slow_auth),
        ):
            client.get("/xrpc/app.bsky.feed.getFeedSkeleton", params={"feed": FEED_URI})

        ((_, duration_ms, _),) = self._request_calls()
        assert duration_ms < 200

    def test_no_request_duration_before_authentication(self):
        """A request rejected at auth never started generating, so it is not timed."""
        with patch(
            "app.routers.xrpc.verify_auth_header",
            new_callable=AsyncMock,
            return_value=None,
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
            )

        assert response.status_code == 401
        assert self._request_calls() == []
