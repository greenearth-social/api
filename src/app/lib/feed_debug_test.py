"""Tests for the feed-debug ContextVar recorder."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from .candidates.base import CandidateResult
from .diversify import BETA, mmr_rerank, AUTHOR_WEIGHT
from .embeddings import encode_float32_b64
from .feed_debug import (
    CONTENT_SNIPPET_MAX,
    FeedDebugRecorder,
    current_recorder,
    feed_debug_scope,
)
from ..models import (
    CandidateGenerateRequest,
    CandidatePost,
    GeneratorSpec,
    RankedCandidate,
    RankPredictResult,
)


def _request() -> CandidateGenerateRequest:
    return CandidateGenerateRequest(
        generators=[GeneratorSpec(name="popularity", weight=1.0)],
        user_did="did:plc:user",
        num_candidates=10,
        video_only=False,
        max_age_hours=168,
        infill="popularity",
    )


def _candidate(
    uri: str, *, embedding: str | None = "ZmFrZQ==", content: str = "hi", author: str = "did:plc:a"
) -> CandidatePost:
    return CandidatePost(
        at_uri=uri,
        content=content,
        minilm_l12_embedding=embedding,
        score=1.0,
        generator_name="popularity",
        author_did=author,
    )


class TestRecorderScope:
    def test_no_recorder_by_default(self):
        assert current_recorder() is None

    def test_scope_installs_and_clears(self):
        rec = FeedDebugRecorder(feed_name="your-feed", regenerated=False)
        with feed_debug_scope(rec) as scoped:
            assert scoped is rec
            assert current_recorder() is rec
        assert current_recorder() is None


class TestBuildDocument:
    def _recorder(self) -> FeedDebugRecorder:
        rec = FeedDebugRecorder(feed_name="your-feed", regenerated=True)
        rec.ranker_model = "heavy_ranker"
        rec.diversify = True
        rec.set_generate_request(_request())
        rec.record_generator_output(
            CandidateResult(
                generator_name="popularity",
                candidates=[_candidate("at://p/1"), _candidate("at://p/2")],
            )
        )
        rec.record_final_candidates([_candidate("at://p/1"), _candidate("at://p/2")])
        rec.record_user_features("two_tower", ["at://like/1", "at://like/2"], 1)
        rec.record_ranking(
            RankPredictResult(
                rankings=[
                    RankedCandidate(at_uri="at://p/1", rank=1, rank_score=0.9),
                    RankedCandidate(at_uri="at://p/2", rank=2, rank_score=0.5),
                ]
            )
        )
        rec.record_politics_adjustments(
            1.5,
            [
                ("at://p/1", 0.8, 1.4, 0.5, 0.7),
                ("at://p/2", None, 1.0, 0.5, 0.5),
            ],
        )
        rec.record_order_after_rank(["at://p/1", "at://p/2"])
        rec.record_final_order(["at://p/2", "at://p/1"])
        return rec

    def _build(self, rec: FeedDebugRecorder, **kwargs):
        now = datetime.now(timezone.utc)
        return rec.build_document(
            request_id="req123",
            username="user.bsky.app",
            generated_at=now,
            expires_at=now + timedelta(days=7),
            **kwargs,
        )

    def test_preserves_structure(self):
        doc = self._build(self._recorder())
        assert doc.request_id == "req123"
        assert doc.user_did == "did:plc:user"
        assert doc.feed_name == "your-feed"
        assert doc.regenerated is True
        assert doc.ranker_model == "heavy_ranker"
        assert doc.diversify is True
        assert len(doc.generator_outputs) == 1
        assert doc.generator_outputs[0].generator_name == "popularity"
        assert len(doc.final_candidates) == 2
        assert doc.ranking is not None and len(doc.ranking.rankings) == 2
        assert doc.order_after_rank == ["at://p/1", "at://p/2"]
        assert doc.final_order == ["at://p/2", "at://p/1"]
        assert doc.user_features[0].source == "two_tower"
        assert doc.user_features[0].num_embeddings == 1
        assert doc.politics_setting == 1.5
        assert [adjustment.model_dump() for adjustment in doc.politics_adjustments] == [
            {
                "at_uri": "at://p/1",
                "topic_score": 0.8,
                "score_multiplier": 1.4,
                "score_before": 0.5,
                "score_after": 0.7,
            },
            {
                "at_uri": "at://p/2",
                "topic_score": None,
                "score_multiplier": 1.0,
                "score_before": 0.5,
                "score_after": 0.5,
            },
        ]

    def test_strips_embeddings(self):
        doc = self._build(self._recorder())
        assert all(c.minilm_l12_embedding is None for c in doc.final_candidates)
        for result in doc.generator_outputs:
            assert all(c.minilm_l12_embedding is None for c in result.candidates)

    def test_truncates_content(self):
        rec = FeedDebugRecorder(feed_name="f", regenerated=False)
        rec.set_generate_request(_request())
        long = "x" * (CONTENT_SNIPPET_MAX + 50)
        rec.record_final_candidates([_candidate("at://p/1", content=long)])
        doc = self._build(rec)
        content = doc.final_candidates[0].content
        assert content is not None
        assert len(content) == CONTENT_SNIPPET_MAX

    def test_stamps_author_usernames(self):
        doc = self._build(
            self._recorder(),
            author_usernames={"did:plc:a": "alice.bsky.app"},
        )
        assert all(c.author_username == "alice.bsky.app" for c in doc.final_candidates)

    def test_includes_model_scores(self):
        rec = self._recorder()
        rec.record_model_scores("heavy_ranker", 1.0, {"at://p/1": 1.8, "at://p/2": -0.2})
        rec.record_model_scores("perspective", 2.0, {"at://p/1": 0.25, "at://p/2": 0.1})
        doc = self._build(rec)

        assert [e.model_name for e in doc.model_scores] == ["heavy_ranker", "perspective"]
        assert doc.model_scores[0].weight == 1.0
        assert {s.at_uri: s.score for s in doc.model_scores[0].scores} == {
            "at://p/1": 1.8,
            "at://p/2": -0.2,
        }
        assert doc.model_scores[1].weight == 2.0
        assert {s.at_uri: s.score for s in doc.model_scores[1].scores} == {
            "at://p/1": 0.25,
            "at://p/2": 0.1,
        }

    def test_model_scores_empty_when_no_ranking(self):
        rec = FeedDebugRecorder(feed_name="f", regenerated=False)
        rec.set_generate_request(_request())
        doc = self._build(rec)
        assert doc.model_scores == []
        assert doc.politics_setting is None
        assert doc.politics_adjustments == []

    def test_includes_diversification(self):
        rec = self._recorder()
        rec.record_diversification(
            [
                ("at://p/2", 0.9, 0.4, 0.3, 0.1, 0.6),
                ("at://p/1", 1.0, 1.0, 0.0, 0.0, 1.0),
            ]
        )
        doc = self._build(rec)
        assert [e.at_uri for e in doc.diversification] == ["at://p/2", "at://p/1"]
        assert doc.diversification[0].author_penalty == 0.3
        assert doc.diversification[0].content_penalty == 0.1
        assert doc.diversification[0].similarity_score == 0.6

    def test_author_dids_union(self):
        rec = FeedDebugRecorder(feed_name="f", regenerated=False)
        rec.set_generate_request(_request())
        rec.record_generator_output(
            CandidateResult(
                generator_name="popularity",
                candidates=[_candidate("at://p/1", author="did:plc:a")],
            )
        )
        rec.record_final_candidates([_candidate("at://p/2", author="did:plc:b")])
        assert rec.author_dids() == {"did:plc:a", "did:plc:b"}


def test_snapshot_diagnostics_use_one_followed_users_source():
    rec = FeedDebugRecorder(feed_name="your-feed", regenerated=False)
    rec.set_generate_request(
        CandidateGenerateRequest(
            generators=[GeneratorSpec(name="followed_users", weight=1.0)],
            user_did="did:plc:user",
            num_candidates=3,
            video_only=False,
            max_age_hours=168,
            infill=None,
        )
    )
    recent = _candidate("at://p/recent")
    older = _candidate("at://p/older")
    rec.record_generator_output(
        CandidateResult(
            generator_name="followed_users",
            candidates=[recent, older],
        )
    )
    rec.record_final_candidates([recent, older])
    rec.record_final_order(["at://p/recent", "at://p/older"])
    now = datetime.now(timezone.utc)

    snapshot = rec.build_pipeline_metadata(
        request_id="req", generated_at=now, expires_at=now + timedelta(minutes=15)
    )

    assert [diagnostic.mode for diagnostic in snapshot.generator_diagnostics] == ["primary"]
    assert [diagnostic.requested_count for diagnostic in snapshot.generator_diagnostics] == [3]
    assert [diagnostic.contributed_count for diagnostic in snapshot.generator_diagnostics] == [2]


class TestModelScoreCapture:
    """`record_model_scores` accumulates one entry per rank model, in call order."""

    def test_records_one_entry_per_model_in_order(self):
        rec = FeedDebugRecorder(feed_name="f", regenerated=False)
        rec.record_model_scores("heavy_ranker", 1.0, {"at://p/1": 0.8})
        rec.record_model_scores("perspective", 2.0, {"at://p/1": 0.25})

        assert rec.model_scores == [
            ("heavy_ranker", 1.0, {"at://p/1": 0.8}),
            ("perspective", 2.0, {"at://p/1": 0.25}),
        ]

    def test_copies_scores_dict_defensively(self):
        rec = FeedDebugRecorder(feed_name="f", regenerated=False)
        scores = {"at://p/1": 0.8}
        raw_scores = {"at://p/1": 0.8}
        rec.record_model_scores("heavy_ranker", 1.0, scores, raw_scores=raw_scores)
        scores["at://p/1"] = 0.0
        scores["at://p/2"] = 1.0
        raw_scores["at://p/1"] = 0.0
        raw_scores["at://p/2"] = 1.0

        assert rec.model_scores[0][2] == {"at://p/1": 0.8}
        assert rec.raw_model_scores["heavy_ranker"] == {"at://p/1": 0.8}

    def test_empty_when_not_recorded(self):
        rec = FeedDebugRecorder(feed_name="f", regenerated=False)
        assert rec.model_scores == []


class TestDiversificationCapture:
    """Diversification records the relevance + author/content penalty split."""

    def test_author_penalty_recorded(self):
        # Same author, no embeddings -> penalty is purely author similarity.
        a = CandidatePost(
            at_uri="at://a", score=1.0, author_did="did:plc:same", minilm_l12_embedding=None
        )
        b = CandidatePost(
            at_uri="at://b", score=0.5, author_did="did:plc:same", minilm_l12_embedding=None
        )
        rec = FeedDebugRecorder(feed_name="f", regenerated=False)
        with feed_debug_scope(rec):
            mmr_rerank([a, b])

        assert [e[0] for e in rec.diversification] == ["at://a", "at://b"]
        # First pick: selected on weighted relevance alone, no penalty.
        _, rel, score, author_pen, content_pen, similarity_score = rec.diversification[0]
        assert rel == pytest.approx(1.0)
        assert score == pytest.approx((1 - BETA) * 1.0)
        assert author_pen == pytest.approx(0.0)
        assert content_pen == pytest.approx(0.0)
        assert similarity_score == pytest.approx(0.0)
        # Second pick: author_penalty = BETA * AUTHOR_WEIGHT * 1.
        _, rel, score, author_pen, content_pen, similarity_score = rec.diversification[1]
        assert rel == pytest.approx(0.5)
        assert author_pen == pytest.approx(BETA * AUTHOR_WEIGHT * 1)
        assert content_pen == pytest.approx(0.0)
        assert score == pytest.approx((1 - BETA) * 0.5 - author_pen - content_pen)
        assert similarity_score == pytest.approx((author_pen + content_pen) / BETA)

    def test_content_penalty_recorded(self):
        # Different authors, identical embeddings -> penalty is purely content.
        emb = encode_float32_b64([1.0, 0.0, 0.0])
        a = CandidatePost(
            at_uri="at://a", score=1.0, author_did="did:plc:x", minilm_l12_embedding=emb
        )
        b = CandidatePost(
            at_uri="at://b", score=0.5, author_did="did:plc:y", minilm_l12_embedding=emb
        )
        rec = FeedDebugRecorder(feed_name="f", regenerated=False)
        with feed_debug_scope(rec):
            mmr_rerank([a, b])

        _, _, _, author_pen, content_pen, similarity_score = rec.diversification[1]
        # content_penalty = BETA * (1 - AUTHOR_WEIGHT) * cosine(=1).
        assert author_pen == pytest.approx(0.0)
        assert content_pen == pytest.approx(BETA * (1 - AUTHOR_WEIGHT) * 1.0)
        assert similarity_score == pytest.approx(content_pen / BETA)

    def test_no_recording_without_recorder(self):
        a = CandidatePost(
            at_uri="at://a", score=1.0, author_did="did:plc:x", minilm_l12_embedding=None
        )
        b = CandidatePost(
            at_uri="at://b", score=0.5, author_did="did:plc:x", minilm_l12_embedding=None
        )
        out = mmr_rerank([a, b])  # no active recorder -> must not raise
        assert [c.at_uri for c, _ in out] == ["at://a", "at://b"]


# ---------------------------------------------------------------------------
# build_pipeline_metadata
# ---------------------------------------------------------------------------


class TestBuildPipelineMetadata:
    def test_includes_generator_legend(self):
        rec = FeedDebugRecorder(feed_name="your-feed", regenerated=False)
        rec.set_generate_request(
            CandidateGenerateRequest(
                generators=[
                    GeneratorSpec(name="two_tower", weight=0.5),
                    GeneratorSpec(name="followed_users", weight=0.5),
                ],
                user_did="did:plc:user",
                num_candidates=30,
                video_only=False,
                max_age_hours=168,
                infill=None,
            )
        )
        rec.final_order = ["at://a"]
        rec.order_after_rank = ["at://a"]

        now = datetime(2026, 7, 12, 15, 30, tzinfo=timezone.utc)
        expires = now + timedelta(minutes=15)
        snap = rec.build_pipeline_metadata(request_id="req-1", generated_at=now, expires_at=expires)

        assert snap.request_id == "req-1"
        assert snap.feed_name == "your-feed"
        assert snap.generated_at == now
        assert len(snap.generator_legend) == 2
        assert snap.generator_legend[0].name == "two_tower"
        assert snap.generator_legend[0].weight == 0.5
        assert snap.generator_legend[0].score is None

    def test_author_and_media_flags_follow_final_uri_order(self):
        rec = FeedDebugRecorder(feed_name="your-feed", regenerated=False)
        rec.record_final_candidates(
            [
                CandidatePost(
                    at_uri="at://image",
                    author_did="did:plc:a",
                    contains_images=True,
                    contains_video=False,
                ),
                CandidatePost(
                    at_uri="at://video",
                    author_did="did:plc:b",
                    contains_images=False,
                    contains_video=True,
                ),
            ]
        )
        rec.record_final_order(["at://video", "at://missing", "at://image"])
        now = datetime.now(timezone.utc)

        snap = rec.build_pipeline_metadata(request_id="r", generated_at=now, expires_at=now)

        assert [
            (item.at_uri, item.author_did, item.contains_images, item.contains_video)
            for item in snap.items_meta
        ] == [
            ("at://video", "did:plc:b", False, True),
            ("at://missing", None, None, None),
            ("at://image", "did:plc:a", True, False),
        ]

    def test_per_uri_generators(self):
        rec = FeedDebugRecorder(feed_name="f", regenerated=False)
        rec.set_generate_request(
            CandidateGenerateRequest(
                generators=[GeneratorSpec(name="two_tower", weight=1.0)],
                user_did="did:plc:user",
                num_candidates=30,
                video_only=False,
                max_age_hours=168,
                infill=None,
            )
        )
        rec.generator_outputs = [
            CandidateResult(
                generator_name="two_tower",
                candidates=[
                    CandidatePost(at_uri="at://a", score=0.85, content="post a"),
                    CandidatePost(at_uri="at://b", score=0.70, content="post b"),
                ],
            )
        ]
        rec.final_order = ["at://a", "at://b"]
        rec.order_after_rank = ["at://a", "at://b"]

        now = datetime(2026, 7, 12, tzinfo=timezone.utc)
        snap = rec.build_pipeline_metadata(request_id="r", generated_at=now, expires_at=now)

        assert len(snap.items_meta) == 2
        gen_a = snap.items_meta[0].generators
        assert len(gen_a) == 1
        assert gen_a[0].name == "two_tower"
        assert gen_a[0].score == 1.0
        assert snap.items_meta[1].generators[0].score == 0.0
        assert snap.generator_diagnostics[0].requested_count == 30
        assert snap.generator_diagnostics[0].returned_count == 2
        assert snap.generator_diagnostics[0].contributed_count == 2

    @pytest.mark.parametrize(
        ("configure", "expected_reason"),
        [
            (
                lambda rec: setattr(rec, "ranker_model", "heavy_ranker"),
                "missing_candidate_embeddings",
            ),
            (
                lambda rec: rec.record_cutoff("rank_score", ["at://candidate"]),
                "quality_filters_removed_all",
            ),
        ],
    )
    def test_empty_snapshot_explains_downstream_candidate_removal(self, configure, expected_reason):
        rec = FeedDebugRecorder(feed_name="your-feed", regenerated=False)
        rec.set_generate_request(
            CandidateGenerateRequest(
                generators=[GeneratorSpec(name="followed_users", weight=1.0)],
                user_did="did:plc:user",
                num_candidates=30,
                video_only=False,
                max_age_hours=168,
                infill=None,
            )
        )
        rec.record_generator_output(
            CandidateResult(
                generator_name="followed_users",
                candidates=[CandidatePost(at_uri="at://candidate")],
            )
        )
        configure(rec)
        now = datetime(2026, 7, 12, tzinfo=timezone.utc)

        snapshot = rec.build_pipeline_metadata(request_id="empty", generated_at=now, expires_at=now)

        assert snapshot.items == []
        assert snapshot.generator_diagnostics[0].status == "empty"
        assert snapshot.generator_diagnostics[0].reason == expected_reason

    @pytest.mark.parametrize("top_score", [0.92, -0.2, 1.5])
    def test_per_uri_rank_and_model_scores(self, top_score):
        rec = FeedDebugRecorder(feed_name="f", regenerated=False)
        rec.set_generate_request(
            CandidateGenerateRequest(
                generators=[GeneratorSpec(name="two_tower", weight=1.0)],
                user_did="did:plc:user",
                num_candidates=30,
                video_only=False,
                max_age_hours=168,
                infill=None,
            )
        )
        rec.record_ranking(
            RankPredictResult(
                rankings=[
                    RankedCandidate(at_uri="at://a", rank=1, rank_score=top_score),
                    RankedCandidate(at_uri="at://b", rank=2, rank_score=top_score - 0.04),
                ]
            )
        )
        rec.record_model_scores(
            "heavy_ranker", 1.0, {"at://a": top_score, "at://b": top_score - 0.04}
        )
        rec.ranker_model = "heavy_ranker"
        rec.final_order = ["at://a", "at://b"]
        rec.order_after_rank = ["at://a", "at://b"]

        now = datetime(2026, 7, 12, tzinfo=timezone.utc)
        snap = rec.build_pipeline_metadata(request_id="r", generated_at=now, expires_at=now)

        assert snap.ranker_model == "heavy_ranker"
        item = snap.items_meta[0]
        assert item.rank == 1
        assert item.rank_score == top_score
        assert len(item.model_scores) == 1
        assert item.model_scores[0].name == "heavy_ranker"
        assert item.model_scores[0].weight == 1.0
        assert item.model_scores[0].score == top_score
        assert item.model_scores[0].raw_score is None
        assert item.politics_adjustment is None

    def test_raw_scores_survive_snapshot_serialization_without_changing_effective_scores(self):
        from ..documents import FeedSnapshotDocument

        rec = FeedDebugRecorder(feed_name="f", regenerated=False)
        rec.record_model_scores(
            "heavy_ranker",
            1.0,
            {"at://actual": 0.0, "at://imputed": 0.4},
            raw_scores={"at://actual": 0.0},
        )
        rec.record_final_order(["at://imputed", "at://actual"])
        now = datetime.now(timezone.utc)
        snapshot = rec.build_pipeline_metadata(request_id="r", generated_at=now, expires_at=now)

        restored = FeedSnapshotDocument.model_validate_json(snapshot.model_dump_json())

        assert [item.at_uri for item in restored.items_meta] == ["at://imputed", "at://actual"]
        assert [
            (item.model_scores[0].score, item.model_scores[0].raw_score)
            for item in restored.items_meta
        ] == [
            (0.4, None),
            (0.0, 0.0),
        ]

    @pytest.mark.parametrize("setting", [0.0, 1.0, 2.0])
    def test_politics_adjustments_follow_final_uri_order(self, setting):
        rec = FeedDebugRecorder(feed_name="your-feed", regenerated=False)
        rec.record_politics_adjustments(
            setting,
            [
                ("at://political", 1.0, setting, 0.6, 0.6 * setting),
                ("at://nonpolitical", 0.0, 1.0, 0.6, 0.6),
                ("at://missing", None, 1.0, 0.6, 0.6),
                ("at://discarded", 1.0, setting, 0.1, 0.1 * setting),
            ],
        )
        rec.record_final_order(["at://missing", "at://political", "at://nonpolitical"])
        now = datetime.now(timezone.utc)

        snap = rec.build_pipeline_metadata(request_id="r", generated_at=now, expires_at=now)

        assert [item.at_uri for item in snap.items_meta] == rec.final_order
        adjustments = [item.politics_adjustment for item in snap.items_meta]
        assert [adjustment.model_dump() for adjustment in adjustments if adjustment is not None] == [
            {
                "setting": setting,
                "topic_score": None,
                "score_multiplier": 1.0,
                "score_before": 0.6,
                "score_after": 0.6,
            },
            {
                "setting": setting,
                "topic_score": 1.0,
                "score_multiplier": setting,
                "score_before": 0.6,
                "score_after": 0.6 * setting,
            },
            {
                "setting": setting,
                "topic_score": 0.0,
                "score_multiplier": 1.0,
                "score_before": 0.6,
                "score_after": 0.6,
            },
        ]

    def test_diversification_metadata(self):
        rec = FeedDebugRecorder(feed_name="f", regenerated=False)
        rec.set_generate_request(
            CandidateGenerateRequest(
                generators=[GeneratorSpec(name="two_tower", weight=1.0)],
                user_did="did:plc:user",
                num_candidates=30,
                video_only=False,
                max_age_hours=168,
                infill=None,
            )
        )
        rec.diversify = True
        rec.diversification = [
            ("at://a", 1.0, 0.80, 0.15, 0.05, 0.7),
        ]
        rec.final_order = ["at://a"]
        rec.order_after_rank = ["at://a"]

        now = datetime(2026, 7, 12, tzinfo=timezone.utc)
        snap = rec.build_pipeline_metadata(request_id="r", generated_at=now, expires_at=now)

        assert snap.diversify is True
        div = snap.items_meta[0].diversification
        assert div is not None
        assert div.relevance == 1.0
        assert div.score == 0.80
        assert div.author_penalty == 0.15
        assert div.content_penalty == 0.05
        assert div.similarity_score == 0.7

    def test_diversification_none_when_not_diversified(self):
        rec = FeedDebugRecorder(feed_name="f", regenerated=False)
        rec.set_generate_request(
            CandidateGenerateRequest(
                generators=[GeneratorSpec(name="two_tower", weight=1.0)],
                user_did="did:plc:user",
                num_candidates=30,
                video_only=False,
                max_age_hours=168,
                infill=None,
            )
        )
        rec.diversify = False
        rec.final_order = ["at://a"]
        rec.order_after_rank = ["at://a"]

        now = datetime(2026, 7, 12, tzinfo=timezone.utc)
        snap = rec.build_pipeline_metadata(request_id="r", generated_at=now, expires_at=now)

        assert snap.diversify is False
        assert snap.items_meta[0].diversification is None
