"""Tests for the shared ranker pipeline."""

import asyncio
from datetime import UTC, datetime
from unittest.mock import MagicMock

import pytest
from pydantic import ValidationError

from ...models import (
    CandidatePost,
    RankedCandidate,
    RankModelSpec,
    RankPredictRequest,
    RankPredictResult,
)
from ..feed_debug import FeedDebugRecorder, feed_debug_scope
from . import predict as predict_module
from .base import RankerExecutionError, RankerResult
from .candidate_score import CandidateScoreRanker


class StubRanker:
    """A ranker that returns pre-configured raw scores keyed by `at_uri`."""

    def __init__(
        self,
        name: str,
        scores: dict[str, float],
        *,
        include_missing: bool = True,
    ):
        self._name = name
        self._scores = scores
        self._include_missing = include_missing

    @property
    def name(self) -> str:
        return self._name

    async def predict(self, es, user_did, candidates):
        rankings = [
            RankedCandidate(
                at_uri=candidate.at_uri,
                rank=idx,
                rank_score=self._scores.get(candidate.at_uri),
            )
            for idx, candidate in enumerate(candidates, start=1)
            if candidate.at_uri is not None
            and (self._include_missing or candidate.at_uri in self._scores)
        ]
        return RankerResult(model=self.name, result=RankPredictResult(rankings=rankings))


class ExplodingRanker:
    @property
    def name(self) -> str:
        return "exploding"

    async def predict(self, es, user_did, candidates):
        raise RuntimeError("downstream boom")


class HangingRanker:
    """A ranker that never returns within any reasonable per-model timeout."""

    def __init__(self, name: str):
        self._name = name

    @property
    def name(self) -> str:
        return self._name

    async def predict(self, es, user_did, candidates):
        await asyncio.sleep(9999)


class TimingOutRanker:
    """A ranker that raises TimeoutError immediately.

    Used instead of an actual hang + short timeout when the assertion also
    depends on a concurrently-running ranker's results, since racing a
    real sub-second `asyncio.wait_for` deadline against another task's
    completion is inherently timing-sensitive (flaky under CI scheduling
    jitter). This exercises the same except-TimeoutError handling in
    `_run_one` without depending on wall-clock timing.
    """

    def __init__(self, name: str):
        self._name = name

    @property
    def name(self) -> str:
        return self._name

    async def predict(self, es, user_did, candidates):
        raise TimeoutError("simulated timeout")


def _request(
    models: list[RankModelSpec],
    candidates: list[CandidatePost],
    *,
    politics: float = 1.0,
) -> RankPredictRequest:
    return RankPredictRequest(
        models=models,
        user_did="did:plc:user1",
        candidates=candidates,
        politics=politics,
    )


def test_run_predict_wraps_unexpected_ranker_failure(monkeypatch):
    monkeypatch.setattr(predict_module, "get_ranker", lambda name: ExplodingRanker())

    with pytest.raises(RankerExecutionError, match="Ranker 'exploding' failed: downstream boom"):
        asyncio.run(
            predict_module.run_predict(
                _request(
                    models=[RankModelSpec(name="exploding", weight=1.0)],
                    candidates=[CandidatePost(at_uri="at://post/1", score=0.5)],
                ),
                es=object(),
            )
        )


def test_run_predict_raises_for_unknown_model(monkeypatch):
    monkeypatch.setattr(predict_module, "get_ranker", lambda name: None)

    with pytest.raises(predict_module.RankModelNotFoundError):
        asyncio.run(
            predict_module.run_predict(
                _request(
                    models=[RankModelSpec(name="does_not_exist", weight=1.0)],
                    candidates=[CandidatePost(at_uri="at://post/1", score=0.5)],
                ),
                es=object(),
            )
        )


def test_run_predict_combines_supplied_scores_without_rescaling_or_clipping(monkeypatch):
    """Only weights are normalized; signed and above-one scores pass through."""
    candidates = [
        CandidatePost(at_uri="at://post/a", score=0.5),
        CandidatePost(at_uri="at://post/b", score=0.5),
    ]

    rankers = {
        "x": StubRanker("x", {"at://post/a": 2.0, "at://post/b": -1.0}),
        "y": StubRanker("y", {"at://post/a": 0.5, "at://post/b": 0.5}),
    }
    monkeypatch.setattr(predict_module, "get_ranker", lambda name: rankers[name])

    result = asyncio.run(
        predict_module.run_predict(
            _request(
                models=[
                    RankModelSpec(name="x", weight=3.0),
                    RankModelSpec(name="y", weight=1.0),
                ],
                candidates=candidates,
            ),
            es=object(),
        )
    )

    # combined(a) = (3/4)*2.0 + (1/4)*0.5 = 1.625
    # combined(b) = (3/4)*-1.0 + (1/4)*0.5 = -0.625
    assert [(r.at_uri, r.rank, r.rank_score) for r in result.rankings] == [
        ("at://post/a", 1, pytest.approx(1.625)),
        ("at://post/b", 2, pytest.approx(-0.625)),
    ]


@pytest.mark.parametrize(
    ("purpose", "expected"),
    [
        (0.0, [("a", 0.8), ("b", 0.2)]),
        (0.5, [("a", 0.55), ("c", 0.5), ("b", 0.45)]),
        (1.0, [("b", 0.7), ("c", 0.5), ("a", 0.3)]),
    ],
)
def test_run_predict_preserves_unit_range_heavy_and_perspective_blend(
    monkeypatch, purpose, expected
):
    """Production model scores keep their scale, weights, and median fallback."""
    candidates = [CandidatePost(at_uri=f"at://post/{suffix}") for suffix in "abc"]
    rankers = {
        "heavy_ranker": StubRanker("heavy_ranker", {"at://post/a": 0.8, "at://post/b": 0.2}),
        "perspective": StubRanker(
            "perspective", {"at://post/a": 0.3, "at://post/b": 0.7, "at://post/c": 0.5}
        ),
    }
    monkeypatch.setattr(predict_module, "get_ranker", lambda name: rankers[name])

    result = asyncio.run(
        predict_module.run_predict(
            _request(
                models=[
                    RankModelSpec(name="heavy_ranker", weight=1.0 - purpose),
                    RankModelSpec(name="perspective", weight=purpose),
                ],
                candidates=candidates,
            ),
            es=object(),
        )
    )

    assert [(r.at_uri, r.rank_score) for r in result.rankings] == [
        (f"at://post/{suffix}", pytest.approx(score)) for suffix, score in expected
    ]


def test_run_predict_uses_median_of_candidate_score_normalized_outputs(monkeypatch):
    candidates = [
        CandidatePost(at_uri="at://post/a", score=10.0),
        CandidatePost(at_uri="at://post/b", score=30.0),
        CandidatePost(at_uri="at://post/c", score=90.0),
        CandidatePost(at_uri="at://post/missing", score=None),
    ]
    rankers = {
        "candidate_score": CandidateScoreRanker(),
        "other": StubRanker(
            "other", {candidate.at_uri: 0.6 for candidate in candidates if candidate.at_uri}
        ),
    }
    monkeypatch.setattr(predict_module, "get_ranker", lambda name: rankers[name])

    result = asyncio.run(
        predict_module.run_predict(
            _request(
                models=[
                    RankModelSpec(name="candidate_score", weight=1.0),
                    RankModelSpec(name="other", weight=1.0),
                ],
                candidates=candidates,
            ),
            es=object(),
        )
    )

    # The candidate-score outputs are 0, .25, and 1. Their median (.25)
    # fills the missing contribution, since the other model scored that URI.
    assert [(r.at_uri, r.rank_score) for r in result.rankings] == [
        ("at://post/c", pytest.approx(0.8)),
        ("at://post/b", pytest.approx(0.425)),
        ("at://post/missing", pytest.approx(0.425)),
        ("at://post/a", pytest.approx(0.3)),
    ]


def test_run_predict_keeps_zero_weight_model_transparency_only(monkeypatch):
    candidates = [
        CandidatePost(at_uri="at://post/active"),
        CandidatePost(at_uri="at://post/inactive-only"),
    ]
    rankers = {
        "active": StubRanker("active", {"at://post/active": 0.8}),
        "inactive": StubRanker(
            "inactive",
            {"at://post/active": 0.1, "at://post/inactive-only": 1.0},
        ),
    }
    monkeypatch.setattr(predict_module, "get_ranker", lambda name: rankers[name])

    rec = FeedDebugRecorder(feed_name="f", regenerated=False)
    with feed_debug_scope(rec):
        result = asyncio.run(
            predict_module.run_predict(
                _request(
                    models=[
                        RankModelSpec(name="active", weight=1.0),
                        RankModelSpec(name="inactive", weight=0.0),
                    ],
                    candidates=candidates,
                ),
                es=object(),
            )
        )

    assert [(ranking.at_uri, ranking.rank_score) for ranking in result.rankings] == [
        ("at://post/active", pytest.approx(0.8))
    ]
    assert rec.model_scores == [
        ("active", 1.0, {"at://post/active": pytest.approx(0.8)}),
        (
            "inactive",
            0.0,
            {"at://post/active": pytest.approx(0.1)},
        ),
    ]


def test_run_predict_ignores_failure_from_zero_weight_model(monkeypatch):
    active = StubRanker("active", {"at://post/1": 0.8})
    rankers = {"active": active, "inactive": ExplodingRanker()}
    monkeypatch.setattr(predict_module, "get_ranker", lambda name: rankers[name])

    result = asyncio.run(
        predict_module.run_predict(
            _request(
                models=[
                    RankModelSpec(name="active", weight=1.0),
                    RankModelSpec(name="inactive", weight=0.0),
                ],
                candidates=[CandidatePost(at_uri="at://post/1")],
            ),
            es=object(),
        )
    )

    assert [(ranking.at_uri, ranking.rank_score) for ranking in result.rankings] == [
        ("at://post/1", pytest.approx(0.8))
    ]


@pytest.mark.parametrize(
    ("politics", "expected"),
    [
        (
            0.5,
            [
                ("at://post/non-political", 1, pytest.approx(0.4)),
                ("at://post/partly-political", 2, pytest.approx(0.2625)),
                ("at://post/political", 3, pytest.approx(0.15)),
            ],
        ),
        (
            1.0,
            [
                ("at://post/non-political", 1, pytest.approx(0.4)),
                ("at://post/partly-political", 2, pytest.approx(0.35)),
                ("at://post/political", 3, pytest.approx(0.3)),
            ],
        ),
        (
            2.0,
            [
                ("at://post/political", 1, pytest.approx(0.6)),
                ("at://post/partly-political", 2, pytest.approx(0.525)),
                ("at://post/non-political", 3, pytest.approx(0.4)),
            ],
        ),
    ],
)
def test_run_predict_applies_politics_multiplier_after_combining_models(
    monkeypatch, politics, expected
):
    candidates = [
        CandidatePost(at_uri="at://post/non-political", politics_score=None),
        CandidatePost(at_uri="at://post/political", politics_score=1.0),
        CandidatePost(at_uri="at://post/partly-political", politics_score=0.5),
    ]
    ranker = StubRanker(
        "x",
        {
            "at://post/non-political": 0.4,
            "at://post/political": 0.3,
            "at://post/partly-political": 0.35,
        },
    )
    monkeypatch.setattr(predict_module, "get_ranker", lambda _name: ranker)

    result = asyncio.run(
        predict_module.run_predict(
            _request(
                models=[RankModelSpec(name="x", weight=1.0)],
                candidates=candidates,
                politics=politics,
            ),
            es=object(),
        )
    )

    assert [
        (ranking.at_uri, ranking.rank, ranking.rank_score) for ranking in result.rankings
    ] == expected


def test_run_predict_drops_candidates_with_no_valid_scores(monkeypatch):
    """Candidates with no valid score from any ranker are excluded."""
    candidates = [
        CandidatePost(at_uri="at://post/a", score=0.5),
        CandidatePost(at_uri="at://post/b", score=0.5),
    ]
    rankers = {
        "x": StubRanker("x", {"at://post/a": 1.0}),
    }
    monkeypatch.setattr(predict_module, "get_ranker", lambda name: rankers[name])

    result = asyncio.run(
        predict_module.run_predict(
            _request(models=[RankModelSpec(name="x", weight=1.0)], candidates=candidates),
            es=object(),
        )
    )

    assert [(r.at_uri, r.rank, r.rank_score) for r in result.rankings] == [
        ("at://post/a", 1, pytest.approx(1.0)),
    ]


@pytest.mark.parametrize(
    ("score_a", "score_c", "expected"),
    [(10.0, 0.0, [7.5, 3.75, 0.0]), (-2.0, -6.0, [-1.5, -3.0, -4.5])],
)
def test_run_predict_uses_ranker_median_for_explicit_missing_score(
    monkeypatch, score_a, score_c, expected
):
    """A valid candidate missing one ranker's score gets that ranker's median score."""
    candidates = [
        CandidatePost(at_uri="at://post/a", score=0.5),
        CandidatePost(at_uri="at://post/b", score=0.5),
        CandidatePost(at_uri="at://post/c", score=0.5),
    ]
    rankers = {
        "x": StubRanker("x", {"at://post/a": score_a, "at://post/c": score_c}),
        "y": StubRanker(
            "y",
            {"at://post/a": 0.0, "at://post/b": 0.0, "at://post/c": 0.0},
        ),
    }
    monkeypatch.setattr(predict_module, "get_ranker", lambda name: rankers[name])

    result = asyncio.run(
        predict_module.run_predict(
            _request(
                models=[
                    RankModelSpec(name="x", weight=3.0),
                    RankModelSpec(name="y", weight=1.0),
                ],
                candidates=candidates,
            ),
            es=object(),
        )
    )

    assert [(r.at_uri, r.rank, r.rank_score) for r in result.rankings] == [
        ("at://post/a", 1, pytest.approx(expected[0])),
        ("at://post/b", 2, pytest.approx(expected[1])),
        ("at://post/c", 3, pytest.approx(expected[2])),
    ]


@pytest.mark.parametrize(
    ("score_a", "score_c", "expected"),
    [(10.0, 0.0, [7.5, 3.75, 0.0]), (-2.0, -6.0, [-1.5, -3.0, -4.5])],
)
def test_run_predict_uses_ranker_median_for_omitted_score(
    monkeypatch, score_a, score_c, expected
):
    """Median fallback also applies when a ranker omits a still-valid candidate."""
    candidates = [
        CandidatePost(at_uri="at://post/a", score=0.5),
        CandidatePost(at_uri="at://post/b", score=0.5),
        CandidatePost(at_uri="at://post/c", score=0.5),
    ]
    rankers = {
        "x": StubRanker(
            "x",
            {"at://post/a": score_a, "at://post/c": score_c},
            include_missing=False,
        ),
        "y": StubRanker(
            "y",
            {"at://post/a": 0.0, "at://post/b": 0.0, "at://post/c": 0.0},
        ),
    }
    monkeypatch.setattr(predict_module, "get_ranker", lambda name: rankers[name])

    result = asyncio.run(
        predict_module.run_predict(
            _request(
                models=[
                    RankModelSpec(name="x", weight=3.0),
                    RankModelSpec(name="y", weight=1.0),
                ],
                candidates=candidates,
            ),
            es=object(),
        )
    )

    assert [(r.at_uri, r.rank, r.rank_score) for r in result.rankings] == [
        ("at://post/a", 1, pytest.approx(expected[0])),
        ("at://post/b", 2, pytest.approx(expected[1])),
        ("at://post/c", 3, pytest.approx(expected[2])),
    ]


def test_run_predict_ignores_ranker_with_no_valid_scores(monkeypatch):
    """A ranker with no valid scores does not dilute weights or crash."""
    candidates = [
        CandidatePost(at_uri="at://post/a", score=0.5),
        CandidatePost(at_uri="at://post/b", score=0.5),
    ]
    rankers = {
        "x": StubRanker("x", {"at://post/a": 1.0, "at://post/b": 0.0}),
        "empty": StubRanker("empty", {}),
    }
    monkeypatch.setattr(predict_module, "get_ranker", lambda name: rankers[name])

    result = asyncio.run(
        predict_module.run_predict(
            _request(
                models=[
                    RankModelSpec(name="x", weight=1.0),
                    RankModelSpec(name="empty", weight=9.0),
                ],
                candidates=candidates,
            ),
            es=object(),
        )
    )

    assert [(r.at_uri, r.rank, r.rank_score) for r in result.rankings] == [
        ("at://post/a", 1, pytest.approx(1.0)),
        ("at://post/b", 2, pytest.approx(0.0)),
    ]


def test_run_predict_excludes_timed_out_ranker_without_losing_fast_ranker(monkeypatch):
    """A ranker that exceeds the per-model timeout is excluded from the
    combination (same as an empty-result ranker), and does not cause a
    concurrently-running fast ranker's results to be discarded."""
    candidates = [
        CandidatePost(at_uri="at://post/a", score=0.5),
        CandidatePost(at_uri="at://post/b", score=0.5),
    ]
    rankers = {
        "x": StubRanker("x", {"at://post/a": 1.0, "at://post/b": 0.0}),
        "slow": TimingOutRanker("slow"),
    }
    monkeypatch.setattr(predict_module, "get_ranker", lambda name: rankers[name])

    result = asyncio.run(
        predict_module.run_predict(
            _request(
                models=[
                    RankModelSpec(name="x", weight=1.0),
                    RankModelSpec(name="slow", weight=9.0),
                ],
                candidates=candidates,
            ),
            es=object(),
        )
    )

    assert [(r.at_uri, r.rank, r.rank_score) for r in result.rankings] == [
        ("at://post/a", 1, pytest.approx(1.0)),
        ("at://post/b", 2, pytest.approx(0.0)),
    ]


def test_run_predict_wait_for_actually_times_out_a_hanging_ranker(monkeypatch):
    """Sanity check that a genuinely hanging ranker is bounded by
    `_RANK_MODEL_TIMEOUT_SEC` via `asyncio.wait_for`, not just handled when
    the exception is raised directly (as in the test above)."""
    monkeypatch.setattr(predict_module, "_RANK_MODEL_TIMEOUT_SEC", 0.01)
    candidates = [CandidatePost(at_uri="at://post/a", score=0.5)]
    rankers = {"slow": HangingRanker("slow")}
    monkeypatch.setattr(predict_module, "get_ranker", lambda name: rankers[name])

    result = asyncio.run(
        predict_module.run_predict(
            _request(models=[RankModelSpec(name="slow", weight=1.0)], candidates=candidates),
            es=object(),
        )
    )

    assert result.rankings == []


def test_run_predict_records_empty_model_scores_for_empty_ranker(monkeypatch):
    """Feed debug includes configured rankers that had no valid scores."""
    candidates = [
        CandidatePost(at_uri="at://post/a", score=0.5),
        CandidatePost(at_uri="at://post/b", score=0.5),
    ]
    rankers = {
        "x": StubRanker("x", {"at://post/a": 1.0, "at://post/b": 0.0}),
        "empty": StubRanker("empty", {}),
    }
    monkeypatch.setattr(predict_module, "get_ranker", lambda name: rankers[name])

    rec = FeedDebugRecorder(feed_name="f", regenerated=False)
    with feed_debug_scope(rec):
        asyncio.run(
            predict_module.run_predict(
                _request(
                    models=[
                        RankModelSpec(name="x", weight=1.0),
                        RankModelSpec(name="empty", weight=9.0),
                    ],
                    candidates=candidates,
                ),
                es=object(),
            )
        )

    assert rec.model_scores == [
        ("x", 1.0, {"at://post/a": pytest.approx(1.0), "at://post/b": pytest.approx(0.0)}),
        ("empty", 9.0, {}),
    ]


def test_run_predict_returns_empty_when_no_ranker_has_valid_scores(monkeypatch):
    candidates = [
        CandidatePost(at_uri="at://post/a", score=0.5),
        CandidatePost(at_uri="at://post/b", score=0.5),
    ]
    rankers = {
        "empty": StubRanker("empty", {}),
    }
    monkeypatch.setattr(predict_module, "get_ranker", lambda name: rankers[name])

    result = asyncio.run(
        predict_module.run_predict(
            _request(models=[RankModelSpec(name="empty", weight=1.0)], candidates=candidates),
            es=object(),
        )
    )

    assert result.rankings == []


def test_run_predict_treats_zero_scores_as_valid(monkeypatch):
    candidates = [
        CandidatePost(at_uri="at://post/a", score=0.5),
        CandidatePost(at_uri="at://post/b", score=0.5),
    ]
    rankers = {
        "x": StubRanker("x", {"at://post/a": 0.0}),
    }
    monkeypatch.setattr(predict_module, "get_ranker", lambda name: rankers[name])

    result = asyncio.run(
        predict_module.run_predict(
            _request(models=[RankModelSpec(name="x", weight=1.0)], candidates=candidates),
            es=object(),
        )
    )

    assert [(r.at_uri, r.rank, r.rank_score) for r in result.rankings] == [
        ("at://post/a", 1, pytest.approx(0.0)),
    ]


def test_run_predict_records_supplied_model_scores_and_weight(monkeypatch):
    """`record_model_scores` is invoked once per configured model with its
    weight and supplied per-uri scores — and the final combined
    score is not separately recorded there (it's captured via `record_ranking`
    by the caller)."""
    candidates = [
        CandidatePost(at_uri="at://post/a", score=0.5),
        CandidatePost(at_uri="at://post/b", score=0.5),
    ]
    rankers = {
        "x": StubRanker("x", {"at://post/a": 2.0, "at://post/b": 0.0}),
        "y": StubRanker("y", {"at://post/a": 0.5, "at://post/b": -0.5}),
    }
    monkeypatch.setattr(predict_module, "get_ranker", lambda name: rankers[name])

    rec = FeedDebugRecorder(feed_name="f", regenerated=False)
    with feed_debug_scope(rec):
        asyncio.run(
            predict_module.run_predict(
                _request(
                    models=[
                        RankModelSpec(name="x", weight=2.0),
                        RankModelSpec(name="y", weight=1.0),
                    ],
                    candidates=candidates,
                ),
                es=object(),
            )
        )

    assert rec.model_scores == [
        ("x", 2.0, {"at://post/a": pytest.approx(2.0), "at://post/b": pytest.approx(0.0)}),
        ("y", 1.0, {"at://post/a": pytest.approx(0.5), "at://post/b": pytest.approx(-0.5)}),
    ]


@pytest.mark.parametrize("include_missing", [False, True])
def test_run_predict_preserves_actual_scores_before_median_filling(monkeypatch, include_missing):
    uris = ["at://post/zero", "at://post/median", "at://post/high", "at://post/missing"]
    predictions = dict(zip(uris[:3], [0.0, 0.4, 0.8]))
    rankers = {
        "heavy_ranker": StubRanker("heavy_ranker", predictions, include_missing=include_missing),
        "perspective": StubRanker("perspective", dict.fromkeys(uris, 0.2)),
    }
    monkeypatch.setattr(predict_module, "get_ranker", lambda name: rankers[name])
    rec = FeedDebugRecorder(feed_name="f", regenerated=False)

    with feed_debug_scope(rec):
        result = asyncio.run(
            predict_module.run_predict(
                _request(
                    models=[
                        RankModelSpec(name="heavy_ranker", weight=1.0),
                        RankModelSpec(name="perspective", weight=1.0),
                    ],
                    candidates=[CandidatePost(at_uri=uri) for uri in uris],
                ),
                es=object(),
            )
        )

    assert [(item.at_uri, item.rank_score) for item in result.rankings] == [
        (uris[2], pytest.approx(0.5)),
        (uris[1], pytest.approx(0.3)),
        (uris[3], pytest.approx(0.3)),
        (uris[0], pytest.approx(0.1)),
    ]
    assert rec.model_scores[0] == (
        "heavy_ranker", 1.0, {**predictions, uris[3]: 0.4}
    )
    rec.record_final_order([item.at_uri for item in result.rankings])
    now = datetime.now(UTC)
    snapshot = rec.build_pipeline_metadata(request_id="r", generated_at=now, expires_at=now)
    scores = {item.at_uri: item.model_scores[0] for item in snapshot.items_meta}

    assert scores[uris[0]].raw_score == 0.0
    # A real prediction equal to the median remains distinguishable from its substitute.
    assert scores[uris[1]].raw_score == scores[uris[1]].score == 0.4
    assert scores[uris[3]].raw_score is None
    assert scores[uris[3]].score == 0.4


def test_run_predict_records_politics_score_adjustments(monkeypatch):
    candidates = [
        CandidatePost(at_uri="at://post/missing", politics_score=None),
        CandidatePost(at_uri="at://post/partial", politics_score=0.5),
        CandidatePost(at_uri="at://post/full", politics_score=1.0),
    ]
    ranker = StubRanker(
        "x",
        {
            "at://post/missing": 0.4,
            "at://post/partial": 0.3,
            "at://post/full": 0.2,
        },
    )
    monkeypatch.setattr(predict_module, "get_ranker", lambda _name: ranker)

    rec = FeedDebugRecorder(feed_name="f", regenerated=False)
    with feed_debug_scope(rec):
        asyncio.run(
            predict_module.run_predict(
                _request(
                    models=[RankModelSpec(name="x", weight=1.0)],
                    candidates=candidates,
                    politics=1.5,
                ),
                es=object(),
            )
        )

    assert rec.politics_setting == 1.5
    assert rec.politics_adjustments == [
        ("at://post/missing", None, 1.0, 0.4, 0.4),
        ("at://post/partial", 0.5, 1.25, 0.3, pytest.approx(0.375)),
        ("at://post/full", 1.0, 1.5, 0.2, pytest.approx(0.3)),
    ]


def test_run_predict_preserves_duplicate_candidate_count(monkeypatch):
    """Combination is keyed by `at_uri` (raw scores collapse last-write-wins
    for duplicate uris), but the output still contains one ranking per input
    candidate, with same-uri ties broken by original candidate order."""
    candidates = [
        CandidatePost(at_uri="at://post/a", score=0.5),
        CandidatePost(at_uri="at://post/a", score=0.9),
        CandidatePost(at_uri="at://post/b", score=0.4),
    ]
    rankers = {
        "x": StubRanker("x", {"at://post/a": 0.5, "at://post/b": 0.5}),
    }
    monkeypatch.setattr(predict_module, "get_ranker", lambda name: rankers[name])

    result = asyncio.run(
        predict_module.run_predict(
            _request(models=[RankModelSpec(name="x", weight=1.0)], candidates=candidates),
            es=object(),
        )
    )

    assert [r.at_uri for r in result.rankings] == ["at://post/a", "at://post/a", "at://post/b"]
    assert all(r.rank_score == pytest.approx(0.5) for r in result.rankings)
    assert [r.rank for r in result.rankings] == [1, 2, 3]


def test_rank_predict_request_requires_user_did():
    with pytest.raises(ValidationError, match="user_did"):
        RankPredictRequest(  # pyright: ignore[reportCallIssue]
            models=[RankModelSpec(name="heavy_ranker", weight=1.0)],
            candidates=[CandidatePost(at_uri="at://post/1", score=0.5)],
        )


# --- collect_model_scores / combine_scores ----------------------------------

# Two models over three posts; model b has no score for p3.
RAW_SCORES = {
    "a": {"at://p1": 1.0, "at://p2": 0.0, "at://p3": 0.5},
    "b": {"at://p1": 0.0, "at://p2": 1.0},
}
NO_POLITICS = [("at://p1", None), ("at://p2", None), ("at://p3", None)]


def _ranked(combined: predict_module.CombinedScores) -> list[tuple[str, int, float | None]]:
    return [(r.at_uri, r.rank, r.rank_score) for r in combined.rankings]


@pytest.mark.parametrize(
    ("weights", "expected"),
    [
        # a weighs 3/4: p3 gets b's median (0.5) and lands between p1 and p2.
        ((3.0, 1.0), [("at://p1", 1, 0.75), ("at://p3", 2, 0.5), ("at://p2", 3, 0.25)]),
        # Same raw scores, new weights: the order flips without re-running a model.
        ((1.0, 3.0), [("at://p2", 1, 0.75), ("at://p3", 2, 0.5), ("at://p1", 3, 0.25)]),
    ],
)
def test_combine_scores_blends_normalized_weights_with_median_fill(weights, expected):
    combined = predict_module.combine_scores(
        [("a", weights[0]), ("b", weights[1])], RAW_SCORES, NO_POLITICS, None
    )

    assert _ranked(combined) == [(u, r, pytest.approx(s)) for u, r, s in expected]
    assert combined.scores_by_model["b"] == {"at://p1": 0.0, "at://p2": 1.0, "at://p3": 0.5}
    assert combined.dropped_candidate_count == 0


def test_combine_scores_drops_candidates_only_a_zero_weight_model_scored():
    combined = predict_module.combine_scores(
        # "gone" failed or timed out: it has no entry in the raw scores.
        [("a", 1.0), ("z", 0.0), ("gone", 1.0)],
        {"a": {"at://p1": 0.4}, "z": {"at://p1": 0.9, "at://p2": 0.9}},
        [("at://p1", None), ("at://p2", None)],
        None,
    )

    assert _ranked(combined) == [("at://p1", 1, pytest.approx(0.4))]
    assert combined.dropped_candidate_count == 1
    assert combined.scores_by_model == {"a": {"at://p1": 0.4}, "z": {"at://p1": 0.9}}


def test_combine_scores_applies_politics_multiplier_and_reports_adjustments():
    combined = predict_module.combine_scores(
        [("a", 1.0)],
        {"a": {"at://p1": 0.3, "at://p2": 0.4}},
        [("at://p1", 1.0), ("at://p2", None)],
        2.0,
    )

    assert _ranked(combined) == [
        ("at://p1", 1, pytest.approx(0.6)),
        ("at://p2", 2, pytest.approx(0.4)),
    ]
    assert combined.politics_multiplier == 2.0
    assert combined.politics_adjustments == [
        ("at://p1", 1.0, 2.0, 0.3, pytest.approx(0.6)),
        ("at://p2", None, 1.0, 0.4, 0.4),
    ]


def test_combine_scores_without_politics_setting_uses_multiplier_one():
    combined = predict_module.combine_scores(
        [("a", 1.0)], {"a": {"at://p1": 0.3}}, [("at://p1", 1.0)], None
    )

    assert combined.politics_multiplier == 1.0
    assert _ranked(combined) == [("at://p1", 1, pytest.approx(0.3))]


def test_combine_scores_breaks_ties_by_candidate_order():
    combined = predict_module.combine_scores(
        [("a", 1.0)],
        {"a": {"at://p1": 0.5, "at://p2": 0.5, "at://p3": 0.5}},
        [("at://p3", None), ("at://p1", None), ("at://p2", None)],
        None,
    )

    assert [r.at_uri for r in combined.rankings] == ["at://p3", "at://p1", "at://p2"]


def test_combine_scores_records_nothing_and_leaves_inputs_untouched(monkeypatch):
    raw = {"a": {"at://p1": 1.0}, "b": {"at://p2": 0.0}}
    candidates = [("at://p1", 0.5), ("at://p2", None)]
    collector = MagicMock()
    monkeypatch.setattr("app.lib.metrics._metric_collector", collector)
    recorder = FeedDebugRecorder(feed_name="following", regenerated=False)

    with feed_debug_scope(recorder):
        predict_module.combine_scores([("a", 1.0), ("b", 1.0)], raw, candidates, 1.5)

    assert raw == {"a": {"at://p1": 1.0}, "b": {"at://p2": 0.0}}
    assert candidates == [("at://p1", 0.5), ("at://p2", None)]
    collector.record.assert_not_called()
    assert recorder.model_scores == []
    assert recorder.politics_setting is None


def test_collect_model_scores_keeps_raw_scores_and_skips_timeouts_and_disabled_failures(
    monkeypatch,
):
    candidates = [
        CandidatePost(at_uri="at://p1", politics_score=0.2),
        CandidatePost(at_uri="at://p2"),
    ]
    rankers = {
        "a": StubRanker("a", {"at://p1": 7.0}),
        "slow": TimingOutRanker("slow"),
        "exploding": ExplodingRanker(),
    }
    monkeypatch.setattr(predict_module, "get_ranker", lambda name: rankers[name])

    collected = asyncio.run(
        predict_module.collect_model_scores(
            _request(
                models=[
                    RankModelSpec(name="a", weight=1.0),
                    RankModelSpec(name="slow", weight=1.0),
                    RankModelSpec(name="exploding", weight=0.0),
                ],
                candidates=candidates,
                politics=2.0,
            ),
            es=object(),
        )
    )

    assert collected.models == [("a", 1.0), ("slow", 1.0), ("exploding", 0.0)]
    assert collected.returned_models == [("a", 1.0)]
    # Unscaled and unfilled: p2 has no score from a.
    assert collected.raw_scores_by_model == {"a": {"at://p1": 7.0}}
    assert collected.candidates == [("at://p1", 0.2), ("at://p2", None)]


def test_run_predict_equals_combine_of_collected_scores(monkeypatch):
    candidates = [
        CandidatePost(at_uri="at://p1", politics_score=1.0),
        CandidatePost(at_uri="at://p2"),
        CandidatePost(at_uri="at://p3", politics_score=0.5),
    ]
    rankers = {
        "a": StubRanker("a", RAW_SCORES["a"]),
        "b": StubRanker("b", RAW_SCORES["b"], include_missing=False),
    }
    monkeypatch.setattr(predict_module, "get_ranker", lambda name: rankers[name])
    request = _request(
        models=[RankModelSpec(name="a", weight=2.0), RankModelSpec(name="b", weight=1.0)],
        candidates=candidates,
        politics=1.5,
    )

    result = asyncio.run(predict_module.run_predict(request, es=object()))
    collected = asyncio.run(predict_module.collect_model_scores(request, es=object()))
    combined = predict_module.combine_scores(
        collected.returned_models,
        collected.raw_scores_by_model,
        collected.candidates,
        request.politics,
    )

    assert result.rankings == combined.rankings


class TimesOutFirstRanker:
    """Times out on its first call and returns `scores` on every later call.

    Two request entries with the same name share one ranker, so this lets one
    copy time out while the other returns. asyncio.gather starts the calls in
    request order, so the first copy is the one that times out.
    """

    def __init__(self, name: str, scores: dict[str, float]):
        self._name = name
        self._stub = StubRanker(name, scores)
        self.calls = 0

    @property
    def name(self) -> str:
        return self._name

    async def predict(self, es, user_did, candidates):
        self.calls += 1
        if self.calls == 1:
            raise TimeoutError("simulated timeout")
        return await self._stub.predict(es, user_did, candidates)


def test_run_predict_leaves_a_timed_out_duplicate_copy_out_of_the_blend(monkeypatch):
    candidates = [CandidatePost(at_uri="at://p1"), CandidatePost(at_uri="at://p2")]
    rankers = {
        "a": TimesOutFirstRanker("a", {"at://p1": 1.0, "at://p2": 0.0}),
        "b": StubRanker("b", {"at://p1": 0.0, "at://p2": 1.0}),
    }
    monkeypatch.setattr(predict_module, "get_ranker", lambda name: rankers[name])
    request = _request(
        models=[
            RankModelSpec(name="a", weight=1.0),  # times out
            RankModelSpec(name="a", weight=3.0),
            RankModelSpec(name="b", weight=1.0),
        ],
        candidates=candidates,
    )

    collected = asyncio.run(predict_module.collect_model_scores(request, es=object()))
    assert collected.models == [("a", 1.0), ("a", 3.0), ("b", 1.0)]
    assert collected.returned_models == [("a", 3.0), ("b", 1.0)]

    rankers["a"].calls = 0
    result = asyncio.run(predict_module.run_predict(request, es=object()))

    # Blend of a (weight 3) and b (weight 1) only: p1 = 3/4 * 1.0, p2 = 1/4 * 1.0.
    # Counting the timed-out copy's weight would give 0.8 and 0.2.
    assert [(r.at_uri, r.rank, r.rank_score) for r in result.rankings] == [
        ("at://p1", 1, pytest.approx(0.75)),
        ("at://p2", 2, pytest.approx(0.25)),
    ]


def test_run_predict_records_collected_scores_for_the_preview_pile(monkeypatch):
    candidates = [
        CandidatePost(at_uri="at://p1", politics_score=0.5),
        CandidatePost(at_uri="at://p2"),
    ]
    rankers = {
        "a": StubRanker("a", {"at://p1": 0.9, "at://p2": 0.1}),
        "late": TimingOutRanker("late"),
        "off": StubRanker("off", {"at://p1": 0.3}, include_missing=False),
    }
    monkeypatch.setattr(predict_module, "get_ranker", lambda name: rankers[name])
    request = _request(
        models=[
            RankModelSpec(name="a", weight=1.0),
            RankModelSpec(name="late", weight=1.0),
            RankModelSpec(name="off", weight=0.0),
        ],
        candidates=candidates,
    )
    recorder = FeedDebugRecorder(feed_name="your-feed", regenerated=False)

    async def run():
        with feed_debug_scope(recorder):
            return await predict_module.run_predict(request, es=object())

    asyncio.run(run())

    collected = recorder.collected_scores
    assert collected is not None
    assert collected.returned_models == [("a", 1.0), ("off", 0.0)]
    # The timed-out model is absent, not an empty dict as in raw_model_scores.
    assert collected.raw_scores_by_model == {
        "a": {"at://p1": 0.9, "at://p2": 0.1},
        "off": {"at://p1": 0.3},
    }
    assert recorder.raw_model_scores["late"] == {}
    assert collected.candidates == [("at://p1", 0.5), ("at://p2", None)]
