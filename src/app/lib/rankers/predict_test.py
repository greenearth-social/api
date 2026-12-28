"""Tests for the shared ranker pipeline."""

import asyncio
from datetime import UTC, datetime
from unittest.mock import AsyncMock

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
from .base import RankerError, RankerExecutionError, RankerResult, RankerTimeoutError
from .candidate_score import CandidateScoreRanker
from .heavy_ranker import HeavyRanker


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


@pytest.mark.parametrize("weight", [0.0, 1.0])
def test_run_predict_raises_for_unknown_model_even_when_disabled(monkeypatch, weight):
    active = StubRanker("active", {"at://post/1": 0.8})
    monkeypatch.setattr(predict_module, "get_ranker", {"active": active}.get)

    with pytest.raises(predict_module.RankModelNotFoundError):
        asyncio.run(
            predict_module.run_predict(
                _request(
                    models=[
                        RankModelSpec(name="active", weight=1.0),
                        RankModelSpec(name="does_not_exist", weight=weight),
                    ],
                    candidates=[CandidatePost(at_uri="at://post/1", score=0.5)],
                ),
                es=object(),
            )
        )


def test_run_predict_floors_only_the_combined_score_without_rescaling(monkeypatch):
    """Only the combined score has a zero floor; values above one pass through."""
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
    # combined(b) = (3/4)*-1.0 + (1/4)*0.5 = -0.625, floored to zero.
    assert [(r.at_uri, r.rank, r.rank_score) for r in result.rankings] == [
        ("at://post/a", 1, pytest.approx(1.625)),
        ("at://post/b", 2, pytest.approx(0.0)),
    ]


@pytest.mark.parametrize("politics", [0.5, 1.0, 2.0])
def test_run_predict_blends_signed_scores_before_floor_and_politics(monkeypatch, politics):
    candidates = [
        CandidatePost(at_uri=f"at://post/{name}", politics_score=1.0)
        for name in ("positive", "more-negative", "less-negative", "unscored")
    ]
    heavy_scores = {
        "at://post/positive": -0.5,
        "at://post/more-negative": -0.9,
        "at://post/less-negative": -0.95,
    }
    perspective_scores = {
        "at://post/positive": 0.8,
        "at://post/more-negative": 0.1,
        "at://post/less-negative": 0.8,
    }
    rankers = {
        "heavy_ranker": StubRanker("heavy_ranker", heavy_scores),
        "perspective": StubRanker("perspective", perspective_scores),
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
                    candidates=candidates,
                    politics=politics,
                ),
                es=object(),
            )
        )

    # (-0.5 + 0.8) / 2 stays 0.15, rather than 0.4 from flooring the model.
    # Negative blends tie at zero in input order; unscored posts stay excluded.
    assert [(r.at_uri, r.rank_score) for r in result.rankings] == [
        ("at://post/positive", pytest.approx(0.15 * politics)),
        ("at://post/more-negative", 0.0),
        ("at://post/less-negative", 0.0),
    ]
    assert rec.model_scores == [
        ("heavy_ranker", 1.0, heavy_scores),
        ("perspective", 1.0, perspective_scores),
    ]
    assert rec.politics_adjustments == [
        ("at://post/positive", 1.0, politics, pytest.approx(0.15), pytest.approx(0.15 * politics)),
        ("at://post/more-negative", 1.0, politics, 0.0, 0.0),
        ("at://post/less-negative", 1.0, politics, 0.0, 0.0),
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


def test_run_predict_keeps_zero_weight_scores_for_transparency_only(monkeypatch):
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
    inactive_predict = AsyncMock(wraps=rankers["inactive"].predict)
    monkeypatch.setattr(rankers["inactive"], "predict", inactive_predict)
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
        ("inactive", 0.0, {"at://post/active": pytest.approx(0.1)}),
    ]
    assert rec.raw_model_scores["inactive"] == {
        "at://post/active": 0.1,
        "at://post/inactive-only": 1.0,
    }
    inactive_predict.assert_awaited_once()


@pytest.mark.parametrize("failure", ["error", "timeout", "hang"])
def test_run_predict_ignores_zero_weight_errors_and_timeouts(monkeypatch, failure):
    active = StubRanker("active", {"at://post/1": 0.8})
    inactive = {
        "error": ExplodingRanker(),
        "timeout": TimingOutRanker("inactive"),
        "hang": HangingRanker("inactive"),
    }[failure]
    inactive_predict = AsyncMock(wraps=inactive.predict)
    monkeypatch.setattr(inactive, "predict", inactive_predict)
    rankers = {"active": active, "inactive": inactive}
    monkeypatch.setattr(predict_module, "get_ranker", lambda name: rankers[name])
    if failure == "hang":
        monkeypatch.setattr(predict_module, "RANK_MODEL_TIMEOUT_SEC", 0.05)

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
    inactive_predict.assert_awaited_once()


@pytest.mark.parametrize("weight", [0.0, 1.0])
def test_heavy_ranker_failure_is_fatal_only_when_its_weight_is_positive(monkeypatch, weight):
    failure = RankerExecutionError("heavy_ranker", "inference failed")
    heavy = HeavyRanker("heavy_ranker", "actual")
    predict = AsyncMock(side_effect=failure)
    monkeypatch.setattr(heavy, "predict", predict)
    rankers = {
        "active": StubRanker("active", {"at://post/1": 0.8}),
        "heavy_ranker": heavy,
    }
    monkeypatch.setattr(predict_module, "get_ranker", lambda name: rankers[name])
    request = _request(
        models=[
            RankModelSpec(name="active", weight=1.0),
            RankModelSpec(name="heavy_ranker", weight=weight),
        ],
        candidates=[CandidatePost(at_uri="at://post/1")],
    )

    if weight > 0:
        with pytest.raises(RankerExecutionError) as exc_info:
            asyncio.run(predict_module.run_predict(request, es=object()))
        assert exc_info.value is failure
    else:
        result = asyncio.run(predict_module.run_predict(request, es=object()))
        assert [(ranking.at_uri, ranking.rank_score) for ranking in result.rankings] == [
            ("at://post/1", pytest.approx(0.8))
        ]
    predict.assert_awaited_once()


def test_diagnostic_scores_cannot_replace_empty_required_results(monkeypatch):
    rankers = {
        "active": StubRanker("active", {}),
        "diagnostic": StubRanker("diagnostic", {"at://post/a": 0.9}),
    }
    monkeypatch.setattr(predict_module, "get_ranker", rankers.get)
    request = _request(
        models=[
            RankModelSpec(name="active", weight=1.0),
            RankModelSpec(name="diagnostic", weight=0.0),
        ],
        candidates=[CandidatePost(at_uri="at://post/a")],
    )

    result = asyncio.run(predict_module.run_predict(request, es=object()))

    assert result.rankings == []


@pytest.mark.parametrize("diagnostic_score", [float("nan"), float("inf"), float("-inf")])
def test_diagnostic_scores_never_enter_blend_arithmetic(monkeypatch, diagnostic_score):
    rankers = {
        "active": StubRanker("active", {"at://post/a": 0.8}),
        "diagnostic": StubRanker("diagnostic", {"at://post/a": diagnostic_score}),
    }
    monkeypatch.setattr(predict_module, "get_ranker", rankers.get)
    request = _request(
        models=[
            RankModelSpec(name="active", weight=1.0),
            RankModelSpec(name="diagnostic", weight=0.0),
        ],
        candidates=[CandidatePost(at_uri="at://post/a")],
    )

    result = asyncio.run(predict_module.run_predict(request, es=object()))

    assert result.rankings[0].rank_score == pytest.approx(0.8)


@pytest.mark.parametrize("diagnostic_first", [False, True])
@pytest.mark.parametrize("failure", [RuntimeError("required failed"), TimeoutError("required deadline")])
def test_diagnostic_failure_cannot_mask_required_failure(monkeypatch, diagnostic_first, failure):
    active = StubRanker("active", {})
    monkeypatch.setattr(active, "predict", AsyncMock(side_effect=failure))
    rankers = {"active": active, "diagnostic": TimingOutRanker("diagnostic")}
    monkeypatch.setattr(predict_module, "get_ranker", rankers.get)
    models = [
        RankModelSpec(name="active", weight=1.0),
        RankModelSpec(name="diagnostic", weight=0.0),
    ]
    if diagnostic_first:
        models.reverse()

    with pytest.raises(RankerExecutionError) as exc_info:
        asyncio.run(predict_module.run_predict(
            _request(models=models, candidates=[CandidatePost(at_uri="at://post/a")]),
            es=object(),
        ))

    assert exc_info.value.name == "active"
    assert exc_info.value.__cause__ is failure


@pytest.mark.asyncio
async def test_parent_cancellation_still_cancels_and_drains_diagnostic_work(monkeypatch):
    started = asyncio.Event()
    cleaned_up = asyncio.Event()

    async def wait_for_cancellation(*_args):
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            await asyncio.sleep(0)
            cleaned_up.set()

    diagnostic = StubRanker("diagnostic", {})
    monkeypatch.setattr(diagnostic, "predict", wait_for_cancellation)
    rankers = {
        "active": StubRanker("active", {"at://post/a": 0.8}),
        "diagnostic": diagnostic,
    }
    monkeypatch.setattr(predict_module, "get_ranker", rankers.get)
    request = _request(
        models=[
            RankModelSpec(name="active", weight=1.0),
            RankModelSpec(name="diagnostic", weight=0.0),
        ],
        candidates=[CandidatePost(at_uri="at://post/a")],
    )
    task = asyncio.create_task(predict_module.run_predict(request, es=object()))
    try:
        await asyncio.wait_for(started.wait(), 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert cleaned_up.is_set()
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.parametrize(
    "failure",
    [
        RuntimeError("inference unavailable"),
        RankerExecutionError("failed", "inference unavailable"),
        TimeoutError("dependency deadline"),
    ],
)
@pytest.mark.parametrize("execution_first", [False, True])
def test_run_predict_prioritizes_execution_failure_over_fallback_eligible_error(
    monkeypatch, failure, execution_first
):
    failed = StubRanker("failed", {})
    fallback = StubRanker("fallback", {})
    monkeypatch.setattr(failed, "predict", AsyncMock(side_effect=failure))
    monkeypatch.setattr(fallback, "predict", AsyncMock(side_effect=RankerError("no scores")))
    rankers = {"failed": failed, "fallback": fallback}
    monkeypatch.setattr(predict_module, "get_ranker", lambda name: rankers[name])
    names = ["failed", "fallback"] if execution_first else ["fallback", "failed"]
    request = _request(
        models=[RankModelSpec(name=name, weight=1.0) for name in names],
        candidates=[CandidatePost(at_uri="at://post/1")],
    )

    with pytest.raises(RankerExecutionError) as exc_info:
        asyncio.run(predict_module.run_predict(request, es=object()))

    assert exc_info.value.name == "failed"
    if isinstance(failure, RankerExecutionError):
        assert exc_info.value is failure
    else:
        assert exc_info.value.__cause__ is failure
    if isinstance(failure, TimeoutError):
        assert isinstance(exc_info.value, RankerTimeoutError)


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
    ("score_a", "score_c", "other_score", "expected"),
    [(10.0, 0.0, 0.0, [7.5, 3.75, 0.0]), (-2.0, -6.0, 20.0, [3.5, 2.0, 0.5])],
)
def test_run_predict_uses_ranker_median_for_explicit_missing_score(
    monkeypatch, score_a, score_c, other_score, expected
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
            {candidate.at_uri: other_score for candidate in candidates if candidate.at_uri},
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
    ("score_a", "score_c", "other_score", "expected"),
    [(10.0, 0.0, 0.0, [7.5, 3.75, 0.0]), (-2.0, -6.0, 20.0, [3.5, 2.0, 0.5])],
)
def test_run_predict_uses_ranker_median_for_omitted_score(
    monkeypatch, score_a, score_c, other_score, expected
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
            {candidate.at_uri: other_score for candidate in candidates if candidate.at_uri},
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


def test_run_predict_timeout_fails_even_with_a_successful_ranker(monkeypatch):
    candidates = [
        CandidatePost(at_uri="at://post/a", score=0.5),
        CandidatePost(at_uri="at://post/b", score=0.5),
    ]
    rankers = {
        "x": StubRanker("x", {"at://post/a": 1.0, "at://post/b": 0.0}),
        "slow": TimingOutRanker("slow"),
    }
    monkeypatch.setattr(predict_module, "get_ranker", lambda name: rankers[name])

    with pytest.raises(RankerTimeoutError) as exc_info:
        asyncio.run(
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

    assert exc_info.value.name == "slow"
    assert isinstance(exc_info.value.__cause__, TimeoutError)


@pytest.mark.parametrize("history_mode", [None, "actual", "empty"])
def test_run_predict_wait_for_actually_times_out_a_hanging_ranker(monkeypatch, history_mode):
    """Sanity check that a genuinely hanging ranker is bounded by
    `RANK_MODEL_TIMEOUT_SEC` via `asyncio.wait_for`, not just handled when
    the exception is raised directly (as in the test above)."""
    monkeypatch.setattr(predict_module, "RANK_MODEL_TIMEOUT_SEC", 0.01)
    candidates = [CandidatePost(at_uri="at://post/a", score=0.5)]
    if history_mode is None:
        ranker = HangingRanker("slow")
    else:
        ranker = HeavyRanker("heavy_ranker", history_mode)
        monkeypatch.setattr(ranker, "predict", HangingRanker("slow").predict)
    monkeypatch.setattr(predict_module, "get_ranker", lambda name: ranker)
    request = _request(
        models=[RankModelSpec(name=ranker.name, weight=1.0)], candidates=candidates
    )

    with pytest.raises(RankerTimeoutError) as exc_info:
        asyncio.run(predict_module.run_predict(request, es=object()))
    assert isinstance(exc_info.value.__cause__, TimeoutError)
    assert exc_info.value.name == ranker.name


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
