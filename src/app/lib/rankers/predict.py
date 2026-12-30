"""Shared ranking pipeline.

Given a `RankPredictRequest`, runs each configured rank model in parallel,
combines the scores supplied by each ranker into a single ordering via a
weighted average, and substitutes each model's median for missing scores.
"""

import asyncio
import logging
import os
import statistics
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from ...models import RankedCandidate, RankPredictRequest, RankPredictResult
from ..feed_debug import current_recorder
from ..telemetry import timed
from .base import Ranker, RankerError, RankerExecutionError, RankerResult, get_ranker
from ..metrics import get_metric_collector

logger = logging.getLogger(__name__)

try:
    _RANK_MODEL_TIMEOUT_SEC: float = float(
        os.environ.get("GE_RANK_MODEL_TIMEOUT_SEC", "2.5")
    )
except ValueError:
    _RANK_MODEL_TIMEOUT_SEC = 2.5


class RankModelNotFoundError(Exception):
    """Raised when a requested rank model does not exist."""

    def __init__(self, name: str):
        self.name = name
        super().__init__(f"Rank model not found: {name}")


async def _run_one(
    es,
    user_did: str,
    request: RankPredictRequest,
    name: str,
    ranker: Ranker,
) -> RankerResult:
    try:
        async with timed(
            logger,
            "rank.model.duration_ms",
            record_metric=True,
            metric_attrs={"model_name": name},
            n_candidates=len(request.candidates),
        ):
            return await asyncio.wait_for(
                ranker.predict(es, user_did, request.candidates),
                timeout=_RANK_MODEL_TIMEOUT_SEC,
            )
    except RankerError:
        raise
    except RankerExecutionError:
        raise
    except TimeoutError:
        logger.warning(
            "Ranker '%s' timed out after %.1fs", name, _RANK_MODEL_TIMEOUT_SEC
        )
        raise
    except Exception as exc:
        logger.exception("Ranker '%s' failed", name)
        raise RankerExecutionError(name, str(exc) or exc.__class__.__name__) from exc


@dataclass(frozen=True)
class CollectedScores:
    """What the rank models returned for one request, before any blending."""

    # Every requested model as (name, weight), in request order, including
    # models that failed or timed out.
    models: list[tuple[str, float]]
    # (name, weight) for each requested copy whose call returned a result, in
    # request order: the models to blend. A copy that failed or timed out is
    # left out even if another copy with the same name returned.
    returned_models: list[tuple[str, float]]
    # {model_name: {uri: score}} for each model that returned a result (maybe
    # empty). A model that failed or timed out is absent.
    raw_scores_by_model: dict[str, dict[str, float]]
    # (at_uri, politics_score) per candidate, in request order.
    candidates: list[tuple[str, float | None]]


# (at_uri, politics_score, multiplier, combined score, final score)
PoliticsAdjustment = tuple[str, float | None, float, float, float]


@dataclass(frozen=True)
class CombinedScores:
    """The ranking plus what ``run_predict`` records about how it was built."""

    rankings: list[RankedCandidate]
    # Median-filled blend inputs, {model_name: {uri: score}}, eligible
    # candidates only.
    scores_by_model: dict[str, dict[str, float]]
    dropped_candidate_count: int
    politics_multiplier: float
    politics_adjustments: list[PoliticsAdjustment]


async def collect_model_scores(
    request: RankPredictRequest,
    es,
) -> CollectedScores:
    """Run every requested rank model in parallel and collect its raw scores.

    A zero-weight model's failure and any model's timeout are skipped; any
    other failure propagates. Scores are returned as the models gave them.
    """
    if not request.candidates:
        raise RankerError("candidates list must not be empty")

    if any(candidate.at_uri is None for candidate in request.candidates):
        raise RankerError("All candidates must include at_uri")

    resolved: list[tuple[str, float, Ranker]] = []
    for spec in request.models:
        ranker = get_ranker(spec.name)
        if ranker is None:
            raise RankModelNotFoundError(spec.name)
        resolved.append((spec.name, spec.weight, ranker))

    # return_exceptions=True so one ranker timing out doesn't cancel the
    # others mid-flight and discard their already-completed results.
    results = await asyncio.gather(
        *(
            _run_one(es, request.user_did, request, name, ranker)
            for name, _weight, ranker in resolved
        ),
        return_exceptions=True,
    )

    raw_scores_by_model: dict[str, dict[str, float]] = {}
    returned_models: list[tuple[str, float]] = []
    for (name, weight, _ranker), result in zip(resolved, results):
        if isinstance(result, BaseException):
            # A disabled model is best-effort for transparency only. It must
            # never prevent a pure single-model ranking from succeeding.
            if weight == 0:
                continue
            # A model that timed out contributes no scores, same as one that
            # returned zero valid rankings. Any other error still propagates.
            # Known bug, api#711: if every model times out, every candidate is
            # dropped and nothing falls back to the unranked order.
            if isinstance(result, TimeoutError):
                continue
            raise result

        returned_models.append((name, weight))
        # all the valid uris with their scores from this ranker model
        raw_scores_by_model[name] = {
            r.at_uri: r.rank_score
            for r in result.result.rankings
            if r.at_uri is not None and r.rank_score is not None
        }

    return CollectedScores(
        models=[(name, weight) for name, weight, _ranker in resolved],
        returned_models=returned_models,
        raw_scores_by_model=raw_scores_by_model,
        candidates=[(c.at_uri, c.politics_score) for c in request.candidates if c.at_uri],
    )


def combine_scores(
    models: Sequence[tuple[str, float]],
    raw_scores_by_model: Mapping[str, Mapping[str, float]],
    candidates: Sequence[tuple[str, float | None]],
    politics: float | None,
) -> CombinedScores:
    """Blend per-model scores into one ranking. Pure: no I/O, no recording.

    ``models`` gives each model's blend weight; a model absent from
    ``raw_scores_by_model`` (failed or timed out) is left out. Scores are
    combined via a weighted average, with weights normalized to sum to 1;
    scores are neither rescaled nor clamped here. The combined score is then
    multiplied by ``(politics - 1) * politics_score + 1``.
    The final ordering is by final score, descending, with ties broken by
    original candidate order.
    If a candidate at_uri has no valid score from any active (weight > 0)
    model, it is dropped. If it has a score from at least one model but not
    the others, that model's median is filled in for the missing scores.
    """
    # loop through results once to calculate medians and get scores per candidate
    medians_by_model: dict[str, float] = {}  # {model_name: median_score}
    results_by_candidate: dict[str, dict[str, float]] = {}  # {uri: {model_name: score}}
    models_with_valid_results: list[tuple[str, float]] = []  # filtered version of models
    for name, weight in models:
        if name not in raw_scores_by_model:
            continue
        scores_by_uri = raw_scores_by_model[name]
        if scores_by_uri:
            medians_by_model[name] = statistics.median(scores_by_uri.values())
            models_with_valid_results.append((name, weight))
        for uri, score in scores_by_uri.items():
            if uri not in results_by_candidate:
                results_by_candidate[uri] = {name: score}
            else:
                results_by_candidate[uri][name] = score

    # Fill missing contributions only after checking candidate eligibility.
    # A median must not make an otherwise unscored candidate eligible.
    valid_uris_and_politics_scores = []
    active_model_names = {name for name, weight in models_with_valid_results if weight > 0}
    scores_by_model: dict[str, dict[str, float]] = {}  # {model_name: {uri: score}}
    dropped_candidate_count = 0
    for uri, politics_score in candidates:
        # Zero-weight models are recorded for transparency, but only an active
        # model can make a candidate eligible for the ranked result set.
        if not any(name in results_by_candidate.get(uri, {}) for name in active_model_names):
            dropped_candidate_count += 1
            continue
        valid_uris_and_politics_scores.append((uri, politics_score))
        for model_name, _ in models_with_valid_results:
            score = results_by_candidate[uri].get(model_name, medians_by_model[model_name])
            if model_name not in scores_by_model:
                scores_by_model[model_name] = {uri: score}
            else:
                scores_by_model[model_name][uri] = score

    total_weight = sum(weight for _name, weight in models_with_valid_results)

    def _combined(at_uri: str) -> float:
        return sum(
            (weight / total_weight) * scores_by_model[name].get(at_uri, 0.0)
            for name, weight in models_with_valid_results
        )

    candidates_with_scores_initial_order = [
        (initial_idx, uri, _combined(uri), politics_score)
        for initial_idx, (uri, politics_score) in enumerate(valid_uris_and_politics_scores)
    ]

    # Apply politics multiplier
    multiplied_scores_initial_order = []
    politics_adjustments: list[PoliticsAdjustment] = []
    politics_multiplier = politics if politics is not None else 1.0
    for idx, uri, score, politics_score in candidates_with_scores_initial_order:
        effective_politics_score = politics_score if politics_score is not None else 0.0
        final_multiplier = (politics_multiplier - 1.0) * effective_politics_score + 1.0
        final_score = score * final_multiplier
        multiplied_scores_initial_order.append((idx, uri, final_score))
        politics_adjustments.append((uri, politics_score, final_multiplier, score, final_score))

    ranked = enumerate(sorted(
        multiplied_scores_initial_order,
        key=lambda item: (-item[2], item[0]),
    ), start=1)

    rankings: list[RankedCandidate] = []
    for rank_idx, (_, at_uri, score) in ranked:
        rankings.append(
            RankedCandidate(
                at_uri=at_uri,
                rank=rank_idx,
                rank_score=score,
            )
        )

    return CombinedScores(
        rankings=rankings,
        scores_by_model=scores_by_model,
        dropped_candidate_count=dropped_candidate_count,
        politics_multiplier=politics_multiplier,
        politics_adjustments=politics_adjustments,
    )


def rank_collected_scores(
    collected: CollectedScores,
    politics: float | None,
) -> RankPredictResult:
    """Blend collected scores into a ranking and record how it was built.

    Calls no model. Shared by :func:`run_predict` and the settings-preview
    re-rank, which passes stored scores with new weights.
    """
    rec = current_recorder()

    combined = combine_scores(
        collected.returned_models,
        collected.raw_scores_by_model,
        collected.candidates,
        politics,
    )

    metric_collector = get_metric_collector()
    if metric_collector and combined.dropped_candidate_count > 0:
        metric_collector.record(
            "rank.predict.dropped_candidates_count",
            combined.dropped_candidate_count,
        )

    if rec is not None:
        rec.record_collected_scores(collected)
        for model_name, weight in collected.models:
            rec.record_model_scores(
                model_name,
                weight,
                combined.scores_by_model.get(model_name, {}),
                raw_scores=collected.raw_scores_by_model.get(model_name, {}),
            )
        rec.record_politics_adjustments(
            combined.politics_multiplier, combined.politics_adjustments
        )

    return RankPredictResult(rankings=combined.rankings)


async def run_predict(
    request: RankPredictRequest,
    es,
) -> RankPredictResult:
    """Rank the supplied candidates by combining the requested rank models.

    Collects each model's scores (:func:`collect_model_scores`), then blends
    and records them (:func:`rank_collected_scores`).
    """
    collected = await collect_model_scores(request, es)
    return rank_collected_scores(collected, request.politics)
