"""Shared ranking pipeline.

Given a `RankPredictRequest`, runs each configured rank model in parallel,
combines the scores supplied by each ranker into a single ordering via a
weighted average, and substitutes each model's median for missing scores.
The combined score is floored at zero before the politics adjustment.
"""

import asyncio
import logging
import statistics

import httpx
from elastic_transport import ConnectionTimeout

from ...models import RankedCandidate, RankPredictRequest, RankPredictResult
from ..feed_debug import current_recorder
from ..telemetry import timed
from .base import (
    RANK_MODEL_TIMEOUT_SEC,
    Ranker,
    RankerError,
    RankerExecutionError,
    RankerResult,
    RankerTimeoutError,
    get_ranker,
)
from ..metrics import get_metric_collector

logger = logging.getLogger(__name__)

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
    *,
    required: bool,
) -> RankerResult:
    outcome = "success"
    metric_attrs = {"model_name": name, "role": "required" if required else "diagnostic"}
    try:
        async with timed(
            logger,
            "rank.model.duration_ms",
            record_metric=True,
            metric_attrs=metric_attrs,
            n_candidates=len(request.candidates),
        ):
            return await asyncio.wait_for(
                ranker.predict(es, user_did, request.candidates),
                timeout=RANK_MODEL_TIMEOUT_SEC,
            )
    except asyncio.CancelledError:
        outcome = "cancelled"
        raise
    except (RankerTimeoutError, TimeoutError, httpx.TimeoutException, ConnectionTimeout) as exc:
        outcome = "timeout"
        logger.warning(
            "Ranker '%s' timed out (configured budget %.1fs)", name, RANK_MODEL_TIMEOUT_SEC
        )
        if isinstance(exc, RankerTimeoutError):
            raise
        raise RankerTimeoutError(name, "timed out") from exc
    except (RankerError, RankerExecutionError):
        outcome = "error"
        raise
    except Exception as exc:
        outcome = "error"
        logger.exception("Ranker '%s' failed", name)
        raise RankerExecutionError(name, str(exc) or exc.__class__.__name__) from exc
    finally:
        # One terminal outcome per executed model.
        # Caller cancellation is distinct from this ranker's own deadline.
        collector = get_metric_collector()
        if collector is not None:
            try:
                collector.record("rank.model.outcome_count", 1, **metric_attrs, outcome=outcome)
            except Exception:
                logger.exception("Failed to record ranker outcome")


async def run_predict(
    request: RankPredictRequest,
    es,
) -> RankPredictResult:
    """Rank the supplied candidates by combining the requested rank models.

    Models run in parallel. Positive-weight models supply scores for combination;
    zero-weight models supply diagnostic scores and their failures are ignored.
    Scores are combined directly via a weighted average, with weights
    normalized to sum to 1. Individual contributions and their medians retain
    their signs; only the combined score is floored at zero, before politics.
    The final ordering is by combined score, descending, with ties broken by
    original candidate order.
    If a candidate at_uri has no valid scores from any positive-weight model,
    it is dropped.
    If it has a score from at least one model but not the others, the median
    (per-model results) is filled in for those missing scores.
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

    # Collect every result before choosing which failure to propagate so a
    # fallback-eligible error cannot mask an execution failure.
    results = await asyncio.gather(
        *(
            _run_one(es, request.user_did, request, name, ranker, required=weight > 0)
            for name, weight, ranker in resolved
        ),
        return_exceptions=True,
    )

    # Required execution failures (including timeouts) must reach the feed
    # pipeline even when another model returned a fallback-eligible error first.
    for (_name, weight, _ranker), result in zip(resolved, results):
        if weight > 0 and isinstance(result, RankerExecutionError):
            raise result

    rec = current_recorder()

    # loop through results once to calculate medians and get scores per candidate
    medians_by_model: dict[str, float] = {}  # {model_name: median_score}
    raw_scores_by_model: dict[str, dict[str, float]] = {}
    results_by_candidate: dict[str, dict[str, float]] = {}  # {uri: {model_name: score}}
    models_with_valid_results: list[tuple[str, float, Ranker]] = [] # filtered version of resolved
    for (name, weight, ranker), result in zip(resolved, results):
        if isinstance(result, BaseException):
            # Diagnostic failures are already recorded by _run_one. Cancellation
            # remains control flow and must not turn into a successful request.
            if weight == 0 and isinstance(result, Exception):
                continue
            raise result

        # all the valid uris with their scores from this ranker model
        scores_by_uri = {
            r.at_uri: r.rank_score
            for r in result.result.rankings
            if r.at_uri is not None and r.rank_score is not None
        }
        # Preserve actual predictions separately from the median-filled blend inputs.
        raw_scores_by_model[name] = scores_by_uri
        if scores_by_uri:
            medians_by_model[name] = statistics.median(scores_by_uri.values())
            models_with_valid_results.append((name, weight, ranker))
        for uri, score in scores_by_uri.items():
            if uri not in results_by_candidate:
                results_by_candidate[uri] = {name: score}
            else:
                results_by_candidate[uri][name] = score

    # Fill missing contributions only after checking candidate eligibility.
    # A median must not make an otherwise unscored candidate eligible.
    candidate_uris_and_politics_scores = [
        (c.at_uri, c.politics_score) for c in request.candidates if c.at_uri
    ]
    valid_uris_and_politics_scores = []
    active_models = [model for model in models_with_valid_results if model[1] > 0]
    active_model_names = {name for name, _weight, _ranker in active_models}
    scores_by_model: dict[str, dict[str, float]] = {}  # {model_name: {uri: score}}
    dropped_candidate_count = 0
    for uri, politics_score in candidate_uris_and_politics_scores:
        # Diagnostic scores cannot admit a candidate that no required model scored.
        if not any(name in results_by_candidate.get(uri, {}) for name in active_model_names):
            dropped_candidate_count += 1
            continue
        valid_uris_and_politics_scores.append((uri, politics_score))
        for model_name, _, _ranker in models_with_valid_results:
            score = results_by_candidate[uri].get(model_name, medians_by_model[model_name])
            if model_name not in scores_by_model:
                scores_by_model[model_name] = {uri: score}
            else:
                scores_by_model[model_name][uri] = score

    metric_collector = get_metric_collector()
    if metric_collector and dropped_candidate_count > 0:
        metric_collector.record(
            "rank.predict.dropped_candidates_count",
            dropped_candidate_count,
        )

    if rec is not None:
        for model_name, weight, _ in resolved:
            rec.record_model_scores(
                model_name,
                weight,
                scores_by_model.get(model_name, {}),
                raw_scores=raw_scores_by_model.get(model_name, {}),
            )

    total_weight = sum(weight for _name, weight, _ranker in active_models)

    def _combined(at_uri: str) -> float:
        return sum(
            (weight / total_weight) * scores_by_model[name].get(at_uri, 0.0)
            for name, weight, _ in active_models
        )

    candidates_with_scores_initial_order = [
        # Preserve negative contributions until after blending. Flooring here
        # also prevents the politics multiplier from reversing its effect on
        # a negative combined score.
        (initial_idx, uri, max(0.0, _combined(uri)), politics_score)
        for initial_idx, (uri, politics_score) in enumerate(valid_uris_and_politics_scores)
    ]

    # Apply politics multiplier
    multiplied_scores_initial_order = []
    politics_adjustments: list[tuple[str, float | None, float, float, float]] = []
    politics_multiplier = request.politics if request.politics is not None else 1.0
    for idx, uri, score, politics_score in candidates_with_scores_initial_order:
        effective_politics_score = politics_score if politics_score is not None else 0.0
        final_multiplier = (politics_multiplier - 1.0) * effective_politics_score + 1.0
        final_score = score * final_multiplier
        multiplied_scores_initial_order.append((idx, uri, final_score))
        politics_adjustments.append((uri, politics_score, final_multiplier, score, final_score))

    if rec is not None:
        rec.record_politics_adjustments(politics_multiplier, politics_adjustments)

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

    return RankPredictResult(rankings=rankings)
