"""Combined "conversational quality" score, for ranking.

The score is a weighted sum of Perspective attributes. ingest computes it for
nearly every post; posts it missed are scored here, at request time, with
Dignity in Difference (:mod:`app.lib.did`), whose model reproduces the same
attributes. We trust it only for English. Google's Perspective API itself shuts
down on 2026-12-31 and is no longer called; the name stays because the ranker,
feed configs and stored fields use it.
"""

from __future__ import annotations

import asyncio
import logging
from itertools import batched

import aiohttp

from ..models import CandidatePost
from . import did
from .pipeline_context import DegradationEvent, DegradationStage, current_pipeline_context

logger = logging.getLogger(__name__)

# Texts per DiD request, as in ingest. Small enough to answer well inside the
# request timeout.
_TEXTS_PER_REQUEST = 32


def get_metric_collector():
    """Indirection point so tests can monkeypatch at module level."""
    from .metrics import get_metric_collector as _get

    return _get()


def _status_code_label(exc: BaseException) -> str:
    if isinstance(exc, TimeoutError):
        return "timeout"
    if isinstance(exc, aiohttp.ClientConnectionError):
        return "connection"
    if isinstance(exc, did.DiDResponseError):
        return "bad_response"
    status = getattr(exc, "status", None)
    return str(status) if status else "other"


def _count_failure(status_code: str) -> None:
    collector = get_metric_collector()
    if collector is not None:
        collector.record("did.score.failure_count", 1, status_code=status_code)


# `perspective_baseline_minus_outrage_toxic` from the PRC reference
# implementation (PRC paper's "Uprank Bridging, Downrank Toxic" condition —
# the only one to reach statistical significance, p<0.05):
# https://github.com/HumanCompatibleAI/ranking-challenge-perspective/blob/main/perspective_ranker.py#L163-L179
#
# Keys are the names the attributes are stored under in Elasticsearch, which are
# also DiD's. ingex's internal/perspective/attributes.go holds the other copy of
# this table and the two must agree. Note `severe_toxicity` is *not* part of this
# reference formula and is intentionally omitted.
#
# Each attribute score is in [0, 1], so for any weighted sum of attributes the
# raw theoretical score bounds are (sum of negative weights, sum of positive
# weights) — see `_raw_weighted_score_bounds`. This formula's positive weights sum to 1.0
# (6 * 1/6) and negative weights sum to -1.0 (2*(-1/6) + 3*(-1/18) +
# 4*(-1/8)), giving raw bounds of exactly (-1.0, 1.0). The final PRC score
# is linearly rescaled into [0, 1] before it enters the rank-model pipeline.
_PRC_WEIGHTS: dict[str, float] = {
    "reasoning_experimental": 1 / 6,
    "personal_story_experimental": 1 / 6,
    "affinity_experimental": 1 / 6,
    "compassion_experimental": 1 / 6,
    "respect_experimental": 1 / 6,
    "curiosity_experimental": 1 / 6,
    "fearmongering_experimental": -1 / 6,
    "generalization_experimental": -1 / 6,
    "scapegoating_experimental": -1 / 18,
    "moral_outrage_experimental": -1 / 18,
    "alienation_experimental": -1 / 18,
    "toxicity": -1 / 8,
    "identity_attack": -1 / 8,
    "insult": -1 / 8,
    "threat": -1 / 8,
}

PERSPECTIVE_SCORE_BOUNDS = (0.0, 1.0)


def _raw_weighted_score_bounds(weights: dict[str, float]) -> tuple[float, float]:
    """Theoretical (min, max) bounds for a weighted sum of attributes.

    Each attribute score is in [0, 1]. For a weighted sum
    `score = sum(weight[attr] * value[attr])`, the minimum is achieved when
    every negatively-weighted attribute is at its max (1.0) and every
    positively-weighted attribute is at its min (0.0) — i.e. the sum of the
    negative weights — and the maximum is the mirror image — the sum of the
    positive weights.
    """
    lo = sum(w for w in weights.values() if w < 0)
    hi = sum(w for w in weights.values() if w > 0)
    return (lo, hi)


def _change_bounds(
    raw: float, original_bounds: tuple[float, float], new_bounds: tuple[float, float]
) -> float:
    """Linearly map *raw* from *original_bounds* into *new_bounds*."""
    orig_lo, orig_hi = original_bounds
    if orig_hi <= orig_lo:
        raise ValueError(f"degenerate original bounds: {original_bounds}")
    new_lo, new_hi = new_bounds
    if new_hi <= new_lo:
        raise ValueError(f"degenerate new bounds: {new_bounds}")
    return new_lo + (raw - orig_lo) * (new_hi - new_lo) / (orig_hi - orig_lo)


def _prc_score(attr: dict[str, float], weights: dict[str, float] = _PRC_WEIGHTS) -> float:
    """Score a post as a weighted sum rescaled into final [0, 1] bounds."""
    raw_score = sum(weight * attr[name] for name, weight in weights.items())
    return _change_bounds(raw_score, _raw_weighted_score_bounds(weights), PERSPECTIVE_SCORE_BOUNDS)


def _stored_score(c: CandidatePost) -> tuple[bool, float | None]:
    """Resolve a candidate against what ingest already computed.

    Returns ``(resolved, score)``. ``resolved`` means no DiD call is needed,
    because there is a usable score or because the post should not have one. A
    post without a score is ranked neutrally: `run_predict` fills in the median.

    - A score from Perspective is used as it is.
    - A score from DiD is used only for English posts. In other languages DiD
      agrees much less well with Perspective, which never gave those posts a
      combined score either (ingex#579).
    - With no score, only a post known to be English is worth a live DiD call,
      and not if ``perspective_scored_at`` is set: Perspective declined it.

    ``language`` is absent on posts from before ingest recorded it. They are
    treated like any other post not known to be English.
    """
    is_english = c.language == "en"
    if c.combined_perspective_score is not None:
        # Scores from before the model was recorded are all Perspective's.
        from_perspective = c.combined_perspective_model_id in (None, "perspective")
        return True, c.combined_perspective_score if from_perspective or is_english else None
    if c.perspective_scored_at or not is_english:
        return True, None
    return False, None


async def _score_live(candidates: list[CandidatePost]) -> dict[str, float | None]:
    """Score *candidates* with DiD, keyed by ``at_uri``.

    Fails soft: a post that could not be scored is simply absent. A failure
    records one degradation event however many posts it cost, except when DiD
    refused us for our own rate, which is expected under load.
    """
    scorable = [c for c in candidates if c.content and c.content.strip()]
    if not scorable:
        return {}

    if not did.outage_pause.allow():
        _count_failure("paused")
        _record_degradation(RuntimeError("DiD scoring is paused after repeated failures"))
        return {}

    granted = did.quota.take(len(scorable))
    if granted < len(scorable):
        logger.warning(
            "DiD minute quota exhausted; %d of %d posts get a missing score",
            len(scorable) - granted,
            len(scorable),
        )
        _count_failure("quota")
    batches = list(batched(scorable[:granted], _TEXTS_PER_REQUEST, strict=False))
    if not batches:
        return {}

    client = did.get_client()
    results = await asyncio.gather(
        *(client.score([c.content or "" for c in batch], list(_PRC_WEIGHTS)) for batch in batches),
        return_exceptions=True,
    )

    scores: dict[str, float | None] = {}
    failures: list[Exception] = []
    for batch, result in zip(batches, results, strict=True):
        if isinstance(result, Exception):
            failures.append(result)
            _count_failure(_status_code_label(result))
        elif isinstance(result, BaseException):
            raise result
        else:
            for c, attributes in zip(batch, result, strict=True):
                scores[c.at_uri or ""] = _prc_score(attributes)

    if len(failures) == len(batches) and any(did.is_outage(exc) for exc in failures):
        did.outage_pause.failed()
    else:
        did.outage_pause.succeeded()

    unexpected = [exc for exc in failures if getattr(exc, "status", None) != 429]
    if failures:
        logger.warning(
            "DiD scoring failed for %d of %d batches: %r", len(failures), len(batches), failures[0]
        )
    if unexpected:
        _record_degradation(unexpected[0])
    return scores


def _record_degradation(cause: Exception) -> None:
    ctx = current_pipeline_context()
    if ctx is not None:
        ctx.record(
            DegradationEvent(stage=DegradationStage.RANK, component="perspective", cause=cause)
        )


async def score_candidates(candidates: list[CandidatePost]) -> dict[str, float | None]:
    """Return combined scores for *candidates*, keyed by ``at_uri``.

    Scores computed at ingest are read straight off the candidate; only English
    posts without one are sent to DiD. A post that is not English, has no text,
    or that DiD could not score, gets a missing score of None unless Perspective
    scored it. Every candidate with an ``at_uri`` is returned — none are dropped.
    """
    if not candidates:
        return {}

    resolved: dict[str, float | None] = {}
    needs_call: list[CandidatePost] = []
    for c in candidates:
        if not c.at_uri:
            continue
        was_resolved, score = _stored_score(c)
        if was_resolved:
            resolved[c.at_uri] = score
        else:
            needs_call.append(c)

    collector = get_metric_collector()
    if collector is not None:
        # The ratio of these two is how we watch ingest coverage, and how we
        # would notice it regressing (a mapping change, a stalled ingest) as
        # something other than a latency mystery.
        collector.record("did.score.cached_count", len(resolved))
        collector.record("did.score.live_count", len(needs_call))

    if needs_call:
        live = await _score_live(needs_call)
        for c in needs_call:
            if c.at_uri:
                resolved[c.at_uri] = live.get(c.at_uri)
    return resolved
