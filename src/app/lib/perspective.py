"""Perspective API integration for post-ranking by conversational quality."""

from __future__ import annotations

import asyncio
import logging
import os
import time

import aiohttp

from ..models import CandidatePost
from .client_metrics import aiohttp_trace_config
from .pipeline_context import DegradationEvent, DegradationStage, current_pipeline_context
from .telemetry import timed

logger = logging.getLogger(__name__)

_PERSPECTIVE_HOST_DEFAULT = "https://commentanalyzer.googleapis.com"
_SCORE_TIMEOUT_SECONDS = 1.0
_SCORE_ATTEMPTS = 2


def get_metric_collector():
    """Indirection point so tests can monkeypatch at module level."""
    from .metrics import get_metric_collector as _get
    return _get()


def _status_code_label(exc: BaseException) -> str:
    if isinstance(exc, TimeoutError):
        return "timeout"
    if isinstance(exc, aiohttp.ClientConnectionError):
        return "connection"
    status = getattr(exc, "status", None) or getattr(getattr(exc, "response", None), "status_code", None)
    return str(status) if status else "other"


def _count_failure(metric: str, exc: BaseException) -> None:
    collector = get_metric_collector()
    if collector is not None:
        collector.record(metric, 1, status_code=_status_code_label(exc))


def _perspective_url() -> str:
    """Perspective API endpoint URL, overridable via GE_PERSPECTIVE_HOST for local profiling."""
    host = os.environ.get("GE_PERSPECTIVE_HOST", _PERSPECTIVE_HOST_DEFAULT)
    return f"{host}/v1alpha1/comments:analyze"



class PerspectiveLanguageNotSupportedError(Exception):
    """Raised when the Perspective API rejects a request because the detected
    language is not supported by one or more requested attributes.

    This is expected for non-English content and should be handled gracefully
    by callers (e.g. mark the score missing rather than logging an error).
    """

    def __init__(self, language: str | None = None) -> None:
        self.language = language
        msg = f"language not supported: {language}" if language else "language not supported"
        super().__init__(msg)

# `perspective_baseline_minus_outrage_toxic` from the PRC reference
# implementation (PRC paper's "Uprank Bridging, Downrank Toxic" condition —
# the only one to reach statistical significance, p<0.05):
# https://github.com/HumanCompatibleAI/ranking-challenge-perspective/blob/main/perspective_ranker.py#L163-L179
#
# Verified via direct calls to the live Perspective API that every attribute
# referenced below is available (none 400). Note `SEVERE_TOXICITY` is *not*
# part of this reference formula and is intentionally omitted.
#
# Each attribute score from the Perspective API is in [0, 1], so for any
# weighted sum of attributes the raw theoretical score bounds are
# (sum of negative weights, sum of positive weights) — see
# `_raw_weighted_score_bounds`. This formula's positive weights sum to 1.0
# (6 * 1/6) and negative weights sum to -1.0 (2*(-1/6) + 3*(-1/18) +
# 4*(-1/8)), giving raw bounds of exactly (-1.0, 1.0). The final PRC score
# is linearly rescaled into [0, 1] before it enters the rank-model pipeline.
_PRC_WEIGHTS: dict[str, float] = {
    "REASONING_EXPERIMENTAL": 1 / 6,
    "PERSONAL_STORY_EXPERIMENTAL": 1 / 6,
    "AFFINITY_EXPERIMENTAL": 1 / 6,
    "COMPASSION_EXPERIMENTAL": 1 / 6,
    "RESPECT_EXPERIMENTAL": 1 / 6,
    "CURIOSITY_EXPERIMENTAL": 1 / 6,
    "FEARMONGERING_EXPERIMENTAL": -1 / 6,
    "GENERALIZATION_EXPERIMENTAL": -1 / 6,
    "SCAPEGOATING_EXPERIMENTAL": -1 / 18,
    "MORAL_OUTRAGE_EXPERIMENTAL": -1 / 18,
    "ALIENATION_EXPERIMENTAL": -1 / 18,
    "TOXICITY": -1 / 8,
    "IDENTITY_ATTACK": -1 / 8,
    "INSULT": -1 / 8,
    "THREAT": -1 / 8,
}

_REQUESTED_ATTRIBUTES = {name: {} for name in _PRC_WEIGHTS}

PERSPECTIVE_SCORE_BOUNDS = (0.0, 1.0)


def _raw_weighted_score_bounds(weights: dict[str, float]) -> tuple[float, float]:
    """Theoretical (min, max) bounds for a weighted sum of Perspective attributes.

    Each Perspective API attribute score is in [0, 1]. For a weighted sum
    `score = sum(weight[attr] * value[attr])`, the minimum is achieved when
    every negatively-weighted attribute is at its max (1.0) and every
    positively-weighted attribute is at its min (0.0) — i.e. the sum of the
    negative weights — and the maximum is the mirror image — the sum of the
    positive weights.
    """
    lo = sum(w for w in weights.values() if w < 0)
    hi = sum(w for w in weights.values() if w > 0)
    return (lo, hi)


def _change_bounds(raw: float, original_bounds: tuple[float, float], new_bounds: tuple[float, float]) -> float:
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


class PerspectiveClient:
    """Thin async client for the Perspective API.

    Reads GE_PERSPECTIVE_API_KEY from the environment at instantiation.
    Raises RuntimeError if the key is missing.
    """

    def __init__(self) -> None:
        key = os.environ.get("GE_PERSPECTIVE_API_KEY")
        if not key:
            raise RuntimeError("GE_PERSPECTIVE_API_KEY environment variable is not set")
        self._api_key = key
        self._session: aiohttp.ClientSession | None = None
        self._in_flight = 0

    def _get_session(self) -> aiohttp.ClientSession:
        """Lazily build the dedicated aiohttp session.

        Constructed lazily (not in __init__) because aiohttp.ClientSession()
        requires a running event loop, which isn't available at
        PerspectiveClient() construction time (e.g. module import, pytest
        collection). limit=0/limit_per_host=0 removes the connection-pool cap
        that caused head-of-line blocking under concurrent asyncio.gather
        scoring bursts (issue #250); keepalive_timeout=45 matches the PRC
        reference implementation.
        """
        if self._session is None:
            connector = aiohttp.TCPConnector(
                limit=0,
                limit_per_host=0,
                enable_cleanup_closed=True,
                keepalive_timeout=45,
            )
            self._session = aiohttp.ClientSession(
                connector=connector,
                trace_configs=[aiohttp_trace_config("perspective")],
            )
        return self._session

    async def close(self) -> None:
        """Close the session, if one was ever opened."""
        if self._session is not None:
            await self._session.close()
            self._session = None

    async def _handle_error_response(self, response: aiohttp.ClientResponse, content: str) -> None:
        if response.status == 400:
            try:
                body = await response.json()
                details = body.get("error", {}).get("details", [])
                if details and details[0].get("errorType") == "LANGUAGE_NOT_SUPPORTED_BY_ATTRIBUTE":
                    lang_error = details[0].get("languageNotSupportedByAttributeError", {})
                    detected = (lang_error.get("detectedLanguages") or [None])[0]
                    raise PerspectiveLanguageNotSupportedError(detected)
            except PerspectiveLanguageNotSupportedError:
                raise
            except Exception:
                pass
        text = await response.text()
        logger.warning(
            "Perspective API %s for content %.80r: %s",
            response.status,
            content,
            text,
        )
        response.raise_for_status()

    @staticmethod
    def _extract_score(data: dict) -> float:
        attr_scores = {
            name: data["attributeScores"][name]["summaryScore"]["value"]
            for name in _REQUESTED_ATTRIBUTES
        }
        return _prc_score(attr_scores)

    async def score(self, content: str) -> float:
        """Return the PRC score for the given text content.

        Retries once on a per-request timeout (2 total attempts), matching
        the PRC reference implementation
        (https://github.com/HumanCompatibleAI/ranking-challenge-perspective/blob/main/perspective_ranker.py#L329).
        """
        payload = {
            "comment": {"text": content},
            "requestedAttributes": _REQUESTED_ATTRIBUTES,
        }
        session = self._get_session()
        timeout = aiohttp.ClientTimeout(total=_SCORE_TIMEOUT_SECONDS)

        # `perspective.score.in_flight` tracks concurrent score() calls.
        # Recorded under its own metric rather than `client.in_flight` so the
        # shared-httpx pool-saturation chart stays unambiguous: the connector
        # here is unbounded (limit=0/limit_per_host=0, see _get_session) and
        # `client.pool.wait_ms` can structurally never fire. Increment/record
        # happen inside the try so the `finally` decrement always runs, even
        # if `collector.record` itself raises.
        self._in_flight += 1
        try:
            collector = get_metric_collector()
            if collector is not None:
                collector.record(
                    "perspective.score.in_flight", self._in_flight
                )

            for attempt in range(_SCORE_ATTEMPTS):
                try:
                    async with timed(logger, "perspective.score.duration_ms", record_metric=True):
                        async with session.post(
                            _perspective_url(),
                            params={"key": self._api_key},
                            json=payload,
                            timeout=timeout,
                        ) as response:
                            if response.status != 200:
                                await self._handle_error_response(response, content)
                            data = await response.json()
                    return self._extract_score(data)
                except TimeoutError:
                    if attempt == _SCORE_ATTEMPTS - 1:
                        raise
                    logger.warning(
                        "Perspective API timeout (%ss) scoring content %.80r; retrying",
                        _SCORE_TIMEOUT_SECONDS,
                        content,
                    )

            raise AssertionError("unreachable: loop above always returns or raises")
        finally:
            self._in_flight -= 1


# Client-side rate limiter tracking usage within the current calendar-minute
# bucket, matching how the Perspective API measures its 36 000 RPM quota.
#
# That quota is per GCP project, and shared with prod and stage ingest, which
# score posts as they arrive (see ingex's internal/perspective), and with
# offline scoring jobs (notebooks, dataset backfills) on the same key. The
# split, whose canonical copy is the PerspectiveQPS comment in ingex's
# internal/common/config.go:
#
#     prod ingest   15 512
#     stage ingest   1 412
#     api serving    3 000   this limiter
#     buffer           300
#     offline       15 776   unenforced; whatever is left
#
# Serving's slice is small because ingest now scores nearly every post before
# it is a candidate: the live path sees a few hundred posts a day. This is a
# backstop for when ingest falls behind, not a working budget. It is also
# inexact — a per-process calendar-minute bucket, and the api runs several
# processes — so the true ceiling is a multiple of this number; the buffer and
# the offline headroom are what absorb that.
#
# Configurable rather than a constant so the split can be retuned by redeploy
# in either repo, independently. If you raise this, it comes out of the offline
# headroom first.
_QUOTA_RPM = int(os.environ.get("GE_PERSPECTIVE_QPM", "3000"))
_rate_lock = asyncio.Lock()
_rate_bucket_minute: int = -1
_rate_count: int = 0


async def _rate_limit_acquire() -> bool:
    """Return True if a request is allowed, False if the minute quota is exhausted."""
    global _rate_bucket_minute, _rate_count
    async with _rate_lock:
        current_minute = int(time.time()) // 60
        if current_minute != _rate_bucket_minute:
            _rate_bucket_minute = current_minute
            _rate_count = 0
        if _rate_count >= _QUOTA_RPM:
            return False
        _rate_count += 1
        return True

_client: PerspectiveClient | None = None


def _get_client() -> PerspectiveClient:
    global _client
    if _client is None:
        _client = PerspectiveClient()
    return _client


async def close_perspective_client() -> None:
    """Close the singleton PerspectiveClient's aiohttp session, if one was created."""
    global _client
    if _client is not None:
        await _client.close()
        _client = None


def _stored_score(c: CandidatePost) -> tuple[bool, float | None]:
    """Resolve a candidate against what ingest already computed.

    Returns ``(resolved, score)``. ``resolved`` means no API call is needed —
    either because a score is stored, or because ingest established the post
    cannot be scored at all.

    The three document states are distinct on purpose (see ingex's
    megastream_ingest README):

    - a stored score: use it, this is the whole point;
    - ``perspective_scored_at`` with no score: ingest submitted the post and
      could not get a PRC score for it — no text, or a non-English language.
      Non-English posts may carry raw scores for the multilingual attributes
      only, which the PRC score cannot be computed from. Permanent either way,
      so calling again would spend quota to be refused again;
    - neither: never scored. Fall through to the live call, exactly as before
      any of this existed.

    That last case is what makes the api safe to deploy before, after, or
    without the ingest half: absent fields are already the miss path.
    """
    if c.combined_perspective_score is not None:
        return True, c.combined_perspective_score
    if c.perspective_scored_at:
        return True, None
    return False, None


async def score_candidates(candidates: list[CandidatePost]) -> dict[str, float | None]:
    """Return PRC scores for *candidates*, keyed by ``at_uri``.

    Scores computed at ingest are read straight off the candidate; only posts
    without one are sent to the Perspective API. Posts with content=None,
    where the minute quota is exhausted, or where the API call fails receive a
    missing score of None. Timeouts that exhaust the client's retries propagate
    so the ranking request fails. Every candidate with an ``at_uri`` is returned
    on success — none are dropped.
    """
    if not candidates:
        return {}

    client = _get_client()

    async def _score_one(c: CandidatePost) -> float | None:
        if not c.content or not c.content.strip():
            return None
        if not await _rate_limit_acquire():
            logger.warning("Perspective API minute quota exhausted; using missing score for post %s", c.at_uri)
            collector = get_metric_collector()
            if collector is not None:
                collector.record("perspective.score.failure_count", 1, status_code="quota")
            return None
        try:
            return await client.score(c.content)
        except PerspectiveLanguageNotSupportedError as exc:
            logger.debug(
                "Perspective API: language not supported (%s) for post %s; using missing score",
                exc.language,
                c.at_uri,
            )
            return None  # expected — not a degradation
        except aiohttp.ClientResponseError as exc:
            _count_failure("perspective.score.failure_count", exc)
            if exc.status == 429:
                logger.warning(
                    "Perspective API rate limited for post %s; using missing score", c.at_uri
                )
                return None  # expected rate-limit — not a degradation
            logger.exception("Perspective API scoring failed for post %s", c.at_uri)
            ctx = current_pipeline_context()
            if ctx is not None:
                ctx.record(DegradationEvent(
                    stage=DegradationStage.RANK,
                    component="perspective",
                    cause=exc,
                ))
            return None
        except TimeoutError as exc:
            _count_failure("perspective.score.failure_count", exc)
            raise
        except Exception as exc:
            _count_failure("perspective.score.failure_count", exc)
            logger.exception("Perspective API scoring failed for post %s", c.at_uri)
            ctx = current_pipeline_context()
            if ctx is not None:
                ctx.record(DegradationEvent(
                    stage=DegradationStage.RANK,
                    component="perspective",
                    cause=exc,
                ))
            return None

    with_uri = [c for c in candidates if c.at_uri]

    resolved: dict[str, float | None] = {}
    needs_call: list[CandidatePost] = []
    for c in with_uri:
        was_resolved, score = _stored_score(c)
        if was_resolved:
            resolved[c.at_uri] = score  # type: ignore[index]  # filtered on at_uri above
        else:
            needs_call.append(c)

    collector = get_metric_collector()
    if collector is not None:
        # The ratio of these two is how we watch ingest coverage grow, and how
        # we would notice it regressing (a mapping change, a stalled ingest)
        # as something other than a latency mystery.
        collector.record("perspective.score.cached_count", len(resolved))
        collector.record("perspective.score.live_count", len(needs_call))

    if not needs_call:
        return resolved

    tasks = [asyncio.create_task(_score_one(c)) for c in needs_call]
    try:
        scores = await asyncio.gather(*tasks)
    finally:
        # A failed score or a cancelled ranker must not leave sibling API calls
        # running after this invocation has ended.
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    for c, score in zip(needs_call, scores, strict=True):
        if c.at_uri is not None:
            resolved[c.at_uri] = score
    return resolved
