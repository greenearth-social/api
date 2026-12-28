"""Client for Dignity in Difference (DiD), which scores post text at request time.

DiD's keepmesane model reproduces the Perspective attributes that our combined
score is built from (see :mod:`app.lib.perspective`). ingest scores nearly every
post with it before the post can be a candidate, so what is here is a backstop
for the few it missed, and must never cost a feed request much.

API reference: https://models.dignityindifference.org/docs/
"""

from __future__ import annotations

import logging
import os
import time
from collections.abc import Sequence

import aiohttp

from .client_metrics import aiohttp_trace_config
from .telemetry import timed

logger = logging.getLogger(__name__)

_HOST_DEFAULT = "https://models.dignityindifference.org"
_SCORE_PATH = "/api/v1/score"

# Pinned to the model ingest uses, so that a post's score does not depend on
# which service computed it. Change it in ingex (GE_DID_MODEL) at the same time.
MODEL = "keepmesane-v1"

# The service's per-text limit. Nothing is lost by cutting here: the model reads
# only the first 256 tokens.
_MAX_TEXT_CHARS = 2000

# Per attempt, and there may be two. Both have to fit inside
# GE_RANK_MODEL_TIMEOUT_SEC (2.5 s), or the whole ranker is cancelled and the
# stored scores are lost along with these.
_TIMEOUT_SECONDS = 1.0

# After this many failed calls in a row, stop calling for a while: a DiD outage
# would otherwise add its timeouts to every feed request that has an unscored
# candidate.
_FAILURES_BEFORE_PAUSE = 3
_PAUSE_SECONDS = 30.0


def get_metric_collector():
    """Indirection point so tests can monkeypatch at module level."""
    from .metrics import get_metric_collector as _get

    return _get()


class DiDResponseError(Exception):
    """The service answered 200 with scores we cannot use."""


def is_outage(exc: BaseException) -> bool:
    """Whether *exc* means DiD is down or too slow, and so is worth a retry.

    Anything else would fail the same way again, but quickly, so it is no reason
    to stop calling either.
    """
    if isinstance(exc, aiohttp.ClientResponseError):
        # 503 is documented as "retry". A 429 is not worth a second attempt: its
        # Retry-After is rarely shorter than the time a feed request has left.
        return exc.status >= 500
    return isinstance(exc, TimeoutError | aiohttp.ClientConnectionError)


def _parse_scores(data: object, attributes: Sequence[str], want: int) -> list[dict[str, float]]:
    """Return the scores in *data*, one dict per text, in input order.

    Rejects a response with a text or an attribute missing. Results are matched
    to posts by position, and a missing "toxicity" read as 0 would mean "not
    toxic".
    """
    scores = data.get("scores") if isinstance(data, dict) else None
    if not isinstance(scores, list) or len(scores) != want:
        got = len(scores) if isinstance(scores, list) else "no"
        raise DiDResponseError(f"DiD returned {got} scores for {want} texts")
    try:
        return [{name: float(entry[name]) for name in attributes} for entry in scores]
    except (KeyError, TypeError, ValueError) as exc:
        raise DiDResponseError(f"DiD returned an incomplete or invalid score: {exc!r}") from exc


class DiDClient:
    """Thin async client for the DiD scoring API.

    Reads GE_DID_API_KEY from the environment at instantiation. Raises
    RuntimeError if the key is missing.
    """

    def __init__(self) -> None:
        key = os.environ.get("GE_DID_API_KEY")
        if not key:
            raise RuntimeError("GE_DID_API_KEY environment variable is not set")
        self._api_key = key
        self._url = (os.environ.get("GE_DID_HOST") or _HOST_DEFAULT).rstrip("/") + _SCORE_PATH
        self._session: aiohttp.ClientSession | None = None
        self._in_flight = 0

    def _get_session(self) -> aiohttp.ClientSession:
        """Lazily build the dedicated aiohttp session.

        Not in __init__ because aiohttp.ClientSession() needs a running event
        loop. The connector is unbounded so that concurrent feed requests never
        queue behind each other for a connection (issue #250).
        """
        if self._session is None:
            connector = aiohttp.TCPConnector(
                limit=0,
                limit_per_host=0,
                keepalive_timeout=45,
            )
            self._session = aiohttp.ClientSession(
                connector=connector,
                trace_configs=[aiohttp_trace_config("did")],
            )
        return self._session

    async def close(self) -> None:
        """Close the session, if one was ever opened."""
        if self._session is not None:
            await self._session.close()
            self._session = None

    async def _post(self, payload: dict) -> object:
        async with timed(logger, "did.score.duration_ms", record_metric=True):
            async with self._get_session().post(
                self._url,
                json=payload,
                headers={"Authorization": f"Bearer {self._api_key}"},
                timeout=aiohttp.ClientTimeout(total=_TIMEOUT_SECONDS),
            ) as response:
                if response.status != 200:
                    logger.warning(
                        "DiD answered %s: %.500s", response.status, await response.text()
                    )
                    response.raise_for_status()
                    raise DiDResponseError(f"DiD answered {response.status}")
                return await response.json()

    async def score(
        self, texts: Sequence[str], attributes: Sequence[str]
    ) -> list[dict[str, float]]:
        """Return each text's score for every one of *attributes*, in input order.

        Retries once on a timeout, a connection error or a 5xx.
        """
        payload = {
            "texts": [text[:_MAX_TEXT_CHARS] for text in texts],
            "attributes": list(attributes),
            "model": MODEL,
        }
        # Recorded inside the try so the decrement always runs, even if
        # `collector.record` itself raises.
        self._in_flight += 1
        try:
            collector = get_metric_collector()
            if collector is not None:
                collector.record("did.score.in_flight", self._in_flight)

            try:
                data = await self._post(payload)
            except Exception as exc:
                if not is_outage(exc):
                    raise
                logger.warning("DiD scoring failed (%r); retrying", exc)
                data = await self._post(payload)
            return _parse_scores(data, attributes, len(texts))
        finally:
            self._in_flight -= 1


class OutagePause:
    """Stops calls for a while after several failures in a row.

    Once the pause is over, one call goes through as a probe and the rest keep
    being refused until it reports back. No lock: nothing here awaits.
    """

    def __init__(self) -> None:
        self._failures = 0
        self._paused_until = 0.0

    def allow(self) -> bool:
        if self._failures < _FAILURES_BEFORE_PAUSE:
            return True
        now = time.monotonic()
        if now < self._paused_until:
            return False
        # Extending the pause is what makes this call the only probe. It also
        # covers a probe that is cancelled and never reports back.
        self._paused_until = now + _PAUSE_SECONDS
        return True

    def succeeded(self) -> None:
        if self._failures >= _FAILURES_BEFORE_PAUSE:
            logger.warning("DiD is answering again; resuming request-time scoring")
        self._failures = 0

    def failed(self) -> None:
        self._failures += 1
        if self._failures == _FAILURES_BEFORE_PAUSE:
            self._paused_until = time.monotonic() + _PAUSE_SECONDS
            logger.error(
                "DiD failed %d times in a row; pausing request-time scoring, "
                "with a probe every %.0fs",
                self._failures,
                _PAUSE_SECONDS,
            )


class MinuteQuota:
    """Counts texts sent in the current calendar minute, against a fixed limit."""

    def __init__(self, limit: int) -> None:
        self.limit = limit
        self._minute = -1
        self._used = 0

    def take(self, wanted: int) -> int:
        """Claim up to *wanted* texts and return how many were granted."""
        minute = int(time.time()) // 60
        if minute != self._minute:
            self._minute = minute
            self._used = 0
        granted = max(0, min(wanted, self.limit - self._used))
        self._used += granted
        return granted


# DiD's limits count texts, and per account, so prod ingest, stage ingest,
# backfills and this api all draw on the same 200 texts/s. The split, whose
# canonical copy is the DiDTPS comment in ingex's internal/common/config.go:
#
#     prod ingest    150/s
#     stage ingest    20/s
#     api, backfills  30/s   this limiter, plus backfill_did's --tps
#
# Serving's slice is small because ingest scores nearly every post before it is
# a candidate. It is also inexact: this counts per process, and the api runs
# several, so the true ceiling is a multiple of it.
quota = MinuteQuota(int(os.environ.get("GE_DID_TPM", "1800")))
outage_pause = OutagePause()

_client: DiDClient | None = None


def get_client() -> DiDClient:
    global _client
    if _client is None:
        _client = DiDClient()
    return _client


async def close_did_client() -> None:
    """Close the singleton client's session, if one was created."""
    global _client
    if _client is not None:
        await _client.close()
        _client = None
