"""XRPC endpoints for AT Protocol Feed Generator.

Implements the two endpoints required by the AT Protocol Feed Generator spec:

  GET /xrpc/app.bsky.feed.describeFeedGenerator
      Declares the feeds this server provides.

  GET /xrpc/app.bsky.feed.getFeedSkeleton
      Returns a feed skeleton (ordered list of AT URIs) for a given feed.

See: https://docs.bsky.app/docs/starter-templates/custom-feeds
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import os
import random
import time
import uuid
from collections.abc import Callable
from concurrent.futures import Future
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from threading import Lock
from typing import Literal

from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from ..documents import (
    FeedActivityDocument,
    FeedCacheDocument,
    FeedPreferencesDocument,
    FeedSnapshotDocument,
    InteractionDocument,
    PipelineItemMeta,
    SourceWeightsDocument,
    UserDocument,
)
from ..feeds import (
    FEEDS,
    FOLLOWED_USERS_ONLY_GENERATORS,
    LOGGED_OUT_POST_URI,
    canonical_feed_name,
)
from ..lib.atproto_auth import verify_auth_header
from ..lib.config import set_fail_fast_for_request
from ..lib.feed_cache import DEFAULT_TTL_SECONDS, FeedCache, prefetch_lease_held
from ..lib.feed_context import FeedContextPayload, decode_feed_context, encode_feed_context
from ..lib.feed_debug import FeedDebugRecorder
from ..lib.feed_preferences import configured_controls, resolve_feed_preferences
from ..lib.feed_settings_analytics import record_feed_settings_state
from ..lib.firestore import (
    FEED_DEBUG_RETENTION_DAYS,
    claim_accepted_feed_slate,
    delete_feed_snapshot,
    get_feed_activity,
    get_recent_discarded_uris,
    get_recent_seen_uris,
    get_user,
    merge_feed_snapshot,
    record_discarded_posts,
    record_interactions,
    record_seen_posts,
    record_user_post_seen,
    stamp_feed_activity,
    update_survey_post_seen,
    upsert_feed_activity,
    upsert_user,
    write_feed_debug,
)
from ..lib.followed_users_cache import set_precompute_user
from ..lib.freshness import DEFAULT_FRESHNESS_INDEX, max_age_hours_for_freshness
from ..lib.megastream_freshness import (
    record_megastream_freshness,
    should_sample_freshness,
)
from ..lib.metrics import get_metric_collector
from ..lib.posthog_client import (
    FAIL_FAST_FLAG,
    evaluate_feature_flags,
    get_posthog_client,
    track_interaction,
    track_session,
)
from ..lib.preview_pile import (
    build_pile,
    can_rerank,
    clear_block_statuses,
    generation_inputs,
    prompt_is_untracked,
    read_pile,
    rerank_pile,
    store_block_statuses,
    store_pile,
)
from ..lib.request_context import (
    detach_feed_timing,
    set_request_shape,
    set_traffic,
    start_feed_timing,
)
from ..lib.request_less_history import get_request_less_history_service
from ..lib.slate_pipeline import (
    PipelineCapture,
    feed_request_timeout_sec,
    record_render_metrics,
    run_pipeline_capturing,
)
from ..lib.telemetry import firestore_op, timed
from ..lib.user_history_cache import user_history_policy_scope
from ..models import (
    CandidateGenerateRequest,
    FeedConfig,
    FeedCursor,
    GeneratorSpec,
)

logger = logging.getLogger(__name__)

router = APIRouter(tags=["xrpc"])


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

ACCEPTED_SLATE_CLAIM_GRACE_SECONDS = 5
SURVEY_POST_POSITION = 6  # 1-indexed position in the first page where the survey post appears
SURVEY_POST_MIN_VISITS = 3  # minimum initial loads before the survey is shown
SURVEY_POST_COOLDOWN_DAYS = 7  # days between survey showings (triggered by interactionSeen)
FAVORITE_VIDEO_POST_PROBABILITY = 0.25  # share of eligible first-page loads that get the video
FAVORITE_VIDEO_POST_MIN_POSITION = 6  # 1-indexed; the video always lands below the top 5


@dataclass
class _InitialRequestEntry:
    created_at: float
    future: Future[FeedSkeletonResponse]


_initial_request_lock = Lock()
_initial_requests: dict[tuple[str, str, int, bool], Future[FeedSkeletonResponse]] = {}


def _claim_initial_request(
    user_did: str,
    feed_name: str,
    limit: int,
    is_load_test: bool,
) -> tuple[bool, Future[FeedSkeletonResponse]]:
    """Elect one generator for identical initial requests already in flight.

    ``is_load_test`` is part of the key so real and load-test requests for the
    same (user, feed, limit) never share a response: the shared response carries
    the leader's signed feedContext (with its ``lt`` claim), and a follower of
    the other traffic class would otherwise inherit the wrong provenance.
    """
    key = (user_did, feed_name, limit, is_load_test)
    with _initial_request_lock:
        existing = _initial_requests.get(key)
        if existing is not None:
            return False, existing

        future: Future[FeedSkeletonResponse] = Future()
        _initial_requests[key] = future
        return True, future


def _complete_initial_request(
    user_did: str,
    feed_name: str,
    limit: int,
    is_load_test: bool,
    future: Future[FeedSkeletonResponse],
    *,
    response: FeedSkeletonResponse | None = None,
    error: BaseException | None = None,
) -> None:
    key = (user_did, feed_name, limit, is_load_test)
    # Followers that already claimed this future still receive its result. By
    # releasing the key before resolving it, any request that begins after the
    # leader completes becomes a new leader and performs a real refresh.
    with _initial_request_lock:
        if _initial_requests.get(key) is future:
            _initial_requests.pop(key, None)

    if error is not None:
        if not future.done():
            future.set_exception(error)
            # Mark the exception observed for the no-follower case. Awaiting
            # followers still receive the same exception from wrap_future.
            future.exception()
        return
    assert response is not None
    if not future.done():
        future.set_result(response)


def _clear_initial_request_cache() -> None:
    """Test helper for isolating process-local request reuse state."""
    with _initial_request_lock:
        _initial_requests.clear()


def _get_service_did() -> str:
    """Return the DID of this feed generator service.

    Set via the ``GE_FEED_GENERATOR_DID`` environment variable.  For local
    development behind ngrok this will be something like
    ``did:web:xxxx-xxx-xxx.ngrok-free.app``.
    """
    return os.environ.get("GE_FEED_GENERATOR_DID", "did:web:localhost")


def _get_hostname() -> str:
    """Return the public hostname, derived from the service DID."""
    did = _get_service_did()
    # did:web:<hostname> → hostname
    if did.startswith("did:web:"):
        return did[len("did:web:") :]
    return "localhost"


# ---------------------------------------------------------------------------
# Feed catalogue
# ---------------------------------------------------------------------------


def _feed_uri(feed_name: str) -> str:
    return f"at://{_get_service_did()}/app.bsky.feed.generator/{feed_name}"


# Stand-in identity for a logged-out caller on a feed that serves anonymously
# (``logged_out="serve"``). Deliberately not a resolvable ``did:plc``, so it can
# never collide with a real user: nothing keyed on a user is written for these
# requests, and this makes any such write obvious if one is ever added.
ANONYMOUS_DID = "did:ge:anonymous"


def dev_session_did(request: Request) -> str | None:
    """DID for a development session, or ``None`` when the request isn't one.

    ``getFeedSkeleton`` normally authenticates an AT Protocol JWT signed by the
    caller's Bluesky identity. A local environment has no such identity and no
    way to mint one, so without this there is no way to exercise the
    signed-in-user path — the one that writes feed snapshots, user records and
    activity — outside production.

    Deliberately *not* the Cloud Scheduler probe bypass, which exists for
    monitoring and is excluded from user data for that reason. This stands in
    for a real session and is treated as one everywhere downstream.

    Enabled only by ``GE_DEV_SESSION_SECRET``, which ``main.lifespan`` refuses
    to start with in a deployed environment. Requests supply the secret in
    ``X-Dev-Session`` and the user in ``X-Dev-Session-DID``.
    """
    secret = os.environ.get("GE_DEV_SESSION_SECRET")
    if not secret:
        return None
    if not hmac.compare_digest(request.headers.get("X-Dev-Session", ""), secret):
        return None

    did = request.headers.get("X-Dev-Session-DID", "").strip()
    if not did.startswith("did:plc:"):
        # The secret matched, so this is a developer getting it wrong rather
        # than stray traffic — say so instead of falling through to a 401.
        raise HTTPException(
            status_code=400,
            detail="X-Dev-Session-DID must be a did:plc DID",
        )
    return did


def load_test_did(request: Request) -> str | None:
    """DID for a simulated load-test session, or ``None`` when not one.

    Load testing drives ``getFeedSkeleton`` for a chosen set of real Bluesky
    DIDs to measure how the serving path behaves under load — including the
    cold-start path for users we've never seen. There is no AT Protocol JWT for
    those requests, so like the probe and dev-session bypasses this stands in an
    identity based on a shared secret.

    Unlike ``dev_session_did`` — which is refused in deployed environments —
    this is *meant* to run in stage/prod: that is where the load matters. To
    keep it safe, every record it produces is tagged as test data
    (``created_by_load_test`` on new user docs, ``lt`` on feedContext tokens,
    ``load_test`` on interactions and cache entries, and a ``load_test`` metric
    label), analytics (PostHog) are skipped for it, and the tagged data can be
    deleted afterwards. Otherwise it is treated as a real session downstream so
    the full write path is exercised.

    Enabled only by ``GE_LOAD_TEST_SECRET``. Requests supply the secret in
    ``X-Load-Test-Secret`` and the user in ``X-Load-Test-DID``.
    """
    secret = os.environ.get("GE_LOAD_TEST_SECRET")
    if not secret:
        return None
    if not hmac.compare_digest(request.headers.get("X-Load-Test-Secret", ""), secret):
        return None

    did = request.headers.get("X-Load-Test-DID", "").strip()
    if not did.startswith("did:plc:"):
        # The secret matched, so this is an operator getting it wrong rather
        # than stray traffic — say so instead of falling through to a 401.
        raise HTTPException(
            status_code=400,
            detail="X-Load-Test-DID must be a did:plc DID",
        )
    return did


async def _resolve_username(request: Request, user_did: str) -> str:
    """Resolve the caller's handle from their DID document."""
    resolver = getattr(request.app.state, "id_resolver", None)
    if resolver is None:
        logger.error("id_resolver not initialized")
        raise HTTPException(status_code=500, detail="Identity resolver unavailable")

    did_doc = await resolver.did.resolve(user_did)
    if did_doc is None:
        logger.error("Failed to resolve DID document for %s", user_did)
        raise HTTPException(status_code=500, detail="Username resolution failed")

    username = did_doc.get_handle()
    if not username:
        logger.error("No handle found in DID document for %s", user_did)
        raise HTTPException(status_code=500, detail="Username resolution failed")

    return username


# ---------------------------------------------------------------------------
# Response models
# ---------------------------------------------------------------------------


class FeedLink(BaseModel):
    uri: str = Field(..., description="AT URI of the feed")


class DescribeFeedGeneratorResponse(BaseModel):
    did: str = Field(..., description="DID of the feed generator service")
    feeds: list[FeedLink] = Field(default_factory=list)


class SkeletonItem(BaseModel):
    post: str = Field(..., description="AT URI of a post")
    feed_context: str | None = Field(
        default=None,
        serialization_alias="feedContext",
        description="Signed token echoed back by sendInteractions (max 2000 chars)",
    )


class FeedSkeletonResponse(BaseModel):
    """Response for getFeedSkeleton.

    When ``cursor`` is ``None`` it is omitted from the JSON output — the
    AT Protocol spec requires the field to be absent rather than ``null``.
    """

    model_config = {"populate_by_name": True}

    feed: list[SkeletonItem] = Field(default_factory=list)
    cursor: str | None = Field(default=None, description="Pagination cursor")


# Recognised interaction event names, stored without their
# ``app.bsky.feed.defs#`` lexicon prefix. Unknown events are still stored — this
# set is for reference and lightweight logging only.
INTERACTION_EVENTS = frozenset(
    {
        "requestLess",
        "requestMore",
        "clickthroughItem",
        "clickthroughAuthor",
        "clickthroughEmbed",
        "interactionSeen",
        "interactionLike",
        "interactionRepost",
        "interactionReply",
        "interactionQuote",
        "interactionShare",
    }
)


def _short_event(event: str | None) -> str:
    """Strip the ``app.bsky.feed.defs#`` lexicon prefix, keeping the event name.

    Falls back to the original value when stripping would leave nothing (e.g. a
    value ending in ``#``), so a non-empty event is never replaced with "".
    """
    if not event:
        return ""
    return event.rsplit("#", 1)[-1] or event


class Interaction(BaseModel):
    """A single interaction entry in a sendInteractions request."""

    model_config = {"populate_by_name": True}

    item: str | None = Field(default=None, description="AT URI of the post interacted with")
    event: str | None = Field(
        default=None, description="Interaction event type (app.bsky.feed.defs#...)"
    )
    feed_context: str | None = Field(
        default=None,
        validation_alias="feedContext",
        description="The signed token we attached to the feed item",
    )


class SendInteractionsRequest(BaseModel):
    interactions: list[Interaction] = Field(default_factory=list)


class SendInteractionsResponse(BaseModel):
    """Empty response body, per the app.bsky.feed.sendInteractions lexicon."""


# ---------------------------------------------------------------------------
# Feed pipeline
# ---------------------------------------------------------------------------
#
# The pipeline itself (generate → rank → cutoffs → MMR) lives in
# lib/slate_pipeline.py, shared with the slate API. This router owns what wraps
# it: preferences, pins, pagination, the feed cache and the debug document.


def _with_purpose_weights(feed_cfg: FeedConfig, purpose: float) -> FeedConfig:
    """Return a request-local feed config with the user's purpose weights.

    Purpose is the constructive share of the combined rank score. Engaging
    rankers receive the complementary share. Feed templates are module-level
    shared objects, so both model copies are required to keep user preferences
    isolated between requests.
    """
    rank_template = feed_cfg.rank_request_template
    if rank_template is None:
        return feed_cfg

    engaging_names = {"heavy_ranker", "heavy_ranker_empty_history"}
    updated = False
    models = []
    for model in rank_template.models:
        if model.name in engaging_names:
            models.append(model.model_copy(update={"weight": 1.0 - purpose}))
            updated = True
        elif model.name == "perspective":
            models.append(model.model_copy(update={"weight": purpose}))
            updated = True
        else:
            models.append(model)

    if not updated:
        return feed_cfg
    return feed_cfg.model_copy(
        update={"rank_request_template": rank_template.model_copy(update={"models": models})}
    )


def _with_politics_multiplier(feed_cfg: FeedConfig, politics: float) -> FeedConfig:
    """Return a request-local feed config with the user's politics multiplier.

    The politics multiplier gets applied to the combined rank score.
    """
    rank_template = feed_cfg.rank_request_template
    if rank_template is None:
        return feed_cfg

    return feed_cfg.model_copy(
        update={"rank_request_template": rank_template.model_copy(update={"politics": politics})}
    )


def _source_generators(
    weights: SourceWeightsDocument,
) -> list[GeneratorSpec]:
    """Build a request-local candidate mix from an atomic source preference."""
    if (
        weights.following == 1.0
        and weights.network_likes == 0.0
        and weights.authors_topics == 0.0
        and weights.popular == 0.0
    ):
        return FOLLOWED_USERS_ONLY_GENERATORS
    configured = [
        ("followed_users", weights.following),
        ("two_tower", weights.authors_topics),
        ("popularity", weights.popular),
        ("network_likes", weights.network_likes),
        ("llm_query_vector", weights.llm),
    ]

    return [GeneratorSpec(name=name, weight=weight) for name, weight in configured if weight > 0]


@dataclass(frozen=True)
class _ConfiguredGeneration:
    feed_cfg: FeedConfig
    effective_preferences: FeedPreferencesDocument
    generators_override: dict[str, list[GeneratorSpec]]
    max_age_hours: int
    preference_fingerprint: str


def _configured_generation(
    feed_name: str,
    user_doc: UserDocument | None,
    *,
    preference_patch: FeedPreferencesDocument | None = None,
) -> _ConfiguredGeneration:
    """Resolve every settings-controlled input shared by serving and Preview."""
    feed_cfg = FEEDS[feed_name]
    effective = resolve_feed_preferences(user_doc, feed_name)
    if preference_patch is not None:
        effective_data = effective.model_dump(exclude_none=True)
        effective_data.update(preference_patch.model_dump(exclude_unset=True, exclude_none=True))
        effective = FeedPreferencesDocument.model_validate(effective_data)

    controls = configured_controls(feed_name)
    if "purpose" in controls:
        assert effective.purpose is not None
        feed_cfg = _with_purpose_weights(feed_cfg, effective.purpose)
    if "politics" in controls:
        assert effective.politics is not None
        feed_cfg = _with_politics_multiplier(feed_cfg, effective.politics)
    if "author_penalty" in controls or "topic_penalty" in controls:
        assert effective.author_penalty is not None
        assert effective.topic_penalty is not None
        feed_cfg = feed_cfg.model_copy(
            update={
                "author_penalty_setting": effective.author_penalty,
                "topic_penalty_setting": effective.topic_penalty,
            }
        )

    generators_override: dict[str, list[GeneratorSpec]] = {}
    if "source_weights" in controls:
        source_weights = effective.source_weights
        assert source_weights is not None
        generators_override = {"generators": _source_generators(source_weights)}

    freshness_index = (
        int(effective.freshness)
        if "freshness" in controls and effective.freshness is not None
        else DEFAULT_FRESHNESS_INDEX
    )
    max_age_hours = max_age_hours_for_freshness(freshness_index)
    realized_generators = generators_override.get(
        "generators", feed_cfg.gen_request_template.generators
    )
    fingerprint_payload = {
        "feed_name": feed_name,
        "preferences": effective.model_dump(include=set(controls), exclude_none=True),
        "generators": [generator.model_dump(mode="json") for generator in realized_generators],
        "max_age_hours": max_age_hours,
    }
    preference_fingerprint = hashlib.sha256(
        json.dumps(fingerprint_payload, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    return _ConfiguredGeneration(
        feed_cfg=feed_cfg,
        effective_preferences=effective,
        generators_override=generators_override,
        max_age_hours=max_age_hours,
        preference_fingerprint=preference_fingerprint,
    )


async def _run_pipeline_capturing(
    request: Request,
    db,
    feed_cfg: FeedConfig,
    gen_request: CandidateGenerateRequest,
    *,
    feed_name: str,
    user_did: str,
    request_id: str,
    regenerated: bool,
    debug_enabled: bool,
    on_capture: Callable[[PipelineCapture], None] | None = None,
) -> tuple[FeedSnapshotDocument, list[str]]:
    """Run the ranking pipeline, capturing a lightweight snapshot for every
    feed load and a full debug document for debug-flagged users.

    The snapshot is written inline (no handle resolution needed) so the
    transparency API can re-render any served feed.  The full debug document
    (for the CLI tool) is written in a background task only when
    ``debug_enabled`` is true.  ``on_capture``, when given, receives the
    whole capture (the settings preview builds its pile from it).
    """
    capture = await run_pipeline_capturing(
        request.app.state.es,
        feed_cfg,
        gen_request,
        feed_name=feed_name,
        request_id=request_id,
        regenerated=regenerated,
    )
    if on_capture is not None:
        on_capture(capture)

    # Full debug document only for debug-flagged users, in background.
    if debug_enabled:
        _spawn_background(
            _write_feed_debug(
                request, db, capture.recorder, request_id, user_did, capture.snapshot.generated_at
            )
        )

    return capture.snapshot, capture.discarded_uris


def _feed_request_timeout_sec() -> float:
    """See ``lib.slate_pipeline.feed_request_timeout_sec``; kept as a seam for tests."""
    return feed_request_timeout_sec()


async def _run_pipeline_capturing_with_timeout(
    request: Request,
    db,
    feed_cfg: FeedConfig,
    gen_request: CandidateGenerateRequest,
    *,
    feed_name: str,
    user_did: str,
    request_id: str,
    regenerated: bool,
    debug_enabled: bool,
    on_capture: Callable[[PipelineCapture], None] | None = None,
) -> tuple[FeedSnapshotDocument, list[str]]:
    """Enforce ``GE_FEED_REQUEST_TIMEOUT_SEC`` around ``_run_pipeline_capturing``."""
    try:
        return await asyncio.wait_for(
            _run_pipeline_capturing(
                request,
                db,
                feed_cfg,
                gen_request,
                feed_name=feed_name,
                user_did=user_did,
                request_id=request_id,
                regenerated=regenerated,
                debug_enabled=debug_enabled,
                on_capture=on_capture,
            ),
            timeout=_feed_request_timeout_sec(),
        )
    except TimeoutError:
        logger.error(
            "Feed pipeline exceeded internal timeout (%.0fs) for feed '%s'",
            _feed_request_timeout_sec(),
            feed_name,
        )
        raise HTTPException(status_code=504, detail="Feed generation timed out") from None


def _snapshot_page(
    snapshot: FeedSnapshotDocument,
    uris: list[str],
    *,
    offset: int = 0,
) -> FeedSnapshotDocument:
    """Restrict pipeline metadata to posts actually returned in one page.

    *offset* is the page's position in its batch, which orders pages of one
    batch when their background snapshot writes land out of order.
    """
    meta_by_uri = {meta.at_uri: meta for meta in snapshot.items_meta}
    items_meta = [meta_by_uri.get(uri, PipelineItemMeta(at_uri=uri)) for uri in uris]
    diagnostics = [
        diagnostic.model_copy(
            update={
                "contributed_count": sum(
                    1
                    for meta in items_meta
                    if any(g.name == diagnostic.name for g in meta.generators)
                )
            }
        )
        for diagnostic in snapshot.generator_diagnostics
    ]
    return snapshot.model_copy(
        update={
            "items": uris,
            "items_meta": items_meta,
            "generator_diagnostics": diagnostics,
            "page_offset": offset,
        }
    )


# ---------------------------------------------------------------------------
# Pagination helpers
# ---------------------------------------------------------------------------

BATCH_MULTIPLIER = 5  # how many pages of results to fetch for each cursor session
MAX_BATCH_SIZE = 200  # maximum number of candidates per cursor session
# Upper bound on items in one cursor session's cache document. Each item
# carries ~800 bytes of items_meta, and Firestore rejects documents over
# 1 MiB, so an unbounded deep scroll eventually fails every append.
MAX_CURSOR_SESSION_ITEMS = 1000


def _batch_size(limit: int) -> int:
    """How many candidates to pre-generate for a new cursor session."""
    return min(limit * BATCH_MULTIPLIER, MAX_BATCH_SIZE)


def _get_feed_cache(request: Request) -> FeedCache:
    """Return the FeedCache attached during app startup."""
    cache = getattr(request.app.state, "feed_cache", None)
    if cache is None:
        logger.error("FeedCache not initialized")
        raise HTTPException(status_code=500, detail="Feed cache unavailable")
    return cache


def _similarity_scores_from_items_meta(items_meta: list[PipelineItemMeta]) -> dict[str, float]:
    """Build an ``{at_uri: similarity_score}`` lookup from pipeline metadata.

    Items without diversification info (diversify disabled, or not yet
    joined) are simply absent from the result.
    """
    return {
        meta.at_uri: meta.diversification.similarity_score
        for meta in items_meta
        if meta.diversification is not None
    }


def _heavy_ranker_scores_from_items_meta(
    items_meta: list[PipelineItemMeta]
) -> dict[str, float]:
    """Build an ``{at_uri: heavy_ranker_score}`` lookup from pipeline metadata.

    Only actual predictions belong in interaction analytics. Never fall back to
    ``score``: imputed scores and older metadata lack prediction provenance.
    """
    uri_score_map: dict[str, float] = {}
    for meta in items_meta:
        for model_score in meta.model_scores:
            if model_score.name == 'heavy_ranker' and model_score.raw_score is not None:
                uri_score_map[meta.at_uri] = model_score.raw_score
    return uri_score_map


def _record_similarity_metric(
    page_uris: list[str],
    scores_by_uri: dict[str, float],
    feed_name: str,
    batch: int,
    exclude_uri: str | None = None,
) -> None:
    """Emit the mean similarity score for one served page.

    Lower is better: the score is each item's combined author+content
    similarity to the items selected before it, so a rising mean means the
    feed is getting more homogenous.

    Silently emits nothing when no URI in the page has a known score (e.g.
    diversify is disabled for this feed). ``exclude_uri`` (the pinned post,
    when present) is always excluded from the mean even if it happens to
    carry a score, since it wasn't organically selected by MMR.
    """
    scores = [
        scores_by_uri[uri] for uri in page_uris if uri in scores_by_uri and uri != exclude_uri
    ]
    if not scores:
        return
    mc = get_metric_collector()
    if mc is None:
        return
    mc.record(
        "feed.mean_similarity_score",
        sum(scores) / len(scores),
        feed_name=feed_name,
        batch=str(batch),
    )


def _pinned_post_uris(feed_cfg: FeedConfig) -> set[str]:
    """All top-post variants that must never leak into the organic slate."""
    if feed_cfg.pinned_post_uri is None:
        return set()
    return {
        uri
        for uri in (
            feed_cfg.pinned_post_uri,
            feed_cfg.explore_pinned_post_uri,
            feed_cfg.returning_pinned_post_uri,
        )
        if uri
    }


def _is_explore_preview(cursor: str | None,requested_limit: int) -> bool:
    # Bluesky's Explore preview prefetches at most eight posts. Keep the
    # one-item AppView reachability probe on the normal path, and do not treat
    # larger first-page requests as Explore traffic.
    return cursor is None and 2 <= requested_limit <= 8


def _has_visited_settings(user_doc: UserDocument | None) -> bool:
    return user_doc is not None and user_doc.settings_visited_at is not None


def _select_pinned_post_uri(
    feed_name: str,
    feed_cfg: FeedConfig,
    is_explore_preview: bool,
    user_doc: UserDocument | None,
) -> str | None:
    """Choose the first-page top post for the Bluesky surface and user state."""
    if feed_cfg.pinned_post_uri is None:
        return None
    if feed_name != "your-feed":
        return feed_cfg.pinned_post_uri
    if is_explore_preview:
        return feed_cfg.explore_pinned_post_uri or feed_cfg.pinned_post_uri
    if _has_visited_settings(user_doc):
        return feed_cfg.returning_pinned_post_uri or feed_cfg.pinned_post_uri
    return feed_cfg.pinned_post_uri


def _select_favorite_video_post_uri(
    feed_cfg: FeedConfig,
    is_explore_preview: bool,
    user_doc: UserDocument | None,
) -> str | None:
    """Roll for the "how to favorite this feed" video on a first-page load.

    Only users outside Explore who have not visited Settings are eligible; they
    get the video on ``FAVORITE_VIDEO_POST_PROBABILITY`` of their loads.
    """
    if feed_cfg.favorite_video_post_uri is None:
        return None
    if is_explore_preview or _has_visited_settings(user_doc):
        return None
    if random.random() >= FAVORITE_VIDEO_POST_PROBABILITY:
        return None
    return feed_cfg.favorite_video_post_uri


# ---------------------------------------------------------------------------
# feedContext helpers
# ---------------------------------------------------------------------------


def _make_feed_context(
    user_did: str,
    feed_name: str,
    request_id: str,
    *,
    post_uri: str,
    load_test: bool = False,
    heavy_ranker_score: float | None = None,
    author_did: str | None = None,
    contains_images: bool | None = None,
    contains_video: bool | None = None,
) -> str:
    """Build a signed feedContext token for one feed item.

    ``request_id`` doubles as the feed-cache key, so the served item order can be
    recovered from the cache during its TTL window.

    ``load_test`` stamps the ``lt`` claim so that interactions later reported
    against this feed (via the public sendInteractions endpoint, which carries
    no other provenance) are recognised as test data.
    """
    return encode_feed_context(
        FeedContextPayload(
            did=user_did,
            feed=feed_name,
            rid=request_id,
            iat=int(time.time()),
            uri=post_uri,
            lt=load_test,
            hrs=heavy_ranker_score,
            adid=author_did,
            ci=contains_images,
            cv=contains_video,
        )
    )


def _skeleton_items(
    uris: list[str],
    items_meta: list[PipelineItemMeta],
    *,
    user_did: str | None,
    feed_name: str,
    request_id: str,
    load_test: bool = False,
) -> list[SkeletonItem]:
    """Attach each post's metadata to its signed interaction token.

    Metadata is joined by URI because pages can reorder or omit cached items.
    Injected posts and older cache entries may have no metadata. Anonymous
    responses omit tokens because there is no user to attribute interactions to.
    """
    if user_did is None:
        return [SkeletonItem(post=uri) for uri in uris]

    heavy_ranker_score_by_uri = _heavy_ranker_scores_from_items_meta(items_meta)
    meta_by_uri = {meta.at_uri: meta for meta in items_meta}
    return [
        SkeletonItem(
            post=uri,
            feed_context=_make_feed_context(
                user_did,
                feed_name,
                request_id,
                post_uri=uri,
                load_test=load_test,
                heavy_ranker_score=heavy_ranker_score_by_uri.get(uri),
                author_did=meta_by_uri[uri].author_did if uri in meta_by_uri else None,
                contains_images=meta_by_uri[uri].contains_images if uri in meta_by_uri else None,
                contains_video=meta_by_uri[uri].contains_video if uri in meta_by_uri else None,
            ),
        )
        for uri in uris
    ]


# Fire-and-forget background tasks (Firestore session writes, …). Keeping a
# strong reference here prevents the event loop from garbage-collecting them
# mid-flight; the done callback removes them once they complete.
_background_tasks: set[asyncio.Task] = set()


def _spawn_background(coro) -> asyncio.Task:
    task = asyncio.create_task(coro)
    _background_tasks.add(task)
    task.add_done_callback(_background_tasks.discard)
    return task


async def drain_background_tasks(timeout: float) -> None:
    """Wait up to *timeout* seconds for in-flight background writes at shutdown.

    Snapshot, session and discard writes run after the response is sent, so a
    scale-down would otherwise cancel them mid-transaction.
    """
    pending = list(_background_tasks)
    if not pending:
        return
    _done, still_pending = await asyncio.wait(pending, timeout=timeout)
    if still_pending:
        logger.warning("Abandoning %d background tasks at shutdown", len(still_pending))


async def user_exclusions(
    db,
    user_did: str,
    *,
    include_seen: bool,
    include_discarded: bool,
) -> list[str]:
    """The user's recently-seen posts and discarded unusable or low-scoring posts.

    Fail-soft on each source: a Firestore hiccup should degrade the feature
    (possible repeats) rather than break feed serving, so errors are logged and
    yield an empty list. Shared with the slate API, which applies both.
    """

    async def _seen() -> list[str]:
        if not include_seen:
            return []
        try:
            async with firestore_op(logger, "seen_posts_get"):
                return await get_recent_seen_uris(db, user_did)
        except Exception:
            logger.exception("Failed to fetch seen posts for user '%s'", user_did)
            return []

    async def _discarded() -> list[str]:
        if not include_discarded:
            return []
        try:
            async with firestore_op(logger, "discarded_posts_get"):
                return await get_recent_discarded_uris(db, user_did)
        except Exception:
            logger.exception("Failed to fetch discarded posts for user '%s'", user_did)
            return []

    seen_uris, discarded_uris = await asyncio.gather(_seen(), _discarded())
    return [*seen_uris, *discarded_uris]


async def _generation_exclusions(
    db,
    user_did: str,
    feed_cfg: FeedConfig,
    *,
    include_seen: bool = True,
) -> list[str]:
    """Fetch post URIs to exclude from candidate generation, de-duped.

    Combines every contextual top-post URI, the user's recently-seen posts (for feeds with
    ``exclude_seen_posts``) and previously discarded unusable or low-scoring posts
    (for feeds with a ``min_rank_score`` floor).
    """
    user_uris = await user_exclusions(
        db,
        user_did,
        include_seen=include_seen and feed_cfg.exclude_seen_posts,
        include_discarded=feed_cfg.min_rank_score is not None,
    )
    return list(dict.fromkeys([*sorted(_pinned_post_uris(feed_cfg)), *user_uris]))


async def _store_preview_pile(
    db,
    capture: PipelineCapture,
    *,
    user_did: str,
    feed_name: str,
    inputs: dict,
) -> None:
    """Store a full run's preview pile, then its authors' block statuses.

    Fail-soft: never raises, and the pile is kept if the block check fails.
    """
    try:
        pile = build_pile(capture, user_did=user_did, feed_name=feed_name, inputs=inputs)
    except Exception:
        logger.exception("Preview pile build failed", extra={"feed_name": feed_name})
        return
    if pile is None:
        logger.info(
            "Preview pile not stored: slate not model-ranked",
            extra={"feed_name": feed_name},
        )
        return
    await clear_block_statuses(db, user_did, feed_name)
    if await store_pile(db, pile) == "stored":
        await store_block_statuses(db, pile)


async def _rerank_preview(
    db,
    feed_cfg: FeedConfig,
    gen_request: CandidateGenerateRequest,
    *,
    user_did: str,
    feed_name: str,
    request_id: str,
    inputs: dict,
) -> FeedSnapshotDocument | None:
    """Re-rank the user's preview pile, or ``None`` if the full pipeline must run.

    Fail-soft: an error is logged and also gives ``None``.
    """
    if feed_cfg.rank_request_template is None:
        return None
    pile = await read_pile(db, user_did, feed_name)
    if pile is None:
        return None
    try:
        if not can_rerank(pile, slate=feed_cfg, inputs=inputs):
            return None
        return await rerank_pile(
            pile, slate=feed_cfg, gen_request=gen_request, request_id=request_id
        )
    except Exception:
        logger.exception(
            "Preview re-rank failed; running the full pipeline", extra={"feed_name": feed_name}
        )
        return None


async def generate_feed_preview(
    request: Request,
    user_did: str,
    feed_name: str,
    preference_patch: FeedPreferencesDocument,
) -> FeedSnapshotDocument:
    """Generate and cache a settings preview without mutating user/feed history.

    The same settings-controlled inputs as a fresh served feed are used. Seen
    posts deliberately remain eligible: seen history is account-wide, so
    applying it here lets activity in another feed exhaust a narrow source
    before the user can inspect the new settings. Previously-discarded
    low-quality posts remain excluded. Preview/MySky parity is provided by the
    accepted-slate handoff, which serves this exact organic sequence on the next
    fresh load.

    When only ranking controls changed since the user's last full preview, its
    stored candidates (``lib.preview_pile``) are re-ranked instead of running
    the pipeline. ``request.state.preview_path`` tells the caller which one
    made the slate: ``rerank`` or ``full``.
    """
    db = getattr(request.app.state, "firestore", None)
    if db is None:
        logger.error("Firestore client not initialized")
        raise HTTPException(status_code=500, detail="Firestore unavailable")

    user_doc = await get_user(db, user_did)

    posthog_client = get_posthog_client()
    feature_flags = (
        await asyncio.to_thread(
            evaluate_feature_flags,
            posthog_client,
            user_did,
            [FAIL_FAST_FLAG],
        )
        if posthog_client is not None
        else None
    )
    set_fail_fast_for_request(
        bool(feature_flags.get_flag(FAIL_FAST_FLAG)) if feature_flags is not None else False
    )

    # Lets the followed-users cache leave this user's TTL refresh to the job.
    set_precompute_user(bool(user_doc and user_doc.precompute_artifacts))
    configured = _configured_generation(
        feed_name,
        user_doc,
        preference_patch=preference_patch,
    )
    gen_request = configured.feed_cfg.gen_request_template.model_copy(
        update={
            "user_did": user_did,
            # A preview is inspectable page by page, so retain the complete
            # initial ranked batch instead of sizing generation around only
            # the first visible page.
            "num_candidates": MAX_BATCH_SIZE,
            "max_age_hours": configured.max_age_hours,
            **configured.generators_override,
        }
    )
    prompt_state = user_doc.llm_prompt_state if user_doc is not None else None
    pile_inputs = generation_inputs(
        feed_name=feed_name,
        generators=gen_request.generators,
        max_age_hours=gen_request.max_age_hours,
        prompt_state=prompt_state,
    )

    request_id = uuid.uuid4().hex
    captures: list[PipelineCapture] = []
    snapshot = None
    if not prompt_is_untracked(gen_request.generators, prompt_state):
        snapshot = await _rerank_preview(
            db,
            configured.feed_cfg,
            gen_request,
            user_did=user_did,
            feed_name=feed_name,
            request_id=request_id,
            inputs=pile_inputs,
        )
    path = "full" if snapshot is None else "rerank"
    request.state.preview_path = path
    if snapshot is None:
        exclude_uris = await _generation_exclusions(
            db,
            user_did,
            configured.feed_cfg,
            include_seen=False,
        )
        snapshot, _discarded_uris = await _run_pipeline_capturing_with_timeout(
            request,
            db,
            configured.feed_cfg,
            gen_request.model_copy(update={"exclude_uris": exclude_uris}),
            feed_name=feed_name,
            user_did=user_did,
            request_id=request_id,
            regenerated=False,
            debug_enabled=False,
            on_capture=captures.append,
        )

    preview_pin_uris = _pinned_post_uris(configured.feed_cfg)
    cached_uris = [uri for uri in snapshot.items if uri not in preview_pin_uris]
    meta_by_uri = {meta.at_uri: meta for meta in snapshot.items_meta}
    cached_meta = [meta_by_uri[uri] for uri in cached_uris if uri in meta_by_uri]
    expires_at = datetime.now(UTC) + timedelta(seconds=DEFAULT_TTL_SECONDS)
    preview_snapshot = snapshot.model_copy(
        update={
            "items": cached_uris,
            "items_meta": cached_meta,
            "expires_at": expires_at,
        }
    )
    await _get_feed_cache(request).store_document(
        request_id,
        FeedCacheDocument(
            items=cached_uris,
            items_meta=cached_meta,
            generator_diagnostics=snapshot.generator_diagnostics,
            user_did=user_did,
            feed_name=feed_name,
            generated_at=snapshot.generated_at,
            api_release_sha=snapshot.api_release_sha,
            expires_at=expires_at,
            mode="preview",
            preference_patch=preference_patch,
            effective_preferences=configured.effective_preferences,
            preference_fingerprint=configured.preference_fingerprint,
            preview_path=path,
        ),
    )
    if captures:
        # Full runs only: a re-rank never rewrites the pile or its authors'
        # block statuses, or extends their expiry. Off the response path: the
        # pile is about 400 KB and only the next settings change
        # (_rerank_preview) reads it.
        _spawn_background(
            _store_preview_pile(
                db,
                captures[0],
                user_did=user_did,
                feed_name=feed_name,
                inputs=pile_inputs,
            )
        )
    log_preview = logger.warning if not cached_uris else logger.info
    log_preview(
        "Generated settings preview",
        extra={
            "request_id": request_id,
            "feed_name": feed_name,
            # How the slate was made; matches feed.preview.duration_ms's path label.
            "path": path,
            "preference_fingerprint": configured.preference_fingerprint,
            "source_weights": (
                configured.effective_preferences.source_weights.model_dump()
                if configured.effective_preferences.source_weights is not None
                else None
            ),
            "stored_item_count": len(cached_uris),
            "generator_diagnostics": [
                diagnostic.model_dump() for diagnostic in snapshot.generator_diagnostics
            ],
        },
    )
    return preview_snapshot


async def _record_discarded(
    db, user_did: str, post_uris: list[str], *, load_test: bool = False
) -> None:
    """Persist discarded post URIs in the background; failures are logged.

    Load-test traffic writes to the user's separate load-test bucket so the
    exclusion path is exercised without polluting their real discarded set.
    """
    try:
        await record_discarded_posts(db, user_did, post_uris, load_test=load_test)
    except Exception:
        logger.exception("Failed to record discarded posts for user '%s'", user_did)


READY_SLATE_SHADOW_METRIC = "feed.ready_slate.shadow_age_seconds"


def _record_ready_slate_shadow(previous: FeedActivityDocument | None) -> None:
    """Record how old a per-user ready slate would be at this first-page load.

    Issue #633 proposes serving first pages from the user's most recent render
    when it is recent enough. This measures that hit rate without changing
    behaviour: the age of the previous render (``basis=renders``) and, because
    the proposal also refreshes a stale slate when an AppView check arrives,
    the age of the newer of the previous render and check
    (``basis=renders_or_checks``). Loads with no earlier render are counted in
    ``feed.ready_slate.shadow_no_prior_count``.
    """
    collector = get_metric_collector()
    if collector is None:
        return
    now = datetime.now(UTC)
    last_render = previous.last_render_at if previous is not None else None
    last_check = previous.last_check_at if previous is not None else None
    if not isinstance(last_render, datetime):
        collector.record("feed.ready_slate.shadow_no_prior_count", 1)
        return
    collector.record(
        READY_SLATE_SHADOW_METRIC,
        max(0.0, (now - last_render).total_seconds()),
        basis="renders",
    )
    newest = max(last_render, last_check) if isinstance(last_check, datetime) else last_render
    collector.record(
        READY_SLATE_SHADOW_METRIC,
        max(0.0, (now - newest).total_seconds()),
        basis="renders_or_checks",
    )


# Cursor-session prefetch: when a reader is served the session's last full page,
# the next batch is generated in the background so their next page comes from
# the cache instead of waiting on the pipeline. The lease keeps two instances
# from generating the same batch; a reader that arrives while it is held waits
# up to PREFETCH_WAIT_SECONDS for it before generating the batch itself.
PREFETCH_LEASE_SECONDS = 15.0
PREFETCH_WAIT_SECONDS = 4.0
PREFETCH_POLL_SECONDS = 0.25


def _prefetch_in_progress(cache_doc: FeedCacheDocument) -> bool:
    return prefetch_lease_held(cache_doc, PREFETCH_LEASE_SECONDS)


async def _wait_for_prefetch(
    feed_cache: FeedCache, request_id: str, offset: int
) -> FeedCacheDocument | None:
    """Poll the session until a prefetched batch covers *offset* or the lease ends.

    Returns the latest document read (``None`` if it disappeared); the caller
    decides whether it now covers the requested page.
    """
    deadline = time.monotonic() + PREFETCH_WAIT_SECONDS
    latest: FeedCacheDocument | None = None
    outcome = "timed_out"
    while time.monotonic() < deadline:
        await asyncio.sleep(PREFETCH_POLL_SECONDS)
        async with firestore_op(logger, "feed_cache_get", cache_id=request_id):
            latest = await feed_cache.retrieve_document(request_id)
        if latest is None:
            outcome = "expired"
            break
        if len(latest.items) > offset:
            outcome = "served"
            break
        if not _prefetch_in_progress(latest):
            outcome = "abandoned"
            break
    if collector := get_metric_collector():
        collector.record("feed.cache.prefetch_wait_count", 1, outcome=outcome)
    return latest


def _record_served_pending_discards(
    db,
    feed_cache: FeedCache,
    request_id: str,
    cache_doc: FeedCacheDocument,
    *,
    served_through: int,
    user_did: str,
    load_test: bool,
) -> None:
    """Record a prefetched batch's low-score discards once a page of it is served.

    A prefetched batch the reader never reaches must not exclude its rejected
    posts from their later feeds, so its discards wait on the session until then.
    """
    start = cache_doc.pending_discards_from
    if not cache_doc.pending_discards or start is None or served_through <= start:
        return
    _spawn_background(
        _record_discarded(db, user_did, list(cache_doc.pending_discards), load_test=load_test)
    )
    _spawn_background(_clear_pending_discards(feed_cache, request_id))


async def _clear_pending_discards(feed_cache: FeedCache, request_id: str) -> None:
    try:
        await feed_cache.clear_pending_discards(request_id)
    except Exception:
        logger.warning("Failed to clear pending discards for '%s'", request_id, exc_info=True)


async def _prefetch_next_batch(
    request: Request,
    db,
    feed_cache: FeedCache,
    feed_cfg: FeedConfig,
    *,
    request_id: str,
    stored_items: list[str],
    excluded_uris: list[str],
    exclusions,
    user_did: str,
    feed_name: str,
    limit: int,
    max_age_hours: int,
    generators_override: dict,
    contextual_pin_uris: set[str],
    debug_enabled: bool,
    load_test: bool,
) -> None:
    """Generate and append the session's next batch ahead of the reader.

    Mirrors the end-of-batch regeneration on the cursor path (same exclusions,
    batch size and session cap), except that discards are held on
    the session until the batch is served.
    """
    # Label this work's metrics as a prefetch without relabelling the cursor
    # request it was spawned from.
    detach_feed_timing()
    set_request_shape(page="prefetch", surface="feed")
    collector = get_metric_collector()

    def record(outcome: str) -> None:
        if collector is not None:
            collector.record("feed.cache.prefetch_count", 1, feed_name=feed_name, outcome=outcome)

    try:
        claimed = await feed_cache.claim_prefetch(request_id, lease_seconds=PREFETCH_LEASE_SECONDS)
    except Exception:
        logger.warning("Failed to claim prefetch for '%s'", request_id, exc_info=True)
        record("failed")
        return
    if not claimed:
        record("lease_held")
        return

    appended = False
    try:
        session_room = MAX_CURSOR_SESSION_ITEMS - len(stored_items)
        excluded = await exclusions()
        gen_request = feed_cfg.gen_request_template.model_copy(
            update={
                "user_did": user_did,
                "num_candidates": min(_batch_size(limit), session_room),
                "exclude_uris": list(dict.fromkeys([*excluded_uris, *excluded])),
                "max_age_hours": max_age_hours,
                **generators_override,
            }
        )
        generated_snapshot, discarded_uris = await _run_pipeline_capturing_with_timeout(
            request,
            db,
            feed_cfg,
            gen_request,
            feed_name=feed_name,
            user_did=user_did,
            request_id=request_id,
            regenerated=True,
            debug_enabled=debug_enabled,
        )
        if not load_test:
            await _stamp_feed_activity(db, user_did, feed_name, "last_render_at")
        new_uris = [
            uri for uri in generated_snapshot.items if uri not in contextual_pin_uris
        ][:session_room]
        if not new_uris:
            record("empty")
            return
        meta_by_uri = {meta.at_uri: meta for meta in generated_snapshot.items_meta}
        async with firestore_op(logger, "feed_cache_append", cache_id=request_id):
            updated = await feed_cache.append_document(
                request_id,
                new_uris,
                [meta_by_uri[uri] for uri in new_uris if uri in meta_by_uri],
                pending_discards=discarded_uris,
            )
        appended = updated is not None
        record("appended" if appended else "expired")
        if appended and not load_test:
            # Pages of this batch are served from the cache with the first batch's
            # metadata; record this generation's diagnostics in the snapshot now.
            await merge_feed_snapshot(
                db, user_did, request_id, _snapshot_page(generated_snapshot, [])
            )
    except Exception:
        logger.warning("Cursor prefetch failed for '%s'", request_id, exc_info=True)
        record("failed")
    finally:
        if not appended:
            try:
                await feed_cache.release_prefetch(request_id)
            except Exception:
                logger.warning("Failed to release prefetch for '%s'", request_id, exc_info=True)


async def _store_feed_session(
    feed_cache: FeedCache,
    request_id: str,
    uris: list[str],
    snapshot: FeedSnapshotDocument,
    *,
    user_did: str,
    feed_name: str,
    preference_fingerprint: str,
    load_test: bool,
) -> None:
    """Store a freshly generated batch as the cursor session *request_id*."""
    meta_by_uri = {meta.at_uri: meta for meta in snapshot.items_meta}
    async with firestore_op(logger, "feed_cache_set", cache_id=request_id):
        await feed_cache.store_document(
            request_id,
            FeedCacheDocument(
                items=uris,
                items_meta=[meta_by_uri[uri] for uri in uris if uri in meta_by_uri],
                generator_diagnostics=snapshot.generator_diagnostics,
                user_did=user_did,
                feed_name=feed_name,
                generated_at=snapshot.generated_at,
                api_release_sha=snapshot.api_release_sha,
                expires_at=datetime.now(UTC) + timedelta(seconds=DEFAULT_TTL_SECONDS),
                preference_fingerprint=preference_fingerprint,
                load_test=load_test,
            ),
        )


async def _read_feed_activity(db, user_did: str, feed_name: str) -> FeedActivityDocument | None:
    """The user's feed-activity document, or ``None`` when it cannot be read."""
    try:
        async with firestore_op(logger, "feed_activity_get"):
            return await get_feed_activity(db, user_did, feed_name)
    except Exception:
        logger.exception("Failed to read feed activity for user '%s'", user_did)
        return None


async def _stamp_feed_activity(
    db, user_did: str, feed_name: str, field: Literal["last_render_at", "last_check_at"]
) -> None:
    """Background ``stamp_feed_activity``; failures only lose a shadow-metric sample."""
    try:
        await stamp_feed_activity(db, user_did, feed_name, field)
    except Exception:
        logger.warning(
            "Failed to stamp %s for user '%s', feed '%s'", field, user_did, feed_name,
            exc_info=True,
        )


async def _record_session(
    request: Request,
    user_did: str,
    feed_name: str,
    db,
    *,
    requested_limit: int,
    is_load_test: bool = False,
    is_initial_load: bool = True,
    record_feed_activity: bool = True,
) -> None:
    """Resolve the caller's handle and upsert user + feed-activity docs.

    Runs as a background task so the user-facing latency of getFeedSkeleton
    isn't paying for firebase roundtrips.
    Failures are logged but do not surface to the caller.

    For load-test traffic (``is_load_test=True``) the user upsert is tagged as
    synthetic (and left untouched if the user already exists — see
    ``upsert_user``), and both feed-activity recording and PostHog tracking are
    skipped: activity data feeds user selection for future tests, and test
    traffic must never inflate real analytics.

    ``is_initial_load`` is False for cursor-based (paginated) requests; only
    initial loads increment the feed-activity load counter used for survey
    post eligibility, and it is what the ``has_cursor`` analytics property
    reports.

    ``requested_limit`` is the page size the client asked for, tracked because
    the Bluesky app requests different sizes from different surfaces.

    Explore previews set ``record_feed_activity=False`` to keep identity and
    session analytics without counting a preview as a visit to the feed.
    """
    # Handle resolution goes over the network to the PLC directory, so it fails
    # for reasons that have nothing to do with this user existing — a directory
    # blip, a DID document that's briefly unresolvable. Treat it as enrichment:
    # losing the handle shouldn't also lose the session record, which is keyed
    # on the DID we already have.
    try:
        username = await _resolve_username(request, user_did)
    except Exception:
        logger.warning(
            "Could not resolve handle for %s; recording session without it",
            user_did,
            exc_info=True,
        )
        username = None

    now = datetime.now(UTC)

    try:
        await upsert_user(db, user_did, username, is_load_test=is_load_test)
    except Exception:
        logger.exception("Failed to upsert user '%s' in Firestore", user_did)

    if is_load_test:
        return

    if record_feed_activity:
        try:
            upsert = await upsert_feed_activity(
                db, user_did, feed_name, is_initial_load=is_initial_load
            )
            if is_initial_load:
                _record_ready_slate_shadow(upsert.previous)
        except Exception:
            logger.exception(
                "Failed to record feed activity for user '%s', feed '%s'", user_did, feed_name
            )

    try:
        track_session(
            get_posthog_client(),
            user_did,
            username,
            feed_name,
            now,
            requested_limit=requested_limit,
            has_cursor=not is_initial_load,
        )
    except Exception:
        logger.exception("Failed to track PostHog session for user '%s'", user_did)


async def _resolve_handles(request: Request, dids: set[str]) -> dict[str, str]:
    """Best-effort batch DID→handle resolution; failures are skipped.

    Used for feed-debug capture only, so a DID that fails to resolve is simply
    omitted from the result rather than raising.
    """
    resolver = getattr(request.app.state, "id_resolver", None)
    if resolver is None or not dids:
        return {}

    did_list = list(dids)

    async def _one(did: str) -> str | None:
        try:
            did_doc = await resolver.did.resolve(did)
            return did_doc.get_handle() if did_doc is not None else None
        except Exception:
            return None

    handles = await asyncio.gather(*(_one(did) for did in did_list))
    return {did: handle for did, handle in zip(did_list, handles, strict=True) if handle}


async def _write_feed_snapshot_background(
    db,
    user_did: str,
    request_id: str,
    snapshot,
    *,
    limit: int,
    injected_post_count: int = 0,
    load_test: bool = False,
) -> None:
    """Create or extend the lightweight feed snapshot in a background task.

    Separated from ``_run_pipeline_capturing`` so the Firestore write stays
    off the feed-serving hot path. Failures are logged, never surfaced.

    Load-test traffic (``load_test=True``) still performs the write — that
    transactional path is part of what the load test exercises — but the
    snapshot is deleted immediately afterward. Snapshots are read only by the
    user-facing transparency feed, so a synthetic one must not linger there;
    delete-after keeps it out of the UI without a provenance field the
    transparency reader would have to filter on.
    """
    try:
        collector = get_metric_collector()
        if collector is not None:
            posts_returned = len(snapshot.items)
            collector.record(
                "feed.snapshot.posts_returned_count", posts_returned, feed_name=snapshot.feed_name
            )
            collector.record(
                "feed.snapshot.posts_requested_count", limit, feed_name=snapshot.feed_name
            )
            # Injected posts occupy response slots but are excluded from snapshots.
            generated_posts_requested = limit - injected_post_count
            # A page filled entirely by injected posts has no generated slots to fulfill.
            collector.record(
                "feed.snapshot.posts_fulfilled_ratio",
                posts_returned / generated_posts_requested if generated_posts_requested else 1.0,
                feed_name=snapshot.feed_name,
            )
        async with firestore_op(logger, "snapshot_merge"):
            truncated = await merge_feed_snapshot(
                db,
                user_did,
                request_id,
                snapshot,
                enforce_document_cap=not load_test,
            )
        if truncated:
            logger.warning(
                "Feed snapshot reached item limit for user '%s', request '%s'",
                user_did,
                request_id,
                extra={"user_did": user_did, "request_id": request_id},
            )
            collector = get_metric_collector()
            if collector is not None:
                collector.record("feed.snapshot.truncated_count", 1, feed_name=snapshot.feed_name)
        if load_test:
            await delete_feed_snapshot(db, user_did, request_id)
    except Exception:
        logger.exception(
            "Failed to write feed snapshot for user '%s', request '%s'",
            user_did,
            request_id,
        )


async def _write_feed_debug(
    request: Request,
    db,
    recorder: FeedDebugRecorder,
    request_id: str,
    user_did: str,
    generated_at: datetime,
) -> None:
    """Resolve author handles, assemble the debug document, and persist it.

    This coroutine does the work but does *not* spawn its own task: the caller
    (``_run_pipeline_capturing``) is responsible for running it via
    ``_spawn_background`` so handle resolution and the Firestore write stay off
    the feed-serving hot path. Failures are logged, never surfaced.
    """
    try:
        author_usernames = await _resolve_handles(request, recorder.author_dids())
        username = author_usernames.get(user_did)
        expires_at = generated_at + timedelta(days=FEED_DEBUG_RETENTION_DAYS)
        doc = recorder.build_document(
            request_id=request_id,
            username=username,
            generated_at=generated_at,
            expires_at=expires_at,
            author_usernames=author_usernames,
        )
        await write_feed_debug(db, doc)
    except Exception:
        logger.exception("Failed to write feed debug record for user '%s'", user_did)


async def _record_interactions(db, interactions: list[Interaction]) -> None:
    """Verify each interaction's feedContext and persist the valid ones.

    The signed feedContext is the trust anchor: interactions with a missing or
    forged token are dropped (and logged) rather than written, so the public
    endpoint can't be used to poison the data. Runs as a background task.

    ``interactionSeen`` items are additionally appended to the user's seen-posts
    buckets so they can be excluded from future feed generations -- but only for
    slate feeds and feeds whose config has ``exclude_seen_posts`` enabled. The raw
    interaction is always stored regardless.

    Real ``requestLess`` items also update the user's hydrated feedback history.
    """
    # Seen URIs collected per user so we can record them with a single write
    # per user after the per-interaction loop. Keyed by (did, load_test) so a
    # load-test session's seen posts land in that user's separate load-test
    # bucket instead of polluting their real exclusion data.
    seen_by_user: dict[tuple[str, bool], list[str]] = {}
    post_seen_users: set[str] = set()
    request_less_by_user: dict[str, dict[str, datetime]] = {}

    # Written together after the loop: one Firestore commit, not one per item.
    docs: list[InteractionDocument] = []

    # Handles for the PostHog identity properties, memoized so a batch of
    # interactions from one user costs one Firestore read rather than one per
    # item. Read from the user doc that _record_session already wrote, rather
    # than re-resolving against the PLC directory.
    handles: dict[str, str | None] = {}

    async def _handle_for(user_did: str) -> str | None:
        if user_did not in handles:
            try:
                user = await get_user(db, user_did)
                handles[user_did] = user.username if user else None
            except Exception:
                logger.warning(
                    "Could not load handle for %s; tracking interaction without it",
                    user_did,
                    exc_info=True,
                )
                handles[user_did] = None
        return handles[user_did]

    for ix in interactions:
        payload = decode_feed_context(ix.feed_context or "")
        if payload is None:
            logger.warning("Dropping interaction with missing/invalid feedContext")
            continue

        event = _short_event(ix.event)
        if event and event not in INTERACTION_EVENTS:
            logger.warning("Recording interaction with unrecognized event: %s", event)

        feed_cfg = FEEDS.get(payload.feed)
        if event == "interactionSeen" and ix.item and not payload.lt:
            post_seen_users.add(payload.did)
        # A token for a feed outside FEEDS was issued by the slate API, whose
        # generation always excludes seen posts.
        if (
            event == "interactionSeen"
            and ix.item
            and (feed_cfg is None or feed_cfg.exclude_seen_posts)
        ):
            seen_by_user.setdefault((payload.did, payload.lt), []).append(ix.item)

        if (
            event == "interactionSeen"
            and ix.item
            and feed_cfg is not None
            and feed_cfg.survey_post_uri
            and ix.item == feed_cfg.survey_post_uri
            and not payload.lt
        ):
            try:
                await update_survey_post_seen(db, payload.did)
            except Exception:
                logger.exception(
                    "Failed to update survey_post_last_seen_at for user '%s'", payload.did
                )

        # Post metadata is valid only for the URI bound into its signed token.
        # Legacy tokens and mismatched items still record the interaction.
        metadata_matches = payload.uri is not None and payload.uri == ix.item
        doc = InteractionDocument(
            user_did=payload.did,
            item_uri=ix.item,
            event=event,
            feed_name=payload.feed,
            request_id=payload.rid,
            feed_generated_at=datetime.fromtimestamp(payload.iat, tz=UTC),
            load_test=payload.lt,
            heavy_ranker_score=payload.hrs if metadata_matches else None,
            author_did=payload.adid if metadata_matches else None,
            contains_images=payload.ci if metadata_matches else None,
            contains_video=payload.cv if metadata_matches else None,
        )
        docs.append(doc)

        if event == "requestLess" and ix.item and not payload.lt:
            # Feedback recency comes from receipt time, not feed generation time.
            request_less_by_user.setdefault(payload.did, {})
            request_less_by_user[payload.did][ix.item] = max(
                request_less_by_user[payload.did].get(ix.item, doc.created_at),
                doc.created_at
            )

        # Load-test interactions are never sent to PostHog — test traffic must
        # not inflate real analytics.
        if event and not payload.lt:
            try:
                track_interaction(
                    get_posthog_client(),
                    payload.did,
                    event,
                    payload.feed,
                    ix.item,
                    doc.created_at,
                    username=await _handle_for(payload.did),
                    heavy_ranker_score=doc.heavy_ranker_score,
                    author_did=doc.author_did,
                    contains_images=doc.contains_images,
                    contains_video=doc.contains_video,
                )
            except Exception:
                logger.exception(
                    "Failed to track PostHog interaction '%s' for user '%s'", event, payload.did
                )

    # use the history service to write to the request less store
    history_service = get_request_less_history_service()
    if history_service is not None:
        for did, items in request_less_by_user.items():
            try:
                await history_service.record(did, items)
            except Exception:
                logger.exception("Failed to record requestLess history for user '%s'", did)

    async def _write_interactions() -> None:
        if not docs:
            return
        try:
            await record_interactions(db, docs)
        except Exception:
            logger.exception(
                "Failed to record %d interaction(s) for %d user(s)",
                len(docs),
                len({doc.user_did for doc in docs}),
            )

    async def _write_seen(did: str, load_test: bool, uris: list[str]) -> None:
        try:
            await record_seen_posts(db, did, uris, load_test=load_test)
        except Exception:
            logger.exception("Failed to record seen posts for user '%s'", did)

    # The writes are independent, and each logs its own failure.
    await asyncio.gather(
        _write_interactions(),
        *(_write_seen(did, lt, uris) for (did, lt), uris in seen_by_user.items()),
    )

    for did in post_seen_users:
        try:
            if await record_user_post_seen(db, did):
                await record_feed_settings_state(db, did)
        except Exception:
            logger.exception("Failed to classify PostSeen activity for user '%s'", did)


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------


def _feed_name_for_metrics(feed: object) -> str:
    if not isinstance(feed, str):
        return "unknown"
    try:
        rkey = feed.split("/")[-1]
        collection = feed.split("/")[-2] if feed.count("/") >= 4 else ""
    except Exception:
        return "unknown"
    if collection != "app.bsky.feed.generator":
        return "unknown"
    return canonical_feed_name(rkey) or "unknown"


# Success/failure counters for every getFeedSkeleton call, labelled by the
# feed named in the request's AT URI.
_record_feed_render_metrics = record_render_metrics(
    lambda kwargs: _feed_name_for_metrics(kwargs.get("feed"))
)


@router.get("/.well-known/did.json", response_class=JSONResponse)
async def well_known_did() -> JSONResponse:
    """Serve the DID document for ``did:web`` resolution.

    Bluesky's AppView fetches ``https://<hostname>/.well-known/did.json`` to
    discover the feed generator's service endpoint.
    """
    service_did = _get_service_did()
    hostname = _get_hostname()

    return JSONResponse(
        content={
            "@context": ["https://www.w3.org/ns/did/v1"],
            "id": service_did,
            "service": [
                {
                    "id": "#bsky_fg",
                    "type": "BskyFeedGenerator",
                    "serviceEndpoint": f"https://{hostname}",
                },
            ],
        },
        media_type="application/json",
    )


@router.get(
    "/xrpc/app.bsky.feed.describeFeedGenerator",
    response_model=DescribeFeedGeneratorResponse,
)
async def describe_feed_generator() -> DescribeFeedGeneratorResponse:
    """Declare which feeds this generator serves."""
    return DescribeFeedGeneratorResponse(
        did=_get_service_did(),
        feeds=[FeedLink(uri=_feed_uri(name)) for name in FEEDS],
    )


@router.get(
    "/xrpc/app.bsky.feed.getFeedSkeleton",
    response_model=FeedSkeletonResponse,
    response_model_exclude_none=True,
)
@_record_feed_render_metrics
async def get_feed_skeleton(
    request: Request,
    feed: str = Query(..., description="AT URI of the requested feed"),
    limit: int = Query(30, ge=1, le=100, description="Max number of posts"),
    cursor: str | None = Query(None, description="Pagination cursor"),
) -> FeedSkeletonResponse:
    """Return a feed skeleton for the requested feed.

    The ``feed`` query parameter must be the full AT URI of one of the
    feeds declared by ``describeFeedGenerator``.
    """
    # Resolve which feed was requested by extracting the rkey (feed short
    # name) from the AT URI.  The URI's authority is the *publisher* DID
    # (the account that owns the record), which differs from the service DID,
    # so we match on the rkey alone.
    feed_name: str | None = None
    try:
        # at://<did>/app.bsky.feed.generator/<rkey>
        rkey = feed.split("/")[-1]
        collection = feed.split("/")[-2] if feed.count("/") >= 4 else ""
    except Exception:
        rkey = ""
        collection = ""

    if collection == "app.bsky.feed.generator":
        feed_name = canonical_feed_name(rkey)

    if feed_name is None:
        raise HTTPException(
            status_code=400,
            detail=f"Unknown feed: {feed}",
        )

    feed_cfg = FEEDS[feed_name]
    # AppView performs one-item initial requests as freshness/reachability
    # probes. Regardless of user agent, that response is not a viewed feed
    # slate and must not consume a Settings handoff or mutate user history.
    is_appview_one_item_check = cursor is None and limit == 1
    is_explore_preview = _is_explore_preview(cursor, limit)
    set_request_shape(
        page="cursor" if cursor is not None else "check" if is_appview_one_item_check else "first",
        surface="explore" if is_explore_preview else "feed",
    )

    # Cloud Scheduler probe bypass: if GE_PROBE_SECRET is set and the request
    # carries the matching X-Probe-Secret header, skip AT Protocol auth and
    # use the configured probe DID so the full pipeline runs and emits latency metrics.
    _probe_secret = os.environ.get("GE_PROBE_SECRET")
    is_probe = bool(_probe_secret) and hmac.compare_digest(
        request.headers.get("X-Probe-Secret", ""), _probe_secret
    )
    # A load-test session is a stand-in for a signed-in user (writes happen, so
    # the cold-start path is exercised for real), but tagged as test data. It
    # takes precedence over the probe bypass.
    _lt_did = load_test_did(request)
    # A development session is a stand-in for a signed-in user, so it takes
    # precedence over every other bypass: the request must be treated as real
    # traffic downstream, including writing feed snapshots.
    _dev_session_did = dev_session_did(request)
    if _dev_session_did is not None:
        is_probe = False
        _lt_did = None
    is_load_test = _lt_did is not None
    if is_load_test:
        is_probe = False

    if (
        hasattr(request.app.state, "es")
        and request.app.state.es is not None
        and not is_load_test
        and should_sample_freshness(is_probe)
    ):
        _spawn_background(record_megastream_freshness(request.app.state.es))

    # A logged-out caller has no identity, so nothing that is keyed on a user
    # (Firestore reads and writes, preferences, feature flags, analytics) runs
    # for the request — see the guards on ``is_anonymous`` below.
    is_anonymous = False

    if _dev_session_did is not None:
        user_did = _dev_session_did
    elif is_load_test:
        assert _lt_did is not None
        user_did = _lt_did
        logger.warning("Load-test feed request for %s on feed %s", user_did, feed_name)
    elif is_probe:
        user_did = os.environ.get("GE_PROBE_USER_DID", "did:plc:s4tl2ajfsnstzuxtegl7r33g")
    else:
        user_did = await verify_auth_header(request, service_did=_get_service_did())

        if not user_did:
            if request.headers.get("Authorization"):
                logger.warning("Auth header present but verification failed for feed %s", feed_name)

            # Bluesky renders these feeds to logged-out visitors too, and an
            # empty feed reads as a broken one. What we can show depends on
            # whether the feed needs to know who is asking (issue #384).
            if feed_cfg.logged_out == "deny":
                logger.warning("Unauthenticated request for feed %s", feed_name)
                raise HTTPException(
                    status_code=401,
                    detail="Authentication required",
                    headers={"WWW-Authenticate": "Bearer"},
                )

            if feed_cfg.logged_out == "explain":
                # Nothing to personalize, so skip the pipeline entirely and say
                # why the feed is empty. No cursor: this is the whole feed.
                set_traffic("logged_out")
                explain_uri = feed_cfg.logged_out_post_uri or LOGGED_OUT_POST_URI
                if not explain_uri:
                    # Only reachable in a checkout with no UX post manifest;
                    # deployment validation refuses to ship one.
                    logger.warning("No logged-out UX post resolved for feed %s", feed_name)
                    return FeedSkeletonResponse(feed=[])
                return FeedSkeletonResponse(feed=[SkeletonItem(post=explain_uri)])

            is_anonymous = True
            user_did = ANONYMOUS_DID

    # The caller is authenticated: from here on is feed generation, which is
    # what feed.request.duration_ms measures (user lookup and flags included).
    start_feed_timing()

    # Tag every metric on this request path (incl. background tasks, which
    # inherit this context at spawn time) with its traffic class so test and
    # probe traffic can be filtered out of dashboards.
    set_traffic(
        "logged_out"
        if is_anonymous
        else "load_test"
        if is_load_test
        else "probe"
        if is_probe
        else "real"
    )

    # Record authenticated users in Firestore for backend analytics. Runs in
    # the background since this isn't essential for serving.
    db = getattr(request.app.state, "firestore", None)
    if db is None:
        logger.error("Firestore client not initialized")
        raise HTTPException(status_code=500, detail="Firestore unavailable")

    if not is_anonymous and not is_appview_one_item_check:
        _spawn_background(
            _record_session(
                request,
                user_did,
                feed_name,
                db,
                requested_limit=limit,
                is_load_test=is_load_test,
                is_initial_load=cursor is None,
                record_feed_activity=not is_explore_preview,
            )
        )
    elif is_appview_one_item_check and not is_anonymous and not is_load_test and not is_probe:
        _spawn_background(_stamp_feed_activity(db, user_did, feed_name, "last_check_at"))

    posthog_client = get_posthog_client()
    # Flags are evaluated per user, and an anonymous caller isn't one: it would
    # be a single synthetic identity shared by every logged-out request. Take
    # the flag defaults instead.
    feature_flag_list = [FAIL_FAST_FLAG]

    async def read_feature_flags():
        if is_explore_preview or posthog_client is None or is_anonymous:
            return None
        async with timed(logger, "posthog.flags.duration_ms", record_metric=True):
            return await asyncio.to_thread(
                evaluate_feature_flags,
                posthog_client,
                user_did,
                feature_flag_list,
            )

    # Per-user opt-in: capture pipeline debugging info for this feed load. This
    # costs one extra Firestore read per request; fail-soft so a hiccup degrades
    # to no-debug rather than breaking feed serving.
    async def read_user() -> tuple[UserDocument | None, bool]:
        """The caller's user document, and whether it could be read."""
        if is_anonymous:
            return None, True
        try:
            async with firestore_op(logger, "get_user"):
                return await get_user(db, user_did), True
        except Exception:
            logger.exception("Failed to read debug flag for user '%s'", user_did)
            return None, False

    # A first page needs the user's seen and discarded posts. Which of them to
    # read depends only on the feed's static config, never on the user's
    # settings, so start reading them now rather than after the user document.
    exclusions_task: asyncio.Task[list[str]] | None = None
    if cursor is None and not is_anonymous and not is_explore_preview:
        exclusions_task = asyncio.create_task(
            _generation_exclusions(db, user_did, FEEDS[feed_name])
        )

    feature_flags, (user_doc, preferences_read_succeeded) = await asyncio.gather(
        read_feature_flags(), read_user()
    )
    set_fail_fast_for_request(
        bool(feature_flags.get_flag(FAIL_FAST_FLAG)) if feature_flags is not None else False
    )
    debug_enabled = bool(user_doc and user_doc.debug_feeds)

    # Lets the followed-users cache leave this user's TTL refresh to the job.
    set_precompute_user(bool(user_doc and user_doc.precompute_artifacts))
    configured = _configured_generation(
        feed_name,
        user_doc,
    )
    feed_cfg = configured.feed_cfg
    generators_override = configured.generators_override
    max_age_hours = configured.max_age_hours
    preference_fingerprint = configured.preference_fingerprint
    contextual_pin_uris = _pinned_post_uris(feed_cfg)
    pinned_post_uri = (
        _select_pinned_post_uri(feed_name, feed_cfg, is_explore_preview, user_doc)
        if cursor is None else None
    )

    feed_cache = _get_feed_cache(request)
    context_user_did = None if is_anonymous else user_did

    async def generation_exclusions() -> list[str]:
        """Post URIs to exclude, including static pins for anonymous callers."""
        if is_anonymous or is_explore_preview:
            return list(_pinned_post_uris(feed_cfg))
        if exclusions_task is not None:
            return list(await exclusions_task)
        return await _generation_exclusions(db, user_did, feed_cfg)

    async with timed(
        logger,
        "feed.render.duration_ms",
        record_metric=True,
        metric_attrs={"feed_name": feed_name},
    ):
        # ------------------------------------------------------------------
        # If the client sent a cursor, try to serve the next page from cache.
        # ------------------------------------------------------------------
        if cursor is not None:
            try:
                parsed = FeedCursor.decode(cursor)
            except ValueError as exc:
                raise HTTPException(status_code=400, detail="Invalid cursor") from exc

            async with firestore_op(logger, "feed_cache_get", cache_id=parsed.id):
                cache_doc = await feed_cache.retrieve_document(parsed.id)
            if cache_doc is not None:
                if (
                    cache_doc.user_did != user_did
                    or cache_doc.feed_name != feed_name
                    or cache_doc.mode == "preview"
                    # Slate API sessions page only through /slate/generate.
                    or cache_doc.api_key_id is not None
                ):
                    logger.warning(
                        "Rejected cursor outside its originating user/feed context",
                        extra={
                            "request_id": parsed.id,
                            "feed_name": feed_name,
                            "cached_feed_name": cache_doc.feed_name,
                        },
                    )
                    raise HTTPException(status_code=400, detail="Invalid cursor")
                cached_uris = [uri for uri in cache_doc.items if uri not in contextual_pin_uris]
                if (
                    preferences_read_succeeded
                    and cache_doc.preference_fingerprint != preference_fingerprint
                ):
                    # The user changed generation settings while Bluesky was
                    # paging through this cursor. Start a new cache session
                    # immediately, retaining only already-delivered URIs as
                    # exclusions so the new slate cannot repeat them.
                    batch = _batch_size(limit)
                    delivered_uris = cached_uris[: min(parsed.offset, len(cached_uris))]
                    excluded = await generation_exclusions()
                    exclude_uris = list(dict.fromkeys([*delivered_uris, *excluded]))
                    replacement_request_id = uuid.uuid4().hex
                    gen_request = feed_cfg.gen_request_template.model_copy(
                        update={
                            "user_did": user_did,
                            "num_candidates": batch,
                            "exclude_uris": exclude_uris,
                            "max_age_hours": max_age_hours,
                            **generators_override,
                        }
                    )
                    generated_snapshot, discarded_uris = await _run_pipeline_capturing_with_timeout(
                        request,
                        db,
                        feed_cfg,
                        gen_request,
                        feed_name=feed_name,
                        user_did=user_did,
                        request_id=replacement_request_id,
                        regenerated=True,
                        debug_enabled=debug_enabled,
                    )
                    if not is_anonymous and not is_load_test:
                        _spawn_background(
                            _stamp_feed_activity(db, user_did, feed_name, "last_render_at")
                        )
                    if discarded_uris and not is_anonymous:
                        _spawn_background(
                            _record_discarded(
                                db,
                                user_did,
                                discarded_uris,
                                load_test=is_load_test,
                            )
                        )
                    replacement_uris = [
                        uri for uri in generated_snapshot.items if uri not in contextual_pin_uris
                    ]
                    page = replacement_uris[:limit]
                    next_cursor: str | None = None
                    if replacement_uris:
                        meta_by_uri = {meta.at_uri: meta for meta in generated_snapshot.items_meta}
                        replacement_meta = [
                            meta_by_uri[uri] for uri in replacement_uris if uri in meta_by_uri
                        ]
                        await feed_cache.store_document(
                            replacement_request_id,
                            FeedCacheDocument(
                                items=replacement_uris,
                                items_meta=replacement_meta,
                                generator_diagnostics=generated_snapshot.generator_diagnostics,
                                user_did=user_did,
                                feed_name=feed_name,
                                generated_at=generated_snapshot.generated_at,
                                api_release_sha=generated_snapshot.api_release_sha,
                                expires_at=datetime.now(UTC)
                                + timedelta(seconds=DEFAULT_TTL_SECONDS),
                                preference_fingerprint=preference_fingerprint,
                                load_test=is_load_test,
                            ),
                        )
                        next_cursor = FeedCursor(
                            id=replacement_request_id,
                            offset=len(page),
                        ).encode()

                    if collector := get_metric_collector():
                        collector.record(
                            "feed.cache.preference_regeneration_count",
                            1,
                            feed_name=feed_name,
                        )
                    logger.info(
                        "Regenerated feed cursor after preference change",
                        extra={
                            "request_id": replacement_request_id,
                            "replaced_request_id": parsed.id,
                            "feed_name": feed_name,
                            "delivered_item_count": len(delivered_uris),
                            "stored_item_count": len(replacement_uris),
                            "preference_fingerprint": preference_fingerprint,
                        },
                    )
                    _record_similarity_metric(
                        page,
                        _similarity_scores_from_items_meta(generated_snapshot.items_meta),
                        feed_name,
                        batch=parsed.offset // limit,
                    )
                    if not is_probe and not is_anonymous:
                        _spawn_background(
                            _write_feed_snapshot_background(
                                db,
                                user_did,
                                replacement_request_id,
                                _snapshot_page(generated_snapshot, page),
                                limit=limit,
                                load_test=is_load_test,
                            )
                        )
                    return FeedSkeletonResponse(
                        feed=_skeleton_items(
                            page,
                            generated_snapshot.items_meta,
                            user_did=context_user_did,
                            feed_name=feed_name,
                            request_id=replacement_request_id,
                            load_test=is_load_test,
                        ),
                        cursor=next_cursor,
                    )

                async def serve_from_cache(
                    cache_doc: FeedCacheDocument, cached_uris: list[str]
                ) -> FeedSkeletonResponse:
                    # Serve from the existing cached batch.
                    page = cached_uris[parsed.offset : parsed.offset + limit]
                    next_offset = parsed.offset + len(page)
                    next_cursor: str | None = None
                    if page:
                        # Always return a cursor when there are results.
                        # When next_offset reaches the end of the cache the
                        # next request will fall into the regeneration branch
                        # below, which fetches fresh candidates.
                        next_cursor = FeedCursor(id=parsed.id, offset=next_offset).encode()
                    scores_by_uri = _similarity_scores_from_items_meta(cache_doc.items_meta)
                    _record_similarity_metric(
                        page, scores_by_uri, feed_name, batch=parsed.offset // limit
                    )
                    if not is_probe and not is_anonymous:
                        _record_served_pending_discards(
                            db,
                            feed_cache,
                            parsed.id,
                            cache_doc,
                            served_through=next_offset,
                            user_did=user_did,
                            load_test=is_load_test,
                        )
                        if (
                            page
                            and preferences_read_succeeded
                            and len(cached_uris) - next_offset < limit
                            and len(cache_doc.items) < MAX_CURSOR_SESSION_ITEMS
                        ):
                            # The reader is on the session's last full page: make the
                            # next batch now so the next page is served from cache.
                            _spawn_background(
                                _prefetch_next_batch(
                                    request,
                                    db,
                                    feed_cache,
                                    feed_cfg,
                                    request_id=parsed.id,
                                    stored_items=list(cache_doc.items),
                                    excluded_uris=cached_uris,
                                    exclusions=generation_exclusions,
                                    user_did=user_did,
                                    feed_name=feed_name,
                                    limit=limit,
                                    max_age_hours=max_age_hours,
                                    generators_override=generators_override,
                                    contextual_pin_uris=contextual_pin_uris,
                                    debug_enabled=debug_enabled,
                                    load_test=is_load_test,
                                )
                            )
                    cached_snapshot = FeedSnapshotDocument(
                        request_id=parsed.id,
                        items=cached_uris,
                        feed_name=cache_doc.feed_name or feed_name,
                        generated_at=cache_doc.generated_at or datetime.now(UTC),
                        api_release_sha=cache_doc.api_release_sha,
                        expires_at=cache_doc.expires_at,
                        generator_diagnostics=cache_doc.generator_diagnostics,
                        items_meta=cache_doc.items_meta,
                    )
                    if not is_probe and not is_anonymous:
                        _spawn_background(
                            _write_feed_snapshot_background(
                                db,
                                user_did,
                                parsed.id,
                                _snapshot_page(cached_snapshot, page, offset=parsed.offset),
                                limit=limit,
                                load_test=is_load_test,
                            )
                        )
                    return FeedSkeletonResponse(
                        feed=_skeleton_items(
                            page,
                            cache_doc.items_meta,
                            user_did=context_user_did,
                            feed_name=feed_name,
                            request_id=parsed.id,
                            load_test=is_load_test,
                        ),
                        cursor=next_cursor,
                    )


                if parsed.offset < len(cached_uris):
                    return await serve_from_cache(cache_doc, cached_uris)

                # A prefetch of the next batch is under way: wait briefly for it
                # rather than generating the same batch a second time.
                if _prefetch_in_progress(cache_doc):
                    prefetched = await _wait_for_prefetch(feed_cache, parsed.id, parsed.offset)
                    if prefetched is not None:
                        prefetched_uris = [
                            uri for uri in prefetched.items if uri not in contextual_pin_uris
                        ]
                        if parsed.offset < len(prefetched_uris):
                            return await serve_from_cache(prefetched, prefetched_uris)
                        cache_doc, cached_uris = prefetched, prefetched_uris

                # Offset is at or past the end — regenerate with exclusions,
                # unless the session is already as large as it may grow.
                session_room = MAX_CURSOR_SESSION_ITEMS - len(cache_doc.items)
                if session_room <= 0:
                    if collector := get_metric_collector():
                        collector.record(
                            "feed.cache.session_cap_reached_count",
                            1,
                            feed_name=feed_name,
                        )
                    logger.info(
                        "Cursor session reached its item cap; ending feed",
                        extra={
                            "request_id": parsed.id,
                            "feed_name": feed_name,
                            "stored_item_count": len(cache_doc.items),
                        },
                    )
                    return FeedSkeletonResponse(feed=[])

                batch = min(_batch_size(limit), session_room)
                excluded = await generation_exclusions()
                # Dedup while preserving order; the cached batch and the
                # seen/discarded posts can overlap.
                exclude_uris = list(dict.fromkeys(cached_uris + excluded))
                gen_request = feed_cfg.gen_request_template.model_copy(
                    update={
                        "user_did": user_did,
                        "num_candidates": batch,
                        "exclude_uris": exclude_uris,
                        "max_age_hours": max_age_hours,
                        **generators_override,
                    }
                )

                generated_snapshot, discarded_uris = await _run_pipeline_capturing_with_timeout(
                    request,
                    db,
                    feed_cfg,
                    gen_request,
                    feed_name=feed_name,
                    user_did=user_did,
                    request_id=parsed.id,
                    regenerated=True,
                    debug_enabled=debug_enabled,
                )
                if not is_anonymous and not is_load_test:
                    _spawn_background(
                        _stamp_feed_activity(db, user_did, feed_name, "last_render_at")
                    )
                if discarded_uris and not is_anonymous:
                    _spawn_background(
                        _record_discarded(db, user_did, discarded_uris, load_test=is_load_test)
                    )
                new_uris = [
                    uri for uri in generated_snapshot.items if uri not in contextual_pin_uris
                ][:session_room]
                if new_uris:
                    async with firestore_op(logger, "feed_cache_append", cache_id=parsed.id):
                        new_meta_by_uri = {
                            meta.at_uri: meta for meta in generated_snapshot.items_meta
                        }
                        new_items_meta = [
                            new_meta_by_uri[uri] for uri in new_uris if uri in new_meta_by_uri
                        ]
                        updated = await feed_cache.append_document(
                            parsed.id,
                            new_uris,
                            new_items_meta,
                        )
                    if updated is not None:
                        page = new_uris[:limit]
                        next_offset = parsed.offset + len(page)
                        # A short page still gets a cursor: the next request
                        # lands at end-of-cache and regenerates again (the
                        # ranking session restarts with fresh exclusions).
                        next_cursor = FeedCursor(id=parsed.id, offset=next_offset).encode()
                        scores_by_uri = _similarity_scores_from_items_meta(
                            generated_snapshot.items_meta
                        )
                        _record_similarity_metric(
                            page, scores_by_uri, feed_name, batch=parsed.offset // limit
                        )
                        if not is_probe and not is_anonymous:
                            _spawn_background(
                                _write_feed_snapshot_background(
                                    db,
                                    user_did,
                                    parsed.id,
                                    _snapshot_page(generated_snapshot, page),
                                    limit=limit,
                                    load_test=is_load_test,
                                )
                            )
                        return FeedSkeletonResponse(
                            feed=_skeleton_items(
                                page,
                                generated_snapshot.items_meta,
                                user_did=context_user_did,
                                feed_name=feed_name,
                                request_id=parsed.id,
                                load_test=is_load_test,
                            ),
                            cursor=next_cursor,
                        )

                if not new_uris and not is_probe and not is_anonymous:
                    # A cursor session can legitimately exhaust its selected
                    # source. Merge that outcome into the existing session's
                    # diagnostics without replacing posts already served.
                    _spawn_background(
                        _write_feed_snapshot_background(
                            db,
                            user_did,
                            parsed.id,
                            _snapshot_page(generated_snapshot, []),
                            limit=limit,
                            load_test=is_load_test,
                        )
                    )

                # Append failed or nothing new — end of feed.
                return FeedSkeletonResponse(feed=[])

            # Cache miss (expired / evicted) — fall through to generate fresh.

        # ------------------------------------------------------------------
        # No cursor or cache miss — generate a fresh batch.
        # ------------------------------------------------------------------
        reuse_future: Future[FeedSkeletonResponse] | None = None
        if cursor is None and not is_probe:
            # Logged-out callers all share ANONYMOUS_DID, so concurrent ones
            # coalesce onto a single pipeline run and get the same page. That's
            # the point: unauthenticated traffic is the cheapest to send us.
            is_leader, reuse_future = _claim_initial_request(
                user_did, feed_name, limit, is_load_test
            )
            if not is_leader:
                reused = await asyncio.wrap_future(reuse_future)
                return reused.model_copy(deep=True)

        try:
            if (
                cursor is None
                and not is_probe
                and not is_anonymous
                and not is_load_test
                and not is_appview_one_item_check
                and not is_explore_preview
            ):
                # Keep the Settings handoff available for a full feed open.
                try:
                    async with firestore_op(logger, "accepted_slate_claim"):
                        accepted_request_id = await claim_accepted_feed_slate(
                            db,
                            user_did,
                            feed_name,
                            claim_grace_seconds=ACCEPTED_SLATE_CLAIM_GRACE_SECONDS,
                            cache_ttl_seconds=DEFAULT_TTL_SECONDS,
                        )
                except Exception:
                    logger.exception(
                        "Failed to claim accepted feed slate for user '%s' feed '%s'",
                        user_did,
                        feed_name,
                    )
                    accepted_request_id = None
                if accepted_request_id is not None:
                    async with firestore_op(logger, "feed_cache_get"):
                        accepted_cache = await feed_cache.retrieve_document(accepted_request_id)
                    if (
                        accepted_cache is not None
                        and accepted_cache.mode == "accepted"
                        and accepted_cache.user_did == user_did
                        and accepted_cache.feed_name == feed_name
                    ):
                        if exclusions_task is not None:
                            # The accepted slate is served as-is; generation is skipped.
                            exclusions_task.cancel()
                        accepted_uris = [
                            uri for uri in accepted_cache.items if uri not in contextual_pin_uris
                        ]
                        if pinned_post_uri:
                            generated_page = accepted_uris[: max(0, limit - 1)]
                            page = [pinned_post_uri, *generated_page]
                            consumed = len(generated_page)
                        else:
                            generated_page = accepted_uris[:limit]
                            page = generated_page
                            consumed = len(generated_page)

                        scores_by_uri = _similarity_scores_from_items_meta(
                            accepted_cache.items_meta
                        )
                        _record_similarity_metric(
                            page,
                            scores_by_uri,
                            feed_name,
                            batch=0,
                            exclude_uri=pinned_post_uri,
                        )
                        accepted_snapshot = FeedSnapshotDocument(
                            request_id=accepted_request_id,
                            items=accepted_uris,
                            feed_name=feed_name,
                            generated_at=accepted_cache.generated_at or datetime.now(UTC),
                            api_release_sha=accepted_cache.api_release_sha,
                            expires_at=accepted_cache.expires_at,
                            generator_diagnostics=accepted_cache.generator_diagnostics,
                            items_meta=accepted_cache.items_meta,
                        )
                        _spawn_background(
                            _write_feed_snapshot_background(
                                db,
                                user_did,
                                accepted_request_id,
                                _snapshot_page(accepted_snapshot, generated_page),
                                limit=limit,
                                injected_post_count=1 if pinned_post_uri else 0,
                                load_test=False,
                            )
                        )
                        next_cursor = (
                            FeedCursor(id=accepted_request_id, offset=consumed).encode()
                            if accepted_uris
                            else None
                        )
                        response = FeedSkeletonResponse(
                            feed=_skeleton_items(
                                page,
                                accepted_cache.items_meta,
                                user_did=context_user_did,
                                feed_name=feed_name,
                                request_id=accepted_request_id,
                                load_test=is_load_test,
                            ),
                            cursor=next_cursor,
                        )
                        if reuse_future is not None:
                            _complete_initial_request(
                                user_did,
                                feed_name,
                                limit,
                                is_load_test,
                                reuse_future,
                                response=response.model_copy(deep=True),
                            )
                        return response

            batch = _batch_size(limit)
            exclude_uris = await generation_exclusions()
            gen_request = feed_cfg.gen_request_template.model_copy(
                update={
                    "user_did": user_did,
                    "num_candidates": batch,
                    "exclude_uris": exclude_uris,
                    "max_age_hours": max_age_hours,
                    **generators_override,
                }
            )

            # The request id identifies this response; when we cache a batch it doubles
            # as the cache key so the served order can be recovered from interactions.
            # Generated up front so it can key the debug record too.
            request_id = uuid.uuid4().hex

            # Survey eligibility needs the user's feed-activity document. It does not
            # depend on the pipeline, so read it while the pipeline runs.
            feed_activity_task: asyncio.Task[FeedActivityDocument | None] | None = None
            if (
                feed_cfg.survey_post_uri
                and not is_anonymous
                and not is_probe
                and not is_load_test
                and not is_appview_one_item_check
                and not is_explore_preview
            ):
                feed_activity_task = asyncio.create_task(
                    _read_feed_activity(db, user_did, feed_name)
                )

            # Pass the feed load type to all the function nested function calls so that the user
            # history cache (used for two tower and heavy ranker models) can use it.
            with user_history_policy_scope("explore" if is_explore_preview else "normal"):
                generated_snapshot, discarded_uris = await _run_pipeline_capturing_with_timeout(
                    request,
                    db,
                    feed_cfg,
                    gen_request,
                    feed_name=feed_name,
                    user_did=user_did,
                    request_id=request_id,
                    regenerated=False,
                    debug_enabled=debug_enabled,
                )
            # An Explore load's rejected candidates should not affect future feed loads.
            if (
                discarded_uris
                and not is_anonymous
                and not is_appview_one_item_check
                and not is_explore_preview
            ):
                _spawn_background(
                    _record_discarded(db, user_did, discarded_uris, load_test=is_load_test)
                )
            all_uris = [uri for uri in generated_snapshot.items if uri not in contextual_pin_uris]

            # Store the cursor session now, so the write overlaps assembling the page.
            # Explore only displays a single preview, so it needs no paging state.
            cache_store_task: asyncio.Task[None] | None = None
            if all_uris and not is_explore_preview:
                cache_store_task = asyncio.create_task(
                    _store_feed_session(
                        feed_cache,
                        request_id,
                        all_uris,
                        generated_snapshot,
                        user_did=user_did,
                        feed_name=feed_name,
                        preference_fingerprint=preference_fingerprint,
                        load_test=is_load_test,
                    )
                )

            # Survey post: eligible for users who loaded the feed at least 3 times
            # and haven't seen it in the past 7 days (tracked via interactionSeen).
            show_survey = False
            if feed_activity_task is not None:
                feed_activity_doc = await feed_activity_task
                if (
                    feed_activity_doc is not None
                    and feed_activity_doc.load_count >= SURVEY_POST_MIN_VISITS
                ):  # noqa: E501
                    cutoff = datetime.now(UTC) - timedelta(days=SURVEY_POST_COOLDOWN_DAYS)
                    last_seen = user_doc.survey_post_last_seen_at if user_doc else None
                    show_survey = last_seen is None or last_seen < cutoff

            # The survey and the favorite video share one slot below the top 5, so a
            # load shows at most one of them; the rarer, cooldown-gated survey wins.
            # Pinned, survey, and video posts are Bluesky presentation concerns and are
            # deliberately excluded from observability snapshots and source diagnostics.
            survey_uri = feed_cfg.survey_post_uri if show_survey else None
            favorite_video_uri = None
            if (
                not survey_uri
                and not is_anonymous
                and not is_probe
                and not is_load_test
                and not is_appview_one_item_check
                and preferences_read_succeeded
            ):
                favorite_video_uri = _select_favorite_video_post_uri(
                    feed_cfg, is_explore_preview, user_doc
                )
            n_injected = (
                (1 if pinned_post_uri else 0)
                + (1 if survey_uri else 0)
                + (1 if favorite_video_uri else 0)
            )
            if pinned_post_uri:
                cache_uris = all_uris
                generated_page = cache_uris[: max(0, limit - n_injected)]
                page: list[str] = [pinned_post_uri, *generated_page]
                consumed = len(generated_page)
            else:
                cache_uris = all_uris
                generated_page = all_uris[: max(0, limit - n_injected)]
                page = list(generated_page)
                consumed = len(generated_page)

            if survey_uri:
                insert_idx = min(SURVEY_POST_POSITION - 1, len(page))
                page = [*page[:insert_idx], survey_uri, *page[insert_idx:]]
            elif favorite_video_uri:
                lowest_idx = min(FAVORITE_VIDEO_POST_MIN_POSITION - 1, len(page))
                insert_idx = random.randint(lowest_idx, len(page))
                page = [*page[:insert_idx], favorite_video_uri, *page[insert_idx:]]

            scores_by_uri = _similarity_scores_from_items_meta(generated_snapshot.items_meta)
            _record_similarity_metric(
                page, scores_by_uri, feed_name, batch=0, exclude_uri=pinned_post_uri
            )

            if (
                not is_probe
                and not is_anonymous
                and not is_appview_one_item_check
                and not is_explore_preview
            ):
                _spawn_background(
                    _write_feed_snapshot_background(
                        db,
                        user_did,
                        request_id,
                        _snapshot_page(generated_snapshot, generated_page),
                        limit=limit,
                        injected_post_count=n_injected,
                        load_test=is_load_test,
                    )
                )

            # Every non-empty batch is stored — even a (possibly cutoff-shortened)
            # batch that fits in one page — so paging past it regenerates
            # instead of ending the feed. ``consumed`` (computed above) counts
            # only the generated URIs the first page actually displayed (a
            # pinned page consumes limit-1 generated URIs, not limit), or
            # later pages would skip posts.
            next_cursor = None
            if cache_store_task is not None:
                # Awaited, not backgrounded: the app asks for page 2 as soon as it has
                # page 1, and a cursor whose session is missing silently restarts the
                # feed from a fresh first page.
                await cache_store_task
                next_cursor = FeedCursor(id=request_id, offset=consumed).encode()

            response = FeedSkeletonResponse(
                feed=_skeleton_items(
                    page,
                    generated_snapshot.items_meta,
                    user_did=context_user_did,
                    feed_name=feed_name,
                    request_id=request_id,
                    load_test=is_load_test,
                ),
                cursor=next_cursor,
            )
            if reuse_future is not None:
                _complete_initial_request(
                    user_did,
                    feed_name,
                    limit,
                    is_load_test,
                    reuse_future,
                    response=response.model_copy(deep=True),
                )
            return response
        except BaseException as error:
            if reuse_future is not None:
                _complete_initial_request(
                    user_did,
                    feed_name,
                    limit,
                    is_load_test,
                    reuse_future,
                    error=error,
                )
            raise


@router.post(
    "/xrpc/app.bsky.feed.sendInteractions",
    response_model=SendInteractionsResponse,
)
async def send_interactions(
    request: Request,
    body: SendInteractionsRequest,
) -> SendInteractionsResponse:
    """Receive user interaction signals forwarded by the AppView.

    This endpoint is public: the user's identity comes from the signed
    ``feedContext`` we issued in getFeedSkeleton, not from request auth. Each
    interaction is verified and persisted in the background; forged or
    unverifiable ones are dropped. Always returns an empty object per the
    lexicon.
    """
    db = getattr(request.app.state, "firestore", None)
    if db is None:
        logger.error("Firestore client not initialized")
        raise HTTPException(status_code=500, detail="Firestore unavailable")

    _spawn_background(_record_interactions(db, body.interactions))

    return SendInteractionsResponse()
