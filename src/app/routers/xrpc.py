"""XRPC endpoints for AT Protocol Feed Generator.

Implements the endpoints of the AT Protocol Feed Generator spec:

  GET /.well-known/did.json
      The DID document that tells Bluesky where this service is.

  GET /xrpc/app.bsky.feed.describeFeedGenerator
      Declares the feeds this server provides.

  GET /xrpc/app.bsky.feed.getFeedSkeleton
      Returns a feed skeleton (ordered list of AT URIs) for a given feed.

  POST /xrpc/app.bsky.feed.sendInteractions
      Records what users did with the posts we served.

See: https://docs.bsky.app/docs/starter-templates/custom-feeds
"""

from __future__ import annotations

import asyncio
import hmac
import logging
import os
import random
import uuid
from concurrent.futures import Future
from datetime import UTC, datetime, timedelta

from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import JSONResponse

from ..documents import (
    FeedActivityDocument,
    FeedCacheDocument,
    FeedSnapshotDocument,
    UserDocument,
)
from ..feeds import (
    FEEDS,
    LOGGED_OUT_POST_URI,
    canonical_feed_name,
)
from ..lib.atproto_auth import verify_auth_header
from ..lib.background_tasks import _spawn_background
from ..lib.config import set_fail_fast_for_request
from ..lib.cursor_session import (
    MAX_CURSOR_SESSION_ITEMS,
    _batch_size,
    _get_feed_cache,
    _prefetch_in_progress,
    _prefetch_next_batch,
    _record_served_pending_discards,
    _store_feed_session,
    _wait_for_prefetch,
)
from ..lib.exclusions import _generation_exclusions, _record_discarded
from ..lib.feed_cache import DEFAULT_TTL_SECONDS
from ..lib.feed_generation_config import _configured_generation
from ..lib.feed_load_records import (
    _read_feed_activity,
    _record_session,
    _stamp_feed_activity,
    _write_feed_snapshot_background,
)
from ..lib.feed_pipeline import _run_pipeline_capturing_with_timeout, _snapshot_page
from ..lib.firestore import get_user
from ..lib.firestore_feed_settings import claim_accepted_feed_slate
from ..lib.followed_users_cache import set_precompute_user
from ..lib.initial_requests import _claim_initial_request, _complete_initial_request
from ..lib.injected_posts import (
    FAVORITE_VIDEO_POST_MIN_POSITION,
    SURVEY_POST_COOLDOWN_DAYS,
    SURVEY_POST_MIN_VISITS,
    SURVEY_POST_POSITION,
    _pinned_post_uris,
    _select_favorite_video_post_uri,
    _select_pinned_post_uri,
)
from ..lib.interactions import _record_interactions
from ..lib.megastream_freshness import (
    record_megastream_freshness,
    should_sample_freshness,
)
from ..lib.metrics import get_metric_collector
from ..lib.posthog_client import (
    FAIL_FAST_FLAG,
    evaluate_feature_flags,
    get_posthog_client,
)
from ..lib.request_context import (
    set_request_shape,
    set_traffic,
    start_feed_timing,
)
from ..lib.request_identity import ANONYMOUS_DID, dev_session_did, load_test_did
from ..lib.skeleton_items import (
    _record_similarity_metric,
    _similarity_scores_from_items_meta,
    _skeleton_items,
)
from ..lib.slate_pipeline import record_render_metrics
from ..lib.telemetry import firestore_op, timed
from ..lib.user_history_cache import user_history_policy_scope
from ..models import FeedCursor
from ..models_xrpc import (
    DescribeFeedGeneratorResponse,
    FeedLink,
    FeedSkeletonResponse,
    SendInteractionsRequest,
    SendInteractionsResponse,
    SkeletonItem,
)

logger = logging.getLogger(__name__)

router = APIRouter(tags=["xrpc"])


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

ACCEPTED_SLATE_CLAIM_GRACE_SECONDS = 5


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


def _is_explore_preview(cursor: str | None,requested_limit: int) -> bool:
    # Bluesky's Explore preview prefetches at most eight posts. Keep the
    # one-item AppView reachability probe on the normal path, and do not treat
    # larger first-page requests as Explore traffic.
    return cursor is None and 2 <= requested_limit <= 8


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

            # Known bug, api#707: the survey and the favorite video below don't check
            # that this is a first page, so an expired cursor can show them mid-scroll.
            #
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
