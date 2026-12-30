"""Records a feed load: the user, their feed activity, analytics and the snapshot."""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import Literal

from fastapi import HTTPException, Request

from ..documents import FeedActivityDocument
from .firestore import (
    get_feed_activity,
    stamp_feed_activity,
    upsert_feed_activity,
    upsert_user,
)
from .firestore_feed_snapshots import delete_feed_snapshot, merge_feed_snapshot
from .metrics import get_metric_collector
from .posthog_client import get_posthog_client, track_session
from .telemetry import firestore_op

logger = logging.getLogger(__name__)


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
