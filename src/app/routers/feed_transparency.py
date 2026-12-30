"""Feed-transparency API endpoints, authenticated with a Firebase ID token.

GET   /api/feeds                     — recent feed snapshots (summary)
GET   /api/feeds/{request_id}        — one load's pipeline detail + hydrated posts
POST  /api/feeds/settings-visit      — record the user's first Settings visit
GET   /api/feeds/preferences         — the user's feed preferences
PATCH /api/feeds/preferences/{feed}  — update one feed's controls
GET   /api/feeds/presets             — preset definitions per feed
POST  /api/feeds/{feed}/preview      — preview a feed with unsaved settings
GET   /api/feeds/previews/{id}       — one preview's detail
POST  /api/feeds/{feed}/previews/{id}/accept
                                     — save a preview's settings; next load shows it
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta

from fastapi import APIRouter, HTTPException, Request, Response, status
from google.cloud.firestore import AsyncClient

from ..documents import FeedPreferencesDocument, FeedSnapshotDocument, PipelineItemMeta
from ..feed_presets import feed_presets, preset_definition
from ..feeds import FEEDS, canonical_feed_name
from ..lib.feed_cache import DEFAULT_TTL_SECONDS
from ..lib.feed_preview import generate_feed_preview
from ..lib.feed_settings_analytics import record_feed_settings_state
from ..lib.firebase_auth import FirebaseUser
from ..lib.firestore import (
    StaleFeedPreviewError,
    accept_feed_preview,
    get_feed_snapshot,
    get_recent_feed_snapshots,
    mark_settings_visited,
)
from ..lib.metrics import get_metric_collector
from ..lib.post_blocks import (
    POST_URI,
    AuthorBlockStatus,
    get_author_block_statuses,
    post_author_did,
)
from ..lib.post_hydration import hydrate_posts
from ..lib.preview_pile import read_block_statuses
from ..lib.request_context import set_traffic
from ..lib.telemetry import timed
from ..lib.user_preferences import get_preferences_for_user, patch_preferences_for_user
from ..models_feed_transparency import (
    AcceptedFeedPreviewResponse,
    AcceptFeedPreviewRequest,
    AuthorView,
    DiversificationView,
    EngagementView,
    FeedDetailResponse,
    FeedItemView,
    FeedListResponse,
    FeedPreferences,
    FeedPresetView,
    FeedPreviewResponse,
    FeedSummary,
    GeneratorDiagnosticView,
    GeneratorView,
    MediaView,
    ModelScoreView,
    PoliticsAdjustmentView,
    PreferencesResponse,
    PresetsResponse,
)

logger = logging.getLogger(__name__)

router = APIRouter(tags=["feed-transparency"], prefix="/api/feeds")

CACHE_WINDOW_HOURS = 24
DEFAULT_LIST_LIMIT = 100
PUBLIC_MODERATION_LABELS = frozenset(
    {
        "porn",
        "sexual",
        "nudity",
        "graphic-media",
        "graphic_media",
    }
)

# Wall time of one settings preview, by ``phase``: ``create`` (generation,
# POST .../preview) or ``detail`` (cache read, block check and hydration,
# GET .../previews/{id}). ``path`` is how the slate was made: ``full`` runs the
# whole pipeline, ``rerank`` re-ranks the last full preview's candidates.
# ``detail`` takes it from the cache entry, and says ``full`` if there is none.
# Requests rejected by validation are not recorded.
PREVIEW_DURATION_METRIC = "feed.preview.duration_ms"
UNKNOWN_FEED_LABEL = "unknown"

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _at_uri_to_bsky_url(at_uri: str, handle: str | None = None) -> str | None:
    match = POST_URI.fullmatch(at_uri)
    if match is None:
        return None
    did, post_id = match.groups()
    identifier = handle or did
    return f"https://bsky.app/profile/{identifier}/post/{post_id}"


def _is_publicly_filtered(hydrated_post: dict) -> bool:
    moderation = hydrated_post.get("moderation") or {}
    labels = [
        *moderation.get("post_labels", []),
        *moderation.get("author_labels", []),
    ]
    return any(str(label).strip().lower() in PUBLIC_MODERATION_LABELS for label in labels)


def _has_usable_hydration(hydrated_post: dict) -> bool:
    return bool(hydrated_post) and any(
        (
            hydrated_post.get("content") is not None,
            hydrated_post.get("created_at") is not None,
            (hydrated_post.get("author") or {}).get("handle") is not None,
        )
    )


def _build_items(
    snapshot: FeedSnapshotDocument,
    hydrated: dict[str, dict],
    *,
    include_unavailable: bool = False,
) -> tuple[list[FeedItemView], int, int, int]:
    """Build ``FeedItemView`` list from a ``FeedSnapshotDocument`` + hydrated post data.

    ``PipelineItemMeta`` is already per-URI with all pipeline fields joined, so no
    cross-stage merging is needed here.
    """
    items: list[FeedItemView] = []
    publicly_filtered_count = 0
    unavailable_count = 0
    partial_item_count = 0
    meta_by_uri = {meta.at_uri: meta for meta in snapshot.items_meta}
    for at_uri in snapshot.items:
        meta = meta_by_uri.get(at_uri, PipelineItemMeta(at_uri=at_uri))
        politics_adjustment = (
            PoliticsAdjustmentView.model_validate(meta.politics_adjustment.model_dump())
            if meta.politics_adjustment is not None
            else None
        )
        hyd = hydrated.get(meta.at_uri, {})
        if not _has_usable_hydration(hyd):
            unavailable_count += 1
            if include_unavailable:
                partial_item_count += 1
                items.append(
                    FeedItemView(
                        at_uri=meta.at_uri,
                        rank=meta.rank,
                        rank_score=meta.rank_score,
                        after_rank_position=meta.after_rank_position,
                        generators=[
                            GeneratorView(name=g.name, score=g.score) for g in meta.generators
                        ],
                        model_scores=[
                            ModelScoreView(name=s.name, weight=s.weight, score=s.score)
                            for s in meta.model_scores
                        ],
                        politics_adjustment=politics_adjustment,
                        diversification=DiversificationView(
                            relevance=meta.diversification.relevance,
                            score=meta.diversification.score,
                            author_penalty=meta.diversification.author_penalty,
                            content_penalty=meta.diversification.content_penalty,
                            author_penalty_setting=meta.diversification.author_penalty_setting,
                            topic_penalty_setting=meta.diversification.topic_penalty_setting,
                            relevance_weight=meta.diversification.relevance_weight,
                            author_penalty_weight=meta.diversification.author_penalty_weight,
                            topic_penalty_weight=meta.diversification.topic_penalty_weight,
                        )
                        if meta.diversification
                        else None,
                        post_url=_at_uri_to_bsky_url(meta.at_uri),
                        is_partial=True,
                    )
                )
            continue
        if _is_publicly_filtered(hyd):
            publicly_filtered_count += 1
            continue
        author = hyd.get("author", {})
        media = hyd.get("media", {})
        engagement = hyd.get("engagement", {})

        items.append(
            FeedItemView(
                at_uri=meta.at_uri,
                rank=meta.rank,
                rank_score=meta.rank_score,
                after_rank_position=meta.after_rank_position,
                author=AuthorView(
                    handle=author.get("handle"),
                    display_name=author.get("display_name"),
                    avatar_url=author.get("avatar_url"),
                ),
                created_at=hyd.get("created_at"),
                content=hyd.get("content"),
                generators=[GeneratorView(name=g.name, score=g.score) for g in meta.generators],
                model_scores=[
                    ModelScoreView(name=s.name, weight=s.weight, score=s.score)
                    for s in meta.model_scores
                ],
                politics_adjustment=politics_adjustment,
                diversification=DiversificationView(
                    relevance=meta.diversification.relevance,
                    score=meta.diversification.score,
                    author_penalty=meta.diversification.author_penalty,
                    content_penalty=meta.diversification.content_penalty,
                    author_penalty_setting=meta.diversification.author_penalty_setting,
                    topic_penalty_setting=meta.diversification.topic_penalty_setting,
                    relevance_weight=meta.diversification.relevance_weight,
                    author_penalty_weight=meta.diversification.author_penalty_weight,
                    topic_penalty_weight=meta.diversification.topic_penalty_weight,
                )
                if meta.diversification
                else None,
                media=MediaView(**media) if media else None,
                engagement=EngagementView(**engagement) if engagement else None,
                post_url=_at_uri_to_bsky_url(meta.at_uri, author.get("handle")),
            )
        )
    return items, publicly_filtered_count, unavailable_count, partial_item_count


def _snapshot_authors(snapshot: FeedSnapshotDocument) -> dict[str, str]:
    """Author DID by post URI, for the posts whose author can be checked for blocks."""
    metadata_authors = {meta.at_uri: meta.author_did for meta in snapshot.items_meta}
    return {
        uri: did
        for uri in snapshot.items
        if (did := post_author_did(uri, metadata_authors.get(uri))) is not None
    }


async def _hydrate_snapshot(
    db: AsyncClient,
    snapshot: FeedSnapshotDocument,
    viewer_did: str,
    *,
    include_unavailable: bool = False,
    known_statuses: Mapping[str, AuthorBlockStatus] | None = None,
) -> FeedDetailResponse:
    """Hydrate the snapshot's posts, leaving out blocked and unverified authors.

    Authors in *known_statuses* are not checked again; all others are checked live.
    """
    authors = _snapshot_authors(snapshot)
    statuses = dict(known_statuses or {})
    to_check = [did for did in authors.values() if did not in statuses]
    if to_check:
        statuses.update(await get_author_block_statuses(viewer_did, to_check))
    visible_uris: list[str] = []
    blocked = unchecked = unavailable = 0
    for uri in snapshot.items:
        did = authors.get(uri)
        relationship = statuses.get(did) if did else "unavailable"
        if relationship == "clear":
            visible_uris.append(uri)
        elif relationship == "blocked":
            blocked += 1
        elif relationship == "unavailable":
            unavailable += 1
        else:
            unchecked += 1

    hydrated = await hydrate_posts(db, visible_uris)
    items, publicly_filtered, missing_hydration, partial = _build_items(
        snapshot.model_copy(update={"items": visible_uris}),
        hydrated,
        include_unavailable=include_unavailable,
    )
    return FeedDetailResponse(
        request_id=snapshot.request_id,
        generated_at=snapshot.generated_at,
        api_release_sha=snapshot.api_release_sha,
        items=items,
        stored_item_count=len(snapshot.items),
        displayed_item_count=len(items),
        publicly_filtered_count=publicly_filtered,
        blocked_item_count=blocked,
        block_check_unavailable_count=unchecked,
        unavailable_count=unavailable + missing_hydration,
        partial_item_count=partial,
        generator_diagnostics=[
            GeneratorDiagnosticView(**diagnostic.model_dump())
            for diagnostic in snapshot.generator_diagnostics
        ],
    )


# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# Operations shared with the scoped service routes in ``user_preferences``
# ---------------------------------------------------------------------------


def _validate_controls(feed_name: str, preferences: FeedPreferences, *, require_one: bool) -> None:
    """Reject an unknown feed, null values, or controls the feed doesn't offer."""
    feed = FEEDS.get(feed_name)
    if feed is None or not feed.public or not feed.controls:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Unknown feed")

    # The preset is not a control: null is allowed, and it alone is not a change.
    supplied = preferences.model_fields_set - {"preset"}
    if require_one and not supplied:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="At least one control is required",
        )
    if any(getattr(preferences, control) is None for control in supplied):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="Control values cannot be null",
        )
    unsupported = supplied.difference(feed.controls)
    if unsupported:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"Unsupported controls for {feed_name}: {', '.join(sorted(unsupported))}",
        )
    if preferences.preset is not None and preset_definition(feed_name, preferences.preset) is None:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"Unsupported preset for {feed_name}: {preferences.preset}",
        )


def _generation_patch(preferences: FeedPreferences) -> FeedPreferencesDocument:
    """The controls only: the preset never reaches generation, caches or fingerprints."""
    return FeedPreferencesDocument.model_validate(
        preferences.model_dump(exclude_none=True, exclude={"preset"})
    )


async def list_feeds_for_user(db: AsyncClient, user_did: str) -> FeedListResponse:
    """Recent feed snapshots within the cache window."""
    cutoff = datetime.now(UTC) - timedelta(hours=CACHE_WINDOW_HOURS)

    # Query all recent loads without a feed-name index, then expose only the
    # configured public pages below. In-memory canonicalization also keeps
    # legacy snapshots written with a stage/internal published rkey visible.
    docs = await get_recent_feed_snapshots(
        db,
        user_did,
        cutoff=cutoff,
        limit=DEFAULT_LIST_LIMIT,
        raise_on_error=True,
    )

    summaries: list[FeedSummary] = []
    seen_snapshots: set[tuple[str, tuple[str, ...]]] = set()
    for doc in docs:
        resolved_feed_name = canonical_feed_name(doc.feed_name)
        if resolved_feed_name is None or not FEEDS[resolved_feed_name].public:
            continue
        # Zero-post pipeline results remain stored for operational diagnosis,
        # but they are not a feed slate a person could have viewed. Bluesky can
        # issue fresh initial requests after populated loads, and exclusions can
        # make those extra requests empty; exposing one as WAIST's newest tab
        # incorrectly displaces the last actual slate.
        if not doc.items:
            continue
        # Treat the complete ordered post sequence as the snapshot identity.
        # Documents are newest-first, so skipping a repeated key retains the
        # newest load while preserving snapshots with different posts or order.
        snapshot_key = (resolved_feed_name, tuple(doc.items))
        if snapshot_key in seen_snapshots:
            continue
        seen_snapshots.add(snapshot_key)

        summaries.append(
            FeedSummary(
                request_id=doc.request_id,
                generated_at=doc.generated_at,
                feed_name=resolved_feed_name,
                api_release_sha=doc.api_release_sha,
                generator_diagnostics=[
                    GeneratorDiagnosticView(**diagnostic.model_dump())
                    for diagnostic in doc.generator_diagnostics
                ],
            )
        )

    return FeedListResponse(feeds=summaries)


async def create_preview_for_user(
    request: Request, user_did: str, feed_name: str, body: FeedPreferences
) -> FeedPreviewResponse:
    """Generate a hypothetical feed from unsaved settings and cache it briefly."""
    _validate_controls(feed_name, body, require_one=False)
    set_traffic("preview")
    patch = _generation_patch(body)
    # The path is known only once generation has chosen it. timed() copies
    # these labels when the block exits, so the label set below is recorded.
    metric_attrs = {"phase": "create", "path": "full", "feed_name": feed_name}
    async with timed(
        logger,
        PREVIEW_DURATION_METRIC,
        record_metric=True,
        record_outcome=True,
        metric_attrs=metric_attrs,
    ):
        snapshot = await generate_feed_preview(request, user_did, feed_name, patch)
        metric_attrs["path"] = getattr(request.state, "preview_path", "full")
    return FeedPreviewResponse(
        request_id=snapshot.request_id,
        feed_name=feed_name,
        generated_at=snapshot.generated_at,
        expires_at=snapshot.expires_at,
    )


async def get_preview_for_user(
    request: Request, user_did: str, request_id: str
) -> FeedDetailResponse:
    """Hydrate an owned, unexpired settings-preview cache entry."""
    cache = getattr(request.app.state, "feed_cache", None)
    if cache is None:
        raise HTTPException(status_code=500, detail="Feed cache unavailable")
    # The feed is known only once the cache entry is read. timed() copies
    # these labels when the block exits, so the label set below is recorded.
    metric_attrs = {"phase": "detail", "path": "full", "feed_name": UNKNOWN_FEED_LABEL}
    async with timed(
        logger,
        PREVIEW_DURATION_METRIC,
        record_metric=True,
        record_outcome=True,
        metric_attrs=metric_attrs,
    ):
        return await _preview_detail(request, cache, user_did, request_id, metric_attrs)


async def _preview_detail(
    request: Request,
    cache,
    user_did: str,
    request_id: str,
    metric_attrs: dict[str, str],
) -> FeedDetailResponse:
    cache_doc = await cache.retrieve_document(request_id)
    if (
        cache_doc is None
        or cache_doc.mode not in {"preview", "accepted"}
        # Slate API previews belong to the partner that made them.
        or cache_doc.api_key_id is not None
        or cache_doc.user_did != user_did
        or cache_doc.feed_name is None
        or cache_doc.generated_at is None
    ):
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Feed preview not found")
    metric_attrs["feed_name"] = cache_doc.feed_name
    metric_attrs["path"] = cache_doc.preview_path

    snapshot = FeedSnapshotDocument(
        request_id=request_id,
        items=cache_doc.items,
        feed_name=cache_doc.feed_name,
        generated_at=cache_doc.generated_at,
        api_release_sha=cache_doc.api_release_sha,
        expires_at=cache_doc.expires_at,
        generator_diagnostics=cache_doc.generator_diagnostics,
        items_meta=cache_doc.items_meta,
    )
    db: AsyncClient = request.app.state.firestore
    # A re-ranked slate only holds posts from the pile, whose authors were
    # checked after its full run. A full preview is always checked live.
    known_statuses = (
        await read_block_statuses(db, user_did, cache_doc.feed_name)
        if cache_doc.preview_path == "rerank"
        else {}
    )
    detail = await _hydrate_snapshot(
        db, snapshot, user_did, include_unavailable=True, known_statuses=known_statuses
    )
    logger.info(
        "Hydrated settings preview",
        extra={
            "request_id": request_id,
            "feed_name": snapshot.feed_name,
            "path": cache_doc.preview_path,
            "reused_block_status_count": len(
                known_statuses.keys() & set(_snapshot_authors(snapshot).values())
            ),
            "stored_item_count": len(snapshot.items),
            "displayed_item_count": detail.displayed_item_count,
            "partial_item_count": detail.partial_item_count,
            "unavailable_count": detail.unavailable_count,
            "blocked_item_count": detail.blocked_item_count,
            "block_check_unavailable_count": detail.block_check_unavailable_count,
            "generator_diagnostics": [d.model_dump() for d in detail.generator_diagnostics],
        },
    )
    if collector := get_metric_collector():
        collector.record(
            "feed.preview.partial_hydration_count",
            detail.partial_item_count,
            feed_name=snapshot.feed_name,
        )
        failed_generator = any(
            diagnostic.status in {"error", "timeout", "not_configured", "not_run"}
            for diagnostic in snapshot.generator_diagnostics
            if diagnostic.weight > 0
        )
        outcome = (
            "partial_block_check"
            if detail.block_check_unavailable_count
            else "partial_hydration"
            if detail.partial_item_count
            else "generator_failure"
            if not detail.stored_item_count and failed_generator
            else "empty"
            if not detail.items
            else "success"
        )
        collector.record(
            "feed.preview.outcome_count",
            1,
            feed_name=snapshot.feed_name,
            outcome=outcome,
        )
    return detail


async def accept_preview_for_user(
    request: Request,
    user_did: str,
    feed_name: str,
    request_id: str,
    body: AcceptFeedPreviewRequest,
) -> AcceptedFeedPreviewResponse:
    """Persist a preview's settings and stage its visible slate for one feed session."""
    _validate_controls(feed_name, body.preferences, require_one=True)

    cache = getattr(request.app.state, "feed_cache", None)
    if cache is None:
        raise HTTPException(status_code=500, detail="Feed cache unavailable")

    cache_doc = await cache.retrieve_document(request_id)
    if (
        cache_doc is None
        or cache_doc.mode not in {"preview", "accepted"}
        or cache_doc.api_key_id is not None
        or cache_doc.user_did != user_did
        or cache_doc.feed_name != feed_name
        or cache_doc.generated_at is None
    ):
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Feed preview not found")

    patch = _generation_patch(body.preferences)
    cached_patch = (
        cache_doc.preference_patch.model_dump(exclude_none=True)
        if cache_doc.preference_patch is not None
        else None
    )
    if cached_patch != patch.model_dump(exclude_none=True):
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Feed preview does not match these settings",
        )

    db: AsyncClient = request.app.state.firestore
    try:
        accepted = await accept_feed_preview(
            db,
            user_did,
            feed_name,
            request_id,
            patch,
            body.displayed_item_uris,
            ttl_seconds=DEFAULT_TTL_SECONDS,
        )
    except StaleFeedPreviewError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Settings changed after this preview was generated",
        ) from exc
    if accepted is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Feed preview not found")
    preferences, accepted_until = accepted
    return AcceptedFeedPreviewResponse(
        request_id=request_id,
        preferences=FeedPreferences.model_validate(preferences.model_dump(exclude_none=True)),
        accepted_until=accepted_until,
    )


async def get_feed_detail_for_user(
    db: AsyncClient, user_did: str, request_id: str
) -> FeedDetailResponse:
    """Full feed-debug detail with hydrated post data for one feed load."""
    snapshot = await get_feed_snapshot(db, user_did, request_id)
    if snapshot is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Feed snapshot not found",
        )
    return await _hydrate_snapshot(db, snapshot, user_did)


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------


@router.get("", response_model=FeedListResponse)
async def list_feeds(
    request: Request,
    user_doc_id: FirebaseUser,
) -> FeedListResponse:
    """Return recent feed snapshots within the cache window."""
    return await list_feeds_for_user(request.app.state.firestore, f"did:plc:{user_doc_id}")


# ---------------------------------------------------------------------------
# GET/PATCH /api/feeds/preferences  (must precede /{request_id})
# ---------------------------------------------------------------------------


@router.post("/settings-visit", status_code=status.HTTP_204_NO_CONTENT)
async def record_settings_visit(
    request: Request,
    user_doc_id: FirebaseUser,
) -> None:
    """Idempotently record the user's first authenticated Settings visit."""
    db: AsyncClient = request.app.state.firestore
    user_did = f"did:plc:{user_doc_id}"
    if await mark_settings_visited(db, user_did):
        await record_feed_settings_state(db, user_did)


@router.get(
    "/preferences",
    response_model=PreferencesResponse,
    response_model_exclude_none=True,
)
async def get_preferences(
    request: Request,
    user_doc_id: FirebaseUser,
) -> PreferencesResponse:
    """Return configured controls and values for every public feed."""
    db: AsyncClient = request.app.state.firestore
    return await get_preferences_for_user(db, f"did:plc:{user_doc_id}")


@router.patch(
    "/preferences/{feed_name}",
    response_model=FeedPreferences,
    response_model_exclude_none=True,
)
async def patch_preferences(
    request: Request,
    feed_name: str,
    body: FeedPreferences,
    user_doc_id: FirebaseUser,
) -> FeedPreferences:
    """Update one feed's controls using the shared save behavior and side effects."""
    db: AsyncClient = request.app.state.firestore
    return await patch_preferences_for_user(db, f"did:plc:{user_doc_id}", feed_name, body)


@router.get(
    "/presets",
    response_model=PresetsResponse,
    response_model_exclude_none=True,
)
async def get_presets(response: Response, user_doc_id: FirebaseUser) -> PresetsResponse:
    """Return the current preset definitions for every public feed that has presets.

    Definitions live in backend config and may be retuned at any time, so the
    response is not cached.
    """
    response.headers["Cache-Control"] = "private, no-store"
    return PresetsResponse(
        feeds={
            feed_name: [
                FeedPresetView(
                    key=key,
                    preferences=FeedPreferences.model_validate(
                        definition.model_dump(exclude_none=True)
                    ),
                )
                for key, definition in feed_presets(feed_name)
            ]
            for feed_name, feed in FEEDS.items()
            if feed.public and feed.controls and feed_presets(feed_name)
        }
    )


@router.post("/{feed_name}/preview", response_model=FeedPreviewResponse)
async def create_feed_preview(
    request: Request,
    feed_name: str,
    body: FeedPreferences,
    user_doc_id: FirebaseUser,
) -> FeedPreviewResponse:
    """Generate a hypothetical feed from unsaved settings and cache it briefly."""
    return await create_preview_for_user(request, f"did:plc:{user_doc_id}", feed_name, body)


@router.get("/previews/{request_id}", response_model=FeedDetailResponse)
async def get_feed_preview(
    request: Request,
    response: Response,
    request_id: str,
    user_doc_id: FirebaseUser,
) -> FeedDetailResponse:
    """Hydrate an owned, unexpired settings-preview cache entry."""
    detail = await get_preview_for_user(request, f"did:plc:{user_doc_id}", request_id)
    response.headers["Cache-Control"] = "private, no-store"
    return detail


@router.post(
    "/{feed_name}/previews/{request_id}/accept",
    response_model=AcceptedFeedPreviewResponse,
    response_model_exclude_none=True,
)
async def accept_preview(
    request: Request,
    feed_name: str,
    request_id: str,
    body: AcceptFeedPreviewRequest,
    user_doc_id: FirebaseUser,
) -> AcceptedFeedPreviewResponse:
    """Persist a preview's settings and stage its visible slate for one feed session."""
    return await accept_preview_for_user(
        request, f"did:plc:{user_doc_id}", feed_name, request_id, body
    )


@router.get("/{request_id}", response_model=FeedDetailResponse)
async def get_feed_detail(
    request: Request,
    response: Response,
    request_id: str,
    user_doc_id: FirebaseUser,
) -> FeedDetailResponse:
    """Return full feed-debug detail with hydrated post data for one feed load."""
    detail = await get_feed_detail_for_user(
        request.app.state.firestore, f"did:plc:{user_doc_id}", request_id
    )
    response.headers["Cache-Control"] = "private, no-store"
    return detail
