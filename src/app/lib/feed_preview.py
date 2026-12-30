"""Generates the feed preview shown on the Settings page."""

from __future__ import annotations

import asyncio
import logging
import uuid
from datetime import UTC, datetime, timedelta

from fastapi import HTTPException, Request

from ..documents import FeedCacheDocument, FeedPreferencesDocument, FeedSnapshotDocument
from ..models import CandidateGenerateRequest, FeedConfig
from .background_tasks import _spawn_background
from .config import set_fail_fast_for_request
from .cursor_session import MAX_BATCH_SIZE, _get_feed_cache
from .exclusions import _generation_exclusions
from .feed_cache import DEFAULT_TTL_SECONDS
from .feed_generation_config import _configured_generation
from .feed_pipeline import _run_pipeline_capturing_with_timeout
from .firestore import get_user
from .followed_users_cache import set_precompute_user
from .injected_posts import _pinned_post_uris
from .posthog_client import FAIL_FAST_FLAG, evaluate_feature_flags, get_posthog_client
from .preview_pile import (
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
from .slate_pipeline import PipelineCapture

logger = logging.getLogger(__name__)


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
