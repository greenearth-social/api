"""Runs the pipeline for our own feeds, with the request timeout and the debug document.

The pipeline itself (generate → rank → cutoffs → MMR) lives in
``lib/slate_pipeline.py``, shared with the slate API.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from datetime import datetime, timedelta

from fastapi import HTTPException, Request

from ..documents import FeedSnapshotDocument, PipelineItemMeta
from ..models import CandidateGenerateRequest, FeedConfig
from .background_tasks import _spawn_background
from .feed_debug import FeedDebugRecorder
from .firestore import FEED_DEBUG_RETENTION_DAYS, write_feed_debug
from .slate_pipeline import PipelineCapture, feed_request_timeout_sec, run_pipeline_capturing

logger = logging.getLogger(__name__)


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
