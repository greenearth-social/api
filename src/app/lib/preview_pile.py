"""Preview pile: the rank input of a settings preview's last full run.

A ranked full preview stores the candidates its rank models saw, with each
model's raw score, the politics topic score and the embedding, so a later
ranking-only settings change can re-rank them without generation or
inference (:func:`rerank_pile`, issue frontend#143). One document per user and
feed, at ``users/{user_doc_id(did)}/preview_piles/{feed_name}``, overwritten by
each ranked full preview. A re-rank never writes it.

Writes are fail-soft: a pile that can't be built, is too large or fails to
write is logged and skipped, and the preview is served as usual. Reads
return ``None`` for a missing, expired, invalid or other-schema pile.
``expires_at`` is checked here, because Firestore's TTL policy (set in the
frontend repo) deletes expired documents later, not at once.

The block statuses of the pile's authors are stored next to it, at
``users/{user_doc_id(did)}/preview_block_statuses/{feed_name}``, so that reading
back a re-ranked preview needn't ask Bluesky again. They expire with the pile
and are fail-soft too: an author without a usable status is checked live.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import json
import logging
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any, Literal

from google.cloud.firestore import AsyncClient  # type: ignore[import-untyped]

from ..documents import (
    FeedSnapshotDocument,
    LlmPromptStateDocument,
    PreviewBlockStatusesDocument,
    PreviewPileCandidate,
    PreviewPileDocument,
)
from ..models import CandidateGenerateRequest, CandidatePost, GeneratorSpec, SlateConfig
from .feed_cache import DEFAULT_TTL_SECONDS
from .feed_debug import FeedDebugRecorder, feed_debug_scope
from .firestore import USERS_COLLECTION, user_doc_id
from .post_blocks import AuthorBlockStatus, get_author_block_statuses, post_author_did
from .rankers.predict import CollectedScores, rank_collected_scores
from .release import api_release_sha
from .slate_pipeline import (
    FEED_SNAPSHOT_RETENTION_SECONDS,
    PipelineCapture,
    apply_ranking,
    finish_slate,
    record_request,
)
from .telemetry import firestore_op

logger = logging.getLogger(__name__)

PREVIEW_PILES_SUBCOLLECTION = "preview_piles"
BLOCK_STATUSES_SUBCOLLECTION = "preview_block_statuses"
PILE_SCHEMA_VERSION = 1
# Firestore rejects documents over 1 MiB (1 048 576 bytes); stay well under.
MAX_PILE_BYTES = 900_000
# Same lifetime as the preview cache document it was generated with.
PILE_TTL_SECONDS = DEFAULT_TTL_SECONDS

StoreOutcome = Literal["stored", "oversized", "error"]


# ---------------------------------------------------------------------------
# Generation key
# ---------------------------------------------------------------------------


def generation_inputs(
    *,
    feed_name: str,
    generators: Sequence[GeneratorSpec],
    max_age_hours: int,
    prompt_state: LlmPromptStateDocument | None,
) -> dict[str, Any]:
    """The generation inputs a re-rank must share with the pile's full run.

    Ranking-only controls (purpose, politics, author and topic penalties) are
    left out on purpose. ``prompt`` is None for the legacy newest-vector
    state, which this key can't see change (see :func:`prompt_is_untracked`).
    """
    return {
        "feed_name": feed_name,
        "generators": [generator.model_dump(mode="json") for generator in generators],
        "max_age_hours": max_age_hours,
        "prompt": (
            {
                "active_prompt_key": prompt_state.active_prompt_key,
                "revision": prompt_state.revision,
            }
            if prompt_state is not None
            else None
        ),
    }


def generation_key(inputs: Mapping[str, Any]) -> str:
    """sha256 hex of the canonical JSON of :func:`generation_inputs`."""
    return hashlib.sha256(
        json.dumps(inputs, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def prompt_is_untracked(
    generators: Sequence[GeneratorSpec], prompt_state: LlmPromptStateDocument | None
) -> bool:
    """True when the LLM generator runs on the legacy newest-vector state.

    A new prompt vector doesn't change the generation key then, so a pile
    could be out of date without the key showing it: always run in full.
    """
    return prompt_state is None and any(
        generator.name == "llm_query_vector" and generator.weight > 0 for generator in generators
    )


# ---------------------------------------------------------------------------
# Build
# ---------------------------------------------------------------------------


def build_pile(
    capture: PipelineCapture,
    *,
    user_did: str,
    feed_name: str,
    inputs: Mapping[str, Any],
) -> PreviewPileDocument | None:
    """Build the pile from a captured run, or ``None`` if it must not be stored.

    No pile when the rank models didn't order the slate (no ranker, ranking
    failed open, or the run stopped before ranking) or no scores were
    collected.
    """
    collected = capture.recorder.collected_scores
    if not capture.ranked or collected is None or not capture.rank_candidates:
        return None

    returned_models = list(dict.fromkeys(name for name, _weight in collected.returned_models))
    gens_by_uri = capture.recorder.generators_by_uri()

    candidates: list[PreviewPileCandidate] = []
    for candidate in capture.rank_candidates:
        if not candidate.at_uri or not candidate.minilm_l12_embedding:
            continue
        uri = candidate.at_uri
        try:
            embedding = base64.b64decode(candidate.minilm_l12_embedding, validate=True)
        except (binascii.Error, ValueError):
            logger.warning("Preview pile skipped a candidate with an undecodable embedding")
            continue
        raw_scores = {
            name: collected.raw_scores_by_model[name][uri]
            for name in returned_models
            if uri in collected.raw_scores_by_model.get(name, {})
        }
        candidates.append(
            PreviewPileCandidate(
                at_uri=uri,
                author_did=candidate.author_did,
                generator_name=candidate.generator_name,
                generators=gens_by_uri.get(uri, []),
                politics_score=candidate.politics_score,
                raw_scores=raw_scores,
                embedding=embedding,
            )
        )

    generated_at = capture.snapshot.generated_at
    return PreviewPileDocument(
        schema_version=PILE_SCHEMA_VERSION,
        user_did=user_did,
        feed_name=feed_name,
        generation_key=generation_key(inputs),
        generation_inputs=dict(inputs),
        api_release_sha=capture.snapshot.api_release_sha,
        generated_at=generated_at,
        expires_at=generated_at + timedelta(seconds=PILE_TTL_SECONDS),
        n_retrieved=capture.n_retrieved,
        returned_models=returned_models,
        generator_diagnostics=list(capture.snapshot.generator_diagnostics),
        candidates=candidates,
    )


# ---------------------------------------------------------------------------
# Size
# ---------------------------------------------------------------------------


def _value_size(value: Any) -> int:
    """Firestore storage size of one field value."""
    if value is None or isinstance(value, bool):
        return 1
    if isinstance(value, int | float | datetime):
        return 8
    if isinstance(value, str):
        return len(value.encode()) + 1
    if isinstance(value, bytes | bytearray):
        return len(value)
    if isinstance(value, Mapping):
        return sum(len(str(key).encode()) + 1 + _value_size(item) for key, item in value.items())
    if isinstance(value, Sequence):
        return sum(_value_size(item) for item in value)
    raise TypeError(f"Unsupported Firestore value type: {type(value).__name__}")


def estimated_size(data: Mapping[str, Any], *, path_segments: Sequence[str]) -> int:
    """Firestore's documented storage size of a document, in bytes.

    Name: each collection and document ID in the path, plus 1 each, plus 16.
    Fields: each name plus 1, plus its value. Document: name + fields + 32.
    """
    name_size = sum(len(segment.encode()) + 1 for segment in path_segments) + 16
    return name_size + _value_size(data) + 32


def _path_segments(user_did: str, feed_name: str) -> list[str]:
    return [USERS_COLLECTION, user_doc_id(user_did), PREVIEW_PILES_SUBCOLLECTION, feed_name]


def _pile_ref(db: AsyncClient, user_did: str, feed_name: str):
    return (
        db.collection(USERS_COLLECTION)
        .document(user_doc_id(user_did))
        .collection(PREVIEW_PILES_SUBCOLLECTION)
        .document(feed_name)
    )


# ---------------------------------------------------------------------------
# Store and read
# ---------------------------------------------------------------------------


async def store_pile(db: AsyncClient, pile: PreviewPileDocument) -> StoreOutcome:
    """Write *pile*, overwriting the user's last pile for the feed. Never raises."""
    try:
        data = pile.model_dump()
        size = estimated_size(data, path_segments=_path_segments(pile.user_did, pile.feed_name))
        if size > MAX_PILE_BYTES:
            logger.warning(
                "Preview pile not stored: too large",
                extra={
                    "feed_name": pile.feed_name,
                    "estimated_bytes": size,
                    "candidate_count": len(pile.candidates),
                },
            )
            return "oversized"
        async with firestore_op(logger, "preview_pile_set"):
            await _pile_ref(db, pile.user_did, pile.feed_name).set(data)
    except Exception:
        logger.exception("Preview pile write failed", extra={"feed_name": pile.feed_name})
        return "error"
    logger.info(
        "Stored preview pile",
        extra={
            "feed_name": pile.feed_name,
            "estimated_bytes": size,
            "candidate_count": len(pile.candidates),
        },
    )
    return "stored"


async def read_pile(
    db: AsyncClient,
    user_did: str,
    feed_name: str,
    *,
    now: datetime | None = None,
) -> PreviewPileDocument | None:
    """The live pile for this user and feed, or ``None``. Never raises."""
    try:
        async with firestore_op(logger, "preview_pile_get"):
            doc = await _pile_ref(db, user_did, feed_name).get()
    except Exception:
        logger.exception("Preview pile read failed", extra={"feed_name": feed_name})
        return None
    if not doc.exists:
        return None
    data = doc.to_dict()
    if data is None or data.get("schema_version") != PILE_SCHEMA_VERSION:
        return None
    try:
        pile = PreviewPileDocument.model_validate(data)
    except Exception:
        logger.warning("Invalid preview pile document", extra={"feed_name": feed_name})
        return None
    return None if _expired(pile.expires_at, now) else pile


def _expired(expires_at: datetime, now: datetime | None) -> bool:
    # Firestore may return naive datetimes; treat them as UTC.
    if expires_at.tzinfo is None:
        expires_at = expires_at.replace(tzinfo=UTC)
    return (now or datetime.now(UTC)) >= expires_at


# ---------------------------------------------------------------------------
# Block statuses of the pile's authors
# ---------------------------------------------------------------------------


def _block_statuses_ref(db: AsyncClient, user_did: str, feed_name: str):
    return (
        db.collection(USERS_COLLECTION)
        .document(user_doc_id(user_did))
        .collection(BLOCK_STATUSES_SUBCOLLECTION)
        .document(feed_name)
    )


async def clear_block_statuses(db: AsyncClient, user_did: str, feed_name: str) -> None:
    """Delete the last pile's statuses, before a new pile is stored. Never raises.

    Otherwise a re-rank of the new pile could reuse them until the new check
    is written, or for the rest of their 10 minutes if that check fails.
    """
    try:
        async with firestore_op(logger, "preview_block_statuses_delete"):
            await _block_statuses_ref(db, user_did, feed_name).delete()
    except Exception:
        logger.exception("Preview block statuses delete failed", extra={"feed_name": feed_name})


async def store_block_statuses(db: AsyncClient, pile: PreviewPileDocument) -> None:
    """Check all of *pile*'s authors once and store the outcome. Never raises.

    Only "clear" and "blocked" are stored; any other author is checked live.
    """
    authors = [
        did for c in pile.candidates if (did := post_author_did(c.at_uri, c.author_did)) is not None
    ]
    try:
        checked = await get_author_block_statuses(pile.user_did, authors)
        document = PreviewBlockStatusesDocument(
            user_did=pile.user_did,
            feed_name=pile.feed_name,
            expires_at=pile.expires_at,
            statuses={did: status for did, status in checked.items() if status != "unavailable"},
        )
        async with firestore_op(logger, "preview_block_statuses_set"):
            await _block_statuses_ref(db, pile.user_did, pile.feed_name).set(document.model_dump())
    except Exception:
        logger.exception("Preview block statuses not stored", extra={"feed_name": pile.feed_name})


async def read_block_statuses(
    db: AsyncClient,
    user_did: str,
    feed_name: str,
    *,
    now: datetime | None = None,
) -> dict[str, AuthorBlockStatus]:
    """The unexpired stored statuses by author DID; empty if unusable. Never raises."""
    try:
        async with firestore_op(logger, "preview_block_statuses_get"):
            doc = await _block_statuses_ref(db, user_did, feed_name).get()
    except Exception:
        logger.exception("Preview block statuses read failed", extra={"feed_name": feed_name})
        return {}
    if not doc.exists:
        return {}
    try:
        document = PreviewBlockStatusesDocument.model_validate(doc.to_dict())
    except Exception:
        logger.warning("Invalid preview block statuses document", extra={"feed_name": feed_name})
        return {}
    return {} if _expired(document.expires_at, now) else dict(document.statuses)


# ---------------------------------------------------------------------------
# Re-rank
# ---------------------------------------------------------------------------


def can_rerank(
    pile: PreviewPileDocument, *, slate: SlateConfig, inputs: Mapping[str, Any]
) -> bool:
    """Whether re-ranking *pile* with *slate* gives what a full run would.

    Needs the same generation inputs and release, scores from every model the
    new weights use, and a full run in which no generator failed.
    """
    template = slate.rank_request_template
    if (
        template is None
        or pile.generation_key != generation_key(inputs)
        or pile.api_release_sha != api_release_sha()
    ):
        return False
    if any(spec.weight > 0 and spec.name not in pile.returned_models for spec in template.models):
        return False
    for diagnostic in pile.generator_diagnostics:
        # This generator's posts are missing from the pile because it failed, so
        # run in full to try it again. "not_run" and "empty" are normal outcomes.
        if diagnostic.status in {"error", "timeout"}:
            return False
        # The pile keeps generator names per post, not the stage (primary or
        # infill), so a staged generator's contributed_count can't be recomputed.
        if diagnostic.mode != "primary":
            return False
        # The full run's slate came out empty, which replaced this generator's
        # own status and reason; they can't be restored for a new order.
        if diagnostic.returned_count > 0 and diagnostic.status == "empty":
            return False
    return True


async def rerank_pile(
    pile: PreviewPileDocument,
    *,
    slate: SlateConfig,
    gen_request: CandidateGenerateRequest,
    request_id: str,
) -> FeedSnapshotDocument | None:
    """Re-rank *pile* with *slate*'s weights, politics and penalties.

    Uses the full pipeline's own blend and cutoffs on the stored scores: no
    generation, no Elasticsearch, no inference. Call only when
    :func:`can_rerank` allows it. Returns ``None`` if ranking dropped every
    candidate; the full pipeline then reports why.
    """
    template = slate.rank_request_template
    if template is None:
        raise ValueError("A re-rank needs a rank request template")

    candidates = [
        CandidatePost(
            at_uri=c.at_uri,
            author_did=c.author_did,
            generator_name=c.generator_name,
            politics_score=c.politics_score,
            minilm_l12_embedding=base64.b64encode(c.embedding).decode("ascii"),
        )
        for c in pile.candidates
    ]
    models = [(spec.name, spec.weight) for spec in template.models]
    collected = CollectedScores(
        models=models,
        returned_models=[(name, w) for name, w in models if name in pile.returned_models],
        raw_scores_by_model={
            name: {c.at_uri: c.raw_scores[name] for c in pile.candidates if name in c.raw_scores}
            for name in pile.returned_models
        },
        candidates=[(c.at_uri, c.politics_score) for c in pile.candidates],
    )

    generated_at = datetime.now(UTC)
    recorder = FeedDebugRecorder(feed_name=pile.feed_name, regenerated=False)
    record_request(recorder, slate, gen_request)
    recorder.record_n_retrieved(pile.n_retrieved)
    recorder.record_final_candidates(candidates)
    with feed_debug_scope(recorder):
        ranking = rank_collected_scores(collected, template.politics)
        result = await finish_slate(
            slate,
            apply_ranking(candidates, ranking),
            feed_name=pile.feed_name,
            n_retrieved=pile.n_retrieved,
            ranked=True,
        )
    if not result.uris:
        return None

    snapshot = recorder.build_pipeline_metadata(
        request_id=request_id,
        generated_at=generated_at,
        expires_at=generated_at + timedelta(seconds=FEED_SNAPSHOT_RETENTION_SECONDS),
        api_release_sha=api_release_sha(),
    )
    # No generator ran under this recorder, so what it says about generators
    # is replaced with the pile's, counted over the new slate.
    generators_by_uri = {c.at_uri: c.generators for c in pile.candidates}
    return snapshot.model_copy(
        update={
            "items_meta": [
                meta.model_copy(update={"generators": generators_by_uri[meta.at_uri]})
                for meta in snapshot.items_meta
            ],
            "generator_diagnostics": [
                diagnostic.model_copy(
                    update={
                        "contributed_count": sum(
                            any(g.name == diagnostic.name for g in generators_by_uri[uri])
                            for uri in result.uris
                        )
                    }
                )
                for diagnostic in pile.generator_diagnostics
            ],
        }
    )
