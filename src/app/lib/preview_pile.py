"""Preview pile: the rank input of a settings preview's last full run.

A ranked full preview stores the candidates its rank models saw, with each
model's raw score, the politics topic score and the embedding, so a later
ranking-only settings change can re-rank them without generation or
inference (step 5 of #143). One document per user and feed, at
``users/{user_doc_id(did)}/preview_piles/{feed_name}``, overwritten by each
ranked full preview.

Writes are fail-soft: a pile that can't be built, is too large or fails to
write is logged and skipped, and the preview is served as usual. Reads
return ``None`` for a missing, expired, invalid or other-schema pile.
``expires_at`` is checked here; no Firestore TTL policy covers the
collection.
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
    LlmPromptStateDocument,
    PreviewPileCandidate,
    PreviewPileDocument,
)
from ..models import GeneratorSpec
from .feed_cache import DEFAULT_TTL_SECONDS
from .firestore import USERS_COLLECTION, user_doc_id
from .slate_pipeline import PipelineCapture
from .telemetry import firestore_op

logger = logging.getLogger(__name__)

PREVIEW_PILES_SUBCOLLECTION = "preview_piles"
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
    state, which this key can't see change (step 5 runs the full pipeline then).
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

    expires_at = pile.expires_at
    # Firestore may return naive datetimes; treat them as UTC.
    if expires_at.tzinfo is None:
        expires_at = expires_at.replace(tzinfo=UTC)
    if (now or datetime.now(UTC)) >= expires_at:
        return None
    return pile
