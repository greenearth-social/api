"""Feed snapshots: lightweight pipeline metadata for every feed load."""

from __future__ import annotations

import logging
from datetime import datetime

from google.cloud.firestore import AsyncClient, FieldFilter, Query, async_transactional

from ..documents import FeedSnapshotDocument
from .firestore import FIRESTORE_WRITE_BATCH_LIMIT, USERS_COLLECTION, user_doc_id
from .telemetry import firestore_op

logger = logging.getLogger(__name__)

FEED_SNAPSHOTS_COLLECTION = "feed_snapshots"
MAX_FEED_SNAPSHOT_ITEMS = 500
MAX_FEED_SNAPSHOT_DOCUMENTS = 100


def _merge_feed_snapshots(
    existing: FeedSnapshotDocument,
    incoming: FeedSnapshotDocument,
) -> tuple[FeedSnapshotDocument, bool]:
    """Merge two batches for one feed session in chronological order."""
    if incoming.generated_at != existing.generated_at:
        incoming_is_earlier = incoming.generated_at < existing.generated_at
    else:
        # Two pages of one batch: their background writes can land out of order.
        incoming_is_earlier = incoming.page_offset < existing.page_offset
    earlier, later = (incoming, existing) if incoming_is_earlier else (existing, incoming)

    ordered_items = list(dict.fromkeys([*earlier.items, *later.items]))
    truncated = len(ordered_items) > MAX_FEED_SNAPSHOT_ITEMS
    ordered_items = ordered_items[:MAX_FEED_SNAPSHOT_ITEMS]
    # Later metadata wins for a URI without changing its first position.
    meta_by_uri = {meta.at_uri: meta for meta in earlier.items_meta}
    meta_by_uri.update({meta.at_uri: meta for meta in later.items_meta})
    items_meta = [meta_by_uri[uri] for uri in ordered_items if uri in meta_by_uri]
    existing_diag = {(diag.name, diag.mode): diag for diag in existing.generator_diagnostics}
    incoming_diag = {(diag.name, diag.mode): diag for diag in incoming.generator_diagnostics}
    incoming_new = set(incoming.items) - set(existing.items)
    diagnostics = []
    for key in dict.fromkeys([*existing_diag, *incoming_diag]):
        name, _mode = key
        old = existing_diag.get(key)
        new = incoming_diag.get(key)
        if old is None and new is not None:
            diagnostics.append(new)
            continue
        if new is None and old is not None:
            diagnostics.append(old)
            continue
        assert old is not None and new is not None
        is_new_generation = incoming.generated_at > existing.generated_at
        added = sum(
            1
            for meta in incoming.items_meta
            if meta.at_uri in incoming_new
            and any(generator.name == name for generator in meta.generators)
        )
        diagnostics.append(
            old.model_copy(
                update={
                    "returned_count": (
                        old.returned_count + new.returned_count
                        if is_new_generation
                        else max(old.returned_count, new.returned_count)
                    ),
                    "contributed_count": old.contributed_count + added,
                    "status": new.status if old.status != "success" else old.status,
                    "reason": new.reason if old.reason is None else old.reason,
                }
            )
        )

    return (
        earlier.model_copy(
            update={
                "items": ordered_items,
                "items_meta": items_meta,
                "generator_diagnostics": diagnostics,
                "expires_at": max(existing.expires_at, incoming.expires_at),
            }
        ),
        truncated,
    )


async def merge_feed_snapshot(
    db: AsyncClient,
    user_did: str,
    request_id: str,
    doc: FeedSnapshotDocument,
    *,
    enforce_document_cap: bool = True,
) -> bool:
    """Atomically create or extend a feed-session snapshot.

    Returns ``True`` when the merged session exceeded the item safety limit and
    was truncated. Empty initial batches remain observable; empty later batches
    merge diagnostics without erasing posts already served in the session.
    """
    if len(doc.items) > MAX_FEED_SNAPSHOT_ITEMS:
        included_items = doc.items[:MAX_FEED_SNAPSHOT_ITEMS]
        included = set(included_items)
        doc = doc.model_copy(
            update={
                "items": included_items,
                "items_meta": [meta for meta in doc.items_meta if meta.at_uri in included],
            }
        )
        initial_truncated = True
    else:
        initial_truncated = False

    ref = (
        db.collection(USERS_COLLECTION)
        .document(user_doc_id(user_did))
        .collection(FEED_SNAPSHOTS_COLLECTION)
        .document(request_id)
    )
    transaction = db.transaction()

    @async_transactional
    async def _merge(transaction) -> tuple[bool, bool]:
        snapshot = await ref.get(transaction=transaction)
        if not snapshot.exists:
            transaction.set(ref, doc.model_dump())
            return initial_truncated, True

        data = snapshot.to_dict()
        if data is None:
            transaction.set(ref, doc.model_dump())
            return initial_truncated, False

        merged, truncated = _merge_feed_snapshots(FeedSnapshotDocument.model_validate(data), doc)
        transaction.set(ref, merged.model_dump())
        return truncated, False

    truncated, created = await _merge(transaction)
    if created and enforce_document_cap:
        async with firestore_op(logger, "snapshot_prune"):
            await prune_feed_snapshots(db, user_did)
    return truncated


async def prune_feed_snapshots(
    db: AsyncClient,
    user_did: str,
    *,
    max_documents: int = MAX_FEED_SNAPSHOT_DOCUMENTS,
) -> int:
    """Delete snapshots older than the newest *max_documents* for a user.

    The cap is enforced after a new snapshot is committed. Pruning is
    intentionally fail-soft: a later snapshot creation retries the same query,
    while feed serving remains unaffected by a cleanup failure.
    """
    try:
        collection = (
            db.collection(USERS_COLLECTION)
            .document(user_doc_id(user_did))
            .collection(FEED_SNAPSHOTS_COLLECTION)
        )
        query = collection.order_by("generated_at", direction=Query.DESCENDING).offset(
            max_documents
        )
        overflow = [snapshot async for snapshot in query.stream()]

        # The query returns newest-first. Reverse it so the oldest overflow
        # documents are enqueued for deletion first, including across batches.
        overflow.reverse()
        for start in range(0, len(overflow), FIRESTORE_WRITE_BATCH_LIMIT):
            batch = db.batch()
            for snapshot in overflow[start : start + FIRESTORE_WRITE_BATCH_LIMIT]:
                batch.delete(snapshot.reference)
            await batch.commit()
        return len(overflow)
    except Exception:
        logger.exception(
            "Failed to prune feed snapshots for user '%s'",
            user_did,
        )
        return 0


async def get_feed_snapshot(
    db: AsyncClient, user_did: str, request_id: str
) -> FeedSnapshotDocument | None:
    """Fetch a single feed snapshot, or ``None`` if not found."""
    doc = await (
        db.collection(USERS_COLLECTION)
        .document(user_doc_id(user_did))
        .collection(FEED_SNAPSHOTS_COLLECTION)
        .document(request_id)
        .get()
    )
    if not doc.exists:
        return None
    data = doc.to_dict()
    if data is None:
        return None
    return FeedSnapshotDocument.model_validate(data)


async def delete_feed_snapshot(db: AsyncClient, user_did: str, request_id: str) -> None:
    """Delete a single feed snapshot.

    Used to remove load-test snapshots right after they are written: the write
    exercises the real transactional path (part of what the load test measures),
    but the document must not linger in the user-facing transparency feed.
    """
    await (
        db.collection(USERS_COLLECTION)
        .document(user_doc_id(user_did))
        .collection(FEED_SNAPSHOTS_COLLECTION)
        .document(request_id)
        .delete()
    )


async def get_recent_feed_snapshots(
    db: AsyncClient,
    user_did: str,
    *,
    feed_name: str | None = None,
    cutoff: datetime | None = None,
    limit: int = 20,
    raise_on_error: bool = False,
) -> list[FeedSnapshotDocument]:
    """Return a user's most recent feed snapshots, newest first.

    Optional *feed_name* and *cutoff* filters are pushed into the Firestore
    query so callers don't get false-empty results from Python-side filtering
    of a fixed-size result set.

    Requires a collection-group composite index on ``feed_snapshots`` with
    fields ``(feed_name ASC, generated_at DESC)`` — managed by the frontend
    repository's ``firestore.indexes.json``.
    """
    try:
        query = (
            db.collection(USERS_COLLECTION)
            .document(user_doc_id(user_did))
            .collection(FEED_SNAPSHOTS_COLLECTION)
        )
        if feed_name is not None:
            query = query.where(filter=FieldFilter("feed_name", "==", feed_name))
        if cutoff is not None:
            query = query.where(filter=FieldFilter("generated_at", ">=", cutoff))
        query = query.order_by("generated_at", direction=Query.DESCENDING).limit(limit)
        docs: list[FeedSnapshotDocument] = []
        async for doc in query.stream():
            data = doc.to_dict()
            if data is not None:
                docs.append(FeedSnapshotDocument.model_validate(data))
        return docs
    except Exception:
        logger.exception(
            "Failed to query feed snapshots for user '%s' (feed_name=%s)",
            user_did,
            feed_name,
        )
        if raise_on_error:
            raise
        return []
