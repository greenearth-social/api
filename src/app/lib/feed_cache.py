"""Feed result cache — stores pre-materialised feed pages for cursor pagination.

The abstract :class:`FeedCache` interface intentionally hides the storage
backend so it can be swapped (e.g. to Redis) without touching callers.

A served feed session is written as two documents (issue #602). The session
itself, ``feed_cache/{id}``, is what every cursor page reads and what the first
page waits on, so it holds only what paging needs: the items, an
``ItemToken`` per item for its feedContext claims, and the session's
bookkeeping. The per-item pipeline metadata, ~90% of the bytes, goes to
``feed_cache_meta/{id}`` in the background, for the transparency snapshots of
later pages. Sessions of other modes (settings previews, accepted slates, the
slate API) keep their metadata inline, because their readers return it.
"""

from __future__ import annotations

import asyncio
import logging
from abc import ABC, abstractmethod
from collections.abc import Iterable
from datetime import datetime, timedelta, timezone

from google.cloud.firestore import (  # type: ignore[import-untyped]
    ArrayUnion,
    AsyncClient,
    async_transactional,
)

from ..documents import FeedCacheDocument, FeedCacheMetaDocument, ItemToken, PipelineItemMeta

logger = logging.getLogger(__name__)

FEED_CACHE_COLLECTION = "feed_cache"
FEED_CACHE_META_COLLECTION = "feed_cache_meta"
DEFAULT_TTL_SECONDS = 600  # 10 minutes


def item_token(meta: PipelineItemMeta) -> ItemToken:
    """The serving fields of one item's pipeline metadata."""
    heavy_ranker_score = next(
        (
            score.raw_score
            for score in meta.model_scores
            if score.name == "heavy_ranker" and score.raw_score is not None
        ),
        None,
    )
    similarity = meta.diversification.similarity_score if meta.diversification else None
    return ItemToken(hrs=heavy_ranker_score, adid=meta.author_did, sim=similarity)


def tokens_from_meta(items_meta: Iterable[PipelineItemMeta]) -> dict[str, ItemToken]:
    """``{at_uri: ItemToken}`` for pipeline metadata."""
    return {meta.at_uri: item_token(meta) for meta in items_meta}


def serving_tokens(cache_doc: FeedCacheDocument) -> dict[str, ItemToken]:
    """``{at_uri: ItemToken}`` for a stored session, compact or not."""
    if cache_doc.meta_detached:
        return dict(zip(cache_doc.items, cache_doc.item_tokens, strict=False))
    return tokens_from_meta(cache_doc.items_meta)


def detaches_meta(cache_doc: FeedCacheDocument) -> bool:
    """Whether *cache_doc* is stored compact, its metadata in ``feed_cache_meta``."""
    return cache_doc.mode == "served"


def _compact(cache_doc: FeedCacheDocument) -> FeedCacheDocument:
    tokens = serving_tokens(cache_doc)
    return cache_doc.model_copy(
        update={
            "items_meta": [],
            "item_tokens": [tokens.get(uri, ItemToken()) for uri in cache_doc.items],
            "meta_detached": True,
        }
    )


class FeedCache(ABC):
    """Backend-agnostic interface for storing and retrieving feed pages."""

    @abstractmethod
    async def store(self, key: str, items: list[str], ttl_seconds: int = DEFAULT_TTL_SECONDS) -> None:
        """Persist *items* (AT URIs) under *key* with the given TTL."""
        ...

    @abstractmethod
    async def retrieve(self, key: str) -> list[str] | None:
        """Fetch the cached item list for *key*, or ``None`` if missing/expired."""
        ...

    @abstractmethod
    async def append(self, key: str, new_items: list[str]) -> list[str] | None:
        """Append *new_items* to an existing cache entry and return the full list.

        Returns ``None`` if the entry is missing or expired.
        """
        ...

    async def retrieve_document(self, key: str) -> FeedCacheDocument | None:
        items = await self.retrieve(key)
        if items is None:
            return None
        return FeedCacheDocument(
            items=items,
            expires_at=datetime.now(timezone.utc) + timedelta(seconds=DEFAULT_TTL_SECONDS),
        )

    async def store_document(self, key: str, document: FeedCacheDocument) -> None:
        await self.store(key, document.items)

    async def append_document(
        self,
        key: str,
        new_items: list[str],
        new_items_meta: list[PipelineItemMeta],
        *,
        pending_discards: list[str] | None = None,
    ) -> FeedCacheDocument | None:
        items = await self.append(key, new_items)
        if items is None:
            return None
        return FeedCacheDocument(
            items=items,
            expires_at=datetime.now(timezone.utc) + timedelta(seconds=DEFAULT_TTL_SECONDS),
            items_meta=new_items_meta,
        )

    async def claim_prefetch(self, key: str, *, lease_seconds: float) -> bool:
        """Take the lease on generating *key*'s next batch ahead of the reader.

        Backends without lease support never prefetch.
        """
        return False

    async def release_prefetch(self, key: str) -> None:
        """Give up the prefetch lease without appending a batch."""
        return None

    async def clear_pending_discards(self, key: str) -> None:
        """Forget a prefetched batch's discards once they have been recorded."""
        return None

    async def retrieve_meta(self, key: str) -> list[PipelineItemMeta] | None:
        """A compact session's per-item metadata, or ``None`` if it isn't stored (yet)."""
        return None

    async def drain(self) -> None:
        """Await background metadata writes (shutdown and tests)."""
        return None


def _merge_batch(
    cache_doc: FeedCacheDocument,
    new_items: list[str],
    new_items_meta: list[PipelineItemMeta],
    pending_discards: list[str] | None,
) -> FeedCacheDocument:
    """*cache_doc* with a generated batch appended and any prefetch lease released.

    A compact session gains the batch's item tokens; its metadata is appended
    to ``feed_cache_meta`` separately.
    """
    updated_items = list(dict.fromkeys([*cache_doc.items, *new_items]))
    update: dict = {"items": updated_items, "prefetch_started_at": None}
    if cache_doc.meta_detached:
        tokens = serving_tokens(cache_doc)
        tokens.update(tokens_from_meta(new_items_meta))
        update["item_tokens"] = [tokens.get(uri, ItemToken()) for uri in updated_items]
    else:
        meta_by_uri = {meta.at_uri: meta for meta in cache_doc.items_meta}
        meta_by_uri.update({meta.at_uri: meta for meta in new_items_meta})
        update["items_meta"] = [meta_by_uri[uri] for uri in updated_items if uri in meta_by_uri]
    if pending_discards:
        update["pending_discards"] = list(pending_discards)
        update["pending_discards_from"] = len(cache_doc.items)
    return cache_doc.model_copy(update=update)


def _expired(cache_doc: FeedCacheDocument) -> bool:
    expires_at = cache_doc.expires_at
    if expires_at.tzinfo is None:
        expires_at = expires_at.replace(tzinfo=timezone.utc)
    return datetime.now(timezone.utc) >= expires_at


def prefetch_lease_held(cache_doc: FeedCacheDocument, lease_seconds: float) -> bool:
    started = cache_doc.prefetch_started_at
    if started is None:
        return False
    if started.tzinfo is None:
        started = started.replace(tzinfo=timezone.utc)
    return (datetime.now(timezone.utc) - started).total_seconds() < lease_seconds


class FirestoreFeedCache(FeedCache):
    """Firestore-backed feed cache.

    Each cached result set is stored as a document in the ``feed_cache``
    collection.  An ``expires_at`` timestamp is written alongside the data
    and checked on reads so that stale entries are never returned even if
    Firestore's TTL policy hasn't run yet.
    """

    def __init__(self, db: AsyncClient) -> None:
        self._db = db
        # Background metadata writes, held so they aren't collected mid-flight.
        self._tasks: set[asyncio.Task] = set()

    def _spawn(self, coro) -> None:
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def drain(self) -> None:
        if self._tasks:
            await asyncio.gather(*list(self._tasks), return_exceptions=True)

    def _meta_ref(self, key: str):
        return self._db.collection(FEED_CACHE_META_COLLECTION).document(key)

    async def _store_meta(self, key: str, cache_doc: FeedCacheDocument) -> None:
        try:
            await self._meta_ref(key).set(
                FeedCacheMetaDocument(
                    items_meta=cache_doc.items_meta,
                    expires_at=cache_doc.expires_at,
                    load_test=cache_doc.load_test,
                ).model_dump()
            )
        except Exception:
            # Only transparency reads it; those pages fall back to bare URIs.
            logger.warning("Failed to store feed session metadata for key=%s", key, exc_info=True)

    async def _append_meta(
        self, key: str, new_items_meta: list[PipelineItemMeta], cache_doc: FeedCacheDocument
    ) -> None:
        try:
            await self._meta_ref(key).set(
                {
                    "items_meta": ArrayUnion([meta.model_dump() for meta in new_items_meta]),
                    "expires_at": cache_doc.expires_at,
                    "load_test": cache_doc.load_test,
                },
                merge=True,
            )
        except Exception:
            logger.warning("Failed to append feed session metadata for key=%s", key, exc_info=True)

    async def retrieve_meta(self, key: str) -> list[PipelineItemMeta] | None:
        doc = await self._meta_ref(key).get()
        if not doc.exists:
            return None
        data = doc.to_dict()
        if data is None:
            return None
        try:
            meta_doc = FeedCacheMetaDocument.model_validate(data)
        except Exception:
            logger.warning("Invalid feed session metadata shape for key=%s", key)
            return None
        expires_at = meta_doc.expires_at
        if expires_at.tzinfo is None:
            expires_at = expires_at.replace(tzinfo=timezone.utc)
        if datetime.now(timezone.utc) >= expires_at:
            return None
        return meta_doc.items_meta

    async def store(self, key: str, items: list[str], ttl_seconds: int = DEFAULT_TTL_SECONDS) -> None:
        expires_at = datetime.now(timezone.utc) + timedelta(seconds=ttl_seconds)
        cache_doc = FeedCacheDocument(items=items, expires_at=expires_at)
        await (
            self._db.collection(FEED_CACHE_COLLECTION)
            .document(key)
            .set(cache_doc.model_dump())
        )

    async def retrieve(self, key: str) -> list[str] | None:
        document = await self.retrieve_document(key)
        return document.items if document is not None else None

    async def retrieve_document(self, key: str) -> FeedCacheDocument | None:
        doc = await self._db.collection(FEED_CACHE_COLLECTION).document(key).get()
        if not doc.exists:
            return None
        data = doc.to_dict()
        if data is None:
            return None

        try:
            cache_doc = FeedCacheDocument.model_validate(data)
        except Exception:
            logger.warning("Invalid feed cache document shape for key=%s", key)
            return None

        expires_at = cache_doc.expires_at
        # Firestore may return naive datetimes; treat them as UTC.
        if expires_at.tzinfo is None:
            expires_at = expires_at.replace(tzinfo=timezone.utc)
        if datetime.now(timezone.utc) >= expires_at:
            return None

        return cache_doc

    async def store_document(self, key: str, document: FeedCacheDocument) -> None:
        if detaches_meta(document) and not document.meta_detached:
            # Both writes start now; only the compact session is waited on.
            self._spawn(self._store_meta(key, document))
            document = _compact(document)
        await self._db.collection(FEED_CACHE_COLLECTION).document(key).set(
            document.model_dump()
        )

    async def append(self, key: str, new_items: list[str]) -> list[str] | None:
        ref = self._db.collection(FEED_CACHE_COLLECTION).document(key)
        doc = await ref.get()
        if not doc.exists:
            return None
        data = doc.to_dict()
        if data is None:
            return None
        try:
            cache_doc = FeedCacheDocument.model_validate(data)
        except Exception:
            return None
        expires_at = cache_doc.expires_at
        if expires_at.tzinfo is None:
            expires_at = expires_at.replace(tzinfo=timezone.utc)
        if datetime.now(timezone.utc) >= expires_at:
            return None
        updated_items = cache_doc.items + new_items
        await ref.update({"items": updated_items})
        return updated_items

    async def append_document(
        self,
        key: str,
        new_items: list[str],
        new_items_meta: list[PipelineItemMeta],
        *,
        pending_discards: list[str] | None = None,
    ) -> FeedCacheDocument | None:
        """Append a generated batch in a transaction.

        A background prefetch and a foreground regeneration can append to the
        same session; a plain read-modify-write would let one drop the other's
        batch.
        """
        ref = self._db.collection(FEED_CACHE_COLLECTION).document(key)

        @async_transactional
        async def _append(transaction) -> FeedCacheDocument | None:
            cache_doc = await self._read_live(ref, key, transaction=transaction)
            if cache_doc is None:
                return None
            updated = _merge_batch(cache_doc, new_items, new_items_meta, pending_discards)
            transaction.set(ref, updated.model_dump())
            return updated

        updated = await _append(self._db.transaction())
        if updated is not None and updated.meta_detached and new_items_meta:
            self._spawn(self._append_meta(key, new_items_meta, updated))
        return updated

    async def claim_prefetch(self, key: str, *, lease_seconds: float) -> bool:
        ref = self._db.collection(FEED_CACHE_COLLECTION).document(key)

        @async_transactional
        async def _claim(transaction) -> bool:
            cache_doc = await self._read_live(ref, key, transaction=transaction)
            if cache_doc is None or prefetch_lease_held(cache_doc, lease_seconds):
                return False
            transaction.update(ref, {"prefetch_started_at": datetime.now(timezone.utc)})
            return True

        return await _claim(self._db.transaction())

    async def release_prefetch(self, key: str) -> None:
        ref = self._db.collection(FEED_CACHE_COLLECTION).document(key)
        await ref.update({"prefetch_started_at": None})

    async def clear_pending_discards(self, key: str) -> None:
        ref = self._db.collection(FEED_CACHE_COLLECTION).document(key)
        await ref.update({"pending_discards": [], "pending_discards_from": None})

    async def _read_live(self, ref, key: str, *, transaction=None) -> FeedCacheDocument | None:
        """The unexpired, valid document at *ref*, or ``None``."""
        doc = await ref.get(transaction=transaction)
        if not doc.exists:
            return None
        data = doc.to_dict()
        if data is None:
            return None
        try:
            cache_doc = FeedCacheDocument.model_validate(data)
        except Exception:
            logger.warning("Invalid feed cache document shape for key=%s", key)
            return None
        if _expired(cache_doc):
            return None
        return cache_doc


class InMemoryFeedCache(FeedCache):
    """Dictionary-backed feed cache for tests and local tooling.

    Stores full :class:`FeedCacheDocument` objects (with ``items_meta``) so
    callers exercising similarity/observability data on cursor pages served
    purely from cache can set up realistic fixtures, mirroring
    ``FirestoreFeedCache``'s document-based methods. Entries never expire.
    """

    def __init__(self) -> None:
        self._store: dict[str, list[str]] = {}
        self._docs: dict[str, FeedCacheDocument] = {}
        self._metas: dict[str, list[PipelineItemMeta]] = {}

    async def store(
        self, key: str, items: list[str], ttl_seconds: int = DEFAULT_TTL_SECONDS
    ) -> None:
        self._store[key] = items

    async def retrieve(self, key: str) -> list[str] | None:
        return self._store.get(key)

    async def append(self, key: str, new_items: list[str]) -> list[str] | None:
        existing = self._store.get(key)
        if existing is None:
            return None
        updated = existing + new_items
        self._store[key] = updated
        return updated

    async def store_document(self, key: str, document: FeedCacheDocument) -> None:
        # Split served sessions as Firestore does, so callers see compact documents.
        if detaches_meta(document) and not document.meta_detached:
            self._metas[key] = list(document.items_meta)
            document = _compact(document)
        self._store[key] = document.items
        self._docs[key] = document

    async def retrieve_document(self, key: str) -> FeedCacheDocument | None:
        return self._docs.get(key)

    async def retrieve_meta(self, key: str) -> list[PipelineItemMeta] | None:
        return self._metas.get(key)

    async def append_document(
        self,
        key: str,
        new_items: list[str],
        new_items_meta: list[PipelineItemMeta],
        *,
        pending_discards: list[str] | None = None,
    ) -> FeedCacheDocument | None:
        existing = self._docs.get(key)
        if existing is None:
            return None
        updated = _merge_batch(existing, new_items, new_items_meta, pending_discards)
        self._docs[key] = updated
        if updated.meta_detached:
            self._metas.setdefault(key, []).extend(new_items_meta)
        return updated

    async def claim_prefetch(self, key: str, *, lease_seconds: float) -> bool:
        existing = self._docs.get(key)
        if existing is None or prefetch_lease_held(existing, lease_seconds):
            return False
        self._docs[key] = existing.model_copy(
            update={"prefetch_started_at": datetime.now(timezone.utc)}
        )
        return True

    async def release_prefetch(self, key: str) -> None:
        existing = self._docs.get(key)
        if existing is not None:
            self._docs[key] = existing.model_copy(update={"prefetch_started_at": None})

    async def clear_pending_discards(self, key: str) -> None:
        existing = self._docs.get(key)
        if existing is not None:
            self._docs[key] = existing.model_copy(
                update={"pending_discards": [], "pending_discards_from": None}
            )
