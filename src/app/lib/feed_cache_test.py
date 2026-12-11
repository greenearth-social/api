"""Tests for the feed cache abstraction and Firestore implementation."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock

import pytest

from ..documents import (
    DiversificationMeta,
    FeedCacheDocument,
    ItemToken,
    ModelScoreMeta,
    PipelineItemMeta,
)
from ..lib.feed_cache import (
    DEFAULT_TTL_SECONDS,
    FEED_CACHE_COLLECTION,
    FirestoreFeedCache,
    InMemoryFeedCache,
    serving_tokens,
    _merge_batch,
)
from ..models import FeedCursor


# ---------------------------------------------------------------------------
# FeedCursor model
# ---------------------------------------------------------------------------

class TestFeedCursor:
    def test_roundtrip_encode_decode(self):
        cursor = FeedCursor(id="abc123", offset=30)
        raw = cursor.encode()
        decoded = FeedCursor.decode(raw)
        assert decoded.id == "abc123"
        assert decoded.offset == 30
        assert decoded.v == 1

    def test_decode_invalid_string_raises(self):
        with pytest.raises(ValueError, match="Invalid cursor"):
            FeedCursor.decode("not-valid!")

    def test_decode_bad_json_raises(self):
        import base64
        raw = base64.urlsafe_b64encode(b"not json").decode()
        with pytest.raises(ValueError, match="Invalid cursor"):
            FeedCursor.decode(raw)

    def test_decode_missing_fields_raises(self):
        import base64
        raw = base64.urlsafe_b64encode(b'{"v": 1}').decode()
        with pytest.raises(ValueError, match="Invalid cursor"):
            FeedCursor.decode(raw)

    def test_offset_must_be_non_negative(self):
        with pytest.raises(Exception):
            FeedCursor(id="x", offset=-1)

    def test_default_version(self):
        cursor = FeedCursor(id="x", offset=0)
        assert cursor.v == 1


# ---------------------------------------------------------------------------
# Firestore helpers
# ---------------------------------------------------------------------------

def _mock_firestore_client() -> tuple[MagicMock, MagicMock, AsyncMock]:
    db = MagicMock()
    doc_ref = AsyncMock()
    collection_ref = MagicMock()
    collection_ref.document.return_value = doc_ref
    db.collection.return_value = collection_ref
    return db, collection_ref, doc_ref


# ---------------------------------------------------------------------------
# FirestoreFeedCache.store
# ---------------------------------------------------------------------------

class TestFirestoreFeedCacheStore:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("raw_score", [0.0, 0.6, None])
    async def test_prediction_provenance_survives_store_and_retrieve(self, raw_score):
        db, docs = _routed_firestore_client()
        cache = FirestoreFeedCache(db)
        document = _session(
            mode="preview",
            items_meta=[_meta("at://a/1", raw_score=raw_score)],
        )

        await cache.store_document("key1", document)
        _serve_written(docs["feed_cache"])

        result = await cache.retrieve_document("key1")

        assert result is not None
        model_score = result.items_meta[0].model_scores[0]
        assert model_score.score == 0.6
        assert model_score.raw_score == raw_score

    @pytest.mark.asyncio
    @pytest.mark.parametrize("raw_score", [0.0, 0.6, None])
    async def test_served_session_keeps_only_actual_predictions_as_tokens(self, raw_score):
        db, docs = _routed_firestore_client()
        cache = FirestoreFeedCache(db)

        await cache.store_document(
            "key1", _session(items_meta=[_meta("at://a/1", raw_score=raw_score)])
        )
        _serve_written(docs["feed_cache"])

        result = await cache.retrieve_document("key1")

        assert result is not None
        assert serving_tokens(result)["at://a/1"].hrs == raw_score


def _routed_firestore_client() -> tuple[MagicMock, dict[str, AsyncMock]]:
    """A client whose collections each hand out one document mock."""
    docs = {"feed_cache": AsyncMock(), "feed_cache_meta": AsyncMock()}
    db = MagicMock()
    db.collection.side_effect = lambda name: MagicMock(
        document=MagicMock(return_value=docs[name])
    )
    return db, docs


def _serve_written(doc_ref: AsyncMock) -> None:
    """Make *doc_ref* read back what was last written to it."""
    snap = MagicMock()
    snap.exists = True
    snap.to_dict.return_value = doc_ref.set.call_args[0][0]
    doc_ref.get.return_value = snap


def _meta(uri: str, *, raw_score: float | None = 0.6, sim: float | None = None):
    return PipelineItemMeta(
        at_uri=uri,
        author_did=f"did:plc:{uri[-1]}",
        model_scores=[
            ModelScoreMeta(name="heavy_ranker", weight=1.0, score=0.6, raw_score=raw_score)
        ],
        diversification=(
            DiversificationMeta(relevance=0.5, score=0.5, similarity_score=sim)
            if sim is not None
            else None
        ),
    )


def _session(**update) -> FeedCacheDocument:
    fields: dict = {
        "items": ["at://a/1"],
        "expires_at": datetime.now(timezone.utc) + timedelta(minutes=5),
        "user_did": "did:plc:user",
        "feed_name": "your-feed",
    }
    fields.update(update)
    return FeedCacheDocument(**fields)


class TestServedSessionSplit:
    """A served session is stored compact, its metadata in feed_cache_meta."""

    @pytest.mark.asyncio
    async def test_metadata_is_written_beside_a_compact_session(self):
        db, docs = _routed_firestore_client()
        cache = FirestoreFeedCache(db)
        metas = [_meta("at://a/1", sim=0.25), _meta("at://a/2", raw_score=None)]

        await cache.store_document(
            "key1", _session(items=["at://a/1", "at://a/2"], items_meta=metas)
        )
        await cache.drain()

        stored = docs["feed_cache"].set.call_args[0][0]
        assert stored["items_meta"] == []
        assert stored["meta_detached"] is True
        assert stored["item_tokens"] == [
            {"hrs": 0.6, "adid": "did:plc:1", "sim": 0.25},
            {"hrs": None, "adid": "did:plc:2", "sim": None},
        ]
        meta_written = docs["feed_cache_meta"].set.call_args[0][0]
        assert [m["at_uri"] for m in meta_written["items_meta"]] == ["at://a/1", "at://a/2"]
        assert meta_written["expires_at"] == stored["expires_at"]

    @pytest.mark.asyncio
    async def test_metadata_reads_back(self):
        db, docs = _routed_firestore_client()
        cache = FirestoreFeedCache(db)
        await cache.store_document("key1", _session(items_meta=[_meta("at://a/1")]))
        await cache.drain()
        _serve_written(docs["feed_cache_meta"])

        metas = await cache.retrieve_meta("key1")

        assert metas is not None
        assert [m.at_uri for m in metas] == ["at://a/1"]

    @pytest.mark.asyncio
    async def test_expired_metadata_is_not_returned(self):
        db, docs = _routed_firestore_client()
        cache = FirestoreFeedCache(db)
        expired = datetime.now(timezone.utc) - timedelta(seconds=1)
        await cache.store_document(
            "key1", _session(items_meta=[_meta("at://a/1")], expires_at=expired)
        )
        await cache.drain()
        _serve_written(docs["feed_cache_meta"])

        assert await cache.retrieve_meta("key1") is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize("mode", ["preview", "accepted", "api"])
    async def test_other_modes_keep_metadata_inline(self, mode):
        db, docs = _routed_firestore_client()
        cache = FirestoreFeedCache(db)

        await cache.store_document("key1", _session(mode=mode, items_meta=[_meta("at://a/1")]))
        await cache.drain()

        stored = docs["feed_cache"].set.call_args[0][0]
        assert [m["at_uri"] for m in stored["items_meta"]] == ["at://a/1"]
        assert stored["meta_detached"] is False
        docs["feed_cache_meta"].set.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_failed_metadata_write_does_not_fail_the_session(self):
        db, docs = _routed_firestore_client()
        docs["feed_cache_meta"].set.side_effect = RuntimeError("unavailable")
        cache = FirestoreFeedCache(db)

        await cache.store_document("key1", _session(items_meta=[_meta("at://a/1")]))
        await cache.drain()

        docs["feed_cache"].set.assert_awaited_once()

    def test_appending_a_batch_extends_the_tokens_in_item_order(self):
        compact = _session(
            items=["at://a/1"],
            item_tokens=[ItemToken(hrs=0.1, adid="did:plc:1")],
            meta_detached=True,
        )

        merged = _merge_batch(
            compact, ["at://a/1", "at://a/2"], [_meta("at://a/2", sim=0.5)], None
        )

        assert merged.items == ["at://a/1", "at://a/2"]
        assert merged.items_meta == []
        assert merged.item_tokens == [
            ItemToken(hrs=0.1, adid="did:plc:1"),
            ItemToken(hrs=0.6, adid="did:plc:2", sim=0.5),
        ]

    @pytest.mark.asyncio
    async def test_in_memory_cache_splits_the_same_way(self):
        cache = InMemoryFeedCache()

        await cache.store_document("key1", _session(items_meta=[_meta("at://a/1")]))
        await cache.append_document("key1", ["at://a/2"], [_meta("at://a/2")])

        stored = await cache.retrieve_document("key1")
        assert stored is not None
        assert stored.meta_detached
        assert stored.items_meta == []
        assert set(serving_tokens(stored)) == {"at://a/1", "at://a/2"}
        assert [m.at_uri for m in await cache.retrieve_meta("key1") or []] == [
            "at://a/1",
            "at://a/2",
        ]


class TestFirestoreFeedCacheStoreItems:
    @pytest.mark.asyncio
    async def test_stores_items_and_expiry(self):
        db, col_ref, doc_ref = _mock_firestore_client()
        cache = FirestoreFeedCache(db)

        await cache.store("key1", ["at://a/1", "at://a/2"], ttl_seconds=600)

        db.collection.assert_called_once_with(FEED_CACHE_COLLECTION)
        col_ref.document.assert_called_once_with("key1")
        doc_ref.set.assert_awaited_once()

        stored = doc_ref.set.call_args[0][0]
        assert stored["items"] == ["at://a/1", "at://a/2"]
        assert "expires_at" in stored
        # expires_at should be roughly 10 minutes from now.
        delta = stored["expires_at"] - datetime.now(timezone.utc)
        assert timedelta(seconds=590) < delta < timedelta(seconds=610)


# ---------------------------------------------------------------------------
# FirestoreFeedCache.retrieve
# ---------------------------------------------------------------------------

class TestFirestoreFeedCacheRetrieve:
    @pytest.mark.asyncio
    async def test_legacy_model_score_does_not_become_an_actual_prediction(self):
        db, _col, doc_ref = _mock_firestore_client()
        cache = FirestoreFeedCache(db)
        snap = MagicMock()
        snap.exists = True
        snap.to_dict.return_value = {
            "items": ["at://a/1"],
            "items_meta": [{
                "at_uri": "at://a/1",
                "model_scores": [{"name": "heavy_ranker", "weight": 1.0, "score": 0.6}],
            }],
            "expires_at": datetime.now(timezone.utc) + timedelta(minutes=5),
        }
        doc_ref.get.return_value = snap

        result = await cache.retrieve_document("legacy-key")

        assert result is not None
        model_score = result.items_meta[0].model_scores[0]
        assert model_score.score == 0.6
        assert model_score.raw_score is None

    @pytest.mark.asyncio
    async def test_reads_legacy_radius_metadata_without_losing_cached_feed(self):
        db, _col, doc_ref = _mock_firestore_client()
        cache = FirestoreFeedCache(db)
        diagnostics = [
            {
                "name": "network_likes",
                "weight": 0.2,
                "requested_count": 40,
                "returned_count": 12,
                "contributed_count": 8,
            }
        ]
        snap = MagicMock()
        snap.exists = True
        snap.to_dict.return_value = {
            "items": ["at://a/1"],
            "items_meta": [{"at_uri": "at://a/1", "rank": 1}],
            "generator_diagnostics": diagnostics,
            "applied_social_radius": 3,
            "expires_at": datetime.now(timezone.utc) + timedelta(minutes=5),
        }
        doc_ref.get.return_value = snap

        result = await cache.retrieve_document("legacy-key")

        assert result is not None
        assert result.items == ["at://a/1"]
        assert result.items_meta[0].at_uri == "at://a/1"
        assert result.items_meta[0].rank == 1
        assert (
            result.generator_diagnostics[0].model_dump(include=set(diagnostics[0]))
            == diagnostics[0]
        )
        assert "applied_social_radius" not in result.model_dump()

    @pytest.mark.asyncio
    async def test_returns_items_when_not_expired(self):
        db, _col, doc_ref = _mock_firestore_client()
        cache = FirestoreFeedCache(db)

        snap = MagicMock()
        snap.exists = True
        snap.to_dict.return_value = {
            "items": ["at://a/1"],
            "expires_at": datetime.now(timezone.utc) + timedelta(minutes=5),
        }
        doc_ref.get.return_value = snap

        result = await cache.retrieve("key1")
        assert result == ["at://a/1"]

    @pytest.mark.asyncio
    async def test_returns_none_when_expired(self):
        db, _col, doc_ref = _mock_firestore_client()
        cache = FirestoreFeedCache(db)

        snap = MagicMock()
        snap.exists = True
        snap.to_dict.return_value = {
            "items": ["at://a/1"],
            "expires_at": datetime.now(timezone.utc) - timedelta(minutes=1),
        }
        doc_ref.get.return_value = snap

        result = await cache.retrieve("key1")
        assert result is None

    @pytest.mark.asyncio
    async def test_returns_none_when_document_missing(self):
        db, _col, doc_ref = _mock_firestore_client()
        cache = FirestoreFeedCache(db)

        snap = MagicMock()
        snap.exists = False
        doc_ref.get.return_value = snap

        result = await cache.retrieve("missing")
        assert result is None

    @pytest.mark.asyncio
    async def test_returns_none_when_to_dict_is_none(self):
        db, _col, doc_ref = _mock_firestore_client()
        cache = FirestoreFeedCache(db)

        snap = MagicMock()
        snap.exists = True
        snap.to_dict.return_value = None
        doc_ref.get.return_value = snap

        result = await cache.retrieve("key1")
        assert result is None

    @pytest.mark.asyncio
    async def test_handles_naive_datetime_from_firestore(self):
        """Firestore sometimes returns naive datetimes; they should be treated as UTC."""
        db, _col, doc_ref = _mock_firestore_client()
        cache = FirestoreFeedCache(db)

        snap = MagicMock()
        snap.exists = True
        snap.to_dict.return_value = {
            "items": ["at://a/1"],
            "expires_at": datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(minutes=5),
        }
        doc_ref.get.return_value = snap

        result = await cache.retrieve("key1")
        assert result == ["at://a/1"]


# ---------------------------------------------------------------------------
# FirestoreFeedCache.append
# ---------------------------------------------------------------------------

class TestFirestoreFeedCacheAppend:
    @pytest.mark.asyncio
    async def test_appends_items_to_existing_doc(self):
        db, _col, doc_ref = _mock_firestore_client()
        cache = FirestoreFeedCache(db)

        snap = MagicMock()
        snap.exists = True
        snap.to_dict.return_value = {
            "items": ["at://a/1"],
            "expires_at": datetime.now(timezone.utc) + timedelta(minutes=5),
        }
        doc_ref.get.return_value = snap

        result = await cache.append("key1", ["at://a/2", "at://a/3"])
        assert result == ["at://a/1", "at://a/2", "at://a/3"]
        doc_ref.update.assert_awaited_once_with({"items": ["at://a/1", "at://a/2", "at://a/3"]})

    @pytest.mark.asyncio
    async def test_returns_none_when_document_missing(self):
        db, _col, doc_ref = _mock_firestore_client()
        cache = FirestoreFeedCache(db)

        snap = MagicMock()
        snap.exists = False
        doc_ref.get.return_value = snap

        result = await cache.append("missing", ["at://a/1"])
        assert result is None

    @pytest.mark.asyncio
    async def test_returns_none_when_expired(self):
        db, _col, doc_ref = _mock_firestore_client()
        cache = FirestoreFeedCache(db)

        snap = MagicMock()
        snap.exists = True
        snap.to_dict.return_value = {
            "items": ["at://a/1"],
            "expires_at": datetime.now(timezone.utc) - timedelta(minutes=1),
        }
        doc_ref.get.return_value = snap

        result = await cache.append("key1", ["at://a/2"])
        assert result is None

    @pytest.mark.asyncio
    async def test_returns_none_when_to_dict_is_none(self):
        db, _col, doc_ref = _mock_firestore_client()
        cache = FirestoreFeedCache(db)

        snap = MagicMock()
        snap.exists = True
        snap.to_dict.return_value = None
        doc_ref.get.return_value = snap

        result = await cache.append("key1", ["at://a/2"])
        assert result is None


class TestPrefetchLeaseAndAppend:
    """Session bookkeeping for cursor prefetch (shared by both backends)."""

    def _doc(self, items: list[str]) -> FeedCacheDocument:
        return FeedCacheDocument(
            items=items,
            items_meta=[PipelineItemMeta(at_uri=uri) for uri in items],
            expires_at=datetime.now(timezone.utc) + timedelta(minutes=5),
        )

    @pytest.mark.asyncio
    async def test_only_one_claim_holds_the_lease_until_released(self):
        cache = InMemoryFeedCache()
        await cache.store_document("s", self._doc(["at://a"]))

        assert await cache.claim_prefetch("s", lease_seconds=15) is True
        assert await cache.claim_prefetch("s", lease_seconds=15) is False
        await cache.release_prefetch("s")
        assert await cache.claim_prefetch("s", lease_seconds=15) is True

    @pytest.mark.asyncio
    async def test_a_stale_lease_can_be_taken_over(self):
        cache = InMemoryFeedCache()
        doc = self._doc(["at://a"]).model_copy(
            update={"prefetch_started_at": datetime.now(timezone.utc) - timedelta(seconds=30)}
        )
        await cache.store_document("s", doc)

        assert await cache.claim_prefetch("s", lease_seconds=15) is True

    @pytest.mark.asyncio
    async def test_missing_session_cannot_be_claimed(self):
        assert await InMemoryFeedCache().claim_prefetch("nope", lease_seconds=15) is False

    @pytest.mark.asyncio
    async def test_append_releases_the_lease_and_holds_discards_from_the_new_batch(self):
        cache = InMemoryFeedCache()
        await cache.store_document("s", self._doc(["at://a", "at://b"]))
        await cache.claim_prefetch("s", lease_seconds=15)

        updated = await cache.append_document(
            "s",
            ["at://c"],
            [PipelineItemMeta(at_uri="at://c")],
            pending_discards=["at://low"],
        )

        assert updated is not None
        assert updated.items == ["at://a", "at://b", "at://c"]
        assert updated.prefetch_started_at is None
        assert updated.pending_discards == ["at://low"]
        assert updated.pending_discards_from == 2

        await cache.clear_pending_discards("s")
        cleared = await cache.retrieve_document("s")
        assert cleared is not None
        assert cleared.pending_discards == []
        assert cleared.pending_discards_from is None
