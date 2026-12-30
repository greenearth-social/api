"""Tests for the feed-snapshot Firestore helpers."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from ..documents import FeedSnapshotDocument, GeneratorDiagnostic, PipelineItemMeta
from .firestore import FIRESTORE_WRITE_BATCH_LIMIT, USERS_COLLECTION
from .firestore_feed_snapshots import (
    FEED_SNAPSHOTS_COLLECTION,
    MAX_FEED_SNAPSHOT_DOCUMENTS,
    MAX_FEED_SNAPSHOT_ITEMS,
    _merge_feed_snapshots,
    delete_feed_snapshot,
    get_recent_feed_snapshots,
    merge_feed_snapshot,
    prune_feed_snapshots,
)

USER_DID = "did:plc:testuser123"


def _mock_feed_activity_client():
    db = MagicMock()
    doc_ref = AsyncMock()
    feed_activity = db.collection.return_value.document.return_value.collection
    feed_activity.return_value.document.return_value = doc_ref
    return db, doc_ref


def _async_iter(items):
    async def _gen():
        for item in items:
            yield item

    return _gen()


def _mock_doc_snapshot(exists: bool, data: dict | None = None) -> MagicMock:
    """Create a fake Firestore document snapshot."""
    snap = MagicMock()
    snap.exists = exists
    snap.to_dict.return_value = data
    return snap


def _feed_snapshot(
    request_id: str,
    generated_at: datetime,
    items: list[str],
    *,
    expires_at: datetime | None = None,
    api_release_sha: str | None = None,
) -> FeedSnapshotDocument:
    return FeedSnapshotDocument(
        request_id=request_id,
        items=items,
        items_meta=[PipelineItemMeta(at_uri=uri, rank=i) for i, uri in enumerate(items, 1)],
        feed_name="your-feed",
        generated_at=generated_at,
        api_release_sha=api_release_sha,
        expires_at=expires_at or generated_at + timedelta(minutes=15),
    )


class TestGetRecentFeedSnapshots:
    @pytest.mark.asyncio
    async def test_reads_legacy_radius_metadata_without_losing_snapshot(self):
        now = datetime.now(UTC)
        snapshot = _feed_snapshot("legacy-request", now, ["at://a/1"])
        snapshot.generator_diagnostics = [
            GeneratorDiagnostic(
                name="network_likes",
                weight=0.2,
                requested_count=40,
                returned_count=12,
                contributed_count=8,
            )
        ]
        data = {**snapshot.model_dump(), "applied_social_radius": 3}
        db = MagicMock()
        query = MagicMock()
        query.stream.return_value = _async_iter([_mock_doc_snapshot(True, data)])
        collection = db.collection.return_value.document.return_value.collection.return_value
        collection.order_by.return_value.limit.return_value = query

        result = await get_recent_feed_snapshots(db, USER_DID, raise_on_error=True)

        assert len(result) == 1
        assert result[0].request_id == "legacy-request"
        assert result[0].items == snapshot.items
        assert result[0].items_meta == snapshot.items_meta
        assert result[0].generator_diagnostics == snapshot.generator_diagnostics
        assert "applied_social_radius" not in result[0].model_dump()

    @pytest.mark.asyncio
    async def test_can_propagate_query_errors_to_authoritative_callers(self):
        async def failing_stream():
            raise RuntimeError("query unavailable")
            yield

        db = MagicMock()
        query = MagicMock()
        query.stream.return_value = failing_stream()
        collection = db.collection.return_value.document.return_value.collection.return_value
        collection.order_by.return_value.limit.return_value = query

        with pytest.raises(RuntimeError, match="query unavailable"):
            await get_recent_feed_snapshots(db, USER_DID, raise_on_error=True)


class TestMergeFeedSnapshots:
    def test_appends_regeneration_and_extends_expiration(self):
        now = datetime.now(UTC)
        initial = _feed_snapshot("session-1", now, ["at://a", "at://b"])
        regenerated = _feed_snapshot(
            "session-1",
            now + timedelta(minutes=2),
            ["at://c"],
            expires_at=now + timedelta(minutes=17),
        )

        merged, truncated = _merge_feed_snapshots(initial, regenerated)

        assert merged.items == ["at://a", "at://b", "at://c"]
        assert merged.generated_at == now
        assert merged.expires_at == now + timedelta(minutes=17)
        assert truncated is False

    def test_deduplicates_and_uses_newer_metadata(self):
        now = datetime.now(UTC)
        initial = _feed_snapshot("session-1", now, ["at://a", "at://b"])
        regenerated = _feed_snapshot("session-1", now + timedelta(minutes=1), ["at://b", "at://c"])
        regenerated.items_meta[0] = PipelineItemMeta(at_uri="at://b", rank=99)

        merged, _ = _merge_feed_snapshots(initial, regenerated)

        assert merged.items == ["at://a", "at://b", "at://c"]
        assert next(m for m in merged.items_meta if m.at_uri == "at://b").rank == 99

    def test_orders_pages_of_one_batch_by_offset_when_written_out_of_order(self):
        # Pages served from one cached batch share generated_at. Their snapshot
        # writes run in the background, so page 2's can land before page 1's.
        now = datetime.now(UTC)
        page_two = _feed_snapshot("session-1", now, ["at://c", "at://d"]).model_copy(
            update={"page_offset": 2}
        )
        page_one = _feed_snapshot("session-1", now, ["at://a", "at://b"])

        merged, _ = _merge_feed_snapshots(page_two, page_one)

        assert merged.items == ["at://a", "at://b", "at://c", "at://d"]
        assert merged.page_offset == 0

    def test_orders_out_of_order_background_writes(self):
        now = datetime.now(UTC)
        later = _feed_snapshot("session-1", now + timedelta(minutes=1), ["at://c"])
        earlier = _feed_snapshot("session-1", now, ["at://a", "at://b"])

        merged, _ = _merge_feed_snapshots(later, earlier)

        assert merged.items == ["at://a", "at://b", "at://c"]
        assert merged.generated_at == now

    def test_preserves_originating_api_release(self):
        now = datetime.now(UTC)
        initial = _feed_snapshot(
            "session-1",
            now,
            ["at://a"],
            api_release_sha="origin-sha",
        )
        regenerated = _feed_snapshot(
            "session-1",
            now + timedelta(minutes=1),
            ["at://b"],
            api_release_sha="later-sha",
        )

        merged, _ = _merge_feed_snapshots(initial, regenerated)

        assert merged.api_release_sha == "origin-sha"

    def test_caps_session_at_item_limit(self):
        now = datetime.now(UTC)
        initial = _feed_snapshot(
            "session-1",
            now,
            [f"at://post/{i}" for i in range(MAX_FEED_SNAPSHOT_ITEMS)],
        )
        later = _feed_snapshot("session-1", now + timedelta(minutes=1), ["at://overflow"])

        merged, truncated = _merge_feed_snapshots(initial, later)

        assert len(merged.items) == MAX_FEED_SNAPSHOT_ITEMS
        assert "at://overflow" not in merged.items
        assert truncated is True

    @pytest.mark.asyncio
    async def test_creates_snapshot_in_transaction(self):
        now = datetime.now(UTC)
        doc = _feed_snapshot("session-1", now, ["at://a"])
        db, doc_ref = _mock_feed_activity_client()
        transaction = MagicMock()
        db.transaction.return_value = transaction
        doc_ref.get.return_value = _mock_doc_snapshot(False)

        with (
            patch(
                "app.lib.firestore_feed_snapshots.async_transactional", side_effect=lambda fn: fn
            ),
            patch(
                "app.lib.firestore_feed_snapshots.prune_feed_snapshots", new_callable=AsyncMock
            ) as prune,
        ):
            truncated = await merge_feed_snapshot(db, USER_DID, "session-1", doc)

        assert truncated is False
        doc_ref.get.assert_awaited_once_with(transaction=transaction)
        transaction.set.assert_called_once_with(doc_ref, doc.model_dump())
        prune.assert_awaited_once_with(db, USER_DID)

    @pytest.mark.asyncio
    async def test_extending_snapshot_does_not_prune_documents(self):
        now = datetime.now(UTC)
        existing = _feed_snapshot("session-1", now, ["at://a"])
        incoming = _feed_snapshot("session-1", now + timedelta(minutes=1), ["at://b"])
        db, doc_ref = _mock_feed_activity_client()
        transaction = MagicMock()
        db.transaction.return_value = transaction
        doc_ref.get.return_value = _mock_doc_snapshot(True, existing.model_dump())

        with (
            patch(
                "app.lib.firestore_feed_snapshots.async_transactional", side_effect=lambda fn: fn
            ),
            patch(
                "app.lib.firestore_feed_snapshots.prune_feed_snapshots", new_callable=AsyncMock
            ) as prune,
        ):
            truncated = await merge_feed_snapshot(db, USER_DID, "session-1", incoming)

        assert truncated is False
        prune.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_creation_can_skip_document_cap(self):
        doc = _feed_snapshot("session-1", datetime.now(UTC), ["at://a"])
        db, doc_ref = _mock_feed_activity_client()
        db.transaction.return_value = MagicMock()
        doc_ref.get.return_value = _mock_doc_snapshot(False)

        with (
            patch(
                "app.lib.firestore_feed_snapshots.async_transactional", side_effect=lambda fn: fn
            ),
            patch(
                "app.lib.firestore_feed_snapshots.prune_feed_snapshots", new_callable=AsyncMock
            ) as prune,
        ):
            await merge_feed_snapshot(
                db,
                USER_DID,
                "session-1",
                doc,
                enforce_document_cap=False,
            )

        prune.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_empty_first_batch_creates_observable_snapshot(self):
        doc = _feed_snapshot("session-1", datetime.now(UTC), [])
        db, doc_ref = _mock_feed_activity_client()
        transaction = MagicMock()
        db.transaction.return_value = transaction
        doc_ref.get.return_value = _mock_doc_snapshot(False)

        with (
            patch(
                "app.lib.firestore_feed_snapshots.async_transactional", side_effect=lambda fn: fn
            ),
            patch(
                "app.lib.firestore_feed_snapshots.prune_feed_snapshots", new_callable=AsyncMock
            ) as prune,
        ):
            assert await merge_feed_snapshot(db, USER_DID, "session-1", doc) is False

        transaction.set.assert_called_once_with(doc_ref, doc.model_dump())
        prune.assert_awaited_once_with(db, USER_DID)

    @pytest.mark.asyncio
    async def test_empty_later_batch_preserves_existing_posts(self):
        now = datetime.now(UTC)
        existing = _feed_snapshot("session-1", now, ["at://a"])
        incoming = _feed_snapshot("session-1", now + timedelta(minutes=1), [])
        db, doc_ref = _mock_feed_activity_client()
        transaction = MagicMock()
        db.transaction.return_value = transaction
        doc_ref.get.return_value = _mock_doc_snapshot(True, existing.model_dump())

        with patch(
            "app.lib.firestore_feed_snapshots.async_transactional", side_effect=lambda fn: fn
        ):
            assert await merge_feed_snapshot(db, USER_DID, "session-1", incoming) is False

        written = transaction.set.call_args.args[1]
        assert written["items"] == ["at://a"]


class TestPruneFeedSnapshots:
    @staticmethod
    def _client_with_overflow(snapshots):
        db = MagicMock()
        collection = MagicMock()
        query = MagicMock()
        query.stream.return_value = _async_iter(snapshots)
        collection.order_by.return_value.offset.return_value = query
        (db.collection.return_value.document.return_value.collection.return_value) = collection
        return db, collection

    @pytest.mark.asyncio
    async def test_keeps_newest_documents_when_no_overflow_exists(self):
        db, collection = self._client_with_overflow([])

        deleted = await prune_feed_snapshots(db, USER_DID)

        assert deleted == 0
        collection.order_by.return_value.offset.assert_called_once_with(MAX_FEED_SNAPSHOT_DOCUMENTS)
        db.batch.assert_not_called()

    @pytest.mark.asyncio
    async def test_deletes_overflow_oldest_first(self):
        oldest = MagicMock()
        middle = MagicMock()
        newest_overflow = MagicMock()
        db, _ = self._client_with_overflow([newest_overflow, middle, oldest])
        batch = MagicMock()
        batch.commit = AsyncMock()
        db.batch.return_value = batch

        deleted = await prune_feed_snapshots(db, USER_DID)

        assert deleted == 3
        assert [call.args[0] for call in batch.delete.call_args_list] == [
            oldest.reference,
            middle.reference,
            newest_overflow.reference,
        ]
        batch.commit.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_deletes_large_overflow_in_firestore_sized_batches(self):
        overflow = [MagicMock() for _ in range(FIRESTORE_WRITE_BATCH_LIMIT + 7)]
        db, _ = self._client_with_overflow(overflow)
        batches = [MagicMock(), MagicMock()]
        for batch in batches:
            batch.commit = AsyncMock()
        db.batch.side_effect = batches

        deleted = await prune_feed_snapshots(db, USER_DID)

        assert deleted == FIRESTORE_WRITE_BATCH_LIMIT + 7
        assert batches[0].delete.call_count == FIRESTORE_WRITE_BATCH_LIMIT
        assert batches[1].delete.call_count == 7
        batches[0].commit.assert_awaited_once()
        batches[1].commit.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_failure_is_non_fatal(self, caplog):
        db = MagicMock()
        collection = db.collection.return_value.document.return_value.collection.return_value
        collection.order_by.side_effect = RuntimeError("query failed")

        deleted = await prune_feed_snapshots(db, USER_DID)

        assert deleted == 0
        assert "Failed to prune feed snapshots" in caplog.text


class TestDeleteFeedSnapshot:
    @pytest.mark.asyncio
    async def test_deletes_snapshot_by_path(self):
        db, doc_ref = _mock_feed_activity_client()

        await delete_feed_snapshot(db, USER_DID, "session-1")

        db.collection.assert_called_with(USERS_COLLECTION)
        db.collection.return_value.document.return_value.collection.assert_called_with(
            FEED_SNAPSHOTS_COLLECTION
        )
        db.collection.return_value.document.return_value.collection.return_value.document.assert_called_with(
            "session-1"
        )
        doc_ref.delete.assert_awaited_once()
