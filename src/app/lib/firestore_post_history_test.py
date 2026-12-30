"""Tests for the seen- and discarded-post buckets."""

from __future__ import annotations

from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from google.cloud.firestore import ArrayUnion

from .firestore import USERS_COLLECTION, user_doc_id
from .firestore_post_history import (
    DISCARDED_POSTS_COLLECTION,
    LOAD_TEST_BUCKET_SUFFIX,
    SEEN_POSTS_COLLECTION,
    delete_most_recent_seen_bucket,
    get_recent_discarded_uris,
    get_recent_seen_uris,
    record_discarded_posts,
    record_seen_posts,
)

USER_DID = "did:plc:testuser123"


def _mock_seen_posts_write_client():
    """Mock the users/{did}/seen_posts/{bucket} document-write chain."""
    db = MagicMock()
    doc_ref = AsyncMock()
    seen_posts = db.collection.return_value.document.return_value.collection
    seen_posts.return_value.document.return_value = doc_ref
    return db, doc_ref


def _async_iter(items):
    async def _gen():
        for item in items:
            yield item

    return _gen()


def _mock_seen_posts_query_client(buckets):
    """Mock the seen_posts subcollection query chain; ``buckets`` stream out."""
    db = MagicMock()
    query = MagicMock()
    query.stream.return_value = _async_iter(buckets)
    seen_posts = db.collection.return_value.document.return_value.collection
    seen_posts.return_value.where.return_value = query
    return db, query


def _mock_bucket(doc_id: str, post_uris: list[str]) -> MagicMock:
    snap = MagicMock()
    snap.id = doc_id
    snap.to_dict.return_value = {"post_uris": post_uris}
    return snap


# ---------------------------------------------------------------------------
# record_seen_posts
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_delete_seen_bucket_targets_only_current_utc_day():
    db, doc_ref = _mock_seen_posts_write_client()
    now = datetime(2026, 10, 15, 1, 0, tzinfo=UTC)

    with patch("app.lib.firestore_post_history.datetime") as clock:
        clock.now.return_value = now
        await delete_most_recent_seen_bucket(db, USER_DID)

    clock.now.assert_called_once_with(UTC)
    db.collection.assert_called_once_with("users")
    db.collection.return_value.document.assert_called_once_with(user_doc_id(USER_DID))
    subcollection = db.collection.return_value.document.return_value.collection
    subcollection.assert_called_once_with("seen_posts")
    subcollection.return_value.document.assert_called_once_with("2026-10-15")
    doc_ref.delete.assert_awaited_once_with()


class TestRecordSeenPosts:
    @pytest.mark.asyncio
    async def test_writes_today_bucket_with_array_union_and_expiry(self):
        db, doc_ref = _mock_seen_posts_write_client()

        await record_seen_posts(db, USER_DID, ["at://post/1", "at://post/2"])

        # Subcollection is keyed under the user document.
        db.collection.assert_called_with(USERS_COLLECTION)
        db.collection.return_value.document.return_value.collection.assert_called_with(
            SEEN_POSTS_COLLECTION
        )
        # Bucket id is the current UTC date.
        bucket_id = datetime.now(UTC).strftime("%Y-%m-%d")
        db.collection.return_value.document.return_value.collection.return_value.document.assert_called_with(
            bucket_id
        )

        doc_ref.set.assert_called_once()
        written, kwargs = doc_ref.set.call_args
        payload = written[0]
        assert kwargs == {"merge": True}
        assert isinstance(payload["post_uris"], ArrayUnion)
        assert payload["post_uris"].values == ["at://post/1", "at://post/2"]
        assert payload["expires_at"] > datetime.now(UTC)

    @pytest.mark.asyncio
    async def test_noop_on_empty(self):
        db, doc_ref = _mock_seen_posts_write_client()

        await record_seen_posts(db, USER_DID, [])

        doc_ref.set.assert_not_called()

    @pytest.mark.asyncio
    async def test_load_test_writes_suffixed_bucket_with_marker(self):
        db, doc_ref = _mock_seen_posts_write_client()

        await record_seen_posts(db, USER_DID, ["at://post/1"], load_test=True)

        # Bucket id gets the load-test suffix; a separate doc from real seen posts.
        bucket_id = datetime.now(UTC).strftime("%Y-%m-%d") + LOAD_TEST_BUCKET_SUFFIX
        db.collection.return_value.document.return_value.collection.return_value.document.assert_called_with(
            bucket_id
        )
        payload = doc_ref.set.call_args[0][0]
        assert payload["load_test"] is True


# ---------------------------------------------------------------------------
# get_recent_seen_uris
# ---------------------------------------------------------------------------


class TestGetRecentSeenUris:
    @pytest.mark.asyncio
    async def test_unions_buckets_newest_first_and_dedups(self):
        buckets = [
            _mock_bucket("2026-06-01", ["at://a", "at://b"]),
            _mock_bucket("2026-06-02", ["at://b", "at://c"]),
        ]
        db, query = _mock_seen_posts_query_client(buckets)

        uris = await get_recent_seen_uris(db, USER_DID)

        # Newest bucket first, duplicate "at://b" collapsed.
        assert uris == ["at://b", "at://c", "at://a"]
        # Query filters on a future expiry.
        seen_posts = db.collection.return_value.document.return_value.collection
        where_args = seen_posts.return_value.where.call_args[0]
        assert where_args[0] == "expires_at"
        assert where_args[1] == ">"

    @pytest.mark.asyncio
    async def test_caps_at_max_uris(self):
        many = [f"at://post/{i}" for i in range(1500)]
        buckets = [_mock_bucket("2026-06-02", many)]
        db, _ = _mock_seen_posts_query_client(buckets)

        uris = await get_recent_seen_uris(db, USER_DID, max_uris=1000)

        assert len(uris) == 1000
        assert uris[0] == "at://post/0"
        assert uris[-1] == "at://post/999"

    @pytest.mark.asyncio
    async def test_reads_load_test_suffixed_buckets_too(self):
        """The exclusion read must pick up load-test buckets, so a load test
        exercises the same exclusion behaviour as production."""
        buckets = [
            _mock_bucket("2026-06-02", ["at://real"]),
            _mock_bucket("2026-06-02" + LOAD_TEST_BUCKET_SUFFIX, ["at://lt"]),
        ]
        db, _ = _mock_seen_posts_query_client(buckets)

        uris = await get_recent_seen_uris(db, USER_DID)

        assert set(uris) == {"at://real", "at://lt"}


# ---------------------------------------------------------------------------
# record_discarded_posts / get_recent_discarded_uris
# ---------------------------------------------------------------------------


class TestDiscardedPosts:
    """The discarded-posts bucket store mirrors seen posts under its own subcollection."""

    @pytest.mark.asyncio
    async def test_writes_today_bucket_under_discarded_collection(self):
        db, doc_ref = _mock_seen_posts_write_client()

        await record_discarded_posts(db, USER_DID, ["at://post/1", "at://post/2"])

        db.collection.assert_called_with(USERS_COLLECTION)
        db.collection.return_value.document.return_value.collection.assert_called_with(
            DISCARDED_POSTS_COLLECTION
        )
        bucket_id = datetime.now(UTC).strftime("%Y-%m-%d")
        db.collection.return_value.document.return_value.collection.return_value.document.assert_called_with(
            bucket_id
        )

        doc_ref.set.assert_called_once()
        written, kwargs = doc_ref.set.call_args
        payload = written[0]
        assert kwargs == {"merge": True}
        assert isinstance(payload["post_uris"], ArrayUnion)
        assert payload["post_uris"].values == ["at://post/1", "at://post/2"]
        assert payload["expires_at"] > datetime.now(UTC)

    @pytest.mark.asyncio
    async def test_noop_on_empty(self):
        db, doc_ref = _mock_seen_posts_write_client()

        await record_discarded_posts(db, USER_DID, [])

        doc_ref.set.assert_not_called()

    @pytest.mark.asyncio
    async def test_reads_buckets_newest_first_and_dedups(self):
        buckets = [
            _mock_bucket("2026-06-01", ["at://a", "at://b"]),
            _mock_bucket("2026-06-02", ["at://b", "at://c"]),
        ]
        db, _ = _mock_seen_posts_query_client(buckets)

        uris = await get_recent_discarded_uris(db, USER_DID)

        assert uris == ["at://b", "at://c", "at://a"]
        db.collection.return_value.document.return_value.collection.assert_called_with(
            DISCARDED_POSTS_COLLECTION
        )

    @pytest.mark.asyncio
    async def test_caps_at_max_uris(self):
        many = [f"at://post/{i}" for i in range(1500)]
        buckets = [_mock_bucket("2026-06-02", many)]
        db, _ = _mock_seen_posts_query_client(buckets)

        uris = await get_recent_discarded_uris(db, USER_DID, max_uris=1000)

        assert len(uris) == 1000
