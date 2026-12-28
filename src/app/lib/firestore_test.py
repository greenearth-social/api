"""Tests for Firestore helpers."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from typing import Literal
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from google.cloud.firestore import ArrayUnion

from ..documents import (
    FeedCacheDocument,
    FeedDebugDocument,
    FeedPreferencesDocument,
    FeedSnapshotDocument,
    GeneratorDiagnostic,
    InteractionDocument,
    PendingFeedChangeDocument,
    PipelineItemMeta,
    SourceWeightsDocument,
    StoredSlateDocument,
    UserDocument,
)
from ..lib.feed_preferences import resolve_feed_preferences
from ..lib.firestore import (
    DISCARDED_POSTS_COLLECTION,
    FEED_SNAPSHOTS_COLLECTION,
    FIRESTORE_WRITE_BATCH_LIMIT,
    INTERACTIONS_COLLECTION,
    LOAD_TEST_BUCKET_SUFFIX,
    MAX_FEED_SNAPSHOT_DOCUMENTS,
    MAX_FEED_SNAPSHOT_ITEMS,
    SEEN_POSTS_COLLECTION,
    SLATE_API_SLATES_COLLECTION,
    USERS_COLLECTION,
    StaleFeedPreviewError,
    _accepted_preview_diagnostics,
    _last_delivered_items,
    _merge_feed_snapshots,
    _post_seen_classification_update,
    accept_feed_preview,
    api_slate_doc_id,
    backfill_user_post_seen,
    claim_accepted_feed_slate,
    claim_api_preview,
    claim_seen_exemption,
    delete_feed_snapshot,
    get_api_slate,
    get_feed_activity,
    get_feed_debug,
    get_newer_feed_snapshot_uris,
    get_recent_discarded_uris,
    get_recent_feed_debug,
    get_recent_feed_snapshots,
    get_recent_seen_uris,
    get_user,
    get_user_by_username,
    init_firestore_client,
    mark_settings_visited,
    merge_feed_snapshot,
    patch_user_feed_preferences,
    prune_feed_snapshots,
    record_discarded_posts,
    record_interactions,
    record_seen_posts,
    record_user_post_seen,
    save_api_slate,
    set_user_debug_flag,
    stamp_feed_activity,
    upsert_feed_activity,
    upsert_user,
    user_doc_id,
    write_feed_debug,
)
from ..models import CandidateGenerateRequest, GeneratorSpec

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

USER_DID = "did:plc:testuser123"
USERNAME = "testuser.bsky.app"
FEED_NAME = "unranked-your-feed"


def test_accepted_empty_preview_retains_hydration_removal_reason():
    cache = FeedCacheDocument(
        items=["at://did:plc:author/app.bsky.feed.post/ranked"],
        expires_at=datetime.now(UTC) + timedelta(minutes=5),
        generator_diagnostics=[
            GeneratorDiagnostic(
                name="followed_users",
                weight=1.0,
                requested_count=30,
                returned_count=1,
                contributed_count=1,
            )
        ],
    )

    diagnostics = _accepted_preview_diagnostics(cache, [])

    assert diagnostics[0].status == "empty"
    assert diagnostics[0].reason == "hydration_removed_all"


def _mock_feed_activity_client():
    db = MagicMock()
    doc_ref = AsyncMock()
    feed_activity = db.collection.return_value.document.return_value.collection
    feed_activity.return_value.document.return_value = doc_ref
    return db, doc_ref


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


def _mock_firestore_client() -> tuple[MagicMock, MagicMock, AsyncMock]:
    """Create a mock AsyncClient with a single collection/document chain."""
    db = MagicMock()
    doc_ref = AsyncMock()
    collection_ref = MagicMock()
    collection_ref.document.return_value = doc_ref
    db.collection.return_value = collection_ref
    return db, collection_ref, doc_ref


# ---------------------------------------------------------------------------
# init_firestore_client
# ---------------------------------------------------------------------------


class TestInitFirestoreClient:
    @patch("app.lib.firestore.AsyncClient")
    def test_creates_client(self, MockAsyncClient, monkeypatch):
        monkeypatch.delenv("GE_FIRESTORE_EMULATOR_HOST", raising=False)
        monkeypatch.delenv("GE_FIRESTORE_PROJECT", raising=False)
        monkeypatch.setenv("PROJECT_ID", "test-project")

        init_firestore_client()

        MockAsyncClient.assert_called_once_with(project="test-project", database="(default)")

    @patch("app.lib.firestore.AsyncClient")
    def test_sets_emulator_host(self, MockAsyncClient, monkeypatch):
        monkeypatch.setenv("GE_FIRESTORE_EMULATOR_HOST", "localhost:8081")
        monkeypatch.delenv("GE_FIRESTORE_PROJECT", raising=False)
        monkeypatch.setenv("PROJECT_ID", "test-project")

        init_firestore_client()

        # Verify the standard env var was set for the SDK
        assert "FIRESTORE_EMULATOR_HOST" in __import__("os").environ

    @patch("app.lib.firestore.AsyncClient")
    def test_ge_project_env_takes_precedence(self, MockAsyncClient, monkeypatch):
        monkeypatch.setenv("GE_FIRESTORE_PROJECT", "ge-project")
        monkeypatch.setenv("PROJECT_ID", "other-project")

        init_firestore_client()

        MockAsyncClient.assert_called_once_with(project="ge-project", database="(default)")

    @patch("app.lib.firestore.AsyncClient")
    def test_ge_database_env_takes_precedence(self, MockAsyncClient, monkeypatch):
        monkeypatch.setenv("GE_FIRESTORE_PROJECT", "ge-project")
        monkeypatch.setenv("GE_FIRESTORE_DATABASE", "greenearth-stage")

        init_firestore_client()

        MockAsyncClient.assert_called_once_with(project="ge-project", database="greenearth-stage")

    @patch("app.lib.firestore.AsyncClient")
    def test_emulator_defaults_project_when_unset(self, MockAsyncClient, monkeypatch):
        monkeypatch.setenv("GE_FIRESTORE_EMULATOR_HOST", "localhost:8080")
        monkeypatch.delenv("GE_FIRESTORE_PROJECT", raising=False)
        monkeypatch.delenv("PROJECT_ID", raising=False)

        init_firestore_client()

        MockAsyncClient.assert_called_once_with(project="greenearth-471522", database="(default)")


# ---------------------------------------------------------------------------
# user_doc_id
# ---------------------------------------------------------------------------


class TestUserDocId:
    def test_strips_did_plc_prefix(self):
        assert user_doc_id("did:plc:testuser123") == "testuser123"

    def test_passes_through_other_methods(self):
        assert user_doc_id("did:web:example.com") == "did:web:example.com"

    @pytest.mark.asyncio
    async def test_user_doc_keyed_by_stripped_id(self):
        db, collection_ref, doc_ref = _mock_firestore_client()
        doc_ref.get.return_value = _mock_doc_snapshot(False)

        await get_user(db, "did:plc:testuser123")

        collection_ref.document.assert_called_with("testuser123")


# ---------------------------------------------------------------------------
# get_user
# ---------------------------------------------------------------------------


class TestGetUser:
    @pytest.mark.asyncio
    async def test_returns_user_when_exists(self):
        db, _, doc_ref = _mock_firestore_client()
        now = datetime.now(UTC)
        doc_ref.get.return_value = _mock_doc_snapshot(
            True,
            {
                "user_did": USER_DID,
                "username": USERNAME,
                "created_at": now,
                "updated_at": now,
                "last_seen_at": now,
            },
        )

        user = await get_user(db, USER_DID)

        assert user is not None
        assert user.user_did == USER_DID
        assert user.username == USERNAME
        assert user.created_at == now
        db.collection.assert_called_with(USERS_COLLECTION)

    @pytest.mark.asyncio
    async def test_returns_none_when_not_found(self):
        db, _, doc_ref = _mock_firestore_client()
        doc_ref.get.return_value = _mock_doc_snapshot(False)

        user = await get_user(db, USER_DID)

        assert user is None


# ---------------------------------------------------------------------------
# upsert_user
# ---------------------------------------------------------------------------


class TestUpsertUser:
    @pytest.mark.asyncio
    async def test_creates_new_user(self):
        db, _, doc_ref = _mock_firestore_client()
        doc_ref.get.return_value = _mock_doc_snapshot(False)

        user = await upsert_user(db, USER_DID, USERNAME)

        assert user.user_did == USER_DID
        assert user.username == USERNAME
        assert isinstance(user.created_at, datetime)
        assert isinstance(user.updated_at, datetime)
        doc_ref.set.assert_called_once()

        # Verify the data written
        written = doc_ref.set.call_args[0][0]
        assert written["user_did"] == USER_DID
        assert written["username"] == USERNAME
        assert "created_at" in written
        assert "updated_at" in written
        assert "last_seen_at" in written

    @pytest.mark.asyncio
    async def test_updates_existing_user(self):
        db, _, doc_ref = _mock_firestore_client()
        original_time = datetime(2026, 1, 1, tzinfo=UTC)
        doc_ref.get.return_value = _mock_doc_snapshot(
            True,
            {
                "user_did": USER_DID,
                "username": USERNAME,
                "created_at": original_time,
                "updated_at": original_time,
                "last_seen_at": original_time,
            },
        )

        user = await upsert_user(db, USER_DID, USERNAME)

        assert user.user_did == USER_DID
        assert user.username == USERNAME
        # created_at and updated_at should be preserved from original
        assert user.created_at == original_time
        assert user.updated_at == original_time
        # last_seen_at should be refreshed
        assert user.last_seen_at > original_time
        doc_ref.update.assert_called_once()
        update_fields = doc_ref.update.call_args[0][0]
        assert "username" not in update_fields
        doc_ref.set.assert_not_called()

    @pytest.mark.asyncio
    async def test_creates_user_without_a_resolved_handle(self):
        # Handle resolution is best-effort; the DID is the identity, so a
        # failed lookup must still produce a user document.
        db, _, doc_ref = _mock_firestore_client()
        doc_ref.get.return_value = _mock_doc_snapshot(False)

        user = await upsert_user(db, USER_DID, None)

        assert user.user_did == USER_DID
        assert user.username is None
        doc_ref.set.assert_called_once()

    @pytest.mark.asyncio
    async def test_unresolved_handle_does_not_erase_a_known_one(self):
        # A directory blip shouldn't wipe a handle we already resolved.
        db, _, doc_ref = _mock_firestore_client()
        original_time = datetime(2026, 1, 1, tzinfo=UTC)
        doc_ref.get.return_value = _mock_doc_snapshot(
            True,
            {
                "user_did": USER_DID,
                "username": USERNAME,
                "created_at": original_time,
                "updated_at": original_time,
                "last_seen_at": original_time,
            },
        )

        user = await upsert_user(db, USER_DID, None)

        assert user.username == USERNAME
        update_fields = doc_ref.update.call_args[0][0]
        assert "username" not in update_fields
        # last_seen_at is still refreshed: the visit did happen.
        assert user.last_seen_at > original_time

    @pytest.mark.asyncio
    async def test_updates_username_when_changed(self):
        db, _, doc_ref = _mock_firestore_client()
        original_time = datetime(2026, 1, 1, tzinfo=UTC)
        doc_ref.get.return_value = _mock_doc_snapshot(
            True,
            {
                "user_did": USER_DID,
                "username": "old-handle.bsky.app",
                "created_at": original_time,
                "updated_at": original_time,
                "last_seen_at": original_time,
            },
        )

        user = await upsert_user(db, USER_DID, USERNAME)

        assert user.user_did == USER_DID
        assert user.username == USERNAME
        assert user.created_at == original_time
        assert user.updated_at > original_time
        assert user.last_seen_at > original_time
        doc_ref.update.assert_called_once()
        update_fields = doc_ref.update.call_args[0][0]
        assert update_fields["username"] == USERNAME
        assert "updated_at" in update_fields

    @pytest.mark.asyncio
    async def test_load_test_new_user_is_tagged(self):
        db, _, doc_ref = _mock_firestore_client()
        doc_ref.get.return_value = _mock_doc_snapshot(False)

        user = await upsert_user(db, USER_DID, USERNAME, is_load_test=True)

        assert user.created_by_load_test is True
        written = doc_ref.set.call_args[0][0]
        assert written["created_by_load_test"] is True

    @pytest.mark.asyncio
    async def test_load_test_existing_user_is_left_untouched(self):
        db, _, doc_ref = _mock_firestore_client()
        original_time = datetime(2026, 1, 1, tzinfo=UTC)
        doc_ref.get.return_value = _mock_doc_snapshot(
            True,
            {
                "user_did": USER_DID,
                "username": USERNAME,
                "created_at": original_time,
                "updated_at": original_time,
                "last_seen_at": original_time,
            },
        )

        user = await upsert_user(db, USER_DID, USERNAME, is_load_test=True)

        # No write at all — a real user's activity must not be bumped by a test.
        doc_ref.update.assert_not_called()
        doc_ref.set.assert_not_called()
        assert user.last_seen_at == original_time

    @pytest.mark.asyncio
    async def test_real_request_clears_load_test_flag(self):
        db, _, doc_ref = _mock_firestore_client()
        original_time = datetime(2026, 1, 1, tzinfo=UTC)
        doc_ref.get.return_value = _mock_doc_snapshot(
            True,
            {
                "user_did": USER_DID,
                "username": USERNAME,
                "created_at": original_time,
                "updated_at": original_time,
                "last_seen_at": original_time,
                "created_by_load_test": True,
            },
        )

        user = await upsert_user(db, USER_DID, USERNAME)

        update_fields = doc_ref.update.call_args[0][0]
        assert update_fields["created_by_load_test"] is False
        # created_at reset to the first real visit.
        assert update_fields["created_at"] > original_time
        assert user.created_by_load_test is False

    @pytest.mark.asyncio
    async def test_real_request_on_unflagged_user_leaves_flag_alone(self):
        db, _, doc_ref = _mock_firestore_client()
        original_time = datetime(2026, 1, 1, tzinfo=UTC)
        doc_ref.get.return_value = _mock_doc_snapshot(
            True,
            {
                "user_did": USER_DID,
                "username": USERNAME,
                "created_at": original_time,
                "updated_at": original_time,
                "last_seen_at": original_time,
            },
        )

        await upsert_user(db, USER_DID, USERNAME)

        update_fields = doc_ref.update.call_args[0][0]
        assert "created_by_load_test" not in update_fields
        assert "created_at" not in update_fields


@pytest.mark.asyncio
@pytest.mark.parametrize("expired", [False, True])
async def test_settings_comparison_uses_latest_nonempty_delivered_session_for_feed(expired):
    now = datetime.now(UTC)
    db = MagicMock()
    snapshots = db.collection.return_value.document.return_value.collection.return_value
    query = snapshots.order_by.return_value.select.return_value
    docs = [
        _feed_snapshot("empty", now, []),
        _feed_snapshot("other", now, ["at://unrelated"]).model_copy(
            update={"feed_name": "best-of-friends"}
        ),
        _feed_snapshot(
            "last",
            now - timedelta(minutes=2),
            ["at://page-one", "at://page-two"],
            expires_at=now + timedelta(minutes=-1 if expired else 10),
        ),
        _feed_snapshot("earlier", now - timedelta(minutes=3), ["at://older"]),
    ]
    query.stream.return_value = _async_iter(
        [_mock_doc_snapshot(True, doc.model_dump()) for doc in docs]
    )
    items = await _last_delivered_items(db, USER_DID, "your-feed")
    assert items == ([] if expired else ["at://page-one", "at://page-two"])


@pytest.mark.asyncio
async def test_snapshot_lookup_failure_still_saves_controls_without_exempting_posts():
    db, _, ref = _mock_firestore_client()
    ref.get.return_value = _mock_doc_snapshot(True, {"user_did": USER_DID})
    ref.collection = MagicMock()
    snapshots = ref.collection.return_value
    query = snapshots.order_by.return_value.select.return_value
    query.stream.side_effect = RuntimeError("snapshots unavailable")

    with patch("app.lib.firestore.async_transactional", side_effect=lambda fn: fn):
        saved = await patch_user_feed_preferences(
            db, USER_DID, "your-feed", FeedPreferencesDocument(freshness=2)
        )

    assert saved.freshness == 2
    query.stream.assert_called_once()
    assert "pending_feed_changes" not in db.transaction.return_value.set.call_args.args[1]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("age", "eligible"),
    [
        (timedelta(minutes=29, seconds=59), True),
        (timedelta(minutes=30), False),
        (timedelta(hours=13), False),
    ],
)
async def test_only_one_load_can_claim_an_unexpired_settings_change(age, eligible):
    db, _, ref = _mock_firestore_client()
    now = datetime(2026, 12, 17, 12, tzinfo=UTC)
    pending = PendingFeedChangeDocument(
        changed_at=now - age,
        previous_preferences=FeedPreferencesDocument(freshness=2),
        items=["at://previous"],
    )
    user = UserDocument(
        user_did=USER_DID,
        pending_feed_changes={"your-feed": pending, "best-of-friends": pending},
    )
    current = resolve_feed_preferences(user, "your-feed")
    ref.get.side_effect = lambda **_: _mock_doc_snapshot(True, user.model_dump())
    transaction = db.transaction.return_value

    def apply_claim(target, updates, *, merge):
        assert target is ref and merge
        user.pending_feed_changes.update(updates["pending_feed_changes"])

    transaction.set.side_effect = apply_claim
    with (
        patch("app.lib.firestore.async_transactional", side_effect=lambda fn: fn),
        patch("app.lib.firestore.datetime", wraps=datetime) as clock,
    ):
        clock.now.return_value = now
        stale = current.model_copy(update={"freshness": 1})
        assert not await claim_seen_exemption(db, USER_DID, "your-feed", pending, stale)
        assert await claim_seen_exemption(db, USER_DID, "your-feed", pending, current) is eligible
        assert not await claim_seen_exemption(db, USER_DID, "your-feed", pending, current)

    transaction.set.assert_called_once()
    assert user.pending_feed_changes["your-feed"] is None
    assert user.pending_feed_changes["best-of-friends"] == pending


@pytest.mark.asyncio
async def test_patch_user_feed_preferences_materializes_in_transaction():
    db, _, doc_ref = _mock_firestore_client()
    transaction = MagicMock()
    db.transaction.return_value = transaction
    accepted_ref = MagicMock()
    doc_ref.collection = MagicMock()
    doc_ref.collection.return_value.document.return_value = accepted_ref
    doc_ref.get.return_value = _mock_doc_snapshot(
        True,
        {
            "user_did": USER_DID,
            "freshness": 4,
            "purpose": 0.65,
            "politics": 1.5,
            "feed_preferences": {"random": {"freshness": 1}},
        },
    )

    with patch("app.lib.firestore.async_transactional", side_effect=lambda fn: fn):
        updated = await patch_user_feed_preferences(
            db,
            USER_DID,
            "best-of-friends",
            FeedPreferencesDocument(freshness=2),
        )

    assert updated.model_dump(exclude_none=True) == {
        "freshness": 2,
        "purpose": 0.65,
        "politics": 1.5,
        "author_penalty": 0.7,
        "topic_penalty": 0.7,
    }
    doc_ref.get.assert_awaited_once_with(transaction=transaction)
    written = transaction.set.call_args.args[1]
    assert written["feed_preferences"] == {
        "best-of-friends": {
            "freshness": 2,
            "purpose": 0.65,
            "politics": 1.5,
            "author_penalty": 0.7,
            "topic_penalty": 0.7,
        }
    }
    assert written["created_by_load_test"] is False
    assert transaction.set.call_args.kwargs == {"merge": True}
    transaction.delete.assert_called_once_with(accepted_ref)


@pytest.mark.asyncio
@pytest.mark.parametrize("exists", [False, True], ids=["missing-user", "unchanged-preferences"])
async def test_patch_user_feed_preferences_always_applies_save_side_effects(exists):
    db, _, doc_ref = _mock_firestore_client()
    transaction = MagicMock()
    db.transaction.return_value = transaction
    accepted_ref = MagicMock()
    doc_ref.collection = MagicMock()
    doc_ref.collection.return_value.document.return_value = accepted_ref
    doc_ref.get.return_value = _mock_doc_snapshot(
        exists,
        {
            "user_did": USER_DID,
            "created_by_load_test": True,
            "feed_preferences": {"random": {"freshness": 2}},
        } if exists else None,
    )

    with patch("app.lib.firestore.async_transactional", side_effect=lambda fn: fn):
        updated = await patch_user_feed_preferences(
            db, USER_DID, "random", FeedPreferencesDocument(freshness=2)
        )

    assert updated.freshness == 2
    doc_ref.collection.assert_called_once_with("accepted_feed_slates")
    doc_ref.collection.return_value.document.assert_called_once_with("random")
    transaction.set.assert_called_once()
    written = transaction.set.call_args.args[1]
    assert written["user_did"] == USER_DID
    assert written["feed_preferences"] == {"random": {"freshness": 2}}
    assert written["created_by_load_test"] is False
    assert isinstance(written["updated_at"], datetime)
    assert transaction.set.call_args.kwargs == {"merge": True}
    transaction.delete.assert_called_once_with(accepted_ref)


@pytest.mark.asyncio
@pytest.mark.parametrize("cache_mode", ["preview", "accepted"])
async def test_accept_feed_preview_stages_cache_without_rewriting_preferences(
    cache_mode: Literal["preview", "accepted"],
):
    now = datetime.now(UTC)
    uri = "at://did:plc:author/app.bsky.feed.post/accepted"
    cached_items = [uri] if cache_mode == "accepted" else [uri, "at://filtered"]
    db = MagicMock()
    transaction = MagicMock()
    db.transaction.return_value = transaction
    users_collection = MagicMock()
    cache_collection = MagicMock()
    db.collection.side_effect = lambda name: (
        users_collection if name == USERS_COLLECTION else cache_collection
    )
    user_ref = MagicMock()
    cache_ref = MagicMock()
    accepted_ref = MagicMock()
    users_collection.document.return_value = user_ref
    cache_collection.document.return_value = cache_ref
    accepted_collection = MagicMock()
    accepted_collection.document.return_value = accepted_ref
    user_ref.collection.return_value = accepted_collection
    effective_preferences = FeedPreferencesDocument(
        source_weights=SourceWeightsDocument(
            following=0.3,
            network_likes=0.2,
            authors_topics=0.25,
            popular=0.25,
        ),
        freshness=2,
        politics=1.0,
        purpose=0.5,
        author_penalty=0.7,
        topic_penalty=0.7,
    )
    cache_ref.get = AsyncMock(
        return_value=_mock_doc_snapshot(
            True,
            FeedCacheDocument(
                items=cached_items,
                items_meta=[PipelineItemMeta(at_uri=item) for item in cached_items],
                user_did=USER_DID,
                feed_name="your-feed",
                generated_at=now,
                expires_at=now + timedelta(minutes=5),
                mode=cache_mode,
                preference_patch=FeedPreferencesDocument(freshness=2),
                effective_preferences=effective_preferences,
            ).model_dump(),
        )
    )
    user_ref.get = AsyncMock(
        return_value=_mock_doc_snapshot(
            True,
            {
                "user_did": USER_DID,
                "feed_preferences": {
                    "your-feed": effective_preferences.model_dump(exclude_none=True)
                },
            },
        )
    )

    with patch("app.lib.firestore.async_transactional", side_effect=lambda fn: fn):
        result = await accept_feed_preview(
            db,
            USER_DID,
            "your-feed",
            "preview-id",
            FeedPreferencesDocument(freshness=2),
            [uri],
            ttl_seconds=600,
        )

    assert result is not None
    updated, accepted_until = result
    assert updated.freshness == 2
    assert accepted_until is None
    cache_write = next(call for call in transaction.set.call_args_list if call.args[0] is cache_ref)
    assert cache_write.args[1]["mode"] == "accepted"
    assert cache_write.args[1]["items"] == [uri]
    pointer_write = next(
        call for call in transaction.set.call_args_list if call.args[0] is accepted_ref
    )
    assert pointer_write.args[1]["request_id"] == "preview-id"
    assert pointer_write.args[1]["slate"]["items"] == [uri]
    assert pointer_write.args[1]["slate"]["mode"] == "accepted"
    assert "expires_at" not in pointer_write.args[1]
    assert all(call.args[0] is not user_ref for call in transaction.set.call_args_list)
    transaction.delete.assert_not_called()

    if cache_mode == "accepted":
        transaction.reset_mock()
        with patch("app.lib.firestore.async_transactional", side_effect=lambda fn: fn):
            changed_order = await accept_feed_preview(
                db,
                USER_DID,
                "your-feed",
                "preview-id",
                FeedPreferencesDocument(freshness=2),
                [],
                ttl_seconds=600,
            )
        assert changed_order is None
        transaction.set.assert_not_called()


@pytest.mark.asyncio
async def test_accept_feed_preview_rejects_preferences_saved_after_generation():
    now = datetime.now(UTC)
    db = MagicMock()
    transaction = MagicMock()
    db.transaction.return_value = transaction
    users_collection = MagicMock()
    cache_collection = MagicMock()
    db.collection.side_effect = lambda name: (
        users_collection if name == USERS_COLLECTION else cache_collection
    )
    user_ref = MagicMock()
    cache_ref = MagicMock()
    users_collection.document.return_value = user_ref
    cache_collection.document.return_value = cache_ref
    user_ref.collection.return_value.document.return_value = MagicMock()
    cache_ref.get = AsyncMock(
        return_value=_mock_doc_snapshot(
            True,
            FeedCacheDocument(
                items=[],
                user_did=USER_DID,
                feed_name="your-feed",
                generated_at=now,
                expires_at=now + timedelta(minutes=5),
                mode="preview",
                preference_patch=FeedPreferencesDocument(freshness=2),
                effective_preferences=FeedPreferencesDocument(freshness=2),
            ).model_dump(),
        )
    )
    user_ref.get = AsyncMock(
        return_value=_mock_doc_snapshot(
            True,
            {"user_did": USER_DID, "feed_preferences": {"your-feed": {"freshness": 5}}},
        )
    )

    with (
        patch("app.lib.firestore.async_transactional", side_effect=lambda fn: fn),
        pytest.raises(StaleFeedPreviewError),
    ):
        await accept_feed_preview(
            db,
            USER_DID,
            "your-feed",
            "preview-id",
            FeedPreferencesDocument(freshness=2),
            [],
            ttl_seconds=600,
        )

    transaction.set.assert_not_called()


@pytest.mark.asyncio
async def test_claim_accepted_feed_slate_reuses_one_load_then_consumes_pointer():
    now = datetime.now(UTC)
    slate = FeedCacheDocument(
        items=["at://accepted/one", "at://accepted/two"],
        user_did=USER_DID,
        feed_name="your-feed",
        generated_at=now - timedelta(hours=1),
        expires_at=now - timedelta(minutes=30),
        mode="accepted",
    )
    db = MagicMock()
    transaction = MagicMock()
    db.transaction.return_value = transaction
    users_collection = MagicMock()
    cache_collection = MagicMock()
    db.collection.side_effect = lambda name: (
        users_collection if name == USERS_COLLECTION else cache_collection
    )
    user_ref = MagicMock()
    ref = MagicMock()
    cache_ref = MagicMock()
    users_collection.document.return_value = user_ref
    accepted_collection = MagicMock()
    user_ref.collection.return_value = accepted_collection
    accepted_collection.document.return_value = ref
    cache_collection.document.return_value = cache_ref
    ref.get = AsyncMock(
        side_effect=[
            _mock_doc_snapshot(
                True,
                {
                    "request_id": "accepted-id",
                    "slate": slate.model_dump(),
                },
            ),
            _mock_doc_snapshot(
                True,
                {
                    "request_id": "accepted-id",
                    "slate": slate.model_dump(),
                    "claimed_at": datetime.now(UTC),
                },
            ),
            _mock_doc_snapshot(
                True,
                {
                    "request_id": "accepted-id",
                    "slate": slate.model_dump(),
                    "claimed_at": datetime.now(UTC) - timedelta(seconds=6),
                },
            ),
        ]
    )

    with patch("app.lib.firestore.async_transactional", side_effect=lambda fn: fn):
        assert await claim_accepted_feed_slate(db, USER_DID, "your-feed") == "accepted-id"
        assert await claim_accepted_feed_slate(db, USER_DID, "your-feed") == "accepted-id"
        assert await claim_accepted_feed_slate(db, USER_DID, "your-feed") is None

    assert transaction.set.call_count == 2
    cache_write = next(call for call in transaction.set.call_args_list if call.args[0] is cache_ref)
    assert cache_write.args[1]["generated_at"] > now
    assert cache_write.args[1]["expires_at"] > now + timedelta(minutes=9)
    claim_write = next(call for call in transaction.set.call_args_list if call.args[0] is ref)
    assert "claimed_at" in claim_write.args[1]
    assert claim_write.kwargs == {"merge": True}
    transaction.delete.assert_called_once_with(ref)


@pytest.mark.asyncio
async def test_claim_accepted_feed_slate_supports_live_legacy_pointer():
    now = datetime.now(UTC)
    db = MagicMock()
    transaction = MagicMock()
    db.transaction.return_value = transaction
    users_collection = MagicMock()
    cache_collection = MagicMock()
    db.collection.side_effect = lambda name: (
        users_collection if name == USERS_COLLECTION else cache_collection
    )
    user_ref = MagicMock()
    accepted_ref = MagicMock()
    cache_ref = MagicMock()
    users_collection.document.return_value = user_ref
    accepted_collection = MagicMock()
    user_ref.collection.return_value = accepted_collection
    accepted_collection.document.return_value = accepted_ref
    cache_collection.document.return_value = cache_ref
    accepted_ref.get = AsyncMock(
        return_value=_mock_doc_snapshot(
            True,
            {"request_id": "legacy-id", "expires_at": now + timedelta(minutes=5)},
        )
    )
    cache_ref.get = AsyncMock(
        return_value=_mock_doc_snapshot(
            True,
            FeedCacheDocument(
                items=["at://legacy/one"],
                user_did=USER_DID,
                feed_name="your-feed",
                generated_at=now,
                expires_at=now + timedelta(minutes=5),
                mode="accepted",
            ).model_dump(),
        )
    )

    with patch("app.lib.firestore.async_transactional", side_effect=lambda fn: fn):
        result = await claim_accepted_feed_slate(db, USER_DID, "your-feed")

    assert result == "legacy-id"
    cache_ref.get.assert_awaited_once_with(transaction=transaction)
    assert any(call.args[0] is cache_ref for call in transaction.set.call_args_list)


# ---------------------------------------------------------------------------
# get_feed_activity
# ---------------------------------------------------------------------------


class TestGetFeedActivity:
    @pytest.mark.asyncio
    async def test_returns_doc_when_exists(self):
        db, doc_ref = _mock_feed_activity_client()
        now = datetime.now(UTC)
        doc_ref.get.return_value = _mock_doc_snapshot(
            True,
            {
                "feed_name": FEED_NAME,
                "first_seen_at": now,
                "last_seen_at": now,
            },
        )

        activity = await get_feed_activity(db, USER_DID, FEED_NAME)

        assert activity is not None
        assert activity.feed_name == FEED_NAME
        assert activity.first_seen_at == now
        assert activity.last_seen_at == now

    @pytest.mark.asyncio
    async def test_returns_none_when_not_found(self):
        db, doc_ref = _mock_feed_activity_client()
        doc_ref.get.return_value = _mock_doc_snapshot(False)

        activity = await get_feed_activity(db, USER_DID, FEED_NAME)

        assert activity is None


# ---------------------------------------------------------------------------
# upsert_feed_activity
# ---------------------------------------------------------------------------


class TestUpsertFeedActivity:
    @pytest.mark.asyncio
    async def test_creates_new_doc_on_first_visit(self):
        db, doc_ref = _mock_feed_activity_client()
        doc_ref.get.return_value = _mock_doc_snapshot(False)

        activity = (await upsert_feed_activity(db, USER_DID, FEED_NAME)).activity

        assert activity.feed_name == FEED_NAME
        assert isinstance(activity.first_seen_at, datetime)
        assert isinstance(activity.last_seen_at, datetime)
        doc_ref.set.assert_called_once()
        written = doc_ref.set.call_args[0][0]
        assert written["feed_name"] == FEED_NAME
        assert "first_seen_at" in written
        assert "last_seen_at" in written

    @pytest.mark.asyncio
    async def test_updates_only_last_seen_at_on_revisit(self):
        db, doc_ref = _mock_feed_activity_client()
        original_time = datetime(2026, 1, 1, tzinfo=UTC)
        doc_ref.get.return_value = _mock_doc_snapshot(
            True,
            {
                "feed_name": FEED_NAME,
                "first_seen_at": original_time,
                "last_seen_at": original_time,
            },
        )

        activity = (await upsert_feed_activity(db, USER_DID, FEED_NAME)).activity

        assert activity.last_seen_at > original_time
        doc_ref.update.assert_called_once()
        update_fields = doc_ref.update.call_args[0][0]
        assert "last_seen_at" in update_fields
        assert "first_seen_at" not in update_fields
        doc_ref.set.assert_not_called()

    @pytest.mark.asyncio
    async def test_does_not_overwrite_first_seen_at(self):
        db, doc_ref = _mock_feed_activity_client()
        original_time = datetime(2026, 1, 1, tzinfo=UTC)
        doc_ref.get.return_value = _mock_doc_snapshot(
            True,
            {
                "feed_name": FEED_NAME,
                "first_seen_at": original_time,
                "last_seen_at": original_time,
            },
        )

        activity = (await upsert_feed_activity(db, USER_DID, FEED_NAME)).activity

        assert activity.first_seen_at == original_time

    @pytest.mark.asyncio
    async def test_returns_previous_state_and_stamps_render_on_initial_load(self):
        db, doc_ref = _mock_feed_activity_client()
        rendered = datetime(2026, 1, 1, tzinfo=UTC)
        checked = datetime(2026, 1, 1, 0, 5, tzinfo=UTC)
        doc_ref.get.return_value = _mock_doc_snapshot(
            True,
            {
                "feed_name": FEED_NAME,
                "first_seen_at": rendered,
                "last_seen_at": rendered,
                "last_render_at": rendered,
                "last_check_at": checked,
            },
        )

        result = await upsert_feed_activity(db, USER_DID, FEED_NAME)

        assert result.previous is not None
        assert result.previous.last_render_at == rendered
        assert result.previous.last_check_at == checked
        assert result.activity.last_render_at is not None
        assert result.activity.last_render_at > rendered
        assert "last_render_at" in doc_ref.update.call_args[0][0]

    @pytest.mark.asyncio
    async def test_cursor_load_does_not_stamp_render(self):
        db, doc_ref = _mock_feed_activity_client()
        original_time = datetime(2026, 1, 1, tzinfo=UTC)
        doc_ref.get.return_value = _mock_doc_snapshot(
            True,
            {"feed_name": FEED_NAME, "first_seen_at": original_time, "last_seen_at": original_time},
        )

        await upsert_feed_activity(db, USER_DID, FEED_NAME, is_initial_load=False)

        assert "last_render_at" not in doc_ref.update.call_args[0][0]

    @pytest.mark.asyncio
    async def test_first_visit_has_no_previous_state(self):
        db, doc_ref = _mock_feed_activity_client()
        doc_ref.get.return_value = _mock_doc_snapshot(False)

        result = await upsert_feed_activity(db, USER_DID, FEED_NAME)

        assert result.previous is None
        assert result.activity.last_render_at is not None


class TestStampFeedActivity:
    @pytest.mark.asyncio
    async def test_merges_only_the_named_timestamp(self):
        db, doc_ref = _mock_feed_activity_client()

        await stamp_feed_activity(db, USER_DID, FEED_NAME, "last_check_at")

        doc_ref.get.assert_not_called()
        written, kwargs = doc_ref.set.call_args[0][0], doc_ref.set.call_args[1]
        assert kwargs == {"merge": True}
        assert set(written) == {"feed_name", "last_check_at"}
        assert isinstance(written["last_check_at"], datetime)


# ---------------------------------------------------------------------------
# record_interactions
# ---------------------------------------------------------------------------


def _interaction(n: int, *, score: float | None = None, author_did: str | None = None):
    return InteractionDocument(
        user_did=USER_DID,
        item_uri=f"at://post/{n}",
        event="interactionLike",
        feed_name=FEED_NAME,
        request_id="req-1",
        heavy_ranker_score=score,
        author_did=author_did,
    )


def _batching_db():
    """A client whose batches remember what they were given and when they committed."""
    db = MagicMock()
    collection_ref = MagicMock()
    db.collection.return_value = collection_ref
    collection_ref.document.side_effect = lambda: MagicMock(name="auto-id ref")
    batches: list[MagicMock] = []

    def new_batch():
        batch = MagicMock()
        batch.commit = AsyncMock()
        batches.append(batch)
        return batch

    db.batch.side_effect = new_batch
    return db, collection_ref, batches


def _written(batch: MagicMock) -> list[dict]:
    return [call.args[1] for call in batch.set.call_args_list]


class TestRecordInteractions:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("score", [0.0, 0.75, None])
    @pytest.mark.parametrize("author_did", ["did:plc:author", None])
    async def test_writes_auto_id_docs_to_interactions_collection(self, score, author_did):
        db, collection_ref, batches = _batching_db()

        await record_interactions(db, [_interaction(1, score=score, author_did=author_did)])

        db.collection.assert_called_once_with(INTERACTIONS_COLLECTION)
        (batch,) = batches
        batch.commit.assert_awaited_once()
        # A fresh auto-ID document, as ``add`` would make.
        collection_ref.document.assert_called_once_with()
        (written,) = _written(batch)
        assert written["user_did"] == USER_DID
        assert written["item_uri"] == "at://post/1"
        assert written["event"] == "interactionLike"
        assert written["feed_name"] == FEED_NAME
        assert written["request_id"] == "req-1"
        assert "created_at" in written
        assert written["author_did"] == author_did
        assert written["heavy_ranker_score"] == score
        assert "heavy_ranker_prediction" not in written

    @pytest.mark.asyncio
    async def test_a_large_report_is_one_commit_not_one_write_per_interaction(self):
        db, collection_ref, batches = _batching_db()

        await record_interactions(db, [_interaction(n) for n in range(110)])

        (batch,) = batches
        batch.commit.assert_awaited_once()
        assert [doc["item_uri"] for doc in _written(batch)] == [
            f"at://post/{n}" for n in range(110)
        ]
        # Each interaction is still its own document.
        assert collection_ref.document.call_count == 110
        refs = [call.args[0] for call in batch.set.call_args_list]
        assert len({id(ref) for ref in refs}) == 110

    @pytest.mark.asyncio
    async def test_more_than_a_batch_holds_is_split_across_commits(self):
        db, _, batches = _batching_db()

        await record_interactions(
            db, [_interaction(n) for n in range(FIRESTORE_WRITE_BATCH_LIMIT + 1)]
        )

        assert [len(_written(batch)) for batch in batches] == [FIRESTORE_WRITE_BATCH_LIMIT, 1]
        for batch in batches:
            batch.commit.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_nothing_to_write_makes_no_request(self):
        db, _, batches = _batching_db()

        await record_interactions(db, [])

        assert batches == []

    @pytest.mark.asyncio
    async def test_a_failed_commit_propagates(self):
        db, _, batches = _batching_db()
        failure = RuntimeError("firestore unavailable")
        db.batch.side_effect = None
        db.batch.return_value = MagicMock(commit=AsyncMock(side_effect=failure))

        with pytest.raises(RuntimeError) as error:
            await record_interactions(db, [_interaction(1)])

        assert error.value is failure


class TestPostSeenClassification:
    def test_first_seen_day_enables_precomputation_only(self):
        seen_at = datetime(2026, 9, 20, 10, 0, tzinfo=UTC)

        update = _post_seen_classification_update(None, {seen_at.date()}, last_seen_at=seen_at)

        assert update["precompute_artifacts"] is True
        assert update["presumed_pinned"] is False
        assert update["post_seen_days_utc"] == ["2026-09-20"]
        assert update["last_post_seen_at"] == seen_at

    def test_second_distinct_day_within_seven_days_marks_presumed_pinned(self):
        seen_at = datetime(2026, 9, 20, 10, 0, tzinfo=UTC)
        existing = {
            "precompute_artifacts": True,
            "post_seen_days_utc": ["2026-09-14"],
        }

        update = _post_seen_classification_update(
            existing,
            {seen_at.date()},
            last_seen_at=seen_at,
        )

        assert update["presumed_pinned"] is True
        assert update["post_seen_days_utc"] == ["2026-09-14", "2026-09-20"]

    def test_days_seven_apart_do_not_qualify_and_old_days_are_pruned(self):
        seen_at = datetime(2026, 9, 20, 10, 0, tzinfo=UTC)
        update = _post_seen_classification_update(
            {"post_seen_days_utc": ["2026-09-13"]},
            {seen_at.date()},
            last_seen_at=seen_at,
        )

        assert update["presumed_pinned"] is False
        assert update["post_seen_days_utc"] == ["2026-09-20"]

    def test_activity_before_a_tombstone_does_not_revive_the_account(self):
        gone_at = datetime(2026, 11, 12, 0, 10, tzinfo=UTC)
        seen_at = datetime(2026, 11, 1, 10, 0, tzinfo=UTC)

        update = _post_seen_classification_update(
            {"precompute_artifacts": False, "account_gone_at": gone_at},
            {seen_at.date()},
            last_seen_at=seen_at,
        )

        assert update["precompute_artifacts"] is False
        assert "account_gone_at" not in update
        assert update["post_seen_days_utc"] == ["2026-11-01"]

    def test_live_activity_after_a_tombstone_revives_the_account(self):
        gone_at = datetime(2026, 11, 12, 0, 10, tzinfo=UTC)
        seen_at = datetime(2026, 12, 1, 10, 0, tzinfo=UTC)

        update = _post_seen_classification_update(
            {"precompute_artifacts": False, "account_gone_at": gone_at},
            {seen_at.date()},
            last_seen_at=seen_at,
        )

        assert update["precompute_artifacts"] is True
        assert update["account_gone_at"] is None

    def test_backfill_detects_historical_window_while_retaining_only_recent_days(self):
        seen_at = datetime(2026, 9, 20, 10, 0, tzinfo=UTC)
        update = _post_seen_classification_update(
            {"presumed_pinned": False},
            {date(2026, 1, 1), date(2026, 1, 7), seen_at.date()},
            last_seen_at=seen_at,
        )

        assert update["presumed_pinned"] is True
        assert update["post_seen_days_utc"] == ["2026-09-20"]

    def test_true_flags_are_monotonic(self):
        seen_at = datetime(2026, 9, 20, 10, 0, tzinfo=UTC)
        update = _post_seen_classification_update(
            {"precompute_artifacts": True, "presumed_pinned": True},
            {seen_at.date()},
            last_seen_at=seen_at,
        )

        assert update["precompute_artifacts"] is True
        assert update["presumed_pinned"] is True

    def test_backfill_preserves_a_newer_live_window_and_timestamp(self):
        live_seen_at = datetime(2026, 9, 20, 10, 0, tzinfo=UTC)
        historical_seen_at = datetime(2026, 1, 7, 10, 0, tzinfo=UTC)
        update = _post_seen_classification_update(
            {
                "precompute_artifacts": True,
                "post_seen_days_utc": ["2026-09-20"],
                "last_post_seen_at": live_seen_at,
            },
            {date(2026, 1, 1), historical_seen_at.date()},
            last_seen_at=historical_seen_at,
        )

        assert update["presumed_pinned"] is True
        assert update["post_seen_days_utc"] == ["2026-09-20"]
        assert update["last_post_seen_at"] == live_seen_at

    def test_backfill_classification_is_idempotent(self):
        last_seen_at = datetime(2026, 9, 20, 10, 0, tzinfo=UTC)
        observed_days = {date(2026, 9, 19), date(2026, 9, 20)}
        first = _post_seen_classification_update(
            None,
            observed_days,
            last_seen_at=last_seen_at,
        )
        second = _post_seen_classification_update(
            first,
            observed_days,
            last_seen_at=last_seen_at,
        )

        for field in (
            "precompute_artifacts",
            "presumed_pinned",
            "post_seen_days_utc",
            "last_post_seen_at",
        ):
            assert second[field] == first[field]

    @pytest.mark.asyncio
    async def test_repeated_same_day_seen_avoids_a_transaction_write(self):
        seen_at = datetime(2026, 9, 20, 10, 0, tzinfo=UTC)
        db = MagicMock()
        ref = MagicMock()
        ref.get = AsyncMock(
            return_value=_mock_doc_snapshot(
                True,
                {
                    "precompute_artifacts": True,
                    "post_seen_days_utc": ["2026-09-20"],
                },
            )
        )
        db.collection.return_value.document.return_value = ref
        transaction = MagicMock()
        db.transaction.return_value = transaction

        with patch("app.lib.firestore.async_transactional", side_effect=lambda func: func):
            assert await record_user_post_seen(db, USER_DID, seen_at=seen_at) is False

        transaction.set.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("existing", "newly_pinned"),
        [
            ({}, False),
            ({"post_seen_days_utc": ["2026-09-19"]}, True),
            ({"presumed_pinned": True, "post_seen_days_utc": ["2026-09-19"]}, False),
        ],
    )
    async def test_record_post_seen_reports_only_the_pinning_transition(self, existing, newly_pinned):
        seen_at = datetime(2026, 9, 20, 10, 0, tzinfo=UTC)
        db = MagicMock()
        ref = db.collection.return_value.document.return_value
        ref.get = AsyncMock(return_value=_mock_doc_snapshot(True, existing))

        with patch("app.lib.firestore.async_transactional", side_effect=lambda func: func):
            assert await record_user_post_seen(db, USER_DID, seen_at=seen_at) is newly_pinned

        transaction = db.transaction.return_value
        expected_pinned = newly_pinned or existing.get("presumed_pinned", False)
        assert transaction.set.call_args.args[1]["presumed_pinned"] is expected_pinned

    @pytest.mark.asyncio
    async def test_backfill_transaction_merges_with_live_values(self):
        live_seen_at = datetime(2026, 9, 20, 10, 0, tzinfo=UTC)
        historical_seen_at = datetime(2026, 1, 7, 10, 0, tzinfo=UTC)
        db = MagicMock()
        ref = MagicMock()
        ref.get = AsyncMock(
            return_value=_mock_doc_snapshot(
                True,
                {
                    "precompute_artifacts": True,
                    "post_seen_days_utc": ["2026-09-20"],
                    "last_post_seen_at": live_seen_at,
                },
            )
        )
        db.collection.return_value.document.return_value = ref
        transaction = MagicMock()
        db.transaction.return_value = transaction

        with patch("app.lib.firestore.async_transactional", side_effect=lambda func: func):
            await backfill_user_post_seen(
                db,
                USER_DID,
                {date(2026, 1, 1), historical_seen_at.date()},
                last_seen_at=historical_seen_at,
            )

        written = transaction.set.call_args.args[1]
        assert written["precompute_artifacts"] is True
        assert written["presumed_pinned"] is True
        assert written["post_seen_days_utc"] == ["2026-09-20"]
        assert written["last_post_seen_at"] == live_seen_at


class TestSettingsVisit:
    @pytest.mark.asyncio
    async def test_existing_visit_is_idempotent(self):
        visited_at = datetime(2026, 9, 20, 10, 0, tzinfo=UTC)
        db = MagicMock()
        ref = MagicMock()
        ref.get = AsyncMock(
            return_value=_mock_doc_snapshot(True, {"settings_visited_at": visited_at})
        )
        db.collection.return_value.document.return_value = ref
        transaction = MagicMock()
        db.transaction.return_value = transaction

        with patch("app.lib.firestore.async_transactional", side_effect=lambda func: func):
            assert not await mark_settings_visited(
                db, USER_DID, visited_at=visited_at + timedelta(days=1)
            )

        transaction.set.assert_not_called()

    @pytest.mark.asyncio
    async def test_first_visit_records_the_authenticated_timestamp(self):
        visited_at = datetime(2026, 9, 20, 10, 0, tzinfo=UTC)
        db = MagicMock()
        ref = MagicMock()
        ref.get = AsyncMock(return_value=_mock_doc_snapshot(True, {"user_did": USER_DID}))
        db.collection.return_value.document.return_value = ref
        transaction = MagicMock()
        db.transaction.return_value = transaction

        with patch("app.lib.firestore.async_transactional", side_effect=lambda func: func):
            assert await mark_settings_visited(db, USER_DID, visited_at=visited_at)

        written = transaction.set.call_args.args[1]
        assert written["settings_visited_at"] == visited_at
        assert transaction.set.call_args.kwargs == {"merge": True}


# ---------------------------------------------------------------------------
# record_seen_posts
# ---------------------------------------------------------------------------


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


# ---------------------------------------------------------------------------
# Feed debug flag + records
# ---------------------------------------------------------------------------

REQUEST_ID = "req-abc123"


def _feed_debug_doc() -> FeedDebugDocument:
    now = datetime.now(UTC)
    return FeedDebugDocument(
        request_id=REQUEST_ID,
        user_did=USER_DID,
        username=USERNAME,
        feed_name=FEED_NAME,
        generate_request=CandidateGenerateRequest(
            generators=[GeneratorSpec(name="popularity", weight=1.0)],
            user_did=USER_DID,
            num_candidates=10,
            video_only=False,
            max_age_hours=168,
            infill=None,
        ),
        final_order=["at://p/1", "at://p/2"],
        generated_at=now,
        expires_at=now + timedelta(days=7),
    )


class TestGetUserByUsername:
    @pytest.mark.asyncio
    async def test_returns_first_match(self):
        now = datetime.now(UTC)
        snap = _mock_doc_snapshot(
            True,
            {
                "user_did": USER_DID,
                "username": USERNAME,
                "created_at": now,
                "updated_at": now,
                "last_seen_at": now,
            },
        )
        db = MagicMock()
        query = MagicMock()
        query.stream.return_value = _async_iter([snap])
        db.collection.return_value.where.return_value.limit.return_value = query

        user = await get_user_by_username(db, USERNAME)

        assert user is not None
        assert user.user_did == USER_DID
        db.collection.assert_called_with(USERS_COLLECTION)

    @pytest.mark.asyncio
    async def test_returns_none_when_missing(self):
        db = MagicMock()
        query = MagicMock()
        query.stream.return_value = _async_iter([])
        db.collection.return_value.where.return_value.limit.return_value = query

        assert await get_user_by_username(db, USERNAME) is None


class TestSetUserDebugFlag:
    @pytest.mark.asyncio
    async def test_updates_flag(self):
        db, _, doc_ref = _mock_firestore_client()
        doc_ref.get.return_value = _mock_doc_snapshot(True, {"user_did": USER_DID})

        await set_user_debug_flag(db, USER_DID, True)

        doc_ref.update.assert_called_once()
        written = doc_ref.update.call_args[0][0]
        assert written["debug_feeds"] is True
        assert "updated_at" in written

    @pytest.mark.asyncio
    async def test_raises_when_user_missing(self):
        db, _, doc_ref = _mock_firestore_client()
        doc_ref.get.return_value = _mock_doc_snapshot(False)

        with pytest.raises(ValueError):
            await set_user_debug_flag(db, USER_DID, True)


class TestWriteFeedDebug:
    @pytest.mark.asyncio
    async def test_writes_to_subcollection(self):
        db, doc_ref = _mock_feed_activity_client()

        await write_feed_debug(db, _feed_debug_doc())

        doc_ref.set.assert_called_once()
        written = doc_ref.set.call_args[0][0]
        assert written["request_id"] == REQUEST_ID
        assert written["final_order"] == ["at://p/1", "at://p/2"]


class TestGetRecentFeedDebug:
    @pytest.mark.asyncio
    async def test_returns_records(self):
        doc = _feed_debug_doc()
        snap = _mock_doc_snapshot(True, doc.model_dump())
        db = MagicMock()
        query = MagicMock()
        query.stream.return_value = _async_iter([snap])
        (
            db.collection.return_value.document.return_value.collection.return_value.order_by.return_value.limit.return_value
        ) = query

        docs = await get_recent_feed_debug(db, USER_DID, limit=5)

        assert len(docs) == 1
        assert docs[0].request_id == REQUEST_ID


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


class TestGetFeedDebug:
    @pytest.mark.asyncio
    async def test_returns_record(self):
        doc = _feed_debug_doc()
        db, doc_ref = _mock_feed_activity_client()
        doc_ref.get.return_value = _mock_doc_snapshot(True, doc.model_dump())

        result = await get_feed_debug(db, USER_DID, REQUEST_ID)

        assert result is not None
        assert result.request_id == REQUEST_ID

    @pytest.mark.asyncio
    async def test_returns_none_when_missing(self):
        db, doc_ref = _mock_feed_activity_client()
        doc_ref.get.return_value = _mock_doc_snapshot(False)

        assert await get_feed_debug(db, USER_DID, REQUEST_ID) is None


# ---------------------------------------------------------------------------
# get_newer_feed_snapshot_uris
# ---------------------------------------------------------------------------


class TestGetNewerFeedSnapshotUris:
    @pytest.mark.asyncio
    async def test_returns_uris_from_newer_snapshots(self):
        now = datetime.now(UTC)
        db = MagicMock()
        snap1 = _mock_doc_snapshot(True, {"items": ["at://a", "at://b"]})
        snap2 = _mock_doc_snapshot(True, {"items": ["at://c"]})
        query = MagicMock()
        query.stream.return_value = _async_iter([snap1, snap2])
        (
            db.collection.return_value.document.return_value.collection.return_value.where.return_value.where.return_value.order_by.return_value
        ) = query

        uris = await get_newer_feed_snapshot_uris(
            db, USER_DID, feed_name="your-feed", newer_than=now - timedelta(minutes=10)
        )

        assert uris == {"at://a", "at://b", "at://c"}

    @pytest.mark.asyncio
    async def test_returns_empty_when_no_newer_snapshots(self):
        now = datetime.now(UTC)
        db = MagicMock()
        query = MagicMock()
        query.stream.return_value = _async_iter([])
        (
            db.collection.return_value.document.return_value.collection.return_value.where.return_value.where.return_value.order_by.return_value
        ) = query

        uris = await get_newer_feed_snapshot_uris(
            db, USER_DID, feed_name="your-feed", newer_than=now
        )

        assert uris == set()

    @pytest.mark.asyncio
    async def test_allows_empty_items_lists(self):
        now = datetime.now(UTC)
        db = MagicMock()
        snap = _mock_doc_snapshot(True, {"items": []})
        query = MagicMock()
        query.stream.return_value = _async_iter([snap])
        (
            db.collection.return_value.document.return_value.collection.return_value.where.return_value.where.return_value.order_by.return_value
        ) = query

        uris = await get_newer_feed_snapshot_uris(
            db, USER_DID, feed_name="your-feed", newer_than=now - timedelta(minutes=1)
        )

        assert uris == set()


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
            patch("app.lib.firestore.async_transactional", side_effect=lambda fn: fn),
            patch("app.lib.firestore.prune_feed_snapshots", new_callable=AsyncMock) as prune,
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
            patch("app.lib.firestore.async_transactional", side_effect=lambda fn: fn),
            patch("app.lib.firestore.prune_feed_snapshots", new_callable=AsyncMock) as prune,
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
            patch("app.lib.firestore.async_transactional", side_effect=lambda fn: fn),
            patch("app.lib.firestore.prune_feed_snapshots", new_callable=AsyncMock) as prune,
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
            patch("app.lib.firestore.async_transactional", side_effect=lambda fn: fn),
            patch("app.lib.firestore.prune_feed_snapshots", new_callable=AsyncMock) as prune,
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

        with patch("app.lib.firestore.async_transactional", side_effect=lambda fn: fn):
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


# ---------------------------------------------------------------------------
# Slate API: last feed load and settings preview
# ---------------------------------------------------------------------------

API_KEY_ID = "key12345"
API_FEED = "partner-feed"


def _api_slate(**overrides) -> FeedCacheDocument:
    now = datetime.now(UTC)
    values = {
        "items": ["at://preview/one", "at://preview/two"],
        "user_did": USER_DID,
        "feed_name": API_FEED,
        "generated_at": now - timedelta(minutes=3),
        "expires_at": now - timedelta(minutes=1),
        "mode": "preview",
        "api_key_id": API_KEY_ID,
        "served_from": "generated",
        "preference_fingerprint": "fp-1",
    }
    values.update(overrides)
    return FeedCacheDocument(**values)


def _stored(slate: FeedCacheDocument | None = None, **overrides) -> dict:
    doc = StoredSlateDocument(
        request_id="rid-1",
        settings_fingerprint="fp-1",
        slate=slate or _api_slate(),
        stored_at=datetime.now(UTC),
    ).model_dump()
    doc.update(overrides)
    return doc


def _api_slate_db(*snapshots):
    """A db whose stored-slate document returns *snapshots* on successive reads."""
    db = MagicMock()
    transaction = MagicMock()
    db.transaction.return_value = transaction
    users_collection = MagicMock()
    cache_collection = MagicMock()
    db.collection.side_effect = lambda name: (
        users_collection if name == USERS_COLLECTION else cache_collection
    )
    user_ref = MagicMock()
    users_collection.document.return_value = user_ref
    slates_collection = MagicMock()
    user_ref.collection.return_value = slates_collection
    ref = MagicMock()
    slates_collection.document.return_value = ref
    cache_ref = MagicMock()
    cache_collection.document.return_value = cache_ref
    ref.get = AsyncMock(side_effect=list(snapshots))
    ref.set = AsyncMock()
    ref.delete = AsyncMock()
    return db, transaction, user_ref, slates_collection, ref, cache_ref


async def _claim(db, fingerprint="fp-1"):
    return await claim_api_preview(
        db,
        USER_DID,
        api_key_id=API_KEY_ID,
        feed_name=API_FEED,
        settings_fingerprint=fingerprint,
    )


def test_api_slate_doc_ids_are_per_key_feed_and_kind():
    assert api_slate_doc_id(API_KEY_ID, "your-feed", "last_load") == "key12345:your-feed:last_load"
    assert api_slate_doc_id(API_KEY_ID, "your-feed", "preview") == "key12345:your-feed:preview"


@pytest.mark.asyncio
async def test_save_and_get_api_slate_round_trip():
    db, _, user_ref, slates_collection, ref, _ = _api_slate_db()
    stored = StoredSlateDocument.model_validate(_stored())

    await save_api_slate(
        db, USER_DID, api_key_id=API_KEY_ID, feed_name=API_FEED, kind="last_load", stored=stored
    )

    user_ref.collection.assert_called_with(SLATE_API_SLATES_COLLECTION)
    slates_collection.document.assert_called_with("key12345:partner-feed:last_load")
    written = ref.set.await_args.args[0]
    assert "claimed_at" not in written

    ref.get = AsyncMock(return_value=_mock_doc_snapshot(True, written))
    got = await get_api_slate(
        db, USER_DID, api_key_id=API_KEY_ID, feed_name=API_FEED, kind="last_load"
    )
    assert got == stored


@pytest.mark.asyncio
async def test_get_api_slate_missing_or_unreadable_is_none():
    db, *_ = _api_slate_db(_mock_doc_snapshot(False), _mock_doc_snapshot(True, {"bad": 1}))
    for _ in range(2):
        assert (
            await get_api_slate(
                db, USER_DID, api_key_id=API_KEY_ID, feed_name=API_FEED, kind="preview"
            )
            is None
        )


@pytest.mark.asyncio
async def test_claim_api_preview_serves_once_with_grace_then_consumes():
    db, transaction, _, slates_collection, ref, cache_ref = _api_slate_db(
        _mock_doc_snapshot(True, _stored()),
        _mock_doc_snapshot(True, _stored(claimed_at=datetime.now(UTC))),
        _mock_doc_snapshot(True, _stored(claimed_at=datetime.now(UTC) - timedelta(seconds=6))),
    )
    now = datetime.now(UTC)

    with patch("app.lib.firestore.async_transactional", side_effect=lambda fn: fn):
        assert await _claim(db) == ("rid-1", "served")
        assert await _claim(db) == ("rid-1", "served")
        assert await _claim(db) == (None, "consumed")

    slates_collection.document.assert_called_with("key12345:partner-feed:preview")
    cache_write = next(c for c in transaction.set.call_args_list if c.args[0] is cache_ref)
    materialized = cache_write.args[1]
    assert materialized["mode"] == "api"
    assert materialized["served_from"] == "preview"
    assert materialized["api_key_id"] == API_KEY_ID
    assert materialized["items"] == ["at://preview/one", "at://preview/two"]
    assert materialized["expires_at"] > now + timedelta(minutes=9)
    claim_write = next(c for c in transaction.set.call_args_list if c.args[0] is ref)
    assert claim_write.kwargs == {"merge": True}
    transaction.delete.assert_called_once_with(ref)


@pytest.mark.asyncio
async def test_claim_api_preview_drops_preview_when_settings_differ():
    db, transaction, _, _, ref, _ = _api_slate_db(_mock_doc_snapshot(True, _stored()))

    with patch("app.lib.firestore.async_transactional", side_effect=lambda fn: fn):
        assert await _claim(db, fingerprint="fp-2") == (None, "settings_changed")

    transaction.set.assert_not_called()
    transaction.delete.assert_called_once_with(ref)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "overrides",
    [{"api_key_id": "otherkey"}, {"feed_name": "other-feed"}, {"user_did": "did:plc:other"}],
)
async def test_claim_api_preview_rejects_foreign_previews(overrides):
    db, transaction, _, _, ref, _ = _api_slate_db(
        _mock_doc_snapshot(True, _stored(_api_slate(**overrides)))
    )

    with patch("app.lib.firestore.async_transactional", side_effect=lambda fn: fn):
        assert await _claim(db) == (None, "invalid")

    transaction.set.assert_not_called()
    transaction.delete.assert_called_once_with(ref)


@pytest.mark.asyncio
async def test_claim_api_preview_with_no_preview():
    db, transaction, *_ = _api_slate_db(_mock_doc_snapshot(False))

    with patch("app.lib.firestore.async_transactional", side_effect=lambda fn: fn):
        assert await _claim(db) == (None, "none")

    transaction.set.assert_not_called()
    transaction.delete.assert_not_called()


# ---------------------------------------------------------------------------
# Presets (frontend#144): the key is stored as sent, reported only while it matches
# ---------------------------------------------------------------------------


def _preset_bundle(key: str = "calmer", **changes) -> FeedPreferencesDocument:
    from ..feed_presets import preset_definition

    definition = preset_definition("your-feed", key)
    assert definition is not None
    return definition.model_copy(update=changes)


def _preset_patch_db(stored_user: dict | None) -> tuple[MagicMock, MagicMock]:
    db, _, doc_ref = _mock_firestore_client()
    transaction = MagicMock()
    db.transaction.return_value = transaction
    doc_ref.collection = MagicMock()
    doc_ref.get.return_value = _mock_doc_snapshot(stored_user is not None, stored_user)
    return db, transaction


async def _patch_your_feed(db: MagicMock, patch_doc: FeedPreferencesDocument):
    with patch("app.lib.firestore.async_transactional", side_effect=lambda fn: fn):
        return await patch_user_feed_preferences(db, USER_DID, "your-feed", patch_doc)


def _written_your_feed(transaction: MagicMock) -> dict:
    transaction.set.assert_called_once()
    assert transaction.set.call_args.kwargs == {"merge": True}
    return transaction.set.call_args.args[1]["feed_preferences"]["your-feed"]


@pytest.mark.asyncio
async def test_patch_user_feed_preferences_stores_and_reports_a_matching_preset():
    db, transaction = _preset_patch_db({"user_did": USER_DID})

    updated = await _patch_your_feed(db, _preset_bundle(preset="calmer"))

    assert updated.preset == "calmer"
    assert _written_your_feed(transaction) == {
        **_preset_bundle().model_dump(exclude_none=True),
        "preset": "calmer",
    }


@pytest.mark.asyncio
async def test_patch_user_feed_preferences_stores_a_non_matching_preset_as_sent():
    db, transaction = _preset_patch_db({"user_did": USER_DID})

    updated = await _patch_your_feed(db, FeedPreferencesDocument(freshness=2, preset="calmer"))

    assert updated.preset is None
    assert _written_your_feed(transaction)["preset"] == "calmer"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "patch_doc",
    [FeedPreferencesDocument(freshness=3), FeedPreferencesDocument(freshness=3, preset=None)],
    ids=["missing", "null"],
)
async def test_patch_user_feed_preferences_clears_a_stored_preset_with_explicit_null(patch_doc):
    stored = {**_preset_bundle().model_dump(exclude_none=True), "preset": "calmer"}
    db, transaction = _preset_patch_db(
        {"user_did": USER_DID, "feed_preferences": {"your-feed": stored}}
    )

    updated = await _patch_your_feed(db, patch_doc)

    assert updated.preset is None
    written = _written_your_feed(transaction)
    assert "preset" in written and written["preset"] is None
    assert written["freshness"] == 3


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "stored_user",
    [
        None,
        {"user_did": USER_DID},
        {"user_did": USER_DID, "feed_preferences": {"your-feed": {"freshness": 2}}},
        {"user_did": USER_DID, "feed_preferences": {"your-feed": {"preset": None}}},
    ],
    ids=["missing-user", "no-saved-feed", "never-picked", "already-cleared"],
)
async def test_patch_user_feed_preferences_writes_no_preset_field_without_a_stored_key(
    stored_user,
):
    db, transaction = _preset_patch_db(stored_user)

    updated = await _patch_your_feed(db, FeedPreferencesDocument(freshness=4))

    assert updated.preset is None
    assert "preset" not in _written_your_feed(transaction)


def _preset_accept_db(
    stored: FeedPreferencesDocument, effective: FeedPreferencesDocument
) -> tuple[MagicMock, MagicMock, MagicMock]:
    now = datetime.now(UTC)
    db = MagicMock()
    transaction = MagicMock()
    db.transaction.return_value = transaction
    users_collection = MagicMock()
    cache_collection = MagicMock()
    db.collection.side_effect = lambda name: (
        users_collection if name == USERS_COLLECTION else cache_collection
    )
    user_ref = MagicMock()
    cache_ref = MagicMock()
    users_collection.document.return_value = user_ref
    cache_collection.document.return_value = cache_ref
    user_ref.collection.return_value.document.return_value = MagicMock()
    cache_ref.get = AsyncMock(
        return_value=_mock_doc_snapshot(
            True,
            FeedCacheDocument(
                items=[],
                user_did=USER_DID,
                feed_name="your-feed",
                generated_at=now,
                expires_at=now + timedelta(minutes=5),
                mode="preview",
                preference_patch=FeedPreferencesDocument(freshness=2),
                effective_preferences=effective,
            ).model_dump(),
        )
    )
    user_ref.get = AsyncMock(
        return_value=_mock_doc_snapshot(
            True,
            {
                "user_did": USER_DID,
                "feed_preferences": {"your-feed": stored.model_dump(exclude_none=True)},
            },
        )
    )
    return db, transaction, user_ref


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("saved", "expected"),
    [(_preset_bundle(), "calmer"), (_preset_bundle(freshness=5), None)],
    ids=["still-matches", "changed-since"],
)
async def test_accept_feed_preview_reports_the_stored_preset_without_writing_it(saved, expected):
    db, transaction, user_ref = _preset_accept_db(
        saved.model_copy(update={"preset": "calmer"}), saved
    )

    with patch("app.lib.firestore.async_transactional", side_effect=lambda fn: fn):
        result = await accept_feed_preview(
            db,
            USER_DID,
            "your-feed",
            "preview-id",
            FeedPreferencesDocument(freshness=2),
            [],
            ttl_seconds=600,
        )

    assert result is not None
    preferences, _ = result
    assert preferences.preset == expected
    assert preferences.model_dump(exclude={"preset"}) == saved.model_dump(exclude={"preset"})
    assert transaction.set.call_count == 2
    assert all(call.args[0] is not user_ref for call in transaction.set.call_args_list)
    transaction.delete.assert_not_called()
