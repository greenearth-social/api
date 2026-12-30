"""Tests for saving feed settings and accepting settings previews."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Literal
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from ..documents import (
    FeedCacheDocument,
    FeedPreferencesDocument,
    GeneratorDiagnostic,
    PipelineItemMeta,
    SourceWeightsDocument,
)
from .firestore import USERS_COLLECTION
from .firestore_feed_settings import (
    StaleFeedPreviewError,
    _accepted_preview_diagnostics,
    accept_feed_preview,
    claim_accepted_feed_slate,
    patch_user_feed_preferences,
)

USER_DID = "did:plc:testuser123"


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


def _mock_doc_snapshot(exists: bool, data: dict | None = None) -> MagicMock:
    """Create a fake Firestore document snapshot."""
    snap = MagicMock()
    snap.exists = exists
    snap.to_dict.return_value = data
    return snap


def _mock_firestore_client() -> tuple[MagicMock, MagicMock, AsyncMock]:
    """Create a mock AsyncClient with a single collection/document chain."""
    db = MagicMock()
    doc_ref = AsyncMock()
    collection_ref = MagicMock()
    collection_ref.document.return_value = doc_ref
    db.collection.return_value = collection_ref
    return db, collection_ref, doc_ref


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

    with patch("app.lib.firestore_feed_settings.async_transactional", side_effect=lambda fn: fn):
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
        }
        if exists
        else None,
    )

    with patch("app.lib.firestore_feed_settings.async_transactional", side_effect=lambda fn: fn):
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

    with patch("app.lib.firestore_feed_settings.async_transactional", side_effect=lambda fn: fn):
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
        with patch(
            "app.lib.firestore_feed_settings.async_transactional", side_effect=lambda fn: fn
        ):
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
        patch("app.lib.firestore_feed_settings.async_transactional", side_effect=lambda fn: fn),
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

    with patch("app.lib.firestore_feed_settings.async_transactional", side_effect=lambda fn: fn):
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

    with patch("app.lib.firestore_feed_settings.async_transactional", side_effect=lambda fn: fn):
        result = await claim_accepted_feed_slate(db, USER_DID, "your-feed")

    assert result == "legacy-id"
    cache_ref.get.assert_awaited_once_with(transaction=transaction)
    assert any(call.args[0] is cache_ref for call in transaction.set.call_args_list)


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
    with patch("app.lib.firestore_feed_settings.async_transactional", side_effect=lambda fn: fn):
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

    with patch("app.lib.firestore_feed_settings.async_transactional", side_effect=lambda fn: fn):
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
