"""Tests for FirestoreUserHistoryCache: stored documents, refresh leases and the stale mark."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock

import pytest

from . import user_history_cache as user_history_module
from .elasticsearch import DEFAULT_LIKED_POSTS_LIMIT
from .embeddings import MINILM_L12_EMBEDDING_DIM, MINILM_L12_EMBEDDING_KEY, encode_float32_b64
from .user_history_cache import (
    USER_HISTORY_CACHE_COLLECTION,
    USER_HISTORY_CACHE_LEASE_SEC,
    USER_HISTORY_CACHE_RETENTION_SEC,
    USER_HISTORY_CACHE_RETRY_COOLDOWN_SEC,
    USER_HISTORY_CACHE_VERSION,
    USER_HISTORY_EXPLORE_REFRESH_SEC,
    USER_HISTORY_MODEL_LIMIT,
    USER_HISTORY_NORMAL_MAX_SERVING_AGE_SEC,
    USER_HISTORY_NORMAL_REFRESH_SEC,
    FirestoreUserHistoryCache,
    UserHistory,
    UserHistoryItem,
    _user_history_cache_key,
    set_user_history_cache,
    user_history_policy_scope,
)

VALID_EMBEDDING = [1.0, 2.0, *([0.0] * (MINILM_L12_EMBEDDING_DIM - 2))]


def _overfetched_history() -> UserHistory:
    return UserHistory(items=[
        UserHistoryItem(
            at_uri=f"at://liked/{index}",
            liked_at=(datetime(2026, 1, 2, tzinfo=UTC) - timedelta(seconds=index)).isoformat(),
            embedding=VALID_EMBEDDING if index >= 8 else None,
            author_did=f"did:plc:author{index}" if index >= 8 else "",
            like_count=index if index >= 8 else 0,
        )
        for index in range(80)
    ], raw_like_count=80)


@pytest.fixture(autouse=True)
def clear_shared_cache():
    set_user_history_cache(None)
    yield
    set_user_history_cache(None)


@pytest.fixture
def history_clock(monkeypatch):
    class ClockMeta(type):
        def __instancecheck__(cls, instance):
            return isinstance(instance, datetime)

    class Clock(datetime, metaclass=ClockMeta):
        current = datetime(2026, 11, 13, tzinfo=UTC)

        @classmethod
        def now(cls, tz=None):
            if tz is not None:
                return cls.current.astimezone(tz)
            return cls.current.replace(tzinfo=None)

    monkeypatch.setattr(user_history_module, "datetime", Clock)
    return Clock


def _mock_firestore_client() -> tuple[MagicMock, MagicMock, AsyncMock]:
    db = MagicMock()
    doc_ref = AsyncMock()
    collection_ref = MagicMock()
    collection_ref.document.return_value = doc_ref
    db.collection.return_value = collection_ref
    return db, collection_ref, doc_ref


def _cached_document(
    *,
    user_did: str = "did:plc:user1",
    fetched_at: datetime | None = None,
    expires_at: datetime | None = None,
    refresh_started_at: datetime | None = None,
    refresh_failed_at: datetime | None = None,
) -> dict:
    # Default to the legacy 30-minute retention to exercise existing documents.
    fetched_at = fetched_at or datetime.now(UTC)
    return {
        "schema_version": USER_HISTORY_CACHE_VERSION,
        "user_did": user_did,
        "history_limit": USER_HISTORY_MODEL_LIMIT,
        "fetch_limit": DEFAULT_LIKED_POSTS_LIMIT,
        "raw_like_count": 2,
        "embedding_key": MINILM_L12_EMBEDDING_KEY,
        "fetched_at": fetched_at,
        "expires_at": expires_at or fetched_at + timedelta(minutes=30),
        "refresh_started_at": refresh_started_at,
        "refresh_failed_at": refresh_failed_at,
        "items": [
            {
                "at_uri": "at://liked/a",
                "liked_at": "2026-01-01T00:00:00+00:00",
                "embedding_b64": encode_float32_b64(VALID_EMBEDDING),
                "author_did": "did:plc:author",
                "like_count": 7,
            },
        ],
    }


@pytest.mark.asyncio
async def test_firestore_cache_hit_decodes_history():
    db, collection_ref, doc_ref = _mock_firestore_client()
    snapshot = MagicMock(exists=True)
    snapshot.to_dict.return_value = _cached_document()
    doc_ref.get.return_value = snapshot

    entry = await FirestoreUserHistoryCache(db).retrieve("did:plc:user1")

    db.collection.assert_called_once_with(USER_HISTORY_CACHE_COLLECTION)
    collection_ref.document.assert_called_once_with(_user_history_cache_key("did:plc:user1"))
    assert entry is not None
    assert entry.history == UserHistory(
        items=[
            UserHistoryItem(
                at_uri="at://liked/a",
                liked_at="2026-01-01T00:00:00+00:00",
                embedding=VALID_EMBEDDING,
                author_did="did:plc:author",
                like_count=7,
            ),
        ],
        raw_like_count=2,
    )
    assert entry.age_seconds() < 1


@pytest.mark.asyncio
async def test_firestore_cache_returns_normal_stale_entry_before_stored_expiration():
    db, _collection_ref, doc_ref = _mock_firestore_client()
    fetched_at = datetime.now(UTC) - timedelta(seconds=USER_HISTORY_NORMAL_REFRESH_SEC + 1)
    snapshot = MagicMock(exists=True)
    snapshot.to_dict.return_value = _cached_document(fetched_at=fetched_at)
    doc_ref.get.return_value = snapshot

    entry = await FirestoreUserHistoryCache(db).retrieve("did:plc:user1")

    assert entry is not None
    assert USER_HISTORY_NORMAL_REFRESH_SEC < entry.age_seconds()
    assert entry.age_seconds() < USER_HISTORY_NORMAL_MAX_SERVING_AGE_SEC


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mutate",
    [
        lambda data: data.update(schema_version=1),
        lambda data: data.update(schema_version=USER_HISTORY_CACHE_VERSION + 1),
        lambda data: data.update(user_did="did:plc:someone-else"),
        lambda data: data.update(history_limit=USER_HISTORY_MODEL_LIMIT + 1),
        lambda data: data.update(fetch_limit=64),
        lambda data: data.update(fetch_limit=128),
        lambda data: data.update(raw_like_count=-1),
        lambda data: data.update(embedding_key="different-embedding"),
        lambda data: data.update(expires_at=datetime.now(UTC) - timedelta(seconds=1)),
        lambda data: data.pop("items"),
        lambda data: data["items"][0].update(embedding_b64="not-base64!"),
        lambda data: data["items"][0].update(embedding_b64="!!!!"),
        lambda data: data["items"][0].update(
            embedding_b64=(
                data["items"][0]["embedding_b64"][:8] + "!" + data["items"][0]["embedding_b64"][8:]
            )
        ),
        lambda data: data["items"][0].update(embedding_b64=encode_float32_b64([1.0, 2.0])),
        lambda data: data["items"][0].update(
            embedding_b64=encode_float32_b64(
                [float("nan"), *([0.0] * (MINILM_L12_EMBEDDING_DIM - 1))]
            )
        ),
        lambda data: data["items"][0].update(liked_at="2026-01-01T00:00:00"),
        lambda data: data.update(items=[data["items"][0]] * (USER_HISTORY_MODEL_LIMIT + 1)),
    ],
)
async def test_firestore_cache_rejects_incompatible_expired_or_malformed_documents(
    mutate,
):
    db, _collection_ref, doc_ref = _mock_firestore_client()
    data = _cached_document()
    mutate(data)
    snapshot = MagicMock(exists=True)
    snapshot.to_dict.return_value = data
    doc_ref.get.return_value = snapshot

    assert await FirestoreUserHistoryCache(db).retrieve("did:plc:user1") is None


@pytest.mark.asyncio
@pytest.mark.parametrize("schema_version", [1, USER_HISTORY_CACHE_VERSION + 1])
async def test_firestore_cache_skips_incompatible_schema_without_warning(schema_version, caplog):
    db, _collection_ref, doc_ref = _mock_firestore_client()
    data = _cached_document()
    data["schema_version"] = schema_version
    # Version 1 predates these required fields; other versions may also differ.
    data.pop("fetch_limit")
    data.pop("raw_like_count")
    snapshot = MagicMock(exists=True)
    snapshot.to_dict.return_value = data
    doc_ref.get.return_value = snapshot

    assert await FirestoreUserHistoryCache(db).retrieve("did:plc:user1") is None
    assert "Invalid user-history cache document" not in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize("missing_field", ["fetch_limit", "raw_like_count"])
async def test_firestore_cache_warns_for_missing_current_schema_field(missing_field, caplog):
    db, _collection_ref, doc_ref = _mock_firestore_client()
    data = _cached_document()
    data.pop(missing_field)
    snapshot = MagicMock(exists=True)
    snapshot.to_dict.return_value = data
    doc_ref.get.return_value = snapshot

    assert await FirestoreUserHistoryCache(db).retrieve("did:plc:user1") is None
    assert "Invalid user-history cache document" in caplog.text


@pytest.mark.asyncio
async def test_firestore_cache_miss_for_missing_document():
    db, _collection_ref, doc_ref = _mock_firestore_client()
    doc_ref.get.return_value = MagicMock(exists=False)

    assert await FirestoreUserHistoryCache(db).retrieve("did:plc:user1") is None


@pytest.mark.asyncio
@pytest.mark.parametrize("release_sha", [None, "abc1234"])
@pytest.mark.parametrize("policy", ["normal", "explore"])
async def test_firestore_cache_stores_embeddings_with_policy_independent_retention(
    monkeypatch,
    release_sha,
    policy,
):
    db, _collection_ref, doc_ref = _mock_firestore_client()
    before = datetime.now(UTC)
    monkeypatch.setattr(user_history_module, "api_release_sha", lambda: release_sha)
    # Serving thresholds can change without changing shared storage retention.
    monkeypatch.setattr(user_history_module, "USER_HISTORY_NORMAL_MAX_SERVING_AGE_SEC", 3_600)
    monkeypatch.setattr(
        user_history_module, "USER_HISTORY_EXPLORE_MAX_SERVING_AGE_SEC", 20 * 86_400
    )

    with user_history_policy_scope(policy):
        await FirestoreUserHistoryCache(db).store(
            "did:plc:user1",
            UserHistory(
                items=[
                    UserHistoryItem(
                        at_uri="at://liked/a",
                        liked_at="2026-01-01T00:00:00+00:00",
                        embedding=VALID_EMBEDDING,
                        author_did="did:plc:author",
                        like_count=7,
                    )
                ],
                raw_like_count=1,
            ),
        )
    after = datetime.now(UTC)

    stored = doc_ref.set.await_args.args[0]
    assert stored["schema_version"] == USER_HISTORY_CACHE_VERSION
    assert stored["user_did"] == "did:plc:user1"
    assert stored["items"][0]["embedding_b64"] == encode_float32_b64(VALID_EMBEDDING)
    assert before <= stored["fetched_at"] <= after
    assert stored["expires_at"] - stored["fetched_at"] == timedelta(
        seconds=USER_HISTORY_CACHE_RETENTION_SEC
    )
    assert stored["refresh_started_at"] is None
    assert stored["refresh_failed_at"] is None
    assert stored["api_release_sha"] == release_sha


@pytest.mark.asyncio
async def test_firestore_cache_roundtrip_stores_only_model_items_and_raw_count():
    db, _collection_ref, doc_ref = _mock_firestore_client()
    cache = FirestoreUserHistoryCache(db)
    # The loader has already selected the newest 64 usable likes before storage.
    history = UserHistory(items=_overfetched_history().items[8:72], raw_like_count=80)

    await cache.store("did:plc:user1", history)
    stored = doc_ref.set.await_args.args[0]
    assert stored["history_limit"] == 64
    assert stored["fetch_limit"] == 80
    assert stored["raw_like_count"] == 80
    assert len(stored["items"]) == 64
    assert all(item["embedding_b64"] is not None for item in stored["items"])
    snapshot = MagicMock(exists=True)
    snapshot.to_dict.return_value = stored
    doc_ref.get.return_value = snapshot

    entry = await cache.retrieve("did:plc:user1")

    assert entry is not None
    assert entry.history == history
    assert entry.history.liked_uris == [item.at_uri for item in history.items]
    assert entry.history.items_with_embeddings == history.items


@pytest.mark.asyncio
async def test_firestore_cache_roundtrip_preserves_count_when_no_likes_are_usable():
    db, _collection_ref, doc_ref = _mock_firestore_client()
    cache = FirestoreUserHistoryCache(db)
    history = UserHistory(items=[], raw_like_count=80)

    await cache.store("did:plc:user1", history)
    stored = doc_ref.set.await_args.args[0]
    assert stored["items"] == []
    assert stored["raw_like_count"] == 80
    snapshot = MagicMock(exists=True)
    snapshot.to_dict.return_value = stored
    doc_ref.get.return_value = snapshot

    entry = await cache.retrieve("did:plc:user1")

    assert entry is not None
    assert entry.history == history


def _install_direct_transaction(cache, transaction: MagicMock, monkeypatch) -> None:
    async def run(body):
        return await body(transaction)

    monkeypatch.setattr(cache, "_run_transaction", run)


@pytest.mark.asyncio
async def test_firestore_cache_claims_normal_stale_refresh_lease_transactionally(monkeypatch):
    db, _collection_ref, doc_ref = _mock_firestore_client()
    now = datetime.now(UTC)
    snapshot = MagicMock(exists=True)
    snapshot.to_dict.return_value = _cached_document(
        fetched_at=now - timedelta(seconds=USER_HISTORY_NORMAL_REFRESH_SEC + 1)
    )
    doc_ref.get.return_value = snapshot
    document = snapshot.to_dict.return_value
    original_expiry = document["expires_at"]
    original_items = list(document["items"])
    transaction = MagicMock()
    transaction.set.side_effect = lambda _ref, update, **_kwargs: document.update(update)
    cache = FirestoreUserHistoryCache(db)
    _install_direct_transaction(cache, transaction, monkeypatch)

    assert await cache.claim_refresh("did:plc:user1") is True

    doc_ref.get.assert_awaited_once_with(transaction=transaction)
    update = transaction.set.call_args.args[1]
    assert update.keys() == {"refresh_started_at"}
    assert datetime.now(UTC) - update["refresh_started_at"] < timedelta(seconds=1)
    assert transaction.set.call_args.kwargs == {"merge": True}
    assert document["expires_at"] == original_expiry
    assert document["items"] == original_items
    assert await cache.retrieve("did:plc:user1") is not None


@pytest.mark.asyncio
async def test_firestore_cache_reclaims_expired_lease_after_cooldown(monkeypatch):
    db, _collection_ref, doc_ref = _mock_firestore_client()
    now = datetime.now(UTC)
    snapshot = MagicMock(exists=True)
    snapshot.to_dict.return_value = _cached_document(
        fetched_at=now - timedelta(seconds=USER_HISTORY_NORMAL_REFRESH_SEC + 1),
        refresh_started_at=now - timedelta(seconds=USER_HISTORY_CACHE_LEASE_SEC + 1),
        refresh_failed_at=now - timedelta(seconds=USER_HISTORY_CACHE_RETRY_COOLDOWN_SEC + 1),
    )
    doc_ref.get.return_value = snapshot
    transaction = MagicMock()
    cache = FirestoreUserHistoryCache(db)
    _install_direct_transaction(cache, transaction, monkeypatch)

    assert await cache.claim_refresh("did:plc:user1") is True
    transaction.set.assert_called_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "reason",
    ["already refreshed", "live lease", "retry cooldown"],
)
async def test_firestore_cache_skips_refresh_claim(
    monkeypatch,
    reason,
):
    now = datetime.now(UTC)
    if reason == "already refreshed":
        document = _cached_document(fetched_at=now)
    elif reason == "live lease":
        document = _cached_document(
            fetched_at=now - timedelta(seconds=USER_HISTORY_NORMAL_REFRESH_SEC + 1),
            refresh_started_at=now - timedelta(seconds=1),
        )
    else:
        document = _cached_document(
            fetched_at=now - timedelta(seconds=USER_HISTORY_NORMAL_REFRESH_SEC + 1),
            refresh_failed_at=now - timedelta(seconds=1),
        )
    db, _collection_ref, doc_ref = _mock_firestore_client()
    snapshot = MagicMock(exists=True)
    snapshot.to_dict.return_value = document
    doc_ref.get.return_value = snapshot
    transaction = MagicMock()
    cache = FirestoreUserHistoryCache(db)
    _install_direct_transaction(cache, transaction, monkeypatch)

    assert await cache.claim_refresh("did:plc:user1") is False
    transaction.set.assert_not_called()


@pytest.mark.asyncio
async def test_firestore_cache_releases_failed_refresh_lease():
    db, _collection_ref, doc_ref = _mock_firestore_client()
    before = datetime.now(UTC)

    await FirestoreUserHistoryCache(db).release_refresh("did:plc:user1", failed=True)

    update = doc_ref.set.await_args.args[0]
    assert update["refresh_started_at"] is None
    assert before <= update["refresh_failed_at"] <= datetime.now(UTC)
    assert doc_ref.set.await_args.kwargs == {"merge": True}


@pytest.mark.asyncio
async def test_retained_history_reads_do_not_extend_expiration(history_clock):
    db, _collection_ref, doc_ref = _mock_firestore_client()
    cache = FirestoreUserHistoryCache(db)
    await cache.store("did:plc:user1", UserHistory([], raw_like_count=0))
    document = doc_ref.set.await_args.args[0]
    original_expiry = document["expires_at"]
    snapshot = MagicMock(exists=True)
    snapshot.to_dict.return_value = document
    doc_ref.get.return_value = snapshot
    doc_ref.set.reset_mock()

    for days in (6, 7, 29):
        history_clock.current = document["fetched_at"] + timedelta(days=days)
        entry = await cache.retrieve("did:plc:user1")
        assert entry is not None
        assert entry.fetched_at == document["fetched_at"]
        assert entry.age_seconds() == days * 86_400
    history_clock.current = original_expiry
    assert await cache.retrieve("did:plc:user1") is None
    doc_ref.set.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("document_kind", ["expired_legacy", "corrupt_embedding", "wrong_schema"])
async def test_explore_refresh_claim_does_not_accept_invalid_young_history(
    monkeypatch, history_clock, document_kind
):
    now = history_clock.current
    document = _cached_document(
        fetched_at=now - timedelta(hours=1), expires_at=now + timedelta(days=29)
    )
    if document_kind == "expired_legacy":
        document["expires_at"] = document["fetched_at"] + timedelta(minutes=30)
    elif document_kind == "corrupt_embedding":
        document["items"][0]["embedding_b64"] = "not-base64!"
    else:
        document["schema_version"] += 1
    db, _collection_ref, doc_ref = _mock_firestore_client()
    snapshot = MagicMock(exists=True)
    snapshot.to_dict.return_value = document
    doc_ref.get.return_value = snapshot
    cache = FirestoreUserHistoryCache(db)
    transaction = MagicMock()
    _install_direct_transaction(cache, transaction, monkeypatch)

    assert await cache.retrieve("did:plc:user1") is None
    assert await cache.claim_refresh("did:plc:user1", policy="explore") is True
    transaction.set.assert_called_once()
    replacement = transaction.set.call_args.args[1]
    assert transaction.set.call_args.kwargs == {"merge": False}
    assert replacement == {
        "refresh_started_at": now,
        "expires_at": now + timedelta(seconds=USER_HISTORY_CACHE_RETENTION_SEC),
    }
    snapshot.to_dict.return_value = replacement
    assert await cache.retrieve("did:plc:user1") is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "age", [USER_HISTORY_EXPLORE_REFRESH_SEC - 1, USER_HISTORY_EXPLORE_REFRESH_SEC]
)
@pytest.mark.parametrize("empty", [False, True])
async def test_explore_refresh_claim_rechecks_policy_freshness(
    monkeypatch, history_clock, age, empty
):
    now = history_clock.current
    document = _cached_document(
        fetched_at=now - timedelta(seconds=age), expires_at=now + timedelta(days=20)
    )
    if empty:
        document["items"] = []
    db, _collection_ref, doc_ref = _mock_firestore_client()
    snapshot = MagicMock(exists=True)
    snapshot.to_dict.return_value = document
    doc_ref.get.return_value = snapshot
    cache = FirestoreUserHistoryCache(db)
    transaction = MagicMock()
    _install_direct_transaction(cache, transaction, monkeypatch)

    assert await cache.claim_refresh("did:plc:user1", policy="explore") is (
        age == USER_HISTORY_EXPLORE_REFRESH_SEC
    )


@pytest.mark.asyncio
async def test_cold_refresh_lease_and_failure_cooldown_span_cache_instances(
    monkeypatch, history_clock, caplog
):
    db, _collection_ref, doc_ref = _mock_firestore_client()
    stored: dict = {}
    lock = asyncio.Lock()

    def read(**_kwargs):
        snapshot = MagicMock(exists=bool(stored))
        snapshot.to_dict.return_value = dict(stored)
        return snapshot

    def merge(_ref, update, *, merge):
        if not merge:
            stored.clear()
        stored.update(update)

    doc_ref.get.side_effect = read
    doc_ref.set.side_effect = lambda update, **_kwargs: stored.update(update)
    transaction = MagicMock()
    transaction.set.side_effect = merge
    first, second = FirestoreUserHistoryCache(db), FirestoreUserHistoryCache(db)

    async def run(body):
        async with lock:
            return await body(transaction)

    monkeypatch.setattr(first, "_run_transaction", run)
    monkeypatch.setattr(second, "_run_transaction", run)
    claims = await asyncio.gather(
        first.claim_refresh("did:plc:user1", policy="explore"),
        second.claim_refresh("did:plc:user1", policy="explore"),
    )
    assert sorted(claims) == [False, True]
    assert stored["expires_at"] == history_clock.current + timedelta(days=30)
    assert await second.retrieve("did:plc:user1") is None
    assert "Invalid user-history cache document" not in caplog.text

    await first.release_refresh("did:plc:user1", failed=True)
    assert await second.claim_refresh("did:plc:user1", policy="explore") is False
    history_clock.current += timedelta(seconds=USER_HISTORY_CACHE_RETRY_COOLDOWN_SEC)
    assert await second.claim_refresh("did:plc:user1", policy="explore") is True
    assert await first.claim_refresh("did:plc:user1", policy="explore") is False
    history_clock.current += timedelta(seconds=USER_HISTORY_CACHE_LEASE_SEC)
    assert await first.claim_refresh("did:plc:user1", policy="explore") is True


@pytest.mark.asyncio
async def test_firestore_store_keeps_a_mark_written_during_the_fetch():
    db, _collection_ref, doc_ref = _mock_firestore_client()
    started = datetime(2026, 11, 22, 12, 0, tzinfo=UTC)
    history = UserHistory(
        items=[UserHistoryItem("at://liked/a", "2026-01-01T00:00:00+00:00", VALID_EMBEDDING)],
        raw_like_count=1,
        fetched_at=started,
    )

    await FirestoreUserHistoryCache(db).store("did:plc:user1", history)

    stored = doc_ref.set.await_args.args[0]
    # fetched_at is when the fetch started, so a mark written while it ran is
    # later than it; the merge leaves that mark (invalidated_at) in place.
    assert stored["fetched_at"] == started
    assert "invalidated_at" not in stored
    assert doc_ref.set.await_args.kwargs == {"merge": True}


@pytest.mark.asyncio
async def test_firestore_decodes_the_ingesters_mark():
    db, _collection_ref, doc_ref = _mock_firestore_client()
    fetched_at = datetime.now(UTC) - timedelta(minutes=5)
    document = _cached_document(fetched_at=fetched_at)
    document["invalidated_at"] = fetched_at + timedelta(minutes=1)
    doc_ref.get.return_value = MagicMock(exists=True, to_dict=MagicMock(return_value=document))

    entry = await FirestoreUserHistoryCache(db).retrieve("did:plc:user1")

    assert entry is not None
    assert entry.invalidated


@pytest.mark.asyncio
async def test_firestore_claims_a_refresh_for_a_marked_tracked_history(monkeypatch):
    db, _collection_ref, doc_ref = _mock_firestore_client()
    now = datetime.now(UTC)
    document = _cached_document(fetched_at=now - timedelta(minutes=5))
    document["invalidated_at"] = now - timedelta(minutes=1)
    doc_ref.get.return_value = MagicMock(exists=True, to_dict=MagicMock(return_value=document))
    cache = FirestoreUserHistoryCache(db)
    _install_direct_transaction(cache, MagicMock(), monkeypatch)

    assert await cache.claim_refresh("did:plc:user1", policy="tracked") is True

    del document["invalidated_at"]
    assert await cache.claim_refresh("did:plc:user1", policy="tracked") is False
