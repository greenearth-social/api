"""Tests for api_keys module."""

from __future__ import annotations

import asyncio
import hmac
from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock

import pytest
from google.cloud.firestore import Increment  # type: ignore[import-untyped]

from ..documents import ApiKeyDocument
from ..lib import api_keys as api_keys_module
from ..lib.api_keys import (
    API_KEYS_COLLECTION,
    FULL_KEY_LEN,
    KEY_PREFIX,
    _hash_key,
    authenticate_api_key,
    create_api_key,
    generate_key,
    get_api_key_doc,
    get_usage_meter,
    list_api_keys,
    parse_key_id,
    revoke_api_key,
)


class TestGenerateKey:
    def test_returns_three_values(self):
        result = generate_key()
        assert len(result) == 3

    def test_full_key_format(self):
        key_id, full_key, key_hash = generate_key()
        assert full_key.startswith(KEY_PREFIX)
        assert len(full_key) == FULL_KEY_LEN

    def test_key_id_is_8_hex_chars(self):
        key_id, full_key, key_hash = generate_key()
        assert len(key_id) == 8
        int(key_id, 16)

    def test_key_hash_is_hex(self):
        key_id, full_key, key_hash = generate_key()
        assert len(key_hash) == 64
        int(key_hash, 16)

    def test_hash_verifies(self):
        key_id, full_key, key_hash = generate_key()
        assert hmac.compare_digest(_hash_key(full_key), key_hash)

    def test_keys_are_unique(self):
        keys = [generate_key()[1] for _ in range(10)]
        assert len(set(keys)) == 10


class TestHashKey:
    def test_deterministic(self):
        assert _hash_key("gea_key") == _hash_key("gea_key")

    def test_different_keys_produce_different_hashes(self):
        assert _hash_key("gea_key1") != _hash_key("gea_key2")


class TestParseKeyId:
    def test_returns_key_id_from_valid_key(self):
        key_id, full_key, _ = generate_key()
        assert parse_key_id(full_key) == key_id

    def test_returns_none_for_wrong_prefix(self):
        assert parse_key_id("bad_" + "a" * 56) is None

    def test_returns_none_for_wrong_length(self):
        assert parse_key_id("gea_tooshort") is None

    def test_returns_none_for_none(self):
        assert parse_key_id(None) is None

    def test_returns_none_for_empty_string(self):
        assert parse_key_id("") is None


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_doc_data(
    key_id: str = "a1b2c3d4",
    is_active: bool = True,
    monthly_period: str = "2026-05",
    monthly_call_count: int = 0,
) -> dict:
    now = datetime.now(UTC)
    _, _, key_hash = generate_key()
    return {
        "key_id": key_id,
        "key_hash": key_hash,
        "email": "test@example.com",
        "is_active": is_active,
        "created_at": now,
        "last_used_at": now,
        "monthly_call_count": monthly_call_count,
        "monthly_period": monthly_period,
    }


def _mock_firestore(doc_data: dict | None = None, exists: bool = True):
    db = MagicMock()
    doc_ref = AsyncMock()
    snap = MagicMock()
    snap.id = (doc_data or {}).get("key_id")
    snap.exists = exists
    snap.to_dict.return_value = doc_data
    doc_ref.get.return_value = snap
    db.collection.return_value.document.return_value = doc_ref

    async def stream(**kwargs):
        if exists and doc_data:
            yield snap

    db.collection.return_value.stream.side_effect = stream
    transaction = db.transaction.return_value
    transaction._read_only = False
    transaction._max_attempts = 5
    transaction._begin = AsyncMock()
    transaction._commit = AsyncMock()
    transaction._rollback = AsyncMock()
    return db, doc_ref


# ---------------------------------------------------------------------------
# get_api_key_doc
# ---------------------------------------------------------------------------


class TestGetApiKeyDoc:
    @pytest.mark.asyncio
    async def test_returns_document_when_exists(self):
        data = _make_doc_data()
        db, _ = _mock_firestore(data, exists=True)

        result = await get_api_key_doc(db, "a1b2c3d4")

        assert result is not None
        assert result.key_id == "a1b2c3d4"
        assert result.email == "test@example.com"
        db.collection.assert_called_with(API_KEYS_COLLECTION)

    @pytest.mark.asyncio
    async def test_existing_key_without_is_admin_field_defaults_to_non_admin(self):
        """Keys written before the admin flag existed have no is_admin field in Firestore."""
        data = _make_doc_data()
        assert "is_admin" not in data
        db, _ = _mock_firestore(data, exists=True)

        result = await get_api_key_doc(db, "a1b2c3d4")

        assert result is not None
        assert result.is_admin is False

    @pytest.mark.asyncio
    @pytest.mark.parametrize("is_admin", [False, True])
    async def test_existing_key_without_scopes_gets_only_default(self, is_admin):
        data = _make_doc_data()
        data["is_admin"] = is_admin
        db, doc_ref = _mock_firestore(data, exists=True)

        result = await get_api_key_doc(db, "a1b2c3d4")

        assert result is not None
        assert result.scopes == ["default"]
        assert result.is_admin is is_admin
        doc_ref.set.assert_not_awaited()
        doc_ref.update.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("scopes", "expected"),
        [
            ([], ["default"]),
            (["user-config"], ["default", "user-config"]),
            (["default", "user-config"], ["default", "user-config"]),
        ],
    )
    async def test_returns_stored_scopes_with_default(self, scopes, expected):
        data = _make_doc_data()
        data["scopes"] = scopes
        db, _ = _mock_firestore(data, exists=True)

        result = await get_api_key_doc(db, "a1b2c3d4")

        assert result is not None
        assert result.scopes == expected

    @pytest.mark.asyncio
    async def test_returns_none_when_not_found(self):
        db, _ = _mock_firestore(exists=False)

        result = await get_api_key_doc(db, "a1b2c3d4")

        assert result is None


# ---------------------------------------------------------------------------
# create_api_key
# ---------------------------------------------------------------------------


class TestCreateApiKey:
    @pytest.mark.asyncio
    async def test_returns_document_and_plaintext_key(self):
        db, doc_ref = _mock_firestore(exists=False)

        doc, full_key = await create_api_key(db, "alice@example.com")

        assert isinstance(doc, ApiKeyDocument)
        assert doc.email == "alice@example.com"
        assert doc.is_active is True
        assert doc.scopes == ["default"]
        assert full_key.startswith("gea_")
        assert len(full_key) == FULL_KEY_LEN
        db.transaction.return_value.create.assert_called_once()
        assert db.transaction.return_value.create.call_args[0][1]["scopes"] == ["default"]

    @pytest.mark.asyncio
    async def test_defaults_to_non_admin(self):
        db, _ = _mock_firestore(exists=False)

        doc, _ = await create_api_key(db, "alice@example.com")

        assert doc.is_admin is False

    @pytest.mark.asyncio
    async def test_can_issue_admin_key(self):
        db, doc_ref = _mock_firestore(exists=False)

        doc, _ = await create_api_key(db, "alice@greenearth.social", is_admin=True)

        assert doc.is_admin is True
        assert doc.scopes == ["default"]
        written = db.transaction.return_value.create.call_args[0][1]
        assert written["is_admin"] is True

    @pytest.mark.asyncio
    @pytest.mark.parametrize("is_admin", [False, True])
    async def test_can_issue_key_with_scopes(self, is_admin):
        db, doc_ref = _mock_firestore(exists=False)
        scopes = ["user-config", "another-capability"]

        doc, _ = await create_api_key(db, "alice@example.com", is_admin=is_admin, scopes=scopes)

        expected = ["default", "user-config", "another-capability"]
        assert doc.scopes == expected
        assert doc.is_admin is is_admin
        assert db.transaction.return_value.create.call_args[0][1]["scopes"] == expected
        assert scopes == ["user-config", "another-capability"]

    @pytest.mark.asyncio
    async def test_written_data_contains_hash_not_plaintext(self):
        db, doc_ref = _mock_firestore(exists=False)

        doc, full_key = await create_api_key(db, "alice@example.com")

        written = db.transaction.return_value.create.call_args[0][1]
        assert "key_hash" in written
        assert full_key not in str(written)

    @pytest.mark.asyncio
    async def test_monthly_period_set_to_current_month(self):
        db, doc_ref = _mock_firestore(exists=False)

        doc, _ = await create_api_key(db, "alice@example.com")

        now = datetime.now(UTC)
        assert doc.monthly_period == now.strftime("%Y-%m")


# ---------------------------------------------------------------------------
# authenticate_api_key
# ---------------------------------------------------------------------------


class TestAuthenticateApiKey:
    @pytest.mark.asyncio
    async def test_returns_none_for_none_key(self):
        db, _ = _mock_firestore(exists=False)
        assert await authenticate_api_key(db, None) is None

    @pytest.mark.asyncio
    async def test_returns_none_for_invalid_format(self):
        db, _ = _mock_firestore(exists=False)
        assert await authenticate_api_key(db, "invalid") is None

    @pytest.mark.asyncio
    async def test_returns_none_when_key_not_found(self):
        db, _ = _mock_firestore(exists=False)
        fake_key = "gea_" + "a" * 8 + "b" * 48
        assert await authenticate_api_key(db, fake_key) is None

    @pytest.mark.asyncio
    async def test_returns_none_when_key_inactive(self):
        key_id, full_key, key_hash = generate_key()
        data = _make_doc_data(key_id=key_id, is_active=False)
        data["key_hash"] = key_hash
        db, _ = _mock_firestore(data, exists=True)

        assert await authenticate_api_key(db, full_key) is None

    @pytest.mark.asyncio
    async def test_returns_none_for_wrong_secret(self):
        key_id, full_key, key_hash = generate_key()
        data = _make_doc_data(key_id=key_id, is_active=True)
        data["key_hash"] = key_hash
        db, _ = _mock_firestore(data, exists=True)

        tampered_key = full_key[:-1] + ("x" if full_key[-1] != "x" else "y")
        assert await authenticate_api_key(db, tampered_key) is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize("scopes", [None, [], ["user-config"]])
    async def test_returns_document_for_valid_key(self, scopes):
        key_id, full_key, key_hash = generate_key()
        data = _make_doc_data(key_id=key_id, is_active=True, monthly_period="2026-05")
        data["key_hash"] = key_hash
        if scopes is not None:
            data["scopes"] = scopes
        db, doc_ref = _mock_firestore(data, exists=True)

        result = await authenticate_api_key(db, full_key)

        assert result is not None
        assert result.key_id == key_id
        assert result.scopes == ["default", *(scopes or [])]
        # Usage is written in the background, not on the request path.
        doc_ref.update.assert_not_called()
        db.transaction.return_value.update.assert_not_called()

    @pytest.mark.asyncio
    async def test_increments_call_count_same_month(self):
        key_id, full_key, key_hash = generate_key()
        now = datetime.now(UTC)
        data = _make_doc_data(key_id=key_id, monthly_period=now.strftime("%Y-%m"))
        data["key_hash"] = key_hash
        db, _ = _mock_firestore(data, exists=True)

        await authenticate_api_key(db, full_key)
        await get_usage_meter().flush()

        (_, update_args), _ = db.transaction.return_value.update.call_args
        assert update_args["monthly_call_count"] == Increment(1)
        assert "monthly_period" not in update_args

    @pytest.mark.asyncio
    async def test_resets_counters_on_new_month(self):
        key_id, full_key, key_hash = generate_key()
        data = _make_doc_data(key_id=key_id, monthly_period="2025-01", monthly_call_count=100)
        data["key_hash"] = key_hash
        db, _ = _mock_firestore(data, exists=True)

        await authenticate_api_key(db, full_key)
        await get_usage_meter().flush()

        (_, update_args), _ = db.transaction.return_value.update.call_args
        assert update_args["monthly_call_count"] == 1
        assert update_args["monthly_period"] == datetime.now(UTC).strftime("%Y-%m")

    @pytest.mark.asyncio
    async def test_uses_are_coalesced_into_one_write_per_key(self):
        key_id, full_key, key_hash = generate_key()
        data = _make_doc_data(key_id=key_id, monthly_period=datetime.now(UTC).strftime("%Y-%m"))
        data["key_hash"] = key_hash
        db, _ = _mock_firestore(data, exists=True)

        for _ in range(3):
            assert await authenticate_api_key(db, full_key) is not None
        await get_usage_meter().flush()

        update = db.transaction.return_value.update
        update.assert_called_once()
        (_, update_args), _ = update.call_args
        assert update_args["monthly_call_count"] == Increment(3)

    @pytest.mark.asyncio
    async def test_failed_authentication_is_not_counted(self):
        key_id, full_key, key_hash = generate_key()
        data = _make_doc_data(key_id=key_id)
        data["key_hash"] = key_hash
        db, _ = _mock_firestore(data, exists=True)

        tampered_key = full_key[:-1] + ("x" if full_key[-1] != "x" else "y")
        assert await authenticate_api_key(db, tampered_key) is None
        await get_usage_meter().flush()

        db.transaction.return_value.update.assert_not_called()

    @pytest.mark.asyncio
    async def test_flushes_on_its_own_after_the_interval(self, monkeypatch):
        key_id, full_key, key_hash = generate_key()
        data = _make_doc_data(key_id=key_id, monthly_period=datetime.now(UTC).strftime("%Y-%m"))
        data["key_hash"] = key_hash
        db, _ = _mock_firestore(data, exists=True)
        monkeypatch.setattr(get_usage_meter(), "_flush_seconds", 0.0)

        await authenticate_api_key(db, full_key)
        for _ in range(5):
            await asyncio.sleep(0)

        db.transaction.return_value.update.assert_called_once()


class TestApiKeyDocCache:
    @pytest.mark.asyncio
    async def test_repeat_requests_read_the_key_once(self):
        key_id, full_key, key_hash = generate_key()
        data = _make_doc_data(key_id=key_id)
        data["key_hash"] = key_hash
        db, doc_ref = _mock_firestore(data, exists=True)

        assert await authenticate_api_key(db, full_key) is not None
        assert await authenticate_api_key(db, full_key) is not None

        doc_ref.get.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_cached_key_still_checks_the_secret(self):
        key_id, full_key, key_hash = generate_key()
        data = _make_doc_data(key_id=key_id)
        data["key_hash"] = key_hash
        db, _ = _mock_firestore(data, exists=True)
        assert await authenticate_api_key(db, full_key) is not None

        tampered_key = full_key[:-1] + ("x" if full_key[-1] != "x" else "y")
        assert await authenticate_api_key(db, tampered_key) is None

    @pytest.mark.asyncio
    async def test_inactive_and_missing_keys_are_not_cached(self):
        key_id, full_key, key_hash = generate_key()
        data = _make_doc_data(key_id=key_id, is_active=False)
        data["key_hash"] = key_hash
        db, doc_ref = _mock_firestore(data, exists=True)

        assert await authenticate_api_key(db, full_key) is None
        assert await authenticate_api_key(db, full_key) is None

        assert doc_ref.get.await_count == 2

    @pytest.mark.asyncio
    async def test_revocation_applies_once_the_entry_expires(self, monkeypatch):
        key_id, full_key, key_hash = generate_key()
        data = _make_doc_data(key_id=key_id)
        data["key_hash"] = key_hash
        db, doc_ref = _mock_firestore(data, exists=True)
        assert await authenticate_api_key(db, full_key) is not None

        revoked = MagicMock()
        revoked.exists = True
        revoked.to_dict.return_value = {**data, "is_active": False}
        doc_ref.get.return_value = revoked
        # Still served from the cache within the TTL...
        assert await authenticate_api_key(db, full_key) is not None
        # ...and refused once it has expired.
        monkeypatch.setattr(api_keys_module, "API_KEY_CACHE_TTL_SECONDS", 0.0)
        assert await authenticate_api_key(db, full_key) is None


# ---------------------------------------------------------------------------
# list_api_keys
# ---------------------------------------------------------------------------


class TestListApiKeys:
    @pytest.mark.asyncio
    async def test_returns_all_documents(self):
        db = MagicMock()
        docs_data = [_make_doc_data("key00001"), _make_doc_data("key00002")]
        docs_data[1]["scopes"] = ["user-config"]

        async def mock_stream(**kwargs):
            for data in docs_data:
                snap = MagicMock()
                snap.to_dict.return_value = data
                snap.id = data["key_id"]
                yield snap

        db.collection.return_value.stream.return_value = mock_stream()

        result = await list_api_keys(db)

        assert len(result) == 2
        assert result[0].key_id == "key00001"
        assert result[1].key_id == "key00002"
        assert result[0].scopes == ["default"]
        assert result[1].scopes == ["default", "user-config"]

    @pytest.mark.asyncio
    async def test_returns_empty_list_when_no_keys(self):
        db = MagicMock()

        async def mock_stream(**kwargs):
            return
            yield

        db.collection.return_value.stream.return_value = mock_stream()

        result = await list_api_keys(db)

        assert result == []


# ---------------------------------------------------------------------------
# revoke_api_key
# ---------------------------------------------------------------------------


class TestRevokeApiKey:
    @pytest.mark.asyncio
    async def test_returns_true_and_sets_inactive(self):
        data = _make_doc_data(is_active=True)
        db, doc_ref = _mock_firestore(data, exists=True)

        result = await revoke_api_key(db, "a1b2c3d4")

        assert result is True
        db.transaction.return_value.update.assert_called_once_with(doc_ref, {"is_active": False})

    @pytest.mark.asyncio
    async def test_returns_false_when_not_found(self):
        db, _ = _mock_firestore(exists=False)

        result = await revoke_api_key(db, "a1b2c3d4")

        assert result is False


class _RecordingCollector:
    def __init__(self):
        self.records: list[tuple[str, float, dict]] = []

    def record(self, name, value, **attrs):
        self.records.append((name, value, attrs))


@pytest.mark.asyncio
async def test_authentication_is_timed_by_where_the_key_came_from(monkeypatch):
    collector = _RecordingCollector()
    monkeypatch.setattr(api_keys_module, "get_metric_collector", lambda: collector)
    key_id, full_key, key_hash = generate_key()
    data = _make_doc_data(key_id=key_id)
    data["key_hash"] = key_hash
    db, _ = _mock_firestore(data, exists=True)

    await authenticate_api_key(db, full_key)
    await authenticate_api_key(db, full_key)
    await authenticate_api_key(db, full_key[:-1] + ("x" if full_key[-1] != "x" else "y"))

    assert [(name, attrs["outcome"]) for name, _, attrs in collector.records] == [
        ("auth.api_key.duration_ms", "fetched"),
        ("auth.api_key.duration_ms", "cached"),
        ("auth.api_key.duration_ms", "rejected"),
    ]
