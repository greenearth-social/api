"""Tests for presets (frontend#144) in the preference and preview endpoints."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from ...documents import FeedCacheDocument, FeedPreferencesDocument
from ...main import app
from .support import _snapshot_doc

# ---------------------------------------------------------------------------
# Presets (frontend#144)
# ---------------------------------------------------------------------------
#
# These run the real save and accept transactions against a small in-memory
# Firestore, so what is stored, cleared and reported is the code path users hit.

PRESET_USER_DOC = "test-user"
PRESET_PREVIEW_ID = "preset-preview"


class _FakeFirestore:
    """Just enough of AsyncClient for get_user, the save and the accept transactions."""

    def __init__(self) -> None:
        self.docs: dict[tuple[str, ...], dict] = {}

    def collection(self, name: str) -> _FakeCollection:
        return _FakeCollection(self, (name,))

    def transaction(self) -> _FakeTransaction:
        return _FakeTransaction()

    def write(self, path: tuple[str, ...], data: dict, merge: bool) -> None:
        import copy

        existing = self.docs.get(path)
        if not merge or existing is None:
            self.docs[path] = copy.deepcopy(data)
            return

        def deep_merge(target: dict, source: dict) -> None:
            for key, value in source.items():
                if isinstance(value, dict) and isinstance(target.get(key), dict):
                    deep_merge(target[key], value)
                else:
                    target[key] = copy.deepcopy(value)

        deep_merge(existing, data)

    def user_feed(self) -> dict:
        return self.docs[("users", PRESET_USER_DOC)]["feed_preferences"]["your-feed"]


class _FakeCollection:
    def __init__(self, db: _FakeFirestore, path: tuple[str, ...]) -> None:
        self.db, self.path = db, path

    def document(self, doc_id: str) -> _FakeRef:
        return _FakeRef(self.db, (*self.path, doc_id))


class _FakeRef:
    def __init__(self, db: _FakeFirestore, path: tuple[str, ...]) -> None:
        self.db, self.path = db, path

    def collection(self, name: str) -> _FakeCollection:
        return _FakeCollection(self.db, (*self.path, name))

    async def get(self, transaction=None) -> MagicMock:
        import copy

        data = self.db.docs.get(self.path)
        snapshot = MagicMock()
        snapshot.exists = data is not None
        snapshot.to_dict.return_value = copy.deepcopy(data)
        return snapshot

    async def delete(self) -> None:
        self.db.docs.pop(self.path, None)


class _FakeTransaction:
    def set(self, ref: _FakeRef, data: dict, merge: bool = False) -> None:
        ref.db.write(ref.path, data, merge)

    def delete(self, ref: _FakeRef) -> None:
        ref.db.docs.pop(ref.path, None)


def _preset_json(key: str = "calmer", **changes) -> dict:
    from ...feed_presets import preset_definition

    definition = preset_definition("your-feed", key)
    assert definition is not None
    return {**definition.model_dump(mode="json", exclude_none=True), **changes}


@pytest.fixture
def preset_db(client, monkeypatch) -> _FakeFirestore:
    db = _FakeFirestore()
    app.state.firestore = db
    monkeypatch.setattr("app.lib.firestore_feed_settings.async_transactional", lambda fn: fn)
    monkeypatch.setattr("app.lib.user_preferences.record_feed_settings_state", AsyncMock())
    return db


def _store_your_feed(db: _FakeFirestore, values: dict) -> None:
    db.docs[("users", PRESET_USER_DOC)] = {
        "user_did": "did:plc:test-user",
        "feed_preferences": {"your-feed": values},
    }


@pytest.fixture
def preset_preview(preset_db, monkeypatch) -> AsyncMock:
    """Generate a preview the way lib.feed_preview does, caching it in the fake Firestore."""
    from ...lib.feed_cache import FEED_CACHE_COLLECTION
    from ...lib.feed_generation_config import _configured_generation
    from ...lib.firestore import get_user

    async def generate(_request, user_did, feed_name, patch_doc):
        user = await get_user(preset_db, user_did)
        configured = _configured_generation(feed_name, user, preference_patch=patch_doc)
        now = datetime.now(UTC)
        preset_db.docs[(FEED_CACHE_COLLECTION, PRESET_PREVIEW_ID)] = FeedCacheDocument(
            items=[],
            user_did=user_did,
            feed_name=feed_name,
            generated_at=now,
            expires_at=now + timedelta(minutes=10),
            mode="preview",
            preference_patch=patch_doc,
            effective_preferences=configured.effective_preferences,
            preference_fingerprint=configured.preference_fingerprint,
        ).model_dump()
        return _snapshot_doc(request_id=PRESET_PREVIEW_ID, feed_name=feed_name)

    async def retrieve(key):
        data = preset_db.docs.get((FEED_CACHE_COLLECTION, key))
        return FeedCacheDocument.model_validate(data) if data is not None else None

    app.state.feed_cache = MagicMock(retrieve_document=AsyncMock(side_effect=retrieve))
    generate_mock = AsyncMock(side_effect=generate)
    monkeypatch.setattr("app.routers.feed_transparency.generate_feed_preview", generate_mock)
    return generate_mock


def test_preset_round_trips_preview_save_accept_and_get(client, preset_db, preset_preview):
    from ...lib.feed_cache import FEED_CACHE_COLLECTION

    picked = _preset_json(preset="calmer")

    created = client.post("/api/feeds/your-feed/preview", json=picked)
    assert created.status_code == 200
    cached = preset_db.docs[(FEED_CACHE_COLLECTION, PRESET_PREVIEW_ID)]
    assert cached["preference_patch"]["preset"] is None
    assert cached["effective_preferences"]["preset"] is None

    saved = client.patch("/api/feeds/preferences/your-feed", json=picked)
    assert saved.status_code == 200
    assert saved.json() == picked
    assert preset_db.user_feed()["preset"] == "calmer"

    accepted = client.post(
        f"/api/feeds/your-feed/previews/{PRESET_PREVIEW_ID}/accept",
        json={"preferences": picked, "displayed_item_uris": []},
    )
    assert accepted.status_code == 200
    assert accepted.json()["preferences"] == picked
    assert preset_db.user_feed()["preset"] == "calmer"

    read = client.get("/api/feeds/preferences")
    assert read.status_code == 200
    assert read.json()["feeds"]["your-feed"] == picked
    assert "preset" not in read.json()["feeds"]["random"]
    assert preset_db.user_feed()["preset"] == "calmer"


@pytest.mark.parametrize(
    "manual_change",
    [{"freshness": 5, "preset": None}, {"freshness": 5}],
    ids=["null", "older-client"],
)
def test_manual_change_clears_the_preset(client, preset_db, manual_change):
    _store_your_feed(preset_db, _preset_json(preset="calmer"))

    saved = client.patch("/api/feeds/preferences/your-feed", json=manual_change)

    assert saved.status_code == 200
    assert "preset" not in saved.json()
    assert saved.json()["freshness"] == 5
    assert "preset" in preset_db.user_feed() and preset_db.user_feed()["preset"] is None
    read = client.get("/api/feeds/preferences")
    assert "preset" not in read.json()["feeds"]["your-feed"]


def test_older_client_save_without_a_stored_preset_behaves_as_before(client, preset_db):
    saved = client.patch("/api/feeds/preferences/your-feed", json={"freshness": 4})
    read = client.get("/api/feeds/preferences")

    assert saved.status_code == 200
    assert "preset" not in saved.json()
    assert "preset" not in preset_db.user_feed()
    assert all("preset" not in feed for feed in read.json()["feeds"].values())


def test_non_matching_preset_is_stored_as_sent_but_not_reported(client, preset_db):
    saved = client.patch(
        "/api/feeds/preferences/your-feed", json=_preset_json(freshness=5, preset="calmer")
    )
    read = client.get("/api/feeds/preferences")

    assert saved.status_code == 200
    assert "preset" not in saved.json()
    assert "preset" not in read.json()["feeds"]["your-feed"]
    assert preset_db.user_feed()["preset"] == "calmer"


@pytest.mark.parametrize(
    ("stored", "expected"),
    [
        (_preset_json("people", preset="people"), "people"),
        (_preset_json("people", purpose=0.5 + 5e-7, preset="people"), "people"),
        (_preset_json("people", purpose=0.55, preset="people"), None),
        (_preset_json("people", preset="retired"), None),
    ],
    ids=["matching", "inside-tolerance", "changed", "retired-key"],
)
def test_get_preferences_reports_a_stored_preset_only_while_it_matches(
    client, preset_db, stored, expected
):
    _store_your_feed(preset_db, stored)

    read = client.get("/api/feeds/preferences")

    assert read.status_code == 200
    assert read.json()["feeds"]["your-feed"].get("preset") == expected
    assert preset_db.user_feed()["preset"] == stored["preset"]


def test_definition_change_hides_the_preset_for_earlier_pickers(client, preset_db, monkeypatch):
    from ... import feed_presets as presets_module

    _store_your_feed(preset_db, _preset_json(preset="calmer"))
    assert client.get("/api/feeds/preferences").json()["feeds"]["your-feed"]["preset"] == "calmer"

    retuned = FeedPreferencesDocument.model_validate(_preset_json(freshness=3))
    monkeypatch.setitem(
        presets_module._PRESETS,
        "your-feed",
        tuple(
            (key, retuned if key == "calmer" else bundle)
            for key, bundle in presets_module.feed_presets("your-feed")
        ),
    )

    read = client.get("/api/feeds/preferences")
    assert "preset" not in read.json()["feeds"]["your-feed"]
    assert preset_db.user_feed()["preset"] == "calmer"
    presets = client.get("/api/feeds/presets").json()["feeds"]["your-feed"]
    assert presets[0] == {"key": "calmer", "preferences": _preset_json(freshness=3)}


@pytest.mark.parametrize(
    ("feed_name", "body", "expected_status"),
    [
        ("your-feed", {"preset": "calmer"}, 422),
        ("your-feed", {"preset": None}, 422),
        ("your-feed", {"freshness": 2, "preset": "nope"}, 422),
        ("your-feed", {"freshness": 2, "preset": 3}, 422),
        ("random", {"freshness": 2, "preset": "calmer"}, 422),
        ("best-of-friends", {"freshness": 2, "preset": "balanced"}, 422),
        ("your-feed", {"freshness": 2, "preset": None}, 200),
        ("your-feed", {"freshness": 2, "preset": "calmer"}, 200),
        ("random", {"freshness": 2, "preset": None}, 200),
    ],
)
def test_patch_preferences_validates_preset(client, preset_db, feed_name, body, expected_status):
    response = client.patch(f"/api/feeds/preferences/{feed_name}", json=body)

    assert response.status_code == expected_status
    if expected_status == 422:
        assert ("users", PRESET_USER_DOC) not in preset_db.docs


def test_patch_preferences_preset_only_body_names_the_missing_control(client, preset_db):
    response = client.patch("/api/feeds/preferences/your-feed", json={"preset": "calmer"})

    assert response.json()["detail"] == "At least one control is required"


@pytest.mark.parametrize(
    ("feed_name", "body", "expected_status"),
    [
        ("your-feed", {"preset": "calmer"}, 200),
        ("your-feed", {"preset": None}, 200),
        ("your-feed", {"freshness": 2, "preset": "nope"}, 422),
        ("random", {"preset": "calmer"}, 422),
        ("random", {"preset": None}, 200),
    ],
)
@patch("app.routers.feed_transparency.generate_feed_preview", new_callable=AsyncMock)
def test_create_feed_preview_validates_preset_and_never_passes_it_on(
    mock_generate, client, feed_name, body, expected_status
):
    mock_generate.return_value = _snapshot_doc(request_id="preset-validation")

    response = client.post(f"/api/feeds/{feed_name}/preview", json=body)

    assert response.status_code == expected_status
    if expected_status == 200:
        patch_doc = mock_generate.await_args.args[3]
        assert patch_doc.preset is None
        assert "preset" not in patch_doc.model_fields_set
    else:
        mock_generate.assert_not_awaited()


@pytest.mark.parametrize(
    "preferences",
    [{"preset": "calmer"}, {"preset": None}, {"freshness": 2, "preset": "nope"}],
)
@patch("app.routers.feed_transparency.accept_feed_preview", new_callable=AsyncMock)
def test_accept_preview_validates_preset(mock_accept, client, preferences):
    response = client.post(
        "/api/feeds/your-feed/previews/any/accept",
        json={"preferences": preferences, "displayed_item_uris": []},
    )

    assert response.status_code == 422
    mock_accept.assert_not_awaited()


@patch("app.routers.feed_transparency.accept_feed_preview", new_callable=AsyncMock)
def test_accept_preview_strips_preset_so_it_cannot_cause_a_conflict(mock_accept, client):
    snapshot = _snapshot_doc(request_id="preview-preset")
    app.state.feed_cache = MagicMock(
        retrieve_document=AsyncMock(
            return_value=FeedCacheDocument(
                items=snapshot.items,
                user_did="did:plc:test-user",
                feed_name="your-feed",
                generated_at=snapshot.generated_at,
                expires_at=datetime.now(UTC) + timedelta(minutes=5),
                mode="preview",
                preference_patch=FeedPreferencesDocument(freshness=2),
            )
        )
    )
    mock_accept.return_value = (FeedPreferencesDocument(freshness=2, purpose=0.5), None)

    response = client.post(
        "/api/feeds/your-feed/previews/preview-preset/accept",
        json={"preferences": {"freshness": 2, "preset": "calmer"}, "displayed_item_uris": []},
    )

    assert response.status_code == 200
    assert mock_accept.await_args.args[4] == FeedPreferencesDocument(freshness=2)
    assert "preset" not in mock_accept.await_args.args[4].model_fields_set
    assert "preset" not in response.json()["preferences"]


def test_get_presets_returns_the_four_definitions_in_display_order(client):
    with patch(
        "app.routers.feed_transparency.get_feed_snapshot", new_callable=AsyncMock
    ) as load_detail:
        response = client.get("/api/feeds/presets")

    assert response.status_code == 200
    assert response.headers["cache-control"] == "private, no-store"
    assert response.json() == {
        "feeds": {
            "your-feed": [
                {"key": key, "preferences": _preset_json(key)}
                for key in ("calmer", "people", "ideas", "balanced")
            ]
        }
    }
    load_detail.assert_not_awaited()


def test_get_presets_requires_sign_in(client):
    from ...lib.firebase_auth import verify_firebase_auth

    app.dependency_overrides.pop(verify_firebase_auth, None)

    response = client.get("/api/feeds/presets")

    assert response.status_code == 401
