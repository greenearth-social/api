from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock

import pytest

from ..documents import FeedPreferencesDocument, UserDocument
from . import feed_settings_analytics
from .posthog_client import EVENT_SCHEMA_VERSION, EVENT_SURFACE

USER_DID = "did:plc:settings"
VISITED_AT = datetime(2026, 10, 1, tzinfo=UTC)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("user_fields", "opened", "saved"),
    [
        ({}, False, False),
        ({"settings_visited_at": VISITED_AT}, True, False),
        ({"feed_preferences": {"random": FeedPreferencesDocument(freshness=5)}}, False, True),
        ({"politics": 1.0}, False, False),
        ({"social_radius": 2, "freshness": 2, "politics": 1.0}, False, False),
        ({"feed_preferences": {"your-feed": FeedPreferencesDocument(politics=1.0)}}, False, True),
        ({"settings_visited_at": VISITED_AT, "social_radius": 4}, True, True),
        ({"feed_preferences": {"cold-start": FeedPreferencesDocument(freshness=1)}}, False, False),
    ],
)
async def test_reports_current_settings_for_presumed_pinned_users(
    monkeypatch, user_fields, opened, saved
):
    db = MagicMock()
    client = MagicMock()
    user = UserDocument(user_did=USER_DID, presumed_pinned=True, **user_fields)
    read_user = AsyncMock(return_value=user)
    monkeypatch.setattr(feed_settings_analytics, "get_user", read_user)
    monkeypatch.setattr(feed_settings_analytics, "get_posthog_client", lambda: client)

    await feed_settings_analytics.record_feed_settings_state(db, USER_DID)

    read_user.assert_awaited_once_with(db, USER_DID)
    capture = client.capture.call_args.kwargs
    assert capture["distinct_id"] == USER_DID
    assert capture["event"] == "feedSettingsState"
    assert capture["properties"] == {
        "presumed_pinned": True,
        "settings_opened": opened,
        "has_saved_settings": saved,
        "settings_state_version": feed_settings_analytics.SETTINGS_STATE_VERSION,
        "surface": EVENT_SURFACE,
        "schema_version": EVENT_SCHEMA_VERSION,
    }
    assert capture["timestamp"].tzinfo is UTC


@pytest.mark.asyncio
@pytest.mark.parametrize("presumed_pinned", [False, True])
async def test_excludes_users_outside_the_real_pinned_cohort(monkeypatch, presumed_pinned):
    client = MagicMock()
    user = UserDocument(
        user_did=USER_DID,
        presumed_pinned=presumed_pinned,
        created_by_load_test=presumed_pinned,
        settings_visited_at=VISITED_AT,
    )
    monkeypatch.setattr(feed_settings_analytics, "get_user", AsyncMock(return_value=user))
    monkeypatch.setattr(feed_settings_analytics, "get_posthog_client", lambda: client)

    await feed_settings_analytics.record_feed_settings_state(MagicMock(), USER_DID)

    client.capture.assert_not_called()


@pytest.mark.asyncio
async def test_capture_failure_is_best_effort(monkeypatch, caplog):
    client = MagicMock()
    client.capture.side_effect = RuntimeError("PostHog unavailable")
    user = UserDocument(user_did=USER_DID, presumed_pinned=True)
    monkeypatch.setattr(feed_settings_analytics, "get_user", AsyncMock(return_value=user))
    monkeypatch.setattr(feed_settings_analytics, "get_posthog_client", lambda: client)

    await feed_settings_analytics.record_feed_settings_state(MagicMock(), USER_DID)

    assert "Failed to track Settings state" in caplog.text
