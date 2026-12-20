from datetime import UTC, datetime
from unittest.mock import MagicMock

import pytest
from backfill_feed_settings_state import backfill_feed_settings_state


@pytest.mark.asyncio
@pytest.mark.parametrize("execute", [False, True])
async def test_backfill_counts_real_pinned_users_without_recent_activity(execute):
    visited_at = datetime(2026, 10, 1, tzinfo=UTC)
    observed_at = datetime(2026, 11, 29, tzinfo=UTC)
    db = MagicMock()
    client = MagicMock()

    async def snapshots():
        for data in (
            {
                "user_did": "did:plc:real",
                "presumed_pinned": True,
                "settings_visited_at": visited_at,
                "feed_preferences": {"your-feed": {"freshness": 5}},
                "last_seen_at": visited_at,
            },
            {
                "user_did": "did:plc:loadtest",
                "presumed_pinned": True,
                "created_by_load_test": True,
            },
        ):
            yield MagicMock(to_dict=MagicMock(return_value=data))

    collection = db.collection.return_value
    collection.where.return_value.stream.side_effect = snapshots

    assert (
        await backfill_feed_settings_state(db, client if execute else None, observed_at=observed_at)
        == 1
    )

    db.collection.assert_called_once_with("users")
    where_filter = collection.where.call_args.kwargs["filter"]
    assert (where_filter.field_path, where_filter.op_string, where_filter.value) == (
        "presumed_pinned",
        "==",
        True,
    )
    if execute:
        capture = client.capture.call_args.kwargs
        assert client.capture.call_count == 1
        assert capture["event"] == "feedSettingsState"
        assert capture["distinct_id"] == "did:plc:real"
        assert capture["timestamp"] == observed_at
        assert capture["properties"]["settings_opened"] is True
        assert capture["properties"]["has_saved_settings"] is True
        assert capture["properties"]["settings_state_version"] == 2
    else:
        client.capture.assert_not_called()


@pytest.fixture(autouse=True)
def account_states(monkeypatch):
    from unittest.mock import AsyncMock

    lookup = AsyncMock(return_value={})
    monkeypatch.setattr("app.lib.account_deletion.read_state", lookup)
    return lookup
