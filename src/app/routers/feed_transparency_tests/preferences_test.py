"""Tests for reading and saving feed preferences."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest

from ...documents import FeedPreferencesDocument, UserDocument
from ...main import app

# ---------------------------------------------------------------------------
# GET /api/feeds/preferences and PATCH /api/feeds/preferences/{feed_name}
# ---------------------------------------------------------------------------


@patch("app.lib.user_preferences.get_user")
def test_get_preferences_returns_default_for_new_user(mock_get_user, client):
    from ...documents import UserDocument

    mock_get_user.return_value = UserDocument(
        user_did="did:plc:test-user",
        username="test.bsky.social",
    )

    response = client.get("/api/feeds/preferences")
    assert response.status_code == 200
    assert response.json() == {
        "feeds": {
            "random": {"freshness": 5},
            "your-feed": {
                "source_weights": {
                    "following": 0.3,
                    "network_likes": 0.2,
                    "authors_topics": 0.25,
                    "popular": 0.25,
                    "llm": 0.0,
                },
                "freshness": 5,
                "politics": 0.5,
                "purpose": 0.5,
                "author_penalty": 0.7,
                "topic_penalty": 0.7,
            },
            "best-of-friends": {
                "freshness": 5,
                "purpose": 0.5,
                "politics": 0.5,
                "author_penalty": 0.7,
                "topic_penalty": 0.7,
            },
        }
    }


@patch("app.lib.user_preferences.get_user")
def test_get_preferences_returns_stored_value(mock_get_user, client):
    from ...documents import UserDocument

    mock_get_user.return_value = UserDocument(
        user_did="did:plc:test-user",
        username="test.bsky.social",
        social_radius=0,
        freshness=3,
        politics=1.25,
        purpose=0.65,
    )

    response = client.get("/api/feeds/preferences")
    assert response.status_code == 200
    assert response.json()["feeds"] == {
        "random": {"freshness": 3},
        "your-feed": {
            "source_weights": {
                "following": 1.0,
                "network_likes": 0.0,
                "authors_topics": 0.0,
                "popular": 0.0,
                "llm": 0.0,
            },
            "freshness": 3,
            "politics": 1.25,
            "purpose": 0.65,
            "author_penalty": 0.7,
            "topic_penalty": 0.7,
        },
        "best-of-friends": {
            "freshness": 3,
            "purpose": 0.65,
            "politics": 1.25,
            "author_penalty": 0.7,
            "topic_penalty": 0.7,
        },
    }


@patch("app.lib.user_preferences.delete_most_recent_seen_bucket")
@patch("app.lib.user_preferences.patch_user_feed_preferences")
@pytest.mark.parametrize("presumed_pinned", [False, True])
def test_patch_preferences_updates_only_selected_feed(
    mock_patch_prefs, mock_delete_seen, client, presumed_pinned
):
    mock_patch_prefs.return_value = FeedPreferencesDocument(
        freshness=4,
        purpose=0.65,
    )
    analytics = MagicMock()

    async def read_saved_user(_db, user_did):
        mock_patch_prefs.assert_awaited_once()
        return UserDocument(
            user_did=user_did,
            presumed_pinned=presumed_pinned,
            feed_preferences={"best-of-friends": mock_patch_prefs.return_value},
        )

    with (
        patch("app.lib.feed_settings_analytics.get_user", side_effect=read_saved_user),
        patch("app.lib.feed_settings_analytics.get_posthog_client", return_value=analytics),
    ):
        response = client.patch("/api/feeds/preferences/best-of-friends", json={"freshness": 4})

    if presumed_pinned:
        assert analytics.capture.call_args.kwargs["properties"]["has_saved_settings"] is True
    else:
        analytics.capture.assert_not_called()

    assert response.status_code == 200
    assert response.json() == {"freshness": 4, "purpose": 0.65}
    args = mock_patch_prefs.await_args.args
    assert args[1:3] == ("did:plc:test-user", "best-of-friends")
    assert args[3].model_dump(exclude_none=True) == {"freshness": 4}
    mock_delete_seen.assert_awaited_once()


@patch("app.lib.user_preferences.delete_most_recent_seen_bucket")
@patch("app.lib.user_preferences.patch_user_feed_preferences")
@pytest.mark.parametrize("politics", [0.0, 2.0])
def test_patch_preferences_updates_politics_for_your_feed(
    mock_patch_prefs, mock_delete_seen, politics, client
):
    mock_patch_prefs.return_value = FeedPreferencesDocument(politics=politics)

    response = client.patch(
        "/api/feeds/preferences/your-feed",
        json={"politics": politics},
    )

    assert response.status_code == 200
    assert response.json() == {"politics": politics}
    args = mock_patch_prefs.await_args.args
    assert args[1:3] == ("did:plc:test-user", "your-feed")
    assert args[3].model_dump(exclude_none=True) == {"politics": politics}
    mock_delete_seen.assert_awaited_once_with(app.state.firestore, "did:plc:test-user")


@patch("app.lib.user_preferences.delete_most_recent_seen_bucket")
@patch("app.lib.user_preferences.patch_user_feed_preferences")
@pytest.mark.parametrize("feed_name", ["your-feed", "best-of-friends"])
@pytest.mark.parametrize("field", ["author_penalty", "topic_penalty"])
@pytest.mark.parametrize("value", [0.0, 1.0])
def test_patch_preferences_accepts_penalty_boundaries(
    mock_patch_prefs, mock_delete_seen, feed_name, field, value, client
):
    mock_patch_prefs.return_value = FeedPreferencesDocument.model_validate({field: value})

    response = client.patch(
        f"/api/feeds/preferences/{feed_name}",
        json={field: value},
    )

    assert response.status_code == 200
    assert response.json() == {field: value}
    args = mock_patch_prefs.await_args.args
    assert args[1:3] == ("did:plc:test-user", feed_name)
    assert args[3].model_dump(exclude_none=True) == {field: value}
    mock_delete_seen.assert_awaited_once_with(app.state.firestore, "did:plc:test-user")


@patch("app.lib.user_preferences.delete_most_recent_seen_bucket")
@patch("app.lib.user_preferences.patch_user_feed_preferences")
@pytest.mark.parametrize("feed_name", ["your-feed", "best-of-friends"])
@pytest.mark.parametrize("purpose", [0.0, 1.0])
def test_patch_preferences_accepts_pure_purpose(
    mock_patch_prefs, mock_delete_seen, feed_name, purpose, client
):
    mock_patch_prefs.return_value = FeedPreferencesDocument(purpose=purpose)

    response = client.patch(
        f"/api/feeds/preferences/{feed_name}",
        json={"purpose": purpose},
    )

    assert response.status_code == 200
    assert response.json() == {"purpose": purpose}
    args = mock_patch_prefs.await_args.args
    assert args[1:3] == ("did:plc:test-user", feed_name)
    assert args[3].model_dump(exclude_none=True) == {"purpose": purpose}
    mock_delete_seen.assert_awaited_once_with(app.state.firestore, "did:plc:test-user")


@patch("app.lib.user_preferences.patch_user_feed_preferences")
@pytest.mark.parametrize("politics", [-0.01, 2.01])
def test_patch_preferences_rejects_out_of_range_politics(mock_patch_prefs, politics, client):
    response = client.patch(
        "/api/feeds/preferences/your-feed",
        json={"politics": politics},
    )

    assert response.status_code == 422
    mock_patch_prefs.assert_not_awaited()


@patch("app.lib.user_preferences.patch_user_feed_preferences")
@pytest.mark.parametrize("purpose", [-0.01, 1.01])
def test_patch_preferences_rejects_out_of_range_purpose(mock_patch_prefs, purpose, client):
    response = client.patch(
        "/api/feeds/preferences/your-feed",
        json={"purpose": purpose},
    )

    assert response.status_code == 422
    mock_patch_prefs.assert_not_awaited()


@patch("app.lib.user_preferences.delete_most_recent_seen_bucket")
@patch("app.lib.user_preferences.patch_user_feed_preferences")
def test_patch_preferences_succeeds_when_seen_cleanup_fails(
    mock_patch_prefs, mock_delete_seen, client
):
    mock_patch_prefs.return_value = FeedPreferencesDocument(freshness=4, purpose=0.65)
    mock_delete_seen.side_effect = RuntimeError("cleanup unavailable")

    response = client.patch(
        "/api/feeds/preferences/best-of-friends",
        json={"freshness": 4},
    )

    assert response.status_code == 200
    assert response.json() == {"freshness": 4, "purpose": 0.65}
    mock_delete_seen.assert_awaited_once()


@patch("app.lib.user_preferences.patch_user_feed_preferences")
def test_patch_preferences_rejects_out_of_range(mock_patch_prefs, client):
    response = client.patch(
        "/api/feeds/preferences/random",
        json={"freshness": 10},
    )
    assert response.status_code == 422
    mock_patch_prefs.assert_not_awaited()


@pytest.mark.parametrize(
    "weight_values",
    [
        {
            "following": 0.3,
            "network_likes": 0.2,
            "authors_topics": 0.25,
            "popular": 0.25,
        },
        {"following": 1.0, "network_likes": 0.0, "authors_topics": 0.0, "popular": 0.0},
        {"following": 0.0, "network_likes": 1.0, "authors_topics": 0.0, "popular": 0.0},
        {"following": 0.0, "network_likes": 0.0, "authors_topics": 1.0, "popular": 0.0},
        {"following": 0.0, "network_likes": 0.0, "authors_topics": 0.0, "popular": 1.0},
        {
            "following": 0.0,
            "network_likes": 0.0,
            "authors_topics": 0.0,
            "popular": 0.0,
            "llm": 1.0,
        },
    ],
)
@patch("app.lib.user_preferences.delete_most_recent_seen_bucket")
@patch("app.lib.user_preferences.patch_user_feed_preferences")
def test_patch_preferences_accepts_atomic_source_weights(
    mock_patch_prefs, mock_delete_seen, weight_values, client
):
    from ...documents import FeedPreferencesDocument, SourceWeightsDocument

    weights = SourceWeightsDocument(**weight_values)
    mock_patch_prefs.return_value = FeedPreferencesDocument(source_weights=weights)

    response = client.patch(
        "/api/feeds/preferences/your-feed",
        json={"source_weights": weights.model_dump()},
    )

    assert response.status_code == 200
    assert response.json() == {"source_weights": weights.model_dump()}
    assert mock_patch_prefs.await_args.args[3].source_weights == weights


@pytest.mark.parametrize(
    "weights",
    [
        {"following": 0.5, "authors_topics": 0.2},
        {"following": 0.5, "authors_topics": 0.2, "popular": 0.2},
        {"following": -0.1, "authors_topics": 0.4, "popular": 0.7},
        {"following": 0.0, "authors_topics": 1.1, "popular": -0.1},
    ],
)
@patch("app.lib.user_preferences.patch_user_feed_preferences")
def test_patch_preferences_rejects_invalid_source_weights(mock_patch_prefs, weights, client):
    response = client.patch(
        "/api/feeds/preferences/your-feed",
        json={"source_weights": weights},
    )
    assert response.status_code == 422
    mock_patch_prefs.assert_not_awaited()


@patch("app.lib.user_preferences.patch_user_feed_preferences")
def test_patch_preferences_rejects_unsupported_control(mock_patch_prefs, client):
    response = client.patch(
        "/api/feeds/preferences/random",
        json={"purpose": 0.8},
    )
    assert response.status_code == 422
    mock_patch_prefs.assert_not_awaited()


@pytest.mark.parametrize("body", [{}, {"freshness": None}, {"socialRadius": 3}])
@patch("app.lib.user_preferences.patch_user_feed_preferences")
def test_patch_preferences_rejects_invalid_body(mock_patch_prefs, body, client):
    response = client.patch(
        "/api/feeds/preferences/your-feed",
        json=body,
    )
    assert response.status_code == 422
    mock_patch_prefs.assert_not_awaited()


def test_patch_preferences_rejects_unknown_or_internal_feed(client):
    assert client.patch("/api/feeds/preferences/nope", json={"freshness": 2}).status_code == 404
    assert (
        client.patch("/api/feeds/preferences/cold-start", json={"freshness": 2}).status_code == 404
    )
