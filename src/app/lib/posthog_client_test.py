"""Tests for the PostHog client module."""

from datetime import UTC, datetime
from unittest.mock import MagicMock, patch

import pytest
from posthog import Posthog
from posthog.feature_flag_evaluations import FeatureFlagEvaluations

from app.lib.posthog_client import (
    EVENT_SCHEMA_VERSION,
    EVENT_SURFACE,
    FAIL_FAST_FLAG,
    REQUEST_LESS_HEAVY_RANKER_FLAG,
    annotate_event_properties,
    evaluate_feature_flags,
    get_posthog_client,
    init_posthog_client,
    llm_cg_enabled,
    request_less_heavy_ranker_enabled,
    set_posthog_client,
    track_interaction,
    track_redirect,
    track_session,
    track_slate_generated,
    user_identity_properties,
)

NOW = datetime(2025, 1, 1, 12, 0, 0, tzinfo=UTC)
USER_DID = "did:plc:abc123"
SECONDARY_TEST_FLAG = "test-secondary-flag"
ANNOTATIONS = {"surface": EVENT_SURFACE, "schema_version": EVENT_SCHEMA_VERSION}


@pytest.fixture(autouse=True)
def reset_client():
    """Ensure the global client is None before and after each test."""
    set_posthog_client(None)
    yield
    set_posthog_client(None)


def test_get_and_set_client():
    mock = MagicMock()
    set_posthog_client(mock)
    assert get_posthog_client() is mock


def test_set_client_to_none():
    set_posthog_client(MagicMock())
    set_posthog_client(None)
    assert get_posthog_client() is None


def test_init_posthog_client_creates_posthog():
    with patch("app.lib.posthog_client.Posthog") as MockPosthog:
        MockPosthog.return_value = MagicMock()
        client = init_posthog_client("phc_key", "https://us.i.posthog.com")
        MockPosthog.assert_called_once_with(
            project_api_key="phc_key", host="https://us.i.posthog.com"
        )
        assert client is MockPosthog.return_value


def test_init_posthog_client_enables_local_flag_evaluation_with_a_secret_key():
    with patch("app.lib.posthog_client.Posthog") as MockPosthog:
        init_posthog_client("phc_key", "https://us.i.posthog.com", secret_key="phs_key")
        MockPosthog.assert_called_once_with(
            project_api_key="phc_key",
            host="https://us.i.posthog.com",
            secret_key="phs_key",
        )


def test_track_session_none_client_is_noop():
    track_session(
        None, USER_DID, "alice.bsky.app", "your-feed", NOW, requested_limit=30, has_cursor=False
    )


def test_track_session_captures_feed_loaded():
    mock = MagicMock()
    track_session(
        mock, USER_DID, "alice.bsky.app", "your-feed", NOW, requested_limit=30, has_cursor=False
    )
    mock.capture.assert_called_once_with(
        distinct_id=USER_DID,
        event="feedLoaded",
        properties={
            "feed_name": "your-feed",
            "requested_limit": 30,
            "has_cursor": False,
            "$set": {"is_internal": False, "username": "alice.bsky.app"},
            "user_handle": "alice.bsky.app",
            **ANNOTATIONS,
        },
        timestamp=NOW,
    )


def test_track_session_carries_the_requested_page_size_and_cursor_state():
    # Different surfaces in the Bluesky app ask for different page sizes, so
    # the limit is our only handle on where a feed load came from; the cursor
    # flag separates a first page from a scroll-through of the same surface.
    mock = MagicMock()
    track_session(
        mock, USER_DID, "alice.bsky.app", "your-feed", NOW, requested_limit=50, has_cursor=True
    )
    properties = mock.capture.call_args.kwargs["properties"]
    assert properties["requested_limit"] == 50
    assert properties["has_cursor"] is True


def test_track_session_without_a_handle_still_captures_the_event():
    # The event is keyed on the DID, so an unresolved handle shouldn't cost us
    # the analytics signal...
    mock = MagicMock()
    track_session(mock, USER_DID, None, "your-feed", NOW, requested_limit=30, has_cursor=False)
    mock.capture.assert_called_once_with(
        distinct_id=USER_DID,
        event="feedLoaded",
        properties={
            "feed_name": "your-feed",
            "requested_limit": 30,
            "has_cursor": False,
            "$set": {"is_internal": False},
            **ANNOTATIONS,
        },
        timestamp=NOW,
    )


def test_track_session_without_a_handle_leaves_the_person_property_alone():
    # ...and must not null out a username PostHog already knows.
    mock = MagicMock()
    track_session(mock, USER_DID, None, "your-feed", NOW, requested_limit=30, has_cursor=False)
    properties = mock.capture.call_args.kwargs["properties"]
    # The handle is left out; is_internal is always set.
    assert properties["$set"] == {"is_internal": False}


def test_track_interaction_none_client_is_noop():
    track_interaction(None, USER_DID, "interactionLike", "your-feed", "at://did/post/1", NOW)


def test_track_interaction_captures_event_with_uri():
    mock = MagicMock()
    track_interaction(mock, USER_DID, "interactionLike", "your-feed", "at://did/post/1", NOW)
    mock.capture.assert_called_once_with(
        distinct_id=USER_DID,
        event="interactionLike",
        properties={
            "feed_name": "your-feed",
            "item_uri": "at://did/post/1",
            "heavy_ranker_score": None,
            "author_did": None,
            "$set": {"is_internal": False},
            **ANNOTATIONS,
        },
        timestamp=NOW,
    )


@pytest.mark.parametrize("score", [0.75, 0.0, None])
@pytest.mark.parametrize("author_did", ["did:plc:author", None])
def test_track_interaction_carries_nullable_post_metadata(score, author_did):
    mock = MagicMock()
    track_interaction(
        mock,
        USER_DID,
        "interactionLike",
        "your-feed",
        "at://did/post/1",
        NOW,
        username="alice.bsky.app",
        heavy_ranker_score=score,
        author_did=author_did,
    )
    mock.capture.assert_called_once_with(
        distinct_id=USER_DID,
        event="interactionLike",
        properties={
            "feed_name": "your-feed",
            "item_uri": "at://did/post/1",
            "$set": {"is_internal": False, "username": "alice.bsky.app"},
            "user_handle": "alice.bsky.app",
            "heavy_ranker_score": score,
            "author_did": author_did,
            **ANNOTATIONS,
        },
        timestamp=NOW,
    )


# ---------------------------------------------------------------------------
# Handle as the user-facing identifier
# ---------------------------------------------------------------------------


def test_identity_properties_set_the_handle_for_display_and_breakdown():
    # $set drives the PostHog person display name; user_handle lets an insight
    # break down by handle without joining to the person.
    assert user_identity_properties(USER_DID, "alice.bsky.app") == {
        "$set": {"is_internal": False, "username": "alice.bsky.app"},
        "user_handle": "alice.bsky.app",
    }


def test_identity_properties_leave_out_an_unknown_handle():
    # Never write a null over a handle PostHog already knows.
    assert user_identity_properties(USER_DID, None) == {"$set": {"is_internal": False}}


def test_identity_properties_mark_team_accounts_internal():
    # Persons carry is_internal so flag conditions and insights can select it.
    team_did = "did:plc:s4tl2ajfsnstzuxtegl7r33g"  # caterpie-internal
    assert user_identity_properties(team_did, None)["$set"] == {"is_internal": True}


def test_track_interaction_carries_the_handle():
    mock = MagicMock()
    track_interaction(
        mock,
        USER_DID,
        "interactionLike",
        "your-feed",
        "at://did/post/1",
        NOW,
        username="alice.bsky.app",
    )
    mock.capture.assert_called_once_with(
        distinct_id=USER_DID,
        event="interactionLike",
        properties={
            "feed_name": "your-feed",
            "item_uri": "at://did/post/1",
            "$set": {"is_internal": False, "username": "alice.bsky.app"},
            "user_handle": "alice.bsky.app",
            "heavy_ranker_score": None,
            "author_did": None,
            **ANNOTATIONS,
        },
        timestamp=NOW,
    )


def test_track_interaction_without_a_handle_still_captures_the_event():
    mock = MagicMock()
    track_interaction(mock, USER_DID, "interactionLike", "your-feed", None, NOW, username=None)
    properties = mock.capture.call_args.kwargs["properties"]
    # The handle is left out; is_internal is always set.
    assert properties["$set"] == {"is_internal": False}
    assert "user_handle" not in properties
    assert properties["feed_name"] == "your-feed"


def test_distinct_id_stays_the_did_even_when_the_handle_is_known():
    # The handle is mutable; keying on it would fork a person on every rename
    # and detach their history. The DID stays the key on every event.
    mock = MagicMock()
    track_session(
        mock, USER_DID, "alice.bsky.app", "your-feed", NOW, requested_limit=30, has_cursor=False
    )
    track_interaction(
        mock, USER_DID, "interactionLike", "your-feed", None, NOW, username="alice.bsky.app"
    )
    for call in mock.capture.call_args_list:
        assert call.kwargs["distinct_id"] == USER_DID


def test_feature_flags_are_still_evaluated_on_the_did():
    # A rename must not re-roll a user's flag bucket, so flag evaluation stays
    # keyed on the DID even though the handle now rides along on every event.
    mock = MagicMock()
    evaluate_feature_flags(mock, USER_DID, [FAIL_FAST_FLAG, SECONDARY_TEST_FLAG])
    mock.evaluate_flags.assert_called_once_with(
        USER_DID,
        flag_keys=[FAIL_FAST_FLAG, SECONDARY_TEST_FLAG],
        person_properties={"is_internal": False},
    )


def test_track_interaction_captures_event_without_uri():
    mock = MagicMock()
    track_interaction(mock, USER_DID, "requestMore", "your-feed", None, NOW)
    mock.capture.assert_called_once_with(
        distinct_id=USER_DID,
        event="requestMore",
        properties={
            "feed_name": "your-feed",
            "heavy_ranker_score": None,
            "author_did": None,
            "$set": {"is_internal": False},
            **ANNOTATIONS,
        },
        timestamp=NOW,
    )


# ---------------------------------------------------------------------------
# Event annotations (surface / schema_version)
# ---------------------------------------------------------------------------


def test_surface_identifies_this_service():
    # The frontend stamps "greenearth_web" (see frontend PostHogAnalyticsService);
    # both producers share one PostHog project, so the values must not collide.
    assert EVENT_SURFACE == "greenearth_api"


def test_annotate_adds_surface_and_schema_version():
    assert annotate_event_properties({"feed_name": "your-feed"}) == {
        "feed_name": "your-feed",
        "surface": "greenearth_api",
        "schema_version": EVENT_SCHEMA_VERSION,
    }


def test_annotate_does_not_mutate_the_callers_dict():
    properties = {"feed_name": "your-feed"}
    annotate_event_properties(properties)
    assert properties == {"feed_name": "your-feed"}


def test_annotations_win_over_caller_supplied_properties():
    # The partition key must be un-overwritable: an event property named
    # "surface" can't be allowed to silently move events to another producer.
    annotated = annotate_event_properties({"surface": "not_the_api", "schema_version": 99})
    assert annotated["surface"] == "greenearth_api"
    assert annotated["schema_version"] == EVENT_SCHEMA_VERSION


def test_every_captured_event_carries_the_annotations():
    mock = MagicMock()
    track_session(
        mock, USER_DID, "alice.bsky.app", "your-feed", NOW, requested_limit=30, has_cursor=False
    )
    track_session(mock, USER_DID, None, "your-feed", NOW, requested_limit=30, has_cursor=False)
    track_interaction(mock, USER_DID, "interactionLike", "your-feed", "at://did/post/1", NOW)
    track_interaction(mock, USER_DID, "requestMore", "your-feed", None, NOW)
    track_redirect(mock, "slug", "https://example.com", {"utm_source": "bsky"})

    assert mock.capture.call_count == 5
    for call in mock.capture.call_args_list:
        properties = call.kwargs["properties"]
        assert properties["surface"] == "greenearth_api"
        assert properties["schema_version"] == EVENT_SCHEMA_VERSION


def test_track_redirect_is_annotated_and_keeps_its_utm_params():
    # redirectClicked is keyed on a pseudo-user rather than a DID, but it is
    # still API-origin and must land on the same side of the surface partition.
    mock = MagicMock()
    track_redirect(mock, "launch", "https://example.com", {"utm_source": "bsky"})
    mock.capture.assert_called_once_with(
        distinct_id="redirect_service",
        event="redirectClicked",
        properties={
            "slug": "launch",
            "to": "https://example.com",
            "utm_source": "bsky",
            **ANNOTATIONS,
        },
    )


def test_track_redirect_none_client_is_noop():
    track_redirect(None, "launch", "https://example.com", {})


def test_real_posthog_client_is_disabled_in_tests():
    """The global conftest fixture must force every real Posthog client to
    be disabled, so a stray GE_POSTHOG_API_KEY in a developer's environment
    can never cause a test run to send live analytics events."""
    client = init_posthog_client("phc_key", "https://us.i.posthog.com")
    assert client.disabled is True


def test_evaluate_feature_flags_none_client_returns_no_snapshot():
    assert evaluate_feature_flags(
        None,
        "did:plc:abc123",
        [FAIL_FAST_FLAG, SECONDARY_TEST_FLAG],
    ) is None


def test_evaluate_feature_flags_uses_one_sdk_request_without_accessing_flags():
    mock = MagicMock()
    flags = MagicMock(spec=FeatureFlagEvaluations)
    mock.evaluate_flags.return_value = flags

    result = evaluate_feature_flags(
        mock,
        "did:plc:abc123",
        [FAIL_FAST_FLAG, SECONDARY_TEST_FLAG],
    )

    assert result is flags
    flags.get_flag.assert_not_called()
    flags.is_enabled.assert_not_called()
    mock.evaluate_flags.assert_called_once_with(
        "did:plc:abc123",
        flag_keys=[FAIL_FAST_FLAG, SECONDARY_TEST_FLAG],
        person_properties={"is_internal": False},
    )


def test_evaluate_feature_flags_sdk_exception_returns_no_snapshot():
    mock = MagicMock()
    mock.evaluate_flags.side_effect = RuntimeError("network error")
    assert evaluate_feature_flags(
        mock,
        "did:plc:abc123",
        [FAIL_FAST_FLAG, SECONDARY_TEST_FLAG],
    ) is None


@pytest.mark.parametrize("value", [True, False, "variant", "", None])
def test_evaluated_flags_emit_exposure_only_when_accessed(value):
    # Exercise the real SDK snapshot while mocking both HTTP and event capture.
    client = Posthog("phc_test", send=False)
    response = {"featureFlags": {SECONDARY_TEST_FLAG: True}}
    if value is not None:
        response["featureFlags"][FAIL_FAST_FLAG] = value
    with (
        patch("posthog.client.flags", return_value=response) as request,
        patch.object(client, "capture") as capture,
        patch.object(client, "disabled", False),
    ):
        flags = evaluate_feature_flags(client, USER_DID, [FAIL_FAST_FLAG, SECONDARY_TEST_FLAG])
        assert flags is not None
        request.assert_called_once()
        capture.assert_not_called()

        assert bool(flags.get_flag(FAIL_FAST_FLAG)) is bool(value)

    capture.assert_called_once()
    assert capture.call_args.args == ("$feature_flag_called",)
    assert capture.call_args.kwargs["distinct_id"] == USER_DID
    properties = capture.call_args.kwargs["properties"]
    assert properties["$feature_flag"] == FAIL_FAST_FLAG
    assert properties["$feature_flag_response"] == value


def test_llm_cg_enabled_is_closed_without_posthog_client(monkeypatch):
    monkeypatch.delenv("GE_LLM_CG_OPEN", raising=False)
    assert llm_cg_enabled(None, USER_DID) is False


def test_llm_cg_enabled_local_override_opens_it(monkeypatch):
    monkeypatch.setenv("GE_LLM_CG_OPEN", "true")
    assert llm_cg_enabled(None, USER_DID) is True
    mock = MagicMock()
    assert llm_cg_enabled(mock, USER_DID) is True
    mock.evaluate_flags.assert_not_called()


@pytest.mark.parametrize("value", [True, False, "variant", "", None])
def test_llm_cg_enabled_follows_the_flag(monkeypatch, value):
    monkeypatch.delenv("GE_LLM_CG_OPEN", raising=False)
    mock = MagicMock()
    flags = MagicMock(spec=FeatureFlagEvaluations)
    flags.get_flag.return_value = value
    mock.evaluate_flags.return_value = flags
    assert llm_cg_enabled(mock, USER_DID) is bool(value)
    mock.evaluate_flags.assert_called_once_with(
        USER_DID, flag_keys=["llm-cg"], person_properties={"is_internal": False}
    )
    flags.get_flag.assert_called_once_with("llm-cg")


def test_llm_cg_enabled_is_closed_when_evaluation_fails(monkeypatch):
    monkeypatch.delenv("GE_LLM_CG_OPEN", raising=False)
    mock = MagicMock()
    mock.evaluate_flags.side_effect = RuntimeError("quota")
    assert llm_cg_enabled(mock, USER_DID) is False


@pytest.mark.parametrize("value", [True, False, "true", "variant", "", 1, 0, None])
def test_request_less_heavy_ranker_requires_boolean_true(value):
    client = MagicMock()
    flags = MagicMock(spec=FeatureFlagEvaluations)
    flags.get_flag.return_value = value
    client.evaluate_flags.return_value = flags

    assert request_less_heavy_ranker_enabled(client, USER_DID) is (value is True)

    client.evaluate_flags.assert_called_once_with(
        USER_DID,
        flag_keys=[REQUEST_LESS_HEAVY_RANKER_FLAG],
        person_properties={"is_internal": False},
    )
    flags.get_flag.assert_called_once_with("request-less-heavy-ranker")


def test_request_less_heavy_ranker_is_disabled_without_posthog(monkeypatch):
    monkeypatch.setenv("GE_LLM_CG_OPEN", "true")

    assert request_less_heavy_ranker_enabled(None, USER_DID) is False


def test_request_less_heavy_ranker_is_disabled_without_flag_snapshot():
    client = MagicMock()
    client.evaluate_flags.return_value = None

    assert request_less_heavy_ranker_enabled(client, USER_DID) is False


@pytest.mark.parametrize("remote_error", [False, True], ids=["missing-flag", "network-error"])
def test_request_less_heavy_ranker_is_disabled_for_unresolved_sdk_evaluation(remote_error):
    client = Posthog("phc_test", host="https://posthog.invalid", send=False)
    try:
        # Exercise the SDK's empty snapshot after either a missing flag or a
        # swallowed remote error, with HTTP and exposure events kept offline.
        with (
            patch(
                "posthog.client.flags",
                return_value={"featureFlags": {}},
                side_effect=ConnectionError("PostHog unavailable") if remote_error else None,
            ) as request,
            patch.object(client, "capture"),
            patch.object(client, "disabled", False),
        ):
            assert request_less_heavy_ranker_enabled(client, USER_DID) is False
            request.assert_called_once()
    finally:
        client.shutdown()


@pytest.mark.parametrize("failure_source", ["evaluation", "access"])
def test_request_less_heavy_ranker_is_disabled_when_flag_lookup_fails(failure_source):
    client = MagicMock()
    flags = MagicMock(spec=FeatureFlagEvaluations)
    client.evaluate_flags.return_value = flags
    if failure_source == "evaluation":
        client.evaluate_flags.side_effect = RuntimeError("PostHog unavailable")
    else:
        flags.get_flag.side_effect = RuntimeError("Cannot access flag")

    assert request_less_heavy_ranker_enabled(client, USER_DID) is False


def test_annotate_stamps_endpoint_only_on_a_request_path():
    from app.lib.request_context import reset_endpoint, set_endpoint

    token = set_endpoint("slate_generate")
    try:
        assert annotate_event_properties({"feed_name": "partner"}) == {
            "feed_name": "partner",
            "endpoint": "slate_generate",
            **ANNOTATIONS,
        }
    finally:
        reset_endpoint(token)
    assert "endpoint" not in annotate_event_properties({"feed_name": "partner"})


def test_track_slate_generated_captures_keyed_on_user_did():
    client = MagicMock()
    track_slate_generated(
        client,
        user_did=USER_DID,
        feed_name="partner-feed",
        api_key_id="abcd1234",
        requested_limit=20,
        has_cursor=False,
        generators=["external", "popularity"],
        rankers=["heavy_ranker"],
        external_candidate_count=12,
        item_count=20,
        served_from="preview",
        preview=False,
        timestamp=NOW,
    )
    client.capture.assert_called_once_with(
        distinct_id=USER_DID,
        event="slateGenerated",
        properties={
            "feed_name": "partner-feed",
            "api_key_id": "abcd1234",
            "requested_limit": 20,
            "has_cursor": False,
            "generators": ["external", "popularity"],
            "rankers": ["heavy_ranker"],
            "external_candidate_count": 12,
            "item_count": 20,
            "served_from": "preview",
            "preview": False,
            **ANNOTATIONS,
        },
        timestamp=NOW,
    )


def test_track_slate_generated_is_a_noop_without_a_client():
    track_slate_generated(
        None,
        user_did=USER_DID,
        feed_name="partner-feed",
        api_key_id="abcd1234",
        requested_limit=20,
        has_cursor=True,
        generators=[],
        rankers=None,
        external_candidate_count=0,
        item_count=0,
        served_from="generated",
        preview=True,
        timestamp=NOW,
    )


TEAM_DID = "did:plc:s4tl2ajfsnstzuxtegl7r33g"  # caterpie-internal, in internal_users.json


def test_team_accounts_are_sent_as_internal():
    mock = MagicMock()
    evaluate_feature_flags(mock, TEAM_DID, [FAIL_FAST_FLAG])
    assert mock.evaluate_flags.call_args.kwargs["person_properties"] == {"is_internal": True}


def test_a_flag_targeting_is_internal_evaluates_locally():
    # The targeting this change expects in PostHog: a release condition on the
    # is_internal person property. With the definitions loaded, the SDK must
    # decide it without a /flags request (only_evaluate_locally would omit it).
    client = Posthog("phc_test", host="https://posthog.invalid", secret_key="phs_test", send=False)
    # conftest disables every client; this one is offline (no host, no sending).
    client.disabled = False
    client.feature_flags = [
        {
            "id": 1,
            "key": FAIL_FAST_FLAG,
            "active": True,
            "filters": {
                "groups": [
                    {
                        "properties": [
                            {"key": "is_internal", "operator": "exact", "value": ["true"],
                             "type": "person"}
                        ],
                        "rollout_percentage": 100,
                    }
                ]
            },
        }
    ]
    with patch.object(client, "_get_flags_decision", side_effect=AssertionError("remote call")):
        for did, expected in ((TEAM_DID, True), (USER_DID, False)):
            snapshot = client.evaluate_flags(
                did,
                flag_keys=[FAIL_FAST_FLAG],
                person_properties={"is_internal": did == TEAM_DID},
                only_evaluate_locally=True,
            )
            assert FAIL_FAST_FLAG in snapshot.keys
            assert snapshot.get_flag(FAIL_FAST_FLAG) is expected
    client.shutdown()
