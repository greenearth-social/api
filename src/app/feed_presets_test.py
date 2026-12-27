"""Preset definitions and the rule that reports a stored preset (frontend#144)."""

from __future__ import annotations

from typing import get_args

import pytest

from . import feed_presets as presets_module
from .documents import FeedPreferencesDocument, SourceWeightsDocument, UserDocument
from .feed_presets import (
    PRESET_EXEMPT_CONTROLS,
    PRESET_MATCH_TOLERANCE,
    feed_presets,
    matches_preset,
    preset_definition,
    reported_preset,
    with_reported_preset,
)
from .feeds import FEEDS
from .lib.feed_preferences import CONTROL_DEFAULTS
from .models import PresetKey
from .models_feed_transparency import FeedPreferences

KEYS = list(get_args(PresetKey))


def _picked(key: str, **changes) -> FeedPreferencesDocument:
    definition = preset_definition("your-feed", key)
    assert definition is not None
    return definition.model_copy(update={"preset": key, **changes})


def _weights(**shares: float) -> SourceWeightsDocument:
    return SourceWeightsDocument.model_validate(shares)


# ---------------------------------------------------------------------------
# Definitions
# ---------------------------------------------------------------------------


def test_your_feed_keys_match_preset_key_in_display_order():
    assert [key for key, _ in feed_presets("your-feed")] == KEYS == [
        "calmer",
        "people",
        "ideas",
        "balanced",
    ]


@pytest.mark.parametrize("feed_name", ["best-of-friends", "random", "unknown"])
def test_other_feeds_have_no_presets(feed_name):
    assert feed_presets(feed_name) == ()
    assert preset_definition(feed_name, "calmer") is None


@pytest.mark.parametrize("key", KEYS)
def test_every_bundle_validates_and_sets_exactly_your_feed_controls(key):
    definition = preset_definition("your-feed", key)
    assert definition is not None
    dumped = definition.model_dump(exclude_none=True)

    assert set(dumped) == set(FEEDS["your-feed"].controls) - PRESET_EXEMPT_CONTROLS
    assert FeedPreferencesDocument.model_validate(dumped) == definition
    api = FeedPreferences.model_validate(dumped)
    assert api.preset is None
    assert api.model_dump(exclude_none=True) == dumped


@pytest.mark.parametrize("key", KEYS)
def test_source_shares_sum_to_one_without_a_prompt_share(key):
    definition = preset_definition("your-feed", key)
    assert definition is not None and definition.source_weights is not None
    shares = definition.source_weights.model_dump()

    assert shares["llm"] == 0.0
    assert sum(shares.values()) == pytest.approx(1.0, abs=1e-9)


def test_balanced_equals_control_defaults():
    balanced = preset_definition("your-feed", "balanced")
    assert balanced is not None

    assert balanced.model_dump(exclude_none=True) == {
        control: (
            value.model_dump() if isinstance(value, SourceWeightsDocument) else value
        )
        for control, value in CONTROL_DEFAULTS.items()
        if control in FEEDS["your-feed"].controls and control not in PRESET_EXEMPT_CONTROLS
    }


def test_approved_values():
    expected = {
        "calmer": ((0.39, 0.29, 0.26, 0.06), 0.85, 0.0, 2, 0.9, 0.9),
        "people": ((0.52, 0.34, 0.11, 0.03), 0.5, 0.5, 5, 0.5, 0.1),
        "ideas": ((0.13, 0.18, 0.40, 0.29), 0.7, 0.5, 2, 0.9, 0.5),
        "balanced": ((0.30, 0.20, 0.25, 0.25), 0.5, 0.5, 5, 0.7, 0.7),
    }
    for key, definition in feed_presets("your-feed"):
        weights = definition.source_weights
        assert weights is not None
        assert (
            (weights.following, weights.network_likes, weights.authors_topics, weights.popular),
            definition.purpose,
            definition.politics,
            definition.freshness,
            definition.author_penalty,
            definition.topic_penalty,
        ) == expected[key]


# ---------------------------------------------------------------------------
# Reporting rule (option b)
# ---------------------------------------------------------------------------


def test_tolerance_is_one_millionth():
    assert PRESET_MATCH_TOLERANCE == 1e-6


@pytest.mark.parametrize("key", KEYS)
def test_matching_values_report_the_preset(key):
    assert reported_preset("your-feed", _picked(key)) == key


@pytest.mark.parametrize(
    "changes",
    [
        {"purpose": 0.85 + 5e-7},
        {"politics": 4e-7},
        {"author_penalty": 0.9 - 9e-7},
        {
            "source_weights": _weights(
                following=0.39 + 5e-7, network_likes=0.29, authors_topics=0.26, popular=0.06 - 5e-7
            )
        },
    ],
    ids=["purpose", "politics", "author_penalty", "source_weights"],
)
def test_difference_inside_tolerance_still_reports(changes):
    assert reported_preset("your-feed", _picked("calmer", **changes)) == "calmer"


@pytest.mark.parametrize(
    "changes",
    [
        {"purpose": 0.85 + 2e-6},
        {"politics": 0.5},
        {"freshness": 3},
        {"author_penalty": 0.8},
        {"topic_penalty": 0.9 - 2e-6},
        {
            "source_weights": _weights(
                following=0.40, network_likes=0.28, authors_topics=0.26, popular=0.06
            )
        },
    ],
    ids=["purpose", "politics", "freshness", "author_penalty", "topic_penalty", "sources"],
)
def test_change_beyond_tolerance_reports_none(changes):
    preferences = _picked("calmer", **changes)

    assert reported_preset("your-feed", preferences) is None
    # Reporting never rewrites the stored key.
    assert preferences.preset == "calmer"


def test_a_prompt_share_never_matches():
    weights = _weights(
        following=0.30, network_likes=0.20, authors_topics=0.25, popular=0.15, llm=0.10
    )

    assert reported_preset("your-feed", _picked("balanced", source_weights=weights)) is None


def test_missing_controls_never_match():
    preferences = FeedPreferencesDocument(freshness=2, preset="calmer")

    assert reported_preset("your-feed", preferences) is None


@pytest.mark.parametrize(
    ("feed_name", "preset"),
    [("your-feed", None), ("your-feed", "retired"), ("random", "calmer")],
    ids=["no-key", "retired-key", "feed-without-presets"],
)
def test_unknown_or_missing_key_reports_none(feed_name, preset):
    preferences = _picked("calmer").model_copy(update={"preset": preset})

    assert reported_preset(feed_name, preferences) is None


def test_definition_change_hides_the_preset_for_earlier_pickers(monkeypatch):
    earlier_pick = _picked("calmer")
    retuned = earlier_pick.model_copy(update={"preset": None, "freshness": 3})
    monkeypatch.setitem(
        presets_module._PRESETS,
        "your-feed",
        tuple(
            (key, retuned if key == "calmer" else bundle)
            for key, bundle in feed_presets("your-feed")
        ),
    )

    assert reported_preset("your-feed", earlier_pick) is None
    assert earlier_pick.preset == "calmer"
    assert reported_preset("your-feed", retuned.model_copy(update={"preset": "calmer"})) == (
        "calmer"
    )


def test_matches_preset_ignores_the_preset_field():
    definition = preset_definition("your-feed", "people")
    assert definition is not None

    assert matches_preset(definition.model_copy(update={"preset": "ideas"}), definition)


# ---------------------------------------------------------------------------
# with_reported_preset
# ---------------------------------------------------------------------------


def _resolved(key: str) -> FeedPreferencesDocument:
    definition = preset_definition("your-feed", key)
    assert definition is not None
    return definition


@pytest.mark.parametrize(
    "user",
    [
        None,
        UserDocument(user_did="did:plc:u"),
        UserDocument(user_did="did:plc:u", feed_preferences={"your-feed": _resolved("calmer")}),
    ],
    ids=["no-user", "no-saved-feed", "never-picked"],
)
def test_with_reported_preset_leaves_users_without_a_stored_key(user):
    assert with_reported_preset(_resolved("calmer"), user, "your-feed").preset is None


@pytest.mark.parametrize(
    ("resolved_key", "expected"), [("calmer", "calmer"), ("people", None)]
)
def test_with_reported_preset_reports_only_while_matching(resolved_key, expected):
    user = UserDocument(
        user_did="did:plc:u",
        feed_preferences={"your-feed": _picked("calmer")},
    )
    resolved = _resolved(resolved_key)

    result = with_reported_preset(resolved, user, "your-feed")

    assert result.preset == expected
    assert result.model_dump(exclude={"preset"}) == resolved.model_dump(exclude={"preset"})
    assert user.feed_preferences["your-feed"].preset == "calmer"
