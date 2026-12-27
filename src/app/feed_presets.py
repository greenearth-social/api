"""Settings presets: named bundles of existing feed controls.

The backend holds the authoritative definitions (frontend#144), so a preset's
values can be retuned without a frontend release. A user's preference document
stores the key they last picked, as sent. Responses report that key only while
the saved controls still match the preset's *current* definition, so two people
reported on the same preset always have the same settings.

Must not import ``lib.firestore``: that module imports this one.
"""

from __future__ import annotations

from typing import Any

from .documents import FeedPreferencesDocument, SourceWeightsDocument, UserDocument
from .feeds import FEEDS
from .lib.feed_preferences import CONTROL_DEFAULTS, preference_source
from .models import PresetKey

# Absolute tolerance per float value when matching saved controls to a preset,
# the same as the source-weights sum check. Integers (freshness) match exactly.
PRESET_MATCH_TOLERANCE = 1e-6

# Controls no preset sets. The second-prompt multiplier (#566) acts on the
# person's own prompt, so picking a preset leaves it where they put it.
PRESET_EXEMPT_CONTROLS: frozenset[str] = frozenset({"llm_filter"})

_BALANCED = FeedPreferencesDocument.model_validate(
    {
        control: CONTROL_DEFAULTS[control]
        for control in FEEDS["your-feed"].controls
        if control not in PRESET_EXEMPT_CONTROLS
    }
)

# Per feed, in display order. Values from the prototype's "Tune, on top of your
# feed" screen, source shares normalized to 100 with its largest-remainder rule.
# Every bundle sets each your-feed control except the exempt ones.
_PRESETS: dict[str, tuple[tuple[PresetKey, FeedPreferencesDocument], ...]] = {
    "your-feed": (
        (
            "calmer",
            FeedPreferencesDocument(
                source_weights=SourceWeightsDocument(
                    following=0.39, network_likes=0.29, authors_topics=0.26, popular=0.06
                ),
                purpose=0.85,
                politics=0.0,
                freshness=2,
                author_penalty=0.9,
                topic_penalty=0.9,
            ),
        ),
        (
            "people",
            FeedPreferencesDocument(
                source_weights=SourceWeightsDocument(
                    following=0.52, network_likes=0.34, authors_topics=0.11, popular=0.03
                ),
                purpose=0.5,
                politics=0.5,
                freshness=5,
                author_penalty=0.5,
                topic_penalty=0.1,
            ),
        ),
        (
            "ideas",
            FeedPreferencesDocument(
                source_weights=SourceWeightsDocument(
                    following=0.13, network_likes=0.18, authors_topics=0.40, popular=0.29
                ),
                purpose=0.7,
                politics=0.5,
                freshness=2,
                author_penalty=0.9,
                topic_penalty=0.5,
            ),
        ),
        # MySky's default: kept equal to CONTROL_DEFAULTS so the two cannot drift.
        ("balanced", _BALANCED),
    ),
}


def feed_presets(feed_name: str) -> tuple[tuple[PresetKey, FeedPreferencesDocument], ...]:
    """Return a feed's presets in display order; empty when it has none."""
    return _PRESETS.get(feed_name, ())


def preset_definition(feed_name: str, key: str) -> FeedPreferencesDocument | None:
    """Return the current definition of one preset, or None if not configured."""
    return next((bundle for name, bundle in feed_presets(feed_name) if name == key), None)


def _values_match(expected: Any, actual: Any) -> bool:
    if isinstance(expected, dict):
        return isinstance(actual, dict) and all(
            _values_match(value, actual.get(field)) for field, value in expected.items()
        )
    if isinstance(expected, float):
        return isinstance(actual, int | float) and abs(actual - expected) <= PRESET_MATCH_TOLERANCE
    return actual == expected


def matches_preset(
    preferences: FeedPreferencesDocument, definition: FeedPreferencesDocument
) -> bool:
    """Whether every control a preset sets has that value in ``preferences``."""
    expected = definition.model_dump(exclude_none=True)
    actual = preferences.model_dump(include=set(expected))
    return all(_values_match(value, actual.get(field)) for field, value in expected.items())


def reported_preset(feed_name: str, preferences: FeedPreferencesDocument) -> str | None:
    """The stored preset key, while the controls still match its current definition."""
    key = preferences.preset
    if key is None:
        return None
    definition = preset_definition(feed_name, key)
    if definition is None or not matches_preset(preferences, definition):
        return None
    return key


def with_reported_preset(
    resolved: FeedPreferencesDocument, user: UserDocument | None, feed_name: str
) -> FeedPreferencesDocument:
    """Add the user's stored preset to resolved controls, when it still matches."""
    stored = user.feed_preferences.get(preference_source(feed_name)) if user is not None else None
    if stored is None or stored.preset is None:
        return resolved
    with_key = resolved.model_copy(update={"preset": stored.preset})
    return resolved.model_copy(update={"preset": reported_preset(feed_name, with_key)})
