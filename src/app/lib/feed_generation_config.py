"""Turns a feed's config and the user's settings into one request's generation inputs."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass

from ..documents import FeedPreferencesDocument, SourceWeightsDocument, UserDocument
from ..feeds import FEEDS, FOLLOWED_USERS_ONLY_GENERATORS
from ..models import FeedConfig, GeneratorSpec
from .feed_preferences import configured_controls, resolve_feed_preferences
from .freshness import DEFAULT_FRESHNESS_INDEX, max_age_hours_for_freshness


def _with_purpose_weights(feed_cfg: FeedConfig, purpose: float) -> FeedConfig:
    """Return a request-local feed config with the user's purpose weights.

    Purpose is the constructive share of the combined rank score. Engaging
    rankers receive the complementary share. Feed templates are module-level
    shared objects, so both model copies are required to keep user preferences
    isolated between requests.
    """
    rank_template = feed_cfg.rank_request_template
    if rank_template is None:
        return feed_cfg

    engaging_names = {"heavy_ranker", "heavy_ranker_empty_history"}
    updated = False
    models = []
    for model in rank_template.models:
        if model.name in engaging_names:
            models.append(model.model_copy(update={"weight": 1.0 - purpose}))
            updated = True
        elif model.name == "perspective":
            models.append(model.model_copy(update={"weight": purpose}))
            updated = True
        else:
            models.append(model)

    if not updated:
        return feed_cfg
    return feed_cfg.model_copy(
        update={"rank_request_template": rank_template.model_copy(update={"models": models})}
    )


def _with_politics_multiplier(feed_cfg: FeedConfig, politics: float) -> FeedConfig:
    """Return a request-local feed config with the user's politics multiplier.

    The politics multiplier gets applied to the combined rank score.
    """
    rank_template = feed_cfg.rank_request_template
    if rank_template is None:
        return feed_cfg

    return feed_cfg.model_copy(
        update={"rank_request_template": rank_template.model_copy(update={"politics": politics})}
    )


def _source_generators(
    weights: SourceWeightsDocument,
) -> list[GeneratorSpec]:
    """Build a request-local candidate mix from an atomic source preference."""
    if (
        weights.following == 1.0
        and weights.network_likes == 0.0
        and weights.authors_topics == 0.0
        and weights.popular == 0.0
    ):
        return FOLLOWED_USERS_ONLY_GENERATORS
    configured = [
        ("followed_users", weights.following),
        ("two_tower", weights.authors_topics),
        ("popularity", weights.popular),
        ("network_likes", weights.network_likes),
        ("llm_query_vector", weights.llm),
    ]

    return [GeneratorSpec(name=name, weight=weight) for name, weight in configured if weight > 0]


@dataclass(frozen=True)
class _ConfiguredGeneration:
    feed_cfg: FeedConfig
    effective_preferences: FeedPreferencesDocument
    generators_override: dict[str, list[GeneratorSpec]]
    max_age_hours: int
    preference_fingerprint: str


def _configured_generation(
    feed_name: str,
    user_doc: UserDocument | None,
    *,
    preference_patch: FeedPreferencesDocument | None = None,
) -> _ConfiguredGeneration:
    """Resolve every settings-controlled input shared by serving and Preview."""
    feed_cfg = FEEDS[feed_name]
    effective = resolve_feed_preferences(user_doc, feed_name)
    if preference_patch is not None:
        effective_data = effective.model_dump(exclude_none=True)
        effective_data.update(preference_patch.model_dump(exclude_unset=True, exclude_none=True))
        effective = FeedPreferencesDocument.model_validate(effective_data)

    controls = configured_controls(feed_name)
    if "purpose" in controls:
        assert effective.purpose is not None
        feed_cfg = _with_purpose_weights(feed_cfg, effective.purpose)
    if "politics" in controls:
        assert effective.politics is not None
        feed_cfg = _with_politics_multiplier(feed_cfg, effective.politics)
    if "author_penalty" in controls or "topic_penalty" in controls:
        assert effective.author_penalty is not None
        assert effective.topic_penalty is not None
        feed_cfg = feed_cfg.model_copy(
            update={
                "author_penalty_setting": effective.author_penalty,
                "topic_penalty_setting": effective.topic_penalty,
            }
        )

    generators_override: dict[str, list[GeneratorSpec]] = {}
    if "source_weights" in controls:
        source_weights = effective.source_weights
        assert source_weights is not None
        generators_override = {"generators": _source_generators(source_weights)}

    freshness_index = (
        int(effective.freshness)
        if "freshness" in controls and effective.freshness is not None
        else DEFAULT_FRESHNESS_INDEX
    )
    max_age_hours = max_age_hours_for_freshness(freshness_index)
    realized_generators = generators_override.get(
        "generators", feed_cfg.gen_request_template.generators
    )
    fingerprint_payload = {
        "feed_name": feed_name,
        "preferences": effective.model_dump(include=set(controls), exclude_none=True),
        "generators": [generator.model_dump(mode="json") for generator in realized_generators],
        "max_age_hours": max_age_hours,
    }
    preference_fingerprint = hashlib.sha256(
        json.dumps(fingerprint_payload, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    return _ConfiguredGeneration(
        feed_cfg=feed_cfg,
        effective_preferences=effective,
        generators_override=generators_override,
        max_age_hours=max_age_hours,
        preference_fingerprint=preference_fingerprint,
    )
