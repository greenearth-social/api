"""Tests for turning settings into generation inputs."""

import pytest

from ..documents import FeedPreferencesDocument, SourceWeightsDocument, UserDocument
from ..feeds import FEEDS


@pytest.mark.parametrize(
    ("weights", "expected_generator"),
    [
        (
            SourceWeightsDocument(
                following=1.0,
                network_likes=0.0,
                authors_topics=0.0,
                popular=0.0,
            ),
            "followed_users",
        ),
        (
            SourceWeightsDocument(
                following=0.0,
                network_likes=1.0,
                authors_topics=0.0,
                popular=0.0,
            ),
            "network_likes",
        ),
        (
            SourceWeightsDocument(
                following=0.0,
                network_likes=0.0,
                authors_topics=1.0,
                popular=0.0,
            ),
            "two_tower",
        ),
        (
            SourceWeightsDocument(
                following=0.0,
                network_likes=0.0,
                authors_topics=0.0,
                popular=0.0,
                llm=1.0,
            ),
            "llm_query_vector",
        ),
    ],
)
def test_configured_generation_preserves_exact_single_source_weights(
    weights: SourceWeightsDocument,
    expected_generator: str,
):
    from ..lib.feed_generation_config import _configured_generation

    user = UserDocument(
        user_did="did:plc:testuser",
        feed_preferences={
            "your-feed": FeedPreferencesDocument(
                source_weights=weights,
                freshness=5,
                purpose=0.5,
            )
        },
    )

    configured = _configured_generation("your-feed", user)

    assert [
        (generator.name, generator.weight)
        for generator in configured.generators_override["generators"]
    ] == [(expected_generator, 1.0)]
    assert configured.effective_preferences.source_weights == weights
    assert configured.preference_fingerprint


@pytest.mark.parametrize("politics", [0.0, 1.0, 2.0])
def test_configured_generation_applies_politics_to_request_local_rank_template(politics):
    from ..lib.feed_generation_config import _configured_generation

    original_rank_template = FEEDS["your-feed"].rank_request_template
    user = UserDocument(
        user_did="did:plc:testuser",
        feed_preferences={
            "your-feed": FeedPreferencesDocument(politics=politics),
        },
    )

    configured = _configured_generation("your-feed", user)
    defaults = _configured_generation("your-feed", None)

    assert configured.effective_preferences.politics == politics
    assert configured.feed_cfg.rank_request_template is not None
    assert configured.feed_cfg.rank_request_template.politics == politics
    assert defaults.feed_cfg.rank_request_template is not None
    assert defaults.feed_cfg.rank_request_template.politics == 0.5
    assert configured.preference_fingerprint != defaults.preference_fingerprint
    assert FEEDS["your-feed"].rank_request_template is original_rank_template
    assert original_rank_template is not None
    assert original_rank_template.politics == 1.0


def test_100_percent_following_and_best_of_friends_share_pipeline_configuration():
    from ..lib.feed_generation_config import _configured_generation

    shared = FeedPreferencesDocument(freshness=3, purpose=0.65)
    user = UserDocument(
        user_did="did:plc:testuser",
        feed_preferences={
            "your-feed": shared.model_copy(
                update={
                    "source_weights": SourceWeightsDocument(
                        following=1.0,
                        network_likes=0.0,
                        authors_topics=0.0,
                        popular=0.0,
                    )
                }
            ),
            "best-of-friends": shared,
        },
    )

    following = _configured_generation("your-feed", user)
    friends = _configured_generation("best-of-friends", user)

    assert (
        following.generators_override["generators"]
        == friends.feed_cfg.gen_request_template.generators
    )
    assert following.max_age_hours == friends.max_age_hours
    assert following.feed_cfg.max_render_share == friends.feed_cfg.max_render_share
    assert following.feed_cfg.min_rank_score == friends.feed_cfg.min_rank_score
    assert following.feed_cfg.min_mmr_score == friends.feed_cfg.min_mmr_score
    assert following.feed_cfg.rank_request_template == friends.feed_cfg.rank_request_template
