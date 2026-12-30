"""Tests for user settings and feature flags reaching the pipeline."""

from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from ...documents import FeedCacheDocument
from ...feeds import FEEDS
from ...main import app
from ...models import FeedCursor
from .support import (
    BEST_OF_FRIENDS_FEED_URI,
    COLD_START_FEED_URI,
    CUTOFF_PREVIEW_FEED_URI,
    FEED_URI,
    RANDOM_FEED_URI,
    RANKED_FEED_RKEY,
    RANKED_FEED_URI,
    _feature_flags,
    client,
)

# ---------------------------------------------------------------------------
# Source-weight override and Social Radius migration
# ---------------------------------------------------------------------------


class TestSourceWeightsOverride:
    """Generator weights resolve from atomic settings or legacy presets."""

    @pytest.fixture(autouse=True)
    def _mock_auth(self):
        with patch(
            "app.routers.xrpc.verify_auth_header",
            new_callable=AsyncMock,
            return_value="did:plc:testuser",
        ):
            yield

    @pytest.fixture(autouse=True)
    def _mock_upsert(self):
        with (
            patch("app.lib.feed_load_records.upsert_user", new_callable=AsyncMock),
            patch("app.lib.feed_load_records.upsert_feed_activity", new_callable=AsyncMock),
        ):
            yield

    @patch("app.routers.xrpc.get_user")
    @patch("app.lib.slate_pipeline.run_ranking_pipeline", new_callable=AsyncMock)
    def test_applies_social_radius_preset_0(self, mock_pipeline, mock_get_user):
        """social_radius=0 (Friends) → followed_users-heavy weights."""
        from ...documents import UserDocument
        from ...feeds import SOCIAL_RADIUS_PRESETS
        from ...lib.slate_pipeline import PipelineResult

        mock_get_user.return_value = UserDocument(
            user_did="did:plc:testuser",
            social_radius=0,
            freshness=1,
        )
        mock_pipeline.return_value = PipelineResult(["at://dummy/1", "at://dummy/2"], [])

        resp = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": RANKED_FEED_URI, "limit": 30},
        )

        assert resp.status_code == 200
        gen_request = mock_pipeline.call_args.args[1]
        assert gen_request.generators == SOCIAL_RADIUS_PRESETS[0]
        assert gen_request.max_age_hours == 12

    @patch("app.routers.xrpc.get_user")
    @patch("app.lib.slate_pipeline.run_ranking_pipeline", new_callable=AsyncMock)
    def test_applies_social_radius_preset_4(self, mock_pipeline, mock_get_user):
        """social_radius=4 (Everyone) → popularity-heavy weights."""
        from ...documents import UserDocument
        from ...feeds import SOCIAL_RADIUS_PRESETS
        from ...lib.slate_pipeline import PipelineResult

        mock_get_user.return_value = UserDocument(
            user_did="did:plc:testuser",
            social_radius=4,
        )
        mock_pipeline.return_value = PipelineResult(["at://dummy/1", "at://dummy/2"], [])

        resp = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": RANKED_FEED_URI, "limit": 30},
        )

        assert resp.status_code == 200
        gen_request = mock_pipeline.call_args.args[1]
        assert gen_request.generators == SOCIAL_RADIUS_PRESETS[4]

    @patch("app.routers.xrpc.get_user")
    @patch("app.lib.slate_pipeline.run_ranking_pipeline", new_callable=AsyncMock)
    def test_applies_custom_source_weights(self, mock_pipeline, mock_get_user):
        from ...documents import FeedPreferencesDocument, SourceWeightsDocument, UserDocument
        from ...lib.slate_pipeline import PipelineResult

        mock_get_user.return_value = UserDocument(
            user_did="did:plc:testuser",
            feed_preferences={
                "your-feed": FeedPreferencesDocument(
                    source_weights=SourceWeightsDocument(
                        following=0.4,
                        network_likes=0.2,
                        authors_topics=0.15,
                        popular=0.25,
                    )
                )
            },
        )
        mock_pipeline.return_value = PipelineResult(["at://dummy/1"], [])

        response = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": RANKED_FEED_URI, "limit": 30},
        )

        assert response.status_code == 200
        gen_request = mock_pipeline.call_args.args[1]
        assert [(g.name, g.weight) for g in gen_request.generators] == [
            ("followed_users", 0.4),
            ("two_tower", 0.15),
            ("popularity", 0.25),
            ("network_likes", 0.2),
        ]

    @patch("app.routers.xrpc.evaluate_feature_flags")
    @patch("app.routers.xrpc.get_user")
    @patch("app.lib.slate_pipeline.run_ranking_pipeline", new_callable=AsyncMock)
    def test_cold_start_ignores_social_radius(
        self,
        mock_pipeline,
        mock_get_user,
        mock_feature_flags,
    ):
        """Cold-start keeps its fixed popularity and average-embedding mix."""
        from ...documents import UserDocument
        from ...lib.slate_pipeline import PipelineResult

        mock_get_user.return_value = UserDocument(
            user_did="did:plc:testuser",
            social_radius=4,
        )
        mock_pipeline.return_value = PipelineResult(["at://dummy/1"], [])

        resp = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": COLD_START_FEED_URI, "limit": 30},
        )

        assert resp.status_code == 200
        gen_request = mock_pipeline.call_args.args[1]
        assert [(generator.name, generator.weight) for generator in gen_request.generators] == [
            ("popularity", 0.5),
            ("two_tower_empty_history", 0.5),
        ]
        mock_feature_flags.assert_not_called()

    @patch("app.routers.xrpc.get_user")
    @patch("app.lib.slate_pipeline.run_ranking_pipeline", new_callable=AsyncMock)
    def test_default_radius_when_missing(self, mock_pipeline, mock_get_user):
        """User doc without social_radius field → defaults to 3 (balanced)."""
        from ...documents import UserDocument
        from ...feeds import DEFAULT_SOCIAL_RADIUS, SOCIAL_RADIUS_PRESETS
        from ...lib.slate_pipeline import PipelineResult

        mock_get_user.return_value = UserDocument(
            user_did="did:plc:testuser",
        )
        mock_pipeline.return_value = PipelineResult(["at://dummy/1"], [])

        resp = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": RANKED_FEED_URI, "limit": 30},
        )

        assert resp.status_code == 200
        gen_request = mock_pipeline.call_args.args[1]
        assert gen_request.generators == SOCIAL_RADIUS_PRESETS[DEFAULT_SOCIAL_RADIUS]
        assert gen_request.max_age_hours == 168

    @patch("app.routers.xrpc.get_user")
    @patch("app.lib.slate_pipeline.run_ranking_pipeline", new_callable=AsyncMock)
    def test_no_override_for_non_your_feed(self, mock_pipeline, mock_get_user):
        """best-of-friends is unaffected by social_radius."""
        from ...documents import UserDocument
        from ...lib.slate_pipeline import PipelineResult

        mock_get_user.return_value = UserDocument(
            user_did="did:plc:testuser",
            social_radius=0,
        )
        mock_pipeline.return_value = PipelineResult(["at://dummy/1"], [])

        resp = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": BEST_OF_FRIENDS_FEED_URI, "limit": 30},
        )

        assert resp.status_code == 200
        gen_request = mock_pipeline.call_args.args[1]
        assert len(gen_request.generators) == 1
        assert gen_request.generators[0].name == "followed_users"
        assert gen_request.generators[0].weight == 1.0

    @patch("app.routers.xrpc.get_user")
    @patch("app.lib.slate_pipeline.run_ranking_pipeline", new_callable=AsyncMock)
    def test_fallen_back_to_defaults_when_user_has_no_doc(self, mock_pipeline, mock_get_user):
        """User doc is None → no override, defaults used."""
        from ...feeds import DEFAULT_SOCIAL_RADIUS, SOCIAL_RADIUS_PRESETS
        from ...lib.slate_pipeline import PipelineResult

        mock_get_user.return_value = None
        mock_pipeline.return_value = PipelineResult(["at://dummy/1"], [])

        resp = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": RANKED_FEED_URI, "limit": 30},
        )

        assert resp.status_code == 200
        gen_request = mock_pipeline.call_args.args[1]
        assert gen_request.generators == SOCIAL_RADIUS_PRESETS[DEFAULT_SOCIAL_RADIUS]

    @pytest.mark.parametrize(
        "feed_uri",
        (RANKED_FEED_URI, FEED_URI, CUTOFF_PREVIEW_FEED_URI),
    )
    @patch(
        "app.routers.xrpc.evaluate_feature_flags",
        return_value=_feature_flags(False),
    )
    @patch("app.routers.xrpc.get_posthog_client")
    @patch("app.routers.xrpc.get_user")
    @patch("app.lib.slate_pipeline.run_ranking_pipeline", new_callable=AsyncMock)
    def test_network_likes_presets_only_evaluate_fail_fast_flag(
        self,
        mock_pipeline,
        mock_get_user,
        mock_get_posthog_client,
        mock_feature_flags,
        feed_uri,
    ):
        from ...documents import UserDocument
        from ...feeds import SOCIAL_RADIUS_PRESETS
        from ...lib.slate_pipeline import PipelineResult

        mock_get_user.return_value = UserDocument(
            user_did="did:plc:testuser",
            social_radius=3,
        )
        mock_pipeline.return_value = PipelineResult(["at://dummy/1"], [])

        resp = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": feed_uri, "limit": 30},
        )

        assert resp.status_code == 200
        gen_request = mock_pipeline.call_args.args[1]
        assert gen_request.generators == SOCIAL_RADIUS_PRESETS[3]
        mock_feature_flags.assert_called_once_with(
            mock_get_posthog_client.return_value,
            "did:plc:testuser",
            ["fail-fast-feed"],
        )

    @pytest.mark.parametrize(
        "feed_uri",
        (RANKED_FEED_URI, FEED_URI, CUTOFF_PREVIEW_FEED_URI),
    )
    @patch("app.routers.xrpc.evaluate_feature_flags")
    @patch("app.routers.xrpc.get_posthog_client", return_value=None)
    @patch("app.routers.xrpc.get_user")
    @patch("app.lib.slate_pipeline.run_ranking_pipeline", new_callable=AsyncMock)
    def test_missing_posthog_client_uses_network_likes_defaults(
        self,
        mock_pipeline,
        mock_get_user,
        mock_get_posthog_client,
        mock_feature_flags,
        feed_uri,
    ):
        from ...documents import UserDocument
        from ...feeds import SOCIAL_RADIUS_PRESETS
        from ...lib.slate_pipeline import PipelineResult

        mock_get_user.return_value = UserDocument(
            user_did="did:plc:testuser",
            social_radius=3,
        )
        mock_pipeline.return_value = PipelineResult(["at://dummy/1"], [])

        resp = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": feed_uri, "limit": 30},
        )

        assert resp.status_code == 200
        gen_request = mock_pipeline.call_args.args[1]
        assert gen_request.generators == SOCIAL_RADIUS_PRESETS[3]
        mock_get_posthog_client.assert_any_call()
        mock_feature_flags.assert_not_called()

    @patch(
        "app.routers.xrpc.evaluate_feature_flags",
        return_value=_feature_flags(False),
    )
    @patch("app.routers.xrpc.get_posthog_client")
    @patch("app.routers.xrpc.get_user")
    @patch("app.lib.slate_pipeline.run_ranking_pipeline", new_callable=AsyncMock)
    def test_posthog_client_preserves_explicit_custom_weights(
        self,
        mock_pipeline,
        mock_get_user,
        _mock_get_posthog_client,
        _mock_feature_flags,
    ):
        from ...documents import FeedPreferencesDocument, SourceWeightsDocument, UserDocument
        from ...lib.slate_pipeline import PipelineResult

        mock_get_user.return_value = UserDocument(
            user_did="did:plc:testuser",
            feed_preferences={
                "your-feed": FeedPreferencesDocument(
                    source_weights=SourceWeightsDocument(
                        following=0.4,
                        network_likes=0.2,
                        authors_topics=0.1,
                        popular=0.3,
                    )
                )
            },
        )
        mock_pipeline.return_value = PipelineResult(["at://dummy/1"], [])

        response = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": RANKED_FEED_URI, "limit": 30},
        )

        assert response.status_code == 200
        generators = mock_pipeline.call_args.args[1].generators
        assert [(generator.name, generator.weight) for generator in generators] == [
            ("followed_users", 0.4),
            ("two_tower", 0.1),
            ("popularity", 0.3),
            ("network_likes", 0.2),
        ]


class TestPurposeOverride:
    """Ranker weights are overridden based on user_doc.purpose."""

    @pytest.mark.parametrize(
        ("feed_name", "engaging_name"),
        [
            ("your-feed", "heavy_ranker"),
            ("best-of-friends", "heavy_ranker"),
            ("cutoff-preview", "heavy_ranker"),
            ("cold-start", "heavy_ranker_empty_history"),
        ],
    )
    @pytest.mark.parametrize("purpose", [0.0, 0.5, 1.0])
    def test_applies_complementary_weights_to_ranked_feeds(self, feed_name, engaging_name, purpose):
        from ...lib.feed_generation_config import _with_purpose_weights

        original = FEEDS[feed_name]
        adjusted = _with_purpose_weights(original, purpose)
        assert adjusted.rank_request_template is not None
        weights = {model.name: model.weight for model in adjusted.rank_request_template.models}

        assert weights[engaging_name] == pytest.approx(1.0 - purpose)
        assert weights["perspective"] == pytest.approx(purpose)
        assert original.rank_request_template is not None
        assert [model.weight for model in original.rank_request_template.models] == [1.0, 1.0]

    def test_unranked_feed_is_unchanged(self):
        from ...lib.feed_generation_config import _with_purpose_weights

        original = FEEDS["random"]
        assert _with_purpose_weights(original, 0.8) is original

    @pytest.fixture(autouse=True)
    def _mock_auth(self):
        with patch(
            "app.routers.xrpc.verify_auth_header",
            new_callable=AsyncMock,
            return_value="did:plc:testuser",
        ):
            yield

    @pytest.fixture(autouse=True)
    def _mock_upsert(self):
        with (
            patch("app.lib.feed_load_records.upsert_user", new_callable=AsyncMock),
            patch("app.lib.feed_load_records.upsert_feed_activity", new_callable=AsyncMock),
        ):
            yield

    @patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=None)
    @patch("app.lib.slate_pipeline.run_ranking_pipeline", new_callable=AsyncMock)
    def test_missing_user_uses_balanced_weights(self, mock_pipeline, _mock_get_user):
        from ...lib.slate_pipeline import PipelineResult

        mock_pipeline.return_value = PipelineResult(["at://dummy/1"], [])

        response = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": RANKED_FEED_URI, "limit": 30},
        )

        assert response.status_code == 200
        feed_cfg = mock_pipeline.call_args.args[0]
        assert feed_cfg.rank_request_template is not None
        assert [model.weight for model in feed_cfg.rank_request_template.models] == [0.5, 0.5]


class TestFeedScopedControls:
    @pytest.fixture(autouse=True)
    def _mock_auth_and_upserts(self):
        with (
            patch(
                "app.routers.xrpc.verify_auth_header",
                new_callable=AsyncMock,
                return_value="did:plc:testuser",
            ),
            patch("app.lib.feed_load_records.upsert_user", new_callable=AsyncMock),
            patch("app.lib.feed_load_records.upsert_feed_activity", new_callable=AsyncMock),
        ):
            yield

    @pytest.mark.parametrize(
        ("feed_uri", "expected_hours", "expected_weights"),
        [
            (RANKED_FEED_URI, 6, [0.2, 0.8]),
            (BEST_OF_FRIENDS_FEED_URI, 24, [0.65, 0.35]),
            (RANDOM_FEED_URI, 72, None),
            (COLD_START_FEED_URI, 168, [1.0, 1.0]),
            (FEED_URI, 6, None),
        ],
    )
    @patch("app.routers.xrpc.get_user", new_callable=AsyncMock)
    @patch("app.lib.slate_pipeline.run_ranking_pipeline", new_callable=AsyncMock)
    def test_pipeline_uses_only_the_selected_feed_preferences(
        self,
        mock_pipeline,
        mock_get_user,
        feed_uri,
        expected_hours,
        expected_weights,
    ):
        from ...documents import FeedPreferencesDocument, UserDocument
        from ...lib.slate_pipeline import PipelineResult

        mock_get_user.return_value = UserDocument(
            user_did="did:plc:testuser",
            # Legacy values deliberately differ so configured nested values
            # prove they win, while the unconfigured internal feed uses defaults.
            freshness=1,
            purpose=0.5,
            feed_preferences={
                "your-feed": FeedPreferencesDocument(social_radius=4, freshness=0, purpose=0.8),
                "best-of-friends": FeedPreferencesDocument(freshness=2, purpose=0.35),
                "random": FeedPreferencesDocument(freshness=4),
            },
        )
        mock_pipeline.return_value = PipelineResult(["at://dummy/1"], [])

        response = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": feed_uri, "limit": 30},
        )

        assert response.status_code == 200
        feed_cfg = mock_pipeline.call_args.args[0]
        gen_request = mock_pipeline.call_args.args[1]
        assert gen_request.max_age_hours == expected_hours
        if expected_weights is not None:
            assert feed_cfg.rank_request_template is not None
            assert [
                model.weight for model in feed_cfg.rank_request_template.models
            ] == pytest.approx(expected_weights)
        elif feed_cfg.rank_request_template is not None:
            assert [model.weight for model in feed_cfg.rank_request_template.models] == [1.0, 1.0]


class TestCandidateBatch:
    """Every authenticated feed uses the same 200-candidate cap."""

    @pytest.fixture(autouse=True)
    def _mock_authenticated_user(self):
        with patch(
            "app.routers.xrpc.verify_auth_header",
            new_callable=AsyncMock,
            return_value="did:plc:testuser",
        ):
            yield

    @pytest.fixture(autouse=True)
    def _mock_firestore(self):
        with (
            patch("app.lib.feed_load_records.upsert_user", new_callable=AsyncMock),
            patch("app.lib.feed_load_records.upsert_feed_activity", new_callable=AsyncMock),
            patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=None),
        ):
            yield

    @pytest.mark.parametrize("has_posthog_client", [False, True])
    def test_initial_candidate_batch(self, has_posthog_client):
        from ...lib.slate_pipeline import PipelineResult

        pipeline = AsyncMock(return_value=PipelineResult([], []))
        flags = _feature_flags(False)
        with (
            patch(
                "app.routers.xrpc.get_posthog_client",
                return_value=MagicMock() if has_posthog_client else None,
            ),
            patch("app.routers.xrpc.evaluate_feature_flags", return_value=flags),
            patch("app.lib.slate_pipeline.run_ranking_pipeline", pipeline),
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI, "limit": 50},
            )

        assert response.status_code == 200
        assert pipeline.call_args.args[1].num_candidates == 200

    def test_cursor_regeneration_batch(self):
        from ...lib.slate_pipeline import PipelineResult

        cache_id = "candidate-batch-regeneration"
        app.state.feed_cache._docs[cache_id] = FeedCacheDocument(
            items=["at://cached/1"],
            expires_at=datetime.now(UTC) + timedelta(minutes=10),
            user_did="did:plc:testuser",
            feed_name=RANKED_FEED_RKEY,
        )
        cursor = FeedCursor(id=cache_id, offset=1).encode()
        pipeline = AsyncMock(return_value=PipelineResult([], []))
        flags = _feature_flags(False)
        with (
            patch("app.routers.xrpc.get_posthog_client", return_value=MagicMock()),
            patch("app.routers.xrpc.evaluate_feature_flags", return_value=flags),
            patch("app.lib.slate_pipeline.run_ranking_pipeline", pipeline),
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={
                    "feed": RANKED_FEED_URI,
                    "limit": 50,
                    "cursor": cursor,
                },
            )

        assert response.status_code == 200
        assert pipeline.call_args.args[1].num_candidates == 200

    def test_candidate_batch_for_other_feeds(self):
        from ...lib.slate_pipeline import PipelineResult

        pipeline = AsyncMock(return_value=PipelineResult([], []))
        evaluate_flags = MagicMock(return_value=_feature_flags(False))
        posthog_client = MagicMock()
        with (
            patch("app.routers.xrpc.get_posthog_client", return_value=posthog_client),
            patch("app.routers.xrpc.evaluate_feature_flags", evaluate_flags),
            patch("app.lib.slate_pipeline.run_ranking_pipeline", pipeline),
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": BEST_OF_FRIENDS_FEED_URI, "limit": 50},
            )

        assert response.status_code == 200
        evaluate_flags.assert_called_once_with(
            posthog_client,
            "did:plc:testuser",
            ["fail-fast-feed"],
        )
        assert pipeline.call_args.args[1].num_candidates == 200


class TestFailFastFeatureFlag:
    """Verify that get_feed_skeleton evaluates the PostHog flag and wires it to fail_fast()."""

    @pytest.fixture(autouse=True)
    def _mock_authenticated_user(self):
        with patch(
            "app.routers.xrpc.verify_auth_header",
            new_callable=AsyncMock,
            return_value="did:plc:testuser",
        ):
            yield

    @pytest.fixture(autouse=True)
    def _mock_firestore_upsert(self):
        with (
            patch("app.lib.feed_load_records.upsert_user", new_callable=AsyncMock),
            patch("app.lib.feed_load_records.upsert_feed_activity", new_callable=AsyncMock),
            patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=None),
        ):
            yield

    @pytest.fixture(autouse=True)
    def _mock_pipeline(self):
        empty_snapshot = MagicMock()
        empty_snapshot.items = []
        empty_snapshot.generator_diagnostics = []
        empty_snapshot.items_meta = []
        with patch(
            "app.lib.feed_pipeline._run_pipeline_capturing",
            new_callable=AsyncMock,
            return_value=(empty_snapshot, []),
        ):
            yield

    @pytest.mark.parametrize("limit", [1, 9, 30])
    def test_flag_enabled_calls_set_fail_fast_true(self, limit):
        """When PostHog returns True for the user, set_fail_fast_for_request(True) is called."""
        mock_ph = MagicMock()
        flags = _feature_flags(True)

        with (
            patch("app.routers.xrpc.get_posthog_client", return_value=mock_ph),
            patch(
                "app.routers.xrpc.evaluate_feature_flags",
                return_value=flags,
            ) as evaluate_flags,
            patch("app.routers.xrpc.set_fail_fast_for_request") as mock_set,
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI, "limit": limit},
            )

        assert response.status_code == 200
        evaluate_flags.assert_called_once_with(mock_ph, "did:plc:testuser", ["fail-fast-feed"])
        flags.get_flag.assert_called_once_with("fail-fast-feed")
        mock_set.assert_called_once_with(True)

    @pytest.mark.parametrize("feed_uri", [RANKED_FEED_URI, BEST_OF_FRIENDS_FEED_URI])
    @pytest.mark.parametrize("limit", [2, 8])
    def test_explore_previews_use_defaults_without_evaluating_flags(self, feed_uri, limit):
        """Explore prefetches skip PostHog even for users whose flag would be enabled."""
        flags = _feature_flags(True)
        with (
            patch("app.routers.xrpc.get_posthog_client", return_value=MagicMock()),
            patch(
                "app.routers.xrpc.evaluate_feature_flags",
                return_value=flags,
            ) as evaluate_flags,
            patch("app.routers.xrpc.set_fail_fast_for_request") as mock_set,
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": feed_uri, "limit": limit},
            )

        assert response.status_code == 200
        evaluate_flags.assert_not_called()
        flags.get_flag.assert_not_called()
        mock_set.assert_called_once_with(False)

    @pytest.mark.parametrize("limit", [2, 8])
    def test_small_cursor_pages_still_evaluate_flags(self, limit):
        from ...lib.feed_generation_config import _configured_generation

        # A small continuation page is scrolling, so it still uses the user's flags.
        cache_id = "small-cursor-feature-flags"
        uris = [f"at://cached/{index}" for index in range(10)]
        app.state.feed_cache._docs[cache_id] = FeedCacheDocument(
            items=uris,
            expires_at=datetime.now(UTC) + timedelta(minutes=10),
            user_did="did:plc:testuser",
            feed_name=RANKED_FEED_RKEY,
            preference_fingerprint=_configured_generation(
                RANKED_FEED_RKEY, None
            ).preference_fingerprint,
        )
        cursor = FeedCursor(id=cache_id, offset=1).encode()
        mock_ph = MagicMock()
        flags = _feature_flags(True)

        with (
            patch("app.routers.xrpc.get_posthog_client", return_value=mock_ph),
            patch(
                "app.routers.xrpc.evaluate_feature_flags",
                return_value=flags,
            ) as evaluate_flags,
            patch("app.routers.xrpc.set_fail_fast_for_request") as mock_set,
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI, "limit": limit, "cursor": cursor},
            )

        assert response.status_code == 200
        assert [item["post"] for item in response.json()["feed"]] == uris[1 : 1 + limit]
        evaluate_flags.assert_called_once_with(mock_ph, "did:plc:testuser", ["fail-fast-feed"])
        flags.get_flag.assert_called_once_with("fail-fast-feed")
        mock_set.assert_called_once_with(True)

    @pytest.mark.parametrize(
        ("flag_value", "expected_fail_fast"),
        [(False, False), (None, False), ("enabled", True), ("", False)],
    )
    def test_flag_value_preserves_boolean_coercion(self, flag_value, expected_fail_fast):
        """Missing flags and multivariate values keep their previous boolean behavior."""
        mock_ph = MagicMock()
        flags = _feature_flags(flag_value)

        with (
            patch("app.routers.xrpc.get_posthog_client", return_value=mock_ph),
            patch(
                "app.routers.xrpc.evaluate_feature_flags",
                return_value=flags,
            ),
            patch("app.routers.xrpc.set_fail_fast_for_request") as mock_set,
        ):
            client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI},
            )

        flags.get_flag.assert_called_once_with("fail-fast-feed")
        mock_set.assert_called_once_with(expected_fail_fast)

    def test_failed_flag_evaluation_calls_set_fail_fast_false(self):
        with (
            patch("app.routers.xrpc.get_posthog_client", return_value=MagicMock()),
            patch("app.routers.xrpc.evaluate_feature_flags", return_value=None),
            patch("app.routers.xrpc.set_fail_fast_for_request") as mock_set,
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI},
            )

        assert response.status_code == 200
        mock_set.assert_called_once_with(False)

    def test_none_posthog_client_calls_set_fail_fast_false(self):
        """When PostHog client is None (local dev), set_fail_fast_for_request(False) is called."""
        flags = _feature_flags(True)
        with (
            patch("app.routers.xrpc.get_posthog_client", return_value=None),
            patch(
                "app.routers.xrpc.evaluate_feature_flags", return_value=flags
            ) as evaluate_flags,
            patch("app.routers.xrpc.set_fail_fast_for_request") as mock_set,
        ):
            client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI},
            )

        evaluate_flags.assert_not_called()
        flags.get_flag.assert_not_called()
        mock_set.assert_called_once_with(False)
