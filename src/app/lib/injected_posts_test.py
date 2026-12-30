"""Tests for choosing the pinned post and the favorite video post."""

from datetime import UTC, datetime
from unittest.mock import patch

from ..documents import UserDocument
from ..feeds import FEEDS


class TestContextualPinnedPostSelection:
    def test_uses_explore_preview_and_settings_visit_without_presumed_pinned(self):
        from ..lib.injected_posts import _select_pinned_post_uri

        cfg = FEEDS["your-feed"].model_copy(
            update={
                "pinned_post_uri": "at://first-time",
                "explore_pinned_post_uri": "at://explore",
                "returning_pinned_post_uri": "at://returning",
            }
        )
        new_user = UserDocument(user_did="did:plc:new", presumed_pinned=True)
        returning_user = UserDocument(
            user_did="did:plc:returning",
            settings_visited_at=datetime(2026, 9, 20, tzinfo=UTC),
        )

        assert _select_pinned_post_uri("your-feed", cfg, False, new_user) == "at://first-time"
        assert _select_pinned_post_uri("your-feed", cfg, True, new_user) == "at://explore"
        assert _select_pinned_post_uri("your-feed", cfg, True, returning_user) == "at://explore"
        assert _select_pinned_post_uri("your-feed", cfg, False, returning_user) == "at://returning"

    def test_other_feeds_keep_their_existing_pin(self):
        from ..lib.injected_posts import _select_pinned_post_uri

        cfg = FEEDS["random"].model_copy(update={"pinned_post_uri": "at://random"})
        assert _select_pinned_post_uri("random", cfg, True, None) == "at://random"


# ---------------------------------------------------------------------------
# "How to favorite this feed" video post injection
# ---------------------------------------------------------------------------


class TestFavoriteVideoPostSelection:
    VIDEO_URI = "at://did:plc:notifyauthor/app.bsky.feed.post/favoritevideo"

    def _cfg(self):
        return FEEDS["your-feed"].model_copy(update={"favorite_video_post_uri": self.VIDEO_URI})

    def test_offered_to_pre_settings_users_when_the_roll_succeeds(self):
        from ..lib.injected_posts import (
            FAVORITE_VIDEO_POST_PROBABILITY,
            _select_favorite_video_post_uri,
        )

        new_user = UserDocument(user_did="did:plc:new")
        with patch("app.lib.injected_posts.random") as rng:
            rng.random.return_value = FAVORITE_VIDEO_POST_PROBABILITY - 0.01
            assert _select_favorite_video_post_uri(self._cfg(), False, new_user) == self.VIDEO_URI
            assert _select_favorite_video_post_uri(self._cfg(), False, None) == self.VIDEO_URI

    def test_skipped_when_the_roll_fails(self):
        from ..lib.injected_posts import (
            FAVORITE_VIDEO_POST_PROBABILITY,
            _select_favorite_video_post_uri,
        )

        new_user = UserDocument(user_did="did:plc:new")
        with patch("app.lib.injected_posts.random") as rng:
            rng.random.return_value = FAVORITE_VIDEO_POST_PROBABILITY
            assert _select_favorite_video_post_uri(self._cfg(), False, new_user) is None

    def test_never_offered_to_explore_or_settings_visitors(self):
        from ..lib.injected_posts import _select_favorite_video_post_uri

        new_user = UserDocument(user_did="did:plc:new")
        returning_user = UserDocument(
            user_did="did:plc:returning",
            settings_visited_at=datetime(2026, 9, 20, tzinfo=UTC),
        )
        with patch("app.lib.injected_posts.random") as rng:
            rng.random.return_value = 0.0
            assert _select_favorite_video_post_uri(self._cfg(), True, new_user) is None
            assert _select_favorite_video_post_uri(self._cfg(), False, returning_user) is None

    def test_skipped_when_the_feed_has_no_video_post(self):
        from ..lib.injected_posts import _select_favorite_video_post_uri

        cfg = FEEDS["your-feed"].model_copy(update={"favorite_video_post_uri": None})
        with patch("app.lib.injected_posts.random") as rng:
            rng.random.return_value = 0.0
            assert _select_favorite_video_post_uri(cfg, False, None) is None

    def test_registered_as_a_managed_video_post(self):
        from .. import ux_posts

        assert ux_posts.FAVORITE_YOUR_FEED in ux_posts.MANAGED_POSTS
        assert ux_posts.FAVORITE_YOUR_FEED in ux_posts.VIDEO_POSTS
