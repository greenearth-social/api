"""Rules for the posts we add to a feed ourselves: the pinned post, survey and favorite video."""

from __future__ import annotations

import random

from ..documents import UserDocument
from ..models import FeedConfig

SURVEY_POST_POSITION = 6  # 1-indexed position in the first page where the survey post appears
SURVEY_POST_MIN_VISITS = 3  # minimum initial loads before the survey is shown
SURVEY_POST_COOLDOWN_DAYS = 7  # days between survey showings (triggered by interactionSeen)
FAVORITE_VIDEO_POST_PROBABILITY = 0.25  # share of eligible first-page loads that get the video
FAVORITE_VIDEO_POST_MIN_POSITION = 6  # 1-indexed; the video always lands below the top 5


def _pinned_post_uris(feed_cfg: FeedConfig) -> set[str]:
    """All top-post variants that must never leak into the organic slate."""
    if feed_cfg.pinned_post_uri is None:
        return set()
    return {
        uri
        for uri in (
            feed_cfg.pinned_post_uri,
            feed_cfg.explore_pinned_post_uri,
            feed_cfg.returning_pinned_post_uri,
        )
        if uri
    }


def _has_visited_settings(user_doc: UserDocument | None) -> bool:
    return user_doc is not None and user_doc.settings_visited_at is not None


def _select_pinned_post_uri(
    feed_name: str,
    feed_cfg: FeedConfig,
    is_explore_preview: bool,
    user_doc: UserDocument | None,
) -> str | None:
    """Choose the first-page top post for the Bluesky surface and user state."""
    if feed_cfg.pinned_post_uri is None:
        return None
    if feed_name != "your-feed":
        return feed_cfg.pinned_post_uri
    if is_explore_preview:
        return feed_cfg.explore_pinned_post_uri or feed_cfg.pinned_post_uri
    if _has_visited_settings(user_doc):
        return feed_cfg.returning_pinned_post_uri or feed_cfg.pinned_post_uri
    return feed_cfg.pinned_post_uri


def _select_favorite_video_post_uri(
    feed_cfg: FeedConfig,
    is_explore_preview: bool,
    user_doc: UserDocument | None,
) -> str | None:
    """Roll for the "how to favorite this feed" video on a first-page load.

    Only users outside Explore who have not visited Settings are eligible; they
    get the video on ``FAVORITE_VIDEO_POST_PROBABILITY`` of their loads.
    """
    if feed_cfg.favorite_video_post_uri is None:
        return None
    if is_explore_preview or _has_visited_settings(user_doc):
        return None
    if random.random() >= FAVORITE_VIDEO_POST_PROBABILITY:
        return None
    return feed_cfg.favorite_video_post_uri
