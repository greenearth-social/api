"""Posts to keep out of a user's next slate: already seen, or discarded by an earlier run."""

from __future__ import annotations

import asyncio
import logging

from ..models import FeedConfig
from .firestore_post_history import (
    get_recent_discarded_uris,
    get_recent_seen_uris,
    record_discarded_posts,
)
from .injected_posts import _pinned_post_uris
from .telemetry import firestore_op

logger = logging.getLogger(__name__)


async def user_exclusions(
    db,
    user_did: str,
    *,
    include_seen: bool,
    include_discarded: bool,
) -> list[str]:
    """The user's recently-seen posts and discarded unusable or low-scoring posts.

    Fail-soft on each source: a Firestore hiccup should degrade the feature
    (possible repeats) rather than break feed serving, so errors are logged and
    yield an empty list. Shared with the slate API, which applies both.
    """

    async def _seen() -> list[str]:
        if not include_seen:
            return []
        try:
            async with firestore_op(logger, "seen_posts_get"):
                return await get_recent_seen_uris(db, user_did)
        except Exception:
            logger.exception("Failed to fetch seen posts for user '%s'", user_did)
            return []

    async def _discarded() -> list[str]:
        if not include_discarded:
            return []
        try:
            async with firestore_op(logger, "discarded_posts_get"):
                return await get_recent_discarded_uris(db, user_did)
        except Exception:
            logger.exception("Failed to fetch discarded posts for user '%s'", user_did)
            return []

    seen_uris, discarded_uris = await asyncio.gather(_seen(), _discarded())
    return [*seen_uris, *discarded_uris]


async def _generation_exclusions(
    db,
    user_did: str,
    feed_cfg: FeedConfig,
    *,
    include_seen: bool = True,
) -> list[str]:
    """Fetch post URIs to exclude from candidate generation, de-duped.

    Combines every contextual top-post URI, the user's recently-seen posts (for feeds with
    ``exclude_seen_posts``) and previously discarded unusable or low-scoring posts
    (for feeds with a ``min_rank_score`` floor).
    """
    user_uris = await user_exclusions(
        db,
        user_did,
        include_seen=include_seen and feed_cfg.exclude_seen_posts,
        include_discarded=feed_cfg.min_rank_score is not None,
    )
    return list(dict.fromkeys([*sorted(_pinned_post_uris(feed_cfg)), *user_uris]))


async def _record_discarded(
    db, user_did: str, post_uris: list[str], *, load_test: bool = False
) -> None:
    """Persist discarded post URIs in the background; failures are logged.

    Load-test traffic writes to the user's separate load-test bucket so the
    exclusion path is exercised without polluting their real discarded set.
    """
    try:
        await record_discarded_posts(db, user_did, post_uris, load_test=load_test)
    except Exception:
        logger.exception("Failed to record discarded posts for user '%s'", user_did)
