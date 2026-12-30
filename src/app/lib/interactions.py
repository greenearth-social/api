"""Verifies and records what ``sendInteractions`` reports, for our feeds and slates."""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime

from ..documents import InteractionDocument
from ..feeds import FEEDS
from ..models_xrpc import Interaction
from .feed_context import decode_feed_context
from .feed_settings_analytics import record_feed_settings_state
from .firestore import (
    get_user,
    record_interactions,
    record_user_post_seen,
    update_survey_post_seen,
)
from .firestore_post_history import record_seen_posts
from .posthog_client import get_posthog_client, track_interaction

logger = logging.getLogger(__name__)

# Recognised interaction event names, stored without their
# ``app.bsky.feed.defs#`` lexicon prefix. Unknown events are still stored — this
# set is for reference and lightweight logging only.
INTERACTION_EVENTS = frozenset(
    {
        "requestLess",
        "requestMore",
        "clickthroughItem",
        "clickthroughAuthor",
        "clickthroughEmbed",
        "interactionSeen",
        "interactionLike",
        "interactionRepost",
        "interactionReply",
        "interactionQuote",
        "interactionShare",
    }
)


def _short_event(event: str | None) -> str:
    """Strip the ``app.bsky.feed.defs#`` lexicon prefix, keeping the event name.

    Falls back to the original value when stripping would leave nothing (e.g. a
    value ending in ``#``), so a non-empty event is never replaced with "".
    """
    if not event:
        return ""
    return event.rsplit("#", 1)[-1] or event


async def _record_interactions(db, interactions: list[Interaction]) -> None:
    """Verify each interaction's feedContext and persist the valid ones.

    The signed feedContext is the trust anchor: interactions with a missing or
    forged token are dropped (and logged) rather than written, so the public
    endpoint can't be used to poison the data. Runs as a background task.

    ``interactionSeen`` items are additionally appended to the user's seen-posts
    buckets so they can be excluded from future feed generations -- but only for
    slate feeds and feeds whose config has ``exclude_seen_posts`` enabled. The raw
    interaction is always stored regardless.
    """
    # Seen URIs collected per user so we can record them with a single write
    # per user after the per-interaction loop. Keyed by (did, load_test) so a
    # load-test session's seen posts land in that user's separate load-test
    # bucket instead of polluting their real exclusion data.
    seen_by_user: dict[tuple[str, bool], list[str]] = {}
    post_seen_users: set[str] = set()
    # Written together after the loop: one Firestore commit, not one per item.
    docs: list[InteractionDocument] = []

    # Handles for the PostHog identity properties, memoized so a batch of
    # interactions from one user costs one Firestore read rather than one per
    # item. Read from the user doc that _record_session already wrote, rather
    # than re-resolving against the PLC directory.
    handles: dict[str, str | None] = {}

    async def _handle_for(user_did: str) -> str | None:
        if user_did not in handles:
            try:
                user = await get_user(db, user_did)
                handles[user_did] = user.username if user else None
            except Exception:
                logger.warning(
                    "Could not load handle for %s; tracking interaction without it",
                    user_did,
                    exc_info=True,
                )
                handles[user_did] = None
        return handles[user_did]

    for ix in interactions:
        payload = decode_feed_context(ix.feed_context or "")
        if payload is None:
            logger.warning("Dropping interaction with missing/invalid feedContext")
            continue

        event = _short_event(ix.event)
        if event and event not in INTERACTION_EVENTS:
            logger.warning("Recording interaction with unrecognized event: %s", event)

        feed_cfg = FEEDS.get(payload.feed)
        if event == "interactionSeen" and ix.item and not payload.lt:
            post_seen_users.add(payload.did)
        # A token for a feed outside FEEDS was issued by the slate API, whose
        # generation always excludes seen posts.
        # Known bug, api#708: a slate may use one of our feed names, and then
        # gets that feed's exclude_seen_posts.
        if (
            event == "interactionSeen"
            and ix.item
            and (feed_cfg is None or feed_cfg.exclude_seen_posts)
        ):
            seen_by_user.setdefault((payload.did, payload.lt), []).append(ix.item)

        if (
            event == "interactionSeen"
            and ix.item
            and feed_cfg is not None
            and feed_cfg.survey_post_uri
            and ix.item == feed_cfg.survey_post_uri
            and not payload.lt
        ):
            try:
                await update_survey_post_seen(db, payload.did)
            except Exception:
                logger.exception(
                    "Failed to update survey_post_last_seen_at for user '%s'", payload.did
                )

        # Post metadata is valid only for the URI bound into its signed token.
        # Legacy tokens and mismatched items still record the interaction.
        metadata_matches = payload.uri is not None and payload.uri == ix.item
        doc = InteractionDocument(
            user_did=payload.did,
            item_uri=ix.item,
            event=event,
            feed_name=payload.feed,
            request_id=payload.rid,
            feed_generated_at=datetime.fromtimestamp(payload.iat, tz=UTC),
            load_test=payload.lt,
            heavy_ranker_score=payload.hrs if metadata_matches else None,
            author_did=payload.adid if metadata_matches else None,
        )
        docs.append(doc)

        # Load-test interactions are never sent to PostHog — test traffic must
        # not inflate real analytics.
        if event and not payload.lt:
            try:
                track_interaction(
                    get_posthog_client(),
                    payload.did,
                    event,
                    payload.feed,
                    ix.item,
                    doc.created_at,
                    username=await _handle_for(payload.did),
                    heavy_ranker_score=doc.heavy_ranker_score,
                    author_did=doc.author_did,
                )
            except Exception:
                logger.exception(
                    "Failed to track PostHog interaction '%s' for user '%s'", event, payload.did
                )

    async def _write_interactions() -> None:
        if not docs:
            return
        try:
            await record_interactions(db, docs)
        except Exception:
            logger.exception(
                "Failed to record %d interaction(s) for %d user(s)",
                len(docs),
                len({doc.user_did for doc in docs}),
            )

    async def _write_seen(did: str, load_test: bool, uris: list[str]) -> None:
        try:
            await record_seen_posts(db, did, uris, load_test=load_test)
        except Exception:
            logger.exception("Failed to record seen posts for user '%s'", did)

    # The writes are independent, and each logs its own failure.
    await asyncio.gather(
        _write_interactions(),
        *(_write_seen(did, lt, uris) for (did, lt), uris in seen_by_user.items()),
    )

    for did in post_seen_users:
        try:
            if await record_user_post_seen(db, did):
                await record_feed_settings_state(db, did)
        except Exception:
            logger.exception("Failed to classify PostSeen activity for user '%s'", did)
