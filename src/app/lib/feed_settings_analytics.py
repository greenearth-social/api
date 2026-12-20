"""Publish committed feed settings state for the presumed-pinned cohort."""

from .account_deletion import suppressed
import logging
from datetime import UTC, datetime

from google.cloud.firestore import AsyncClient
from posthog import Posthog

from ..documents import UserDocument
from .feed_preferences import has_saved_feed_preferences
from .firestore import get_user
from .posthog_client import annotate_event_properties, get_posthog_client

logger = logging.getLogger(__name__)

SETTINGS_STATE_VERSION = 2


def track_feed_settings_state(
    client: Posthog, user: UserDocument, observed_at: datetime
) -> str | None:
    """Capture the user's Settings state as observed at this time."""
    return client.capture(
        distinct_id=user.user_did,
        event="feedSettingsState",
        properties=annotate_event_properties(
            {
                "presumed_pinned": user.presumed_pinned,
                "settings_opened": user.settings_visited_at is not None,
                "has_saved_settings": has_saved_feed_preferences(user),
                "settings_state_version": SETTINGS_STATE_VERSION,
            }
        ),
        timestamp=observed_at,
    )


async def record_feed_settings_state(db: AsyncClient, user_did: str) -> None:
    """Read and track the committed state without affecting the caller on failure."""
    client = get_posthog_client()
    if client is None:
        return

    try:
        user = await get_user(db, user_did)
        if user is not None and user.presumed_pinned and not user.created_by_load_test and not await suppressed(db, user_did):
            track_feed_settings_state(client, user, datetime.now(UTC))
    except Exception:
        logger.exception("Failed to track Settings state for user '%s'", user_did)
