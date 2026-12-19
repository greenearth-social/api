"""Firestore helpers for typed document access.

Provides ``init_firestore_client`` for application startup and thin typed
wrappers around common Firestore operations.  Each wrapper accepts and
returns Pydantic document models so callers never deal with raw dicts.
"""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Literal

from google.cloud.firestore import (  # type: ignore[import-untyped]
    ArrayUnion,
    AsyncClient,
    FieldFilter,
    Increment,
    Query,
    async_transactional,
)

from ..documents import (
    AcceptedFeedSlateDocument,
    FeedActivityDocument,
    FeedCacheDocument,
    FeedDebugDocument,
    FeedPreferencesDocument,
    FeedSnapshotDocument,
    GeneratorDiagnostic,
    InteractionDocument,
    LlmQueryVectorDocument,
    PendingFeedChangeDocument,
    RedirectDocument,
    StoredSlateDocument,
    UserDocument,
)
from ..feed_presets import reported_preset
from ..feeds import FEEDS
from .feed_cache import FEED_CACHE_COLLECTION
from .feed_preferences import preference_source, resolve_feed_preferences
from .telemetry import firestore_op

logger = logging.getLogger(__name__)

USERS_COLLECTION = "users"
FEED_ACTIVITY_COLLECTION = "feed_activity"
INTERACTIONS_COLLECTION = "interactions"
SEEN_POSTS_COLLECTION = "seen_posts"
DISCARDED_POSTS_COLLECTION = "discarded_posts"
FEED_DEBUG_COLLECTION = "feed_debug"
FEED_SNAPSHOTS_COLLECTION = "feed_snapshots"
ACCEPTED_FEED_SLATES_COLLECTION = "accepted_feed_slates"
MAX_FEED_SNAPSHOT_ITEMS = 500
MAX_FEED_SNAPSHOT_DOCUMENTS = 100
FIRESTORE_WRITE_BATCH_LIMIT = 500
POST_SEEN_WINDOW_DAYS = 7
SEEN_EXEMPTION_WINDOW = timedelta(minutes=30)

# Suffix appended to a daily-bucket document ID (``YYYY-MM-DD``) for load-test
# traffic. Test buckets live in the same subcollection as real ones so the
# exclusion read path is exercised identically (``_get_recent_bucket_uris``
# streams every non-expired bucket), but the distinct ID lets a cleanup script
# delete exactly the synthetic buckets without touching a real user's data.
# The suffix sorts after any time-of-day, so lexical ID order stays chronological.
LOAD_TEST_BUCKET_SUFFIX = "-load-test"

# How long a seen-posts bucket lives before native Firestore TTL deletes it.
SEEN_POSTS_RETENTION_DAYS = 14

# How long a discarded-posts bucket lives before native Firestore TTL deletes
# it. Shorter than seen posts: the candidate pool refreshes quickly and ranker
# scores are only stable short-term.
DISCARDED_POSTS_RETENTION_DAYS = 3

# How long a feed-debug record lives before native Firestore TTL deletes it.
FEED_DEBUG_RETENTION_DAYS = 7

# Prefix stripped from a DID to form the user document ID. The full DID is
# still stored in the document's ``user_did`` field; only the document *key* is
# shortened. This keeps colons out of the key — colons in a document ID break
# subcollection navigation in the Firestore emulator UI. All users are
# currently did:plc; other DID methods are passed through unchanged.
_USER_DID_PREFIX = "did:plc:"


def user_doc_id(user_did: str) -> str:
    """Map a DID to its Firestore user-document ID (colon-free for did:plc)."""
    return user_did.removeprefix(_USER_DID_PREFIX)


def init_firestore_client() -> AsyncClient:
    """Create an async Firestore client.

    When ``GE_FIRESTORE_EMULATOR_HOST`` is set, the client connects to the
    local emulator instead of production Firestore.  The Google SDK
    natively reads ``FIRESTORE_EMULATOR_HOST``, so we copy the GE-prefixed
    variable into that standard name before creating the client.
    """
    emulator_host = os.environ.get("GE_FIRESTORE_EMULATOR_HOST")
    if emulator_host:
        os.environ["FIRESTORE_EMULATOR_HOST"] = emulator_host
        logger.info("Firestore emulator configured at %s", emulator_host)

    project = os.environ.get("GE_FIRESTORE_PROJECT", os.environ.get("PROJECT_ID"))
    if emulator_host and not project:
        # The canonical emulator config lives in the frontend repository and
        # uses this project namespace via its .firebaserc.
        project = "greenearth-471522"

    database = os.environ.get("GE_FIRESTORE_DATABASE", "(default)")
    logger.info(
        "Initializing Firestore client (project=%s, database=%s, emulator=%s)",
        project,
        database,
        bool(emulator_host),
    )
    return AsyncClient(project=project, database=database)


# ---------------------------------------------------------------------------
# Users
# ---------------------------------------------------------------------------


async def get_user(db: AsyncClient, user_did: str) -> UserDocument | None:
    """Fetch a user document by DID, or return ``None`` if not found."""
    doc = await db.collection(USERS_COLLECTION).document(user_doc_id(user_did)).get()
    if not doc.exists:
        return None
    data = doc.to_dict()
    if data is None:
        return None
    return UserDocument.model_validate(data)


async def upsert_user(
    db: AsyncClient, user_did: str, username: str | None, *, is_load_test: bool = False
) -> UserDocument:
    """Create or update a user document.

    On first visit the document is created with all timestamps set to now.
    On subsequent visits ``last_seen_at`` is refreshed and ``username`` is
    updated if it changed.

    ``username`` may be ``None`` when the caller's handle couldn't be resolved
    (the DID is the identity; the handle is enrichment). A ``None`` never
    overwrites a handle we already know — a transient resolution failure
    shouldn't erase good data.

    Load testing (``is_load_test=True``):

    - A newly created document is tagged ``created_by_load_test=True`` so a
      cleanup script can later delete users that only ever existed as test
      traffic (letting the cold-start path be re-run for the same DID).
    - When the document already exists it is left **untouched** — no
      ``last_seen_at`` bump. A load test samples real users, and bumping their
      activity on every run would corrupt the very activity data the user
      selection reads. The read already happened; skipping the write is free.

    Real traffic (``is_load_test=False``) on a document previously created by a
    load test clears the tag and resets ``created_at`` to now: a real person has
    now shown up, so the user "becomes ours", their data must be preserved, and
    their first-seen time should reflect the first *real* visit.
    """
    ref = db.collection(USERS_COLLECTION).document(user_doc_id(user_did))
    doc = await ref.get()

    now = datetime.now(UTC)

    if doc.exists:
        data = doc.to_dict()
        if data is None:
            raise ValueError(
                f"Firestore document exists but to_dict() returned None for {user_did}"
            )

        if is_load_test:
            # Never mutate a real user's record from synthetic traffic.
            return UserDocument.model_validate(data)

        update_fields: dict[str, object] = {"last_seen_at": now}
        if username is not None and data.get("username") != username:
            update_fields["username"] = username
            update_fields["updated_at"] = now

        if data.get("created_by_load_test"):
            # A real request has arrived for a load-test-created user: they are
            # ours now. Clear the deletable flag and treat this as their true
            # first visit so growth analytics don't count the synthetic one.
            update_fields["created_by_load_test"] = False
            update_fields["created_at"] = now
            update_fields["updated_at"] = now

        await ref.update(update_fields)

        data.update(update_fields)
        return UserDocument.model_validate(data)

    user = UserDocument(
        user_did=user_did,
        username=username,
        created_at=now,
        updated_at=now,
        last_seen_at=now,
        created_by_load_test=is_load_test,
    )
    await ref.set(user.model_dump())
    return user


async def get_user_by_username(db: AsyncClient, username: str) -> UserDocument | None:
    """Fetch a user document by handle, or return ``None`` if not found.

    Usernames are not guaranteed unique over time (handles can be reused), so
    this returns the first match.
    """
    query = (
        db.collection(USERS_COLLECTION)
        .where(filter=FieldFilter("username", "==", username))
        .limit(1)
    )
    async for doc in query.stream():
        data = doc.to_dict()
        if data is not None:
            return UserDocument.model_validate(data)
    return None


async def set_user_debug_flag(db: AsyncClient, user_did: str, enabled: bool) -> None:
    """Set the ``debug_feeds`` flag on a user document.

    The user document must already exist (users are created on their first feed
    request); raises ``ValueError`` otherwise so the CLI can report it clearly.
    """
    ref = db.collection(USERS_COLLECTION).document(user_doc_id(user_did))
    doc = await ref.get()
    if not doc.exists:
        raise ValueError(f"No user document for {user_did}")
    await ref.update({"debug_feeds": enabled, "updated_at": datetime.now(UTC)})


def _parse_post_seen_days(values: object) -> set[date]:
    """Return valid ISO calendar dates from a legacy/untrusted Firestore value."""
    if not isinstance(values, list):
        return set()
    parsed: set[date] = set()
    for value in values:
        if not isinstance(value, str):
            continue
        try:
            parsed.add(datetime.strptime(value, "%Y-%m-%d").date())
        except ValueError:
            continue
    return parsed


def _has_two_post_seen_days_within_window(days: set[date]) -> bool:
    """Whether two distinct dates occur in one inclusive seven-day window."""
    ordered = sorted(days)
    return any(
        (later - earlier).days <= POST_SEEN_WINDOW_DAYS - 1
        for earlier, later in zip(ordered, ordered[1:], strict=False)
    )


def _post_seen_classification_update(
    existing: dict | None,
    observed_days: set[date],
    *,
    last_seen_at: datetime,
) -> dict[str, object]:
    """Build the PostSeen-derived user fields for live updates and historical backfills.

    Monotonic, except for an account tombstoned as gone: PostSeen activity only
    revives it (clearing ``account_gone_at`` and setting ``precompute_artifacts``
    again) when it happened after the tombstone, so a historical backfill never
    re-flags a dead account.
    """
    data = existing or {}
    stored_days = _parse_post_seen_days(data.get("post_seen_days_utc"))
    all_days = stored_days | observed_days
    existing_last_seen = data.get("last_post_seen_at")
    if isinstance(existing_last_seen, datetime):
        if existing_last_seen.tzinfo is None:
            existing_last_seen = existing_last_seen.replace(tzinfo=UTC)
        existing_last_seen = existing_last_seen.astimezone(UTC)
    effective_last_seen = max(
        (timestamp for timestamp in (existing_last_seen, last_seen_at) if timestamp is not None),
    )
    latest_day = effective_last_seen.date()
    cutoff = latest_day - timedelta(days=POST_SEEN_WINDOW_DAYS - 1)
    recent_days = sorted(day for day in all_days if cutoff <= day <= latest_day)

    gone_at = data.get("account_gone_at")
    revived: dict[str, object] = {}
    if isinstance(gone_at, datetime):
        if gone_at.tzinfo is None:
            gone_at = gone_at.replace(tzinfo=UTC)
        if last_seen_at <= gone_at:
            # Activity from before the account went away: record it, but leave
            # the tombstone (and the cleared flag) in place.
            observed_days = set()
        else:
            revived = {"account_gone_at": None}

    return {
        **revived,
        "precompute_artifacts": bool(data.get("precompute_artifacts")) or bool(observed_days),
        "presumed_pinned": bool(data.get("presumed_pinned"))
        or _has_two_post_seen_days_within_window(all_days),
        "post_seen_days_utc": [day.isoformat() for day in recent_days],
        "last_post_seen_at": effective_last_seen,
        "updated_at": datetime.now(UTC),
    }


async def record_user_post_seen(
    db: AsyncClient,
    user_did: str,
    *,
    seen_at: datetime | None = None,
) -> bool:
    """Record daily PostSeen activity and return whether the user just qualified as pinned."""
    observed_at = seen_at or datetime.now(UTC)
    if observed_at.tzinfo is None:
        observed_at = observed_at.replace(tzinfo=UTC)
    observed_at = observed_at.astimezone(UTC)
    today = observed_at.date()
    ref = db.collection(USERS_COLLECTION).document(user_doc_id(user_did))
    transaction = db.transaction()

    @async_transactional
    async def _record(transaction) -> bool:
        snapshot = await ref.get(transaction=transaction)
        data = snapshot.to_dict() if snapshot.exists else None
        existing = data or {}
        if (
            today in _parse_post_seen_days(existing.get("post_seen_days_utc"))
            and bool(existing.get("precompute_artifacts"))
        ):
            return False
        update = _post_seen_classification_update(existing, {today}, last_seen_at=observed_at)
        transaction.set(
            ref,
            {
                "user_did": user_did,
                "created_by_load_test": False,
                **update,
            },
            merge=True,
        )
        return not existing.get("presumed_pinned") and update["presumed_pinned"] is True

    return await _record(transaction)


async def backfill_user_post_seen(
    db: AsyncClient,
    user_did: str,
    observed_days: set[date],
    *,
    last_seen_at: datetime,
) -> None:
    """Merge historical PostSeen dates without clobbering concurrent live activity."""
    if not observed_days:
        return
    ref = db.collection(USERS_COLLECTION).document(user_doc_id(user_did))
    transaction = db.transaction()

    @async_transactional
    async def _backfill(transaction) -> None:
        snapshot = await ref.get(transaction=transaction)
        data = snapshot.to_dict() if snapshot.exists else None
        update = _post_seen_classification_update(
            data,
            observed_days,
            last_seen_at=last_seen_at,
        )
        transaction.set(
            ref,
            {
                "user_did": user_did,
                "created_by_load_test": False,
                **update,
            },
            merge=True,
        )

    await _backfill(transaction)


async def tombstone_gone_account(db: AsyncClient, user_did: str) -> None:
    """Stop all precompute work for an account that no longer exists on Bluesky.

    Clears ``precompute_artifacts`` (the refresh job and jetstream follow
    tracking both select on it) and stamps ``account_gone_at``, keeping the
    user's settings for a reactivation.  The followed-users cache entry is
    deleted: a reactivated account starts that cache over.
    """
    # Deferred: followed_users_cache imports this module.
    from .followed_users_cache import FOLLOWED_USERS_CACHE_COLLECTION

    now = datetime.now(UTC)
    doc_id = user_doc_id(user_did)
    batch = db.batch()
    batch.set(
        db.collection(USERS_COLLECTION).document(doc_id),
        {"precompute_artifacts": False, "account_gone_at": now, "updated_at": now},
        merge=True,
    )
    batch.delete(db.collection(FOLLOWED_USERS_CACHE_COLLECTION).document(doc_id))
    await batch.commit()


async def mark_settings_visited(
    db: AsyncClient,
    user_did: str,
    *,
    visited_at: datetime | None = None,
) -> bool:
    """Record the first authenticated Settings visit and return whether it was new."""
    now = visited_at or datetime.now(UTC)
    if now.tzinfo is None:
        now = now.replace(tzinfo=UTC)
    now = now.astimezone(UTC)
    ref = db.collection(USERS_COLLECTION).document(user_doc_id(user_did))
    transaction = db.transaction()

    @async_transactional
    async def _mark(transaction) -> bool:
        snapshot = await ref.get(transaction=transaction)
        data = snapshot.to_dict() if snapshot.exists else None
        if data and data.get("settings_visited_at") is not None:
            return False
        values: dict[str, object] = {
            "user_did": user_did,
            "settings_visited_at": now,
            "created_by_load_test": False,
            "updated_at": now,
        }
        if not snapshot.exists:
            values.update({"created_at": now, "last_seen_at": now})
        transaction.set(ref, values, merge=True)
        return True

    return await _mark(transaction)


async def set_user_social_radius(db: AsyncClient, user_did: str, social_radius: int) -> None:
    """Set the ``social_radius`` preference on a user document.

    Uses ``merge=True`` so the preference is created alongside a minimal
    user document when the user has not yet loaded a feed in Bluesky.
    The full user document is filled in later by ``upsert_user``.
    """
    ref = db.collection(USERS_COLLECTION).document(user_doc_id(user_did))
    await ref.set(
        {"user_did": user_did, "social_radius": social_radius},
        merge=True,
    )


async def set_user_preferences(
    db: AsyncClient,
    user_did: str,
    social_radius: int,
    freshness: int,
    politics: float,
    purpose: float,
) -> None:
    """Set all preferences on a user document.

    Uses ``merge=True`` so the preference is created alongside a minimal
    user document when the user has not yet loaded a feed in Bluesky.
    The full user document is filled in later by ``upsert_user``.

    Setting preferences is a real person acting, so it also clears any
    ``created_by_load_test`` tag — a load-test-created user who adopts us via
    the web UI (before any real feed load) must not be deletable.
    """
    ref = db.collection(USERS_COLLECTION).document(user_doc_id(user_did))
    await ref.set(
        {
            "user_did": user_did,
            "social_radius": social_radius,
            "freshness": freshness,
            "politics": politics,
            "purpose": purpose,
            "created_by_load_test": False,
        },
        merge=True,
    )


async def _last_delivered_items(db: AsyncClient, user_did: str, feed_name: str) -> list[str]:
    """Read only the delivered URIs, skipping empty loads and other feeds."""
    try:
        query = (
            db.collection(USERS_COLLECTION)
            .document(user_doc_id(user_did))
            .collection(FEED_SNAPSHOTS_COLLECTION)
            .order_by("generated_at", direction=Query.DESCENDING)
            .select(["feed_name", "items", "expires_at"])
        )
        async for snapshot in query.stream():
            data = snapshot.to_dict()
            if not data or data.get("feed_name") != feed_name or not data.get("items"):
                continue
            # Firestore's TTL cleanup may not have removed an expired snapshot yet.
            return data["items"] if data["expires_at"] > datetime.now(UTC) else []
    except Exception:
        # A missing comparison must never prevent a settings save.
        logger.exception("Failed to read previous slate for '%s' on '%s'", user_did, feed_name)
    return []


async def pending_feed_change_update(
    db: AsyncClient,
    user: UserDocument | None,
    feed_name: str,
    updated: FeedPreferencesDocument,
    *,
    prompt_changed: bool = False,
) -> dict:
    """Fields to merge into the same user write as a control or active prompt change."""
    if user is None or not FEEDS[feed_name].exclude_seen_posts:
        return {}
    previous = resolve_feed_preferences(user, feed_name)
    controls = updated.model_copy(update={"preset": None})
    if controls == previous and not prompt_changed:
        return {}

    # Within the comparison window, edits refresh only the timestamp. After
    # inactivity, start a new comparison against the latest delivered slate.
    now = datetime.now(UTC)
    revision = user.llm_prompt_state.revision if user.llm_prompt_state else 0
    pending = user.pending_feed_changes.get(feed_name)
    if pending is not None and now < pending.changed_at + SEEN_EXEMPTION_WINDOW:
        same_prompt = pending.previous_prompt_revision is None or (
            not prompt_changed and revision == pending.previous_prompt_revision
        )
        if controls == pending.previous_preferences and same_prompt:
            return {"pending_feed_changes": {feed_name: None}}
        return {"pending_feed_changes": {feed_name: {"changed_at": now}}}

    items = await _last_delivered_items(db, user.user_did, feed_name)
    if not items:
        return {"pending_feed_changes": {feed_name: None}} if pending else {}
    pending = PendingFeedChangeDocument(
        changed_at=now,
        previous_preferences=previous,
        previous_prompt_revision=(
            revision if previous.source_weights and previous.source_weights.llm else None
        ),
        items=items,
    )
    # Include nulls so a merge also clears an expired comparison's prompt revision.
    return {"pending_feed_changes": {feed_name: pending.model_dump()}}


async def patch_user_feed_preferences(
    db: AsyncClient,
    user_did: str,
    feed_name: str,
    patch: FeedPreferencesDocument,
) -> FeedPreferencesDocument:
    """Atomically patch and materialize one feed without replacing siblings.

    User and service saves both upsert a missing user and clear the load-test
    deletion flag. These writes and preview invalidation also happen when the
    supplied values already match the stored preferences.

    The preset key is stored as sent; a patch without one clears a stored key.
    The returned document carries the preset only while the saved controls
    still match its current definition.
    """
    ref = db.collection(USERS_COLLECTION).document(user_doc_id(user_did))
    accepted_ref = ref.collection(ACCEPTED_FEED_SLATES_COLLECTION).document(feed_name)
    transaction = db.transaction()

    @async_transactional
    async def _patch(transaction) -> FeedPreferencesDocument:
        snapshot = await ref.get(transaction=transaction)
        data = snapshot.to_dict() if snapshot.exists else None
        user = UserDocument.model_validate(data) if data is not None else None
        source = preference_source(feed_name)
        resolved = resolve_feed_preferences(user, feed_name)
        values = resolved.model_dump(exclude_none=True)
        values.update(patch.model_dump(exclude_none=True))
        updated = FeedPreferencesDocument.model_validate(values)
        stored_values = updated.model_dump(exclude_none=True)
        stored = user.feed_preferences.get(source) if user is not None else None
        if updated.preset is None and stored is not None and stored.preset is not None:
            # The merge keeps any field left out, so clearing needs an explicit
            # null. Users who never picked a preset get no preset field at all.
            stored_values["preset"] = None
        transaction.set(
            ref,
            {
                "user_did": user_did,
                "feed_preferences": {
                    source: stored_values,
                },
                "created_by_load_test": False,
                "updated_at": datetime.now(UTC),
                **await pending_feed_change_update(db, user, feed_name, updated),
            },
            merge=True,
        )
        # Any accepted handoff represents the settings that existed before
        # this write. Removing it in the same transaction closes the race where
        # an older Preview finishes accepting while a newer save is in flight.
        transaction.delete(accepted_ref)
        return updated.model_copy(update={"preset": reported_preset(feed_name, updated)})

    return await _patch(transaction)


async def claim_seen_exemption(
    db: AsyncClient,
    user_did: str,
    feed_name: str,
    pending: PendingFeedChangeDocument,
    preferences: FeedPreferencesDocument,
) -> bool:
    """Only one fresh request using the current controls may reconsider the old slate."""
    ref = db.collection(USERS_COLLECTION).document(user_doc_id(user_did))

    @async_transactional
    async def _claim(transaction) -> bool:
        snapshot = await ref.get(transaction=transaction)
        if not snapshot.exists:
            return False
        user = UserDocument.model_validate(snapshot.to_dict())
        if (
            user.pending_feed_changes.get(feed_name) != pending
            or resolve_feed_preferences(user, feed_name) != preferences
        ):
            return False
        # Consume expired entries too, without making their posts eligible.
        transaction.set(ref, {"pending_feed_changes": {feed_name: None}}, merge=True)
        return datetime.now(UTC) < pending.changed_at + SEEN_EXEMPTION_WINDOW

    return await _claim(db.transaction())


class StaleFeedPreviewError(Exception):
    """The user's persisted settings no longer match a generated preview."""


def _accepted_preview_diagnostics(
    cache_doc: FeedCacheDocument,
    displayed_item_uris: list[str],
) -> list[GeneratorDiagnostic]:
    """Retain why a ranked Preview became an accepted empty slate."""
    if displayed_item_uris or not cache_doc.items:
        return cache_doc.generator_diagnostics
    return [
        diagnostic.model_copy(update={"status": "empty", "reason": "hydration_removed_all"})
        if diagnostic.contributed_count > 0
        else diagnostic
        for diagnostic in cache_doc.generator_diagnostics
    ]


async def accept_feed_preview(
    db: AsyncClient,
    user_did: str,
    feed_name: str,
    request_id: str,
    preference_patch: FeedPreferencesDocument,
    displayed_item_uris: list[str],
    *,
    ttl_seconds: int,
) -> tuple[FeedPreferencesDocument, datetime | None] | None:
    """Atomically stage a saved settings preview for the next feed load.

    ``None`` means the cache entry stopped being acceptable before the
    transaction committed (expired, wrong owner/feed/provenance, or changed).
    ``StaleFeedPreviewError`` means a newer settings save superseded the preview.
    """

    user_ref = db.collection(USERS_COLLECTION).document(user_doc_id(user_did))
    cache_ref = db.collection(FEED_CACHE_COLLECTION).document(request_id)
    accepted_ref = user_ref.collection(ACCEPTED_FEED_SLATES_COLLECTION).document(feed_name)
    transaction = db.transaction()

    @async_transactional
    async def _accept(transaction) -> tuple[FeedPreferencesDocument, datetime | None] | None:
        cache_snapshot = await cache_ref.get(transaction=transaction)
        if not cache_snapshot.exists:
            return None
        cache_data = cache_snapshot.to_dict()
        if cache_data is None:
            return None
        try:
            cache_doc = FeedCacheDocument.model_validate(cache_data)
        except Exception:
            return None

        now = datetime.now(UTC)
        cache_expires_at = cache_doc.expires_at
        if cache_expires_at.tzinfo is None:
            cache_expires_at = cache_expires_at.replace(tzinfo=UTC)
        cached_patch = (
            cache_doc.preference_patch.model_dump(exclude_none=True)
            if cache_doc.preference_patch is not None
            else None
        )
        requested_patch = preference_patch.model_dump(exclude_none=True)
        if (
            cache_doc.mode not in {"preview", "accepted"}
            or cache_doc.api_key_id is not None
            or cache_doc.user_did != user_did
            or cache_doc.feed_name != feed_name
            or cache_expires_at <= now
            or cached_patch != requested_patch
        ):
            return None

        if cache_doc.mode == "accepted":
            # Re-staging is used by Settings Undo/Redo to return to the exact
            # previously displayed slate. Never let that path mutate or trim
            # the accepted ordering.
            if displayed_item_uris != cache_doc.items:
                return None
        else:
            cursor = 0
            for at_uri in displayed_item_uris:
                try:
                    cursor = cache_doc.items.index(at_uri, cursor) + 1
                except ValueError:
                    return None
        if len(displayed_item_uris) != len(set(displayed_item_uris)):
            return None

        user_snapshot = await user_ref.get(transaction=transaction)
        user_data = user_snapshot.to_dict() if user_snapshot.exists else None
        user = UserDocument.model_validate(user_data) if user_data is not None else None
        current = resolve_feed_preferences(user, feed_name)
        expected = cache_doc.effective_preferences
        if expected is None or current.model_dump(exclude_none=True) != expected.model_dump(
            exclude_none=True
        ):
            raise StaleFeedPreviewError

        accepted_until = now + timedelta(seconds=ttl_seconds)
        meta_by_uri = {meta.at_uri: meta for meta in cache_doc.items_meta}
        accepted_cache = cache_doc.model_copy(
            update={
                "items": displayed_item_uris,
                "items_meta": [
                    meta_by_uri[at_uri] for at_uri in displayed_item_uris if at_uri in meta_by_uri
                ],
                "generator_diagnostics": _accepted_preview_diagnostics(
                    cache_doc, displayed_item_uris
                ),
                "expires_at": accepted_until,
                "mode": "accepted",
            }
        )

        transaction.set(cache_ref, accepted_cache.model_dump())
        # The accepted sequence replaces the one-time comparison on the next load.
        if user is not None and user.pending_feed_changes.get(feed_name):
            transaction.set(user_ref, {"pending_feed_changes": {feed_name: None}}, merge=True)
        transaction.set(
            accepted_ref,
            AcceptedFeedSlateDocument(
                request_id=request_id,
                slate=accepted_cache,
            ).model_dump(exclude_none=True),
        )
        # Controls only were compared above; the stored preset is reported,
        # never written, here.
        stored = (
            user.feed_preferences.get(preference_source(feed_name)) if user is not None else None
        )
        with_preset = current.model_copy(
            update={"preset": stored.preset if stored is not None else None}
        )
        return (
            current.model_copy(update={"preset": reported_preset(feed_name, with_preset)}),
            None,
        )

    return await _accept(transaction)


async def claim_accepted_feed_slate(
    db: AsyncClient,
    user_did: str,
    feed_name: str,
    *,
    claim_grace_seconds: int = 5,
    cache_ttl_seconds: int = 600,
) -> str | None:
    """Claim the accepted slate for one feed load.

    New handoffs embed the complete slate and wait until claimed. The first
    request atomically materializes a fresh cursor cache and marks the handoff
    claimed; parallel requests within a short grace period receive the same
    slate. A later initial request consumes the pointer and generates a normal
    fresh feed. Legacy pointer-only documents remain usable while their old
    cache entry is still live.
    """

    ref = (
        db.collection(USERS_COLLECTION)
        .document(user_doc_id(user_did))
        .collection(ACCEPTED_FEED_SLATES_COLLECTION)
        .document(feed_name)
    )
    transaction = db.transaction()

    @async_transactional
    async def _claim(transaction) -> str | None:
        snapshot = await ref.get(transaction=transaction)
        if not snapshot.exists:
            return None
        data = snapshot.to_dict()
        try:
            accepted = AcceptedFeedSlateDocument.model_validate(data)
        except Exception:
            transaction.delete(ref)
            return None

        now = datetime.now(UTC)
        cache_ref = db.collection(FEED_CACHE_COLLECTION).document(accepted.request_id)
        slate = accepted.slate
        if slate is None:
            # Compatibility path for pointer-only documents written before
            # accepted handoffs embedded their durable slate.
            expires_at = accepted.expires_at
            if expires_at is None:
                transaction.delete(ref)
                return None
            if expires_at.tzinfo is None:
                expires_at = expires_at.replace(tzinfo=UTC)
            if expires_at <= now:
                transaction.delete(ref)
                return None
            cache_snapshot = await cache_ref.get(transaction=transaction)
            if not cache_snapshot.exists:
                transaction.delete(ref)
                return None
            cache_data = cache_snapshot.to_dict()
            try:
                slate = FeedCacheDocument.model_validate(cache_data)
            except Exception:
                transaction.delete(ref)
                return None
            cache_expires_at = slate.expires_at
            if cache_expires_at.tzinfo is None:
                cache_expires_at = cache_expires_at.replace(tzinfo=UTC)
            if cache_expires_at <= now:
                transaction.delete(ref)
                return None

        if slate.mode != "accepted" or slate.user_did != user_did or slate.feed_name != feed_name:
            transaction.delete(ref)
            return None

        claimed_at = accepted.claimed_at
        if claimed_at is not None:
            if claimed_at.tzinfo is None:
                claimed_at = claimed_at.replace(tzinfo=UTC)
            if (now - claimed_at).total_seconds() <= claim_grace_seconds:
                return accepted.request_id
            transaction.delete(ref)
            return None

        materialized = slate.model_copy(
            update={
                "generated_at": now,
                "expires_at": now + timedelta(seconds=cache_ttl_seconds),
                "mode": "accepted",
            }
        )
        transaction.set(cache_ref, materialized.model_dump())
        transaction.set(ref, {"claimed_at": now}, merge=True)
        return accepted.request_id

    return await _claim(transaction)


# ---------------------------------------------------------------------------
# Slate API: last feed load and settings preview
# ---------------------------------------------------------------------------
#
# The partner-facing equivalent of the Settings preview handoff. A partner's
# settings UI calls /slate/generate with preview=true as the user edits their
# configuration. A preview whose settings match the user's last feed load
# re-shows that load; otherwise it generates, and the result is kept as the
# most recent preview. The next feed load whose settings match the preview is
# served it, so the feed opens on what the user last previewed.
#
# The two slates are separate documents (each the size of a feed-cache entry)
# so the write on every feed load never rewrites the preview.

SLATE_API_SLATES_COLLECTION = "slate_api_slates"

StoredSlateKind = Literal["last_load", "preview"]
PreviewClaimOutcome = Literal["served", "none", "settings_changed", "consumed", "invalid"]


def api_slate_doc_id(api_key_id: str, feed_name: str, kind: StoredSlateKind) -> str:
    """Document ID of one stored slate for one API key's feed for one user."""
    return f"{api_key_id}:{feed_name}:{kind}"


def _api_slate_ref(
    db: AsyncClient, user_did: str, api_key_id: str, feed_name: str, kind: StoredSlateKind
):
    return (
        db.collection(USERS_COLLECTION)
        .document(user_doc_id(user_did))
        .collection(SLATE_API_SLATES_COLLECTION)
        .document(api_slate_doc_id(api_key_id, feed_name, kind))
    )


async def get_api_slate(
    db: AsyncClient,
    user_did: str,
    *,
    api_key_id: str,
    feed_name: str,
    kind: StoredSlateKind,
) -> StoredSlateDocument | None:
    """The stored slate of *kind*, or ``None`` when there is none (or it is unreadable)."""
    snapshot = await _api_slate_ref(db, user_did, api_key_id, feed_name, kind).get()
    if not snapshot.exists:
        return None
    try:
        return StoredSlateDocument.model_validate(snapshot.to_dict())
    except Exception:
        logger.warning("Invalid stored %s slate for feed '%s'", kind, feed_name)
        return None


async def save_api_slate(
    db: AsyncClient,
    user_did: str,
    *,
    api_key_id: str,
    feed_name: str,
    kind: StoredSlateKind,
    stored: StoredSlateDocument,
) -> None:
    """Replace the stored slate of *kind*."""
    await _api_slate_ref(db, user_did, api_key_id, feed_name, kind).set(
        stored.model_dump(exclude_none=True)
    )


async def delete_api_slate(
    db: AsyncClient,
    user_did: str,
    *,
    api_key_id: str,
    feed_name: str,
    kind: StoredSlateKind,
) -> None:
    await _api_slate_ref(db, user_did, api_key_id, feed_name, kind).delete()


async def claim_api_preview(
    db: AsyncClient,
    user_did: str,
    *,
    api_key_id: str,
    feed_name: str,
    settings_fingerprint: str,
    claim_grace_seconds: int = 5,
    cache_ttl_seconds: int = 600,
) -> tuple[str | None, PreviewClaimOutcome]:
    """Claim the most recent preview for one feed load.

    Returns ``(request_id, "served")`` when the preview was materialized into
    the feed cache under ``request_id`` for paging. As with the Settings
    handoff, parallel requests within a short grace period receive the same
    slate, and a later request consumes the preview.

    A preview with different settings is discarded (``"settings_changed"``):
    the user saved something other than what they last previewed, so the load
    generates normally.
    """
    ref = _api_slate_ref(db, user_did, api_key_id, feed_name, "preview")
    transaction = db.transaction()

    @async_transactional
    async def _claim(transaction) -> tuple[str | None, PreviewClaimOutcome]:
        snapshot = await ref.get(transaction=transaction)
        if not snapshot.exists:
            return None, "none"
        try:
            preview = StoredSlateDocument.model_validate(snapshot.to_dict())
        except Exception:
            transaction.delete(ref)
            return None, "invalid"

        slate = preview.slate
        if (
            slate.api_key_id != api_key_id
            or slate.user_did != user_did
            or slate.feed_name != feed_name
        ):
            transaction.delete(ref)
            return None, "invalid"
        if preview.settings_fingerprint != settings_fingerprint:
            transaction.delete(ref)
            return None, "settings_changed"

        now = datetime.now(UTC)
        claimed_at = preview.claimed_at
        if claimed_at is not None:
            if claimed_at.tzinfo is None:
                claimed_at = claimed_at.replace(tzinfo=UTC)
            if (now - claimed_at).total_seconds() <= claim_grace_seconds:
                return preview.request_id, "served"
            transaction.delete(ref)
            return None, "consumed"

        materialized = slate.model_copy(
            update={
                "mode": "api",
                "served_from": "preview",
                "generated_at": now,
                "expires_at": now + timedelta(seconds=cache_ttl_seconds),
            }
        )
        cache_ref = db.collection(FEED_CACHE_COLLECTION).document(preview.request_id)
        transaction.set(cache_ref, materialized.model_dump())
        transaction.set(ref, {"claimed_at": now}, merge=True)
        return preview.request_id, "served"

    return await _claim(transaction)


# ---------------------------------------------------------------------------
# Feed activity
# ---------------------------------------------------------------------------


async def get_feed_activity(
    db: AsyncClient, user_did: str, feed_name: str
) -> FeedActivityDocument | None:
    """Fetch a feed activity document, or return ``None`` if not found."""
    doc = await (
        db.collection(USERS_COLLECTION)
        .document(user_doc_id(user_did))
        .collection(FEED_ACTIVITY_COLLECTION)
        .document(feed_name)
        .get()
    )
    if not doc.exists:
        return None
    data = doc.to_dict()
    if data is None:
        return None
    return FeedActivityDocument.model_validate(data)


@dataclass(frozen=True)
class FeedActivityUpsert:
    """A feed-activity write and the state it replaced (``None`` on first visit)."""

    activity: FeedActivityDocument
    previous: FeedActivityDocument | None


async def upsert_feed_activity(
    db: AsyncClient, user_did: str, feed_name: str, *, is_initial_load: bool = True
) -> FeedActivityUpsert:
    """Record that a user loaded a feed.

    On first visit creates the document with both timestamps set to now.
    On subsequent visits updates only ``last_seen_at``; ``first_seen_at`` is
    never overwritten.  When ``is_initial_load`` is True (no pagination cursor),
    ``load_count`` is also incremented so survey-post eligibility can be checked,
    and ``last_render_at`` is stamped, since a first page renders the feed.

    The document is read before it is written, so the previous state comes back
    with the new one at no extra cost (it feeds the ready-slate shadow metric).
    """
    ref = (
        db.collection(USERS_COLLECTION)
        .document(user_doc_id(user_did))
        .collection(FEED_ACTIVITY_COLLECTION)
        .document(feed_name)
    )
    doc = await ref.get()

    now = datetime.now(UTC)

    if doc.exists:
        data = doc.to_dict()
        if data is None:
            raise ValueError(
                "Firestore feed_activity document exists but to_dict() returned "
                f"None for {user_did}/{feed_name}"
            )
        previous = FeedActivityDocument.model_validate(data)
        update: dict = {"last_seen_at": now}
        if is_initial_load:
            update["load_count"] = Increment(1)
            update["last_render_at"] = now
        await ref.update(update)
        data["last_seen_at"] = now
        if is_initial_load:
            data["load_count"] = (data.get("load_count") or 0) + 1
            data["last_render_at"] = now
        return FeedActivityUpsert(FeedActivityDocument.model_validate(data), previous)

    activity = FeedActivityDocument(
        feed_name=feed_name,
        first_seen_at=now,
        last_seen_at=now,
        load_count=1 if is_initial_load else 0,
        last_render_at=now if is_initial_load else None,
    )
    await ref.set(activity.model_dump())
    return FeedActivityUpsert(activity, None)


async def stamp_feed_activity(
    db: AsyncClient,
    user_did: str,
    feed_name: str,
    field: Literal["last_render_at", "last_check_at"],
) -> None:
    """Set one feed-activity timestamp to now without reading the document.

    Used where no upsert already runs: cursor sessions that regenerate
    (``last_render_at``) and AppView one-item checks (``last_check_at``). A
    merge write, so a missing document is created with just this field.
    """
    ref = (
        db.collection(USERS_COLLECTION)
        .document(user_doc_id(user_did))
        .collection(FEED_ACTIVITY_COLLECTION)
        .document(feed_name)
    )
    await ref.set({"feed_name": feed_name, field: datetime.now(UTC)}, merge=True)


async def update_survey_post_seen(db: AsyncClient, user_did: str) -> None:
    """Stamp when the user last received an interactionSeen event for the survey post."""
    ref = db.collection(USERS_COLLECTION).document(user_doc_id(user_did))
    await ref.update({"survey_post_last_seen_at": datetime.now(UTC)})


# ---------------------------------------------------------------------------
# Interactions
# ---------------------------------------------------------------------------


async def record_interactions(db: AsyncClient, interactions: list[InteractionDocument]) -> None:
    """Append interaction events as new auto-ID documents.

    Each interaction is its own document in the top-level ``interactions``
    collection so the data is easy to query and export (e.g. to Elasticsearch).

    They are written in batches, one commit for up to ``FIRESTORE_WRITE_BATCH_LIMIT``,
    rather than one request each: an AppView or a load test can report a
    hundred at once, and writing them one after another took seconds. A
    batch is atomic, so a failed commit records none of its interactions.
    """
    collection = db.collection(INTERACTIONS_COLLECTION)
    for start in range(0, len(interactions), FIRESTORE_WRITE_BATCH_LIMIT):
        batch = db.batch()
        for interaction in interactions[start : start + FIRESTORE_WRITE_BATCH_LIMIT]:
            batch.set(collection.document(), interaction.model_dump())
        await batch.commit()


# ---------------------------------------------------------------------------
# Seen / discarded posts (per-user daily URI buckets)
# ---------------------------------------------------------------------------


async def _record_daily_bucket_uris(
    db: AsyncClient,
    user_did: str,
    collection: str,
    post_uris: list[str],
    retention_days: int,
    *,
    load_test: bool = False,
) -> None:
    """Append post URIs to the user's ``collection`` bucket for the current UTC day.

    Buckets are keyed by ``YYYY-MM-DD`` under the user's subcollection.
    ``ArrayUnion`` appends without duplicating within the bucket, and
    ``expires_at`` (re-stamped on each write) drives the native Firestore TTL
    so the bucket self-deletes ~``retention_days`` days after its last update.
    No-op when there is nothing to record.

    Load-test traffic (``load_test=True``) is routed to a separate bucket
    (``YYYY-MM-DD-load-test``) carrying a ``load_test`` marker, so it never
    mixes into a real user's exclusion data and a cleanup script can delete it
    precisely. The read path (``_get_recent_bucket_uris``) picks up both, so the
    exclusion behaviour under test is identical to production.
    """
    if not post_uris:
        return

    now = datetime.now(UTC)
    bucket_id = now.strftime("%Y-%m-%d")
    if load_test:
        bucket_id += LOAD_TEST_BUCKET_SUFFIX
    expires_at = now + timedelta(days=retention_days)

    doc: dict[str, object] = {"post_uris": ArrayUnion(post_uris), "expires_at": expires_at}
    if load_test:
        doc["load_test"] = True

    ref = (
        db.collection(USERS_COLLECTION)
        .document(user_doc_id(user_did))
        .collection(collection)
        .document(bucket_id)
    )
    await ref.set(doc, merge=True)


async def _get_recent_bucket_uris(
    db: AsyncClient, user_did: str, collection: str, max_uris: int
) -> list[str]:
    """Return the user's most-recent ``collection`` post URIs, de-duped and capped.

    Reads the non-expired daily buckets (filtering on ``expires_at`` so buckets
    not yet reaped by TTL are still excluded once stale) and walks them
    newest-first, collecting URIs until ``max_uris`` is reached.  Within a day
    ``ArrayUnion`` preserves append order, so the result is roughly the most
    recent URIs.
    """
    now = datetime.now(UTC)
    query = (
        db.collection(USERS_COLLECTION)
        .document(user_doc_id(user_did))
        .collection(collection)
        .where("expires_at", ">", now)
    )

    buckets = [doc async for doc in query.stream()]
    # Doc IDs are YYYY-MM-DD, so lexical sort == chronological; newest first.
    buckets.sort(key=lambda doc: doc.id, reverse=True)

    result: list[str] = []
    seen: set[str] = set()
    for doc in buckets:
        data = doc.to_dict() or {}
        for uri in data.get("post_uris", []):
            if uri in seen:
                continue
            seen.add(uri)
            result.append(uri)
            if len(result) >= max_uris:
                return result
    return result


async def record_seen_posts(
    db: AsyncClient, user_did: str, post_uris: list[str], *, load_test: bool = False
) -> None:
    """Append seen post URIs to the user's bucket for the current UTC day."""
    await _record_daily_bucket_uris(
        db,
        user_did,
        SEEN_POSTS_COLLECTION,
        post_uris,
        SEEN_POSTS_RETENTION_DAYS,
        load_test=load_test,
    )


async def get_recent_seen_uris(
    db: AsyncClient, user_did: str, *, max_uris: int = 1000
) -> list[str]:
    """Return the user's most-recently-seen post URIs, de-duped and capped."""
    return await _get_recent_bucket_uris(db, user_did, SEEN_POSTS_COLLECTION, max_uris)


async def record_discarded_posts(
    db: AsyncClient, user_did: str, post_uris: list[str], *, load_test: bool = False
) -> None:
    """Append unusable or low-scoring post URIs to the user's current UTC-day bucket.

    Future candidate generation excludes these posts until the bucket expires.
    """
    await _record_daily_bucket_uris(
        db,
        user_did,
        DISCARDED_POSTS_COLLECTION,
        post_uris,
        DISCARDED_POSTS_RETENTION_DAYS,
        load_test=load_test,
    )


async def get_recent_discarded_uris(
    db: AsyncClient, user_did: str, *, max_uris: int = 1000
) -> list[str]:
    """Return the user's most-recently-discarded post URIs, de-duped and capped."""
    return await _get_recent_bucket_uris(db, user_did, DISCARDED_POSTS_COLLECTION, max_uris)


# ---------------------------------------------------------------------------
# Feed debug
# ---------------------------------------------------------------------------


async def write_feed_debug(db: AsyncClient, doc: FeedDebugDocument) -> None:
    """Persist a feed-debug record under ``users/{user_did}/feed_debug/{request_id}``.

    ``expires_at`` on the document drives the native Firestore TTL so records
    self-delete ~``FEED_DEBUG_RETENTION_DAYS`` days after the feed was served.
    """
    ref = (
        db.collection(USERS_COLLECTION)
        .document(user_doc_id(doc.user_did))
        .collection(FEED_DEBUG_COLLECTION)
        .document(doc.request_id)
    )
    await ref.set(doc.model_dump())


async def get_recent_feed_debug(
    db: AsyncClient, user_did: str, *, limit: int = 20
) -> list[FeedDebugDocument]:
    """Return a user's most recent feed-debug records, newest first."""
    query = (
        db.collection(USERS_COLLECTION)
        .document(user_doc_id(user_did))
        .collection(FEED_DEBUG_COLLECTION)
        .order_by("generated_at", direction=Query.DESCENDING)
        .limit(limit)
    )
    docs: list[FeedDebugDocument] = []
    async for doc in query.stream():
        data = doc.to_dict()
        if data is not None:
            docs.append(FeedDebugDocument.model_validate(data))
    return docs


async def get_feed_debug(
    db: AsyncClient, user_did: str, request_id: str
) -> FeedDebugDocument | None:
    """Fetch a single feed-debug record, or ``None`` if not found."""
    doc = await (
        db.collection(USERS_COLLECTION)
        .document(user_doc_id(user_did))
        .collection(FEED_DEBUG_COLLECTION)
        .document(request_id)
        .get()
    )
    if not doc.exists:
        return None
    data = doc.to_dict()
    if data is None:
        return None
    return FeedDebugDocument.model_validate(data)


# ---------------------------------------------------------------------------
# Feed snapshots — lightweight pipeline metadata for every feed load
# ---------------------------------------------------------------------------


def _merge_feed_snapshots(
    existing: FeedSnapshotDocument,
    incoming: FeedSnapshotDocument,
) -> tuple[FeedSnapshotDocument, bool]:
    """Merge two batches for one feed session in chronological order."""
    if incoming.generated_at != existing.generated_at:
        incoming_is_earlier = incoming.generated_at < existing.generated_at
    else:
        # Two pages of one batch: their background writes can land out of order.
        incoming_is_earlier = incoming.page_offset < existing.page_offset
    earlier, later = (incoming, existing) if incoming_is_earlier else (existing, incoming)

    ordered_items = list(dict.fromkeys([*earlier.items, *later.items]))
    truncated = len(ordered_items) > MAX_FEED_SNAPSHOT_ITEMS
    ordered_items = ordered_items[:MAX_FEED_SNAPSHOT_ITEMS]
    # Later metadata wins for a URI without changing its first position.
    meta_by_uri = {meta.at_uri: meta for meta in earlier.items_meta}
    meta_by_uri.update({meta.at_uri: meta for meta in later.items_meta})
    items_meta = [meta_by_uri[uri] for uri in ordered_items if uri in meta_by_uri]
    existing_diag = {(diag.name, diag.mode): diag for diag in existing.generator_diagnostics}
    incoming_diag = {(diag.name, diag.mode): diag for diag in incoming.generator_diagnostics}
    incoming_new = set(incoming.items) - set(existing.items)
    diagnostics = []
    for key in dict.fromkeys([*existing_diag, *incoming_diag]):
        name, _mode = key
        old = existing_diag.get(key)
        new = incoming_diag.get(key)
        if old is None and new is not None:
            diagnostics.append(new)
            continue
        if new is None and old is not None:
            diagnostics.append(old)
            continue
        assert old is not None and new is not None
        is_new_generation = incoming.generated_at > existing.generated_at
        added = sum(
            1
            for meta in incoming.items_meta
            if meta.at_uri in incoming_new
            and any(generator.name == name for generator in meta.generators)
        )
        diagnostics.append(
            old.model_copy(
                update={
                    "returned_count": (
                        old.returned_count + new.returned_count
                        if is_new_generation
                        else max(old.returned_count, new.returned_count)
                    ),
                    "contributed_count": old.contributed_count + added,
                    "status": new.status if old.status != "success" else old.status,
                    "reason": new.reason if old.reason is None else old.reason,
                }
            )
        )

    return (
        earlier.model_copy(
            update={
                "items": ordered_items,
                "items_meta": items_meta,
                "generator_diagnostics": diagnostics,
                "expires_at": max(existing.expires_at, incoming.expires_at),
            }
        ),
        truncated,
    )


async def merge_feed_snapshot(
    db: AsyncClient,
    user_did: str,
    request_id: str,
    doc: FeedSnapshotDocument,
    *,
    enforce_document_cap: bool = True,
) -> bool:
    """Atomically create or extend a feed-session snapshot.

    Returns ``True`` when the merged session exceeded the item safety limit and
    was truncated. Empty initial batches remain observable; empty later batches
    merge diagnostics without erasing posts already served in the session.
    """
    if len(doc.items) > MAX_FEED_SNAPSHOT_ITEMS:
        included_items = doc.items[:MAX_FEED_SNAPSHOT_ITEMS]
        included = set(included_items)
        doc = doc.model_copy(
            update={
                "items": included_items,
                "items_meta": [meta for meta in doc.items_meta if meta.at_uri in included],
            }
        )
        initial_truncated = True
    else:
        initial_truncated = False

    ref = (
        db.collection(USERS_COLLECTION)
        .document(user_doc_id(user_did))
        .collection(FEED_SNAPSHOTS_COLLECTION)
        .document(request_id)
    )
    transaction = db.transaction()

    @async_transactional
    async def _merge(transaction) -> tuple[bool, bool]:
        snapshot = await ref.get(transaction=transaction)
        if not snapshot.exists:
            transaction.set(ref, doc.model_dump())
            return initial_truncated, True

        data = snapshot.to_dict()
        if data is None:
            transaction.set(ref, doc.model_dump())
            return initial_truncated, False

        merged, truncated = _merge_feed_snapshots(FeedSnapshotDocument.model_validate(data), doc)
        transaction.set(ref, merged.model_dump())
        return truncated, False

    truncated, created = await _merge(transaction)
    if created and enforce_document_cap:
        async with firestore_op(logger, "snapshot_prune"):
            await prune_feed_snapshots(db, user_did)
    return truncated


async def prune_feed_snapshots(
    db: AsyncClient,
    user_did: str,
    *,
    max_documents: int = MAX_FEED_SNAPSHOT_DOCUMENTS,
) -> int:
    """Delete snapshots older than the newest *max_documents* for a user.

    The cap is enforced after a new snapshot is committed. Pruning is
    intentionally fail-soft: a later snapshot creation retries the same query,
    while feed serving remains unaffected by a cleanup failure.
    """
    try:
        collection = (
            db.collection(USERS_COLLECTION)
            .document(user_doc_id(user_did))
            .collection(FEED_SNAPSHOTS_COLLECTION)
        )
        query = collection.order_by("generated_at", direction=Query.DESCENDING).offset(
            max_documents
        )
        overflow = [snapshot async for snapshot in query.stream()]

        # The query returns newest-first. Reverse it so the oldest overflow
        # documents are enqueued for deletion first, including across batches.
        overflow.reverse()
        for start in range(0, len(overflow), FIRESTORE_WRITE_BATCH_LIMIT):
            batch = db.batch()
            for snapshot in overflow[start : start + FIRESTORE_WRITE_BATCH_LIMIT]:
                batch.delete(snapshot.reference)
            await batch.commit()
        return len(overflow)
    except Exception:
        logger.exception(
            "Failed to prune feed snapshots for user '%s'",
            user_did,
        )
        return 0


async def get_feed_snapshot(
    db: AsyncClient, user_did: str, request_id: str
) -> FeedSnapshotDocument | None:
    """Fetch a single feed snapshot, or ``None`` if not found."""
    doc = await (
        db.collection(USERS_COLLECTION)
        .document(user_doc_id(user_did))
        .collection(FEED_SNAPSHOTS_COLLECTION)
        .document(request_id)
        .get()
    )
    if not doc.exists:
        return None
    data = doc.to_dict()
    if data is None:
        return None
    return FeedSnapshotDocument.model_validate(data)


async def delete_feed_snapshot(db: AsyncClient, user_did: str, request_id: str) -> None:
    """Delete a single feed snapshot.

    Used to remove load-test snapshots right after they are written: the write
    exercises the real transactional path (part of what the load test measures),
    but the document must not linger in the user-facing transparency feed.
    """
    await (
        db.collection(USERS_COLLECTION)
        .document(user_doc_id(user_did))
        .collection(FEED_SNAPSHOTS_COLLECTION)
        .document(request_id)
        .delete()
    )


async def get_recent_feed_snapshots(
    db: AsyncClient,
    user_did: str,
    *,
    feed_name: str | None = None,
    cutoff: datetime | None = None,
    limit: int = 20,
    raise_on_error: bool = False,
) -> list[FeedSnapshotDocument]:
    """Return a user's most recent feed snapshots, newest first.

    Optional *feed_name* and *cutoff* filters are pushed into the Firestore
    query so callers don't get false-empty results from Python-side filtering
    of a fixed-size result set.

    Requires a collection-group composite index on ``feed_snapshots`` with
    fields ``(feed_name ASC, generated_at DESC)`` — managed by the frontend
    repository's ``firestore.indexes.json``.
    """
    try:
        query = (
            db.collection(USERS_COLLECTION)
            .document(user_doc_id(user_did))
            .collection(FEED_SNAPSHOTS_COLLECTION)
        )
        if feed_name is not None:
            query = query.where(filter=FieldFilter("feed_name", "==", feed_name))
        if cutoff is not None:
            query = query.where(filter=FieldFilter("generated_at", ">=", cutoff))
        query = query.order_by("generated_at", direction=Query.DESCENDING).limit(limit)
        docs: list[FeedSnapshotDocument] = []
        async for doc in query.stream():
            data = doc.to_dict()
            if data is not None:
                docs.append(FeedSnapshotDocument.model_validate(data))
        return docs
    except Exception:
        logger.exception(
            "Failed to query feed snapshots for user '%s' (feed_name=%s)",
            user_did,
            feed_name,
        )
        if raise_on_error:
            raise
        return []


async def get_newer_feed_snapshot_uris(
    db: AsyncClient,
    user_did: str,
    *,
    feed_name: str,
    newer_than: datetime,
) -> set[str]:
    """Return all AT URIs from snapshots newer than *newer_than* for *feed_name*.

    Used for deduplication when viewing a feed snapshot: any post that already
    appears in a more-recent snapshot for the same feed is excluded so the user
    only sees fresh posts.
    """
    try:
        uris: set[str] = set()
        query = (
            db.collection(USERS_COLLECTION)
            .document(user_doc_id(user_did))
            .collection(FEED_SNAPSHOTS_COLLECTION)
            .where(filter=FieldFilter("feed_name", "==", feed_name))
            .where(filter=FieldFilter("generated_at", ">", newer_than))
            .order_by("generated_at", direction=Query.DESCENDING)
        )
        async for doc in query.stream():
            data = doc.to_dict()
            if data is not None:
                items = data.get("items", [])
                if items:
                    uris.update(items)
        return uris
    except Exception:
        logger.exception(
            "Failed to query newer feed snapshot URIs for user '%s' (feed_name=%s)",
            user_did,
            feed_name,
        )
        return set()


# ---------------------------------------------------------------------------
# Redirects
# ---------------------------------------------------------------------------

REDIRECTS_COLLECTION = "redirects"


async def get_redirect(db: AsyncClient, slug: str) -> RedirectDocument | None:
    """Fetch a redirect document by slug, or return ``None`` if not found."""
    doc = await db.collection(REDIRECTS_COLLECTION).document(slug).get()
    if not doc.exists:
        return None
    data = doc.to_dict()
    if data is None:
        return None
    return RedirectDocument.model_validate(data)


async def create_redirect(
    db: AsyncClient, slug: str, url: str, description: str | None = None
) -> RedirectDocument:
    """Create a new redirect document. Raises ``ValueError`` if slug already exists."""
    ref = db.collection(REDIRECTS_COLLECTION).document(slug)
    existing = await ref.get()
    if existing.exists:
        raise ValueError(f"Slug '{slug}' already exists")
    record = RedirectDocument(slug=slug, url=url, description=description)
    await ref.set(record.model_dump())
    return record


async def update_redirect(
    db: AsyncClient, slug: str, url: str, description: str | None = None
) -> RedirectDocument | None:
    """Update an existing slug, returning ``None`` when it is not found."""
    ref = db.collection(REDIRECTS_COLLECTION).document(slug)
    existing = await ref.get()
    if not existing.exists:
        return None
    updates: dict = {"url": url}
    if description is not None:
        updates["description"] = description
    await ref.update(updates)
    data = existing.to_dict() or {}
    data.update(updates)
    return RedirectDocument.model_validate(data)


async def delete_redirect(db: AsyncClient, slug: str) -> bool:
    """Delete a redirect document. Returns ``True`` if deleted, ``False`` if not found."""
    ref = db.collection(REDIRECTS_COLLECTION).document(slug)
    existing = await ref.get()
    if not existing.exists:
        return False
    await ref.delete()
    return True


# ---------------------------------------------------------------------------
# LLM query vectors  (subcollection of users)
# ---------------------------------------------------------------------------

LLM_QUERY_VECTORS_SUBCOLLECTION = "llm_query_vectors"


async def get_llm_query_vector(
    db: AsyncClient, user_did: str, prompt_key: str
) -> LlmQueryVectorDocument | None:
    """Fetch one LLM query vector by user and prompt key, or ``None`` if not found."""
    doc = await (
        db.collection(USERS_COLLECTION)
        .document(user_doc_id(user_did))
        .collection(LLM_QUERY_VECTORS_SUBCOLLECTION)
        .document(prompt_key)
        .get()
    )
    if not doc.exists:
        return None
    data = doc.to_dict()
    if data is None:
        return None
    return LlmQueryVectorDocument.model_validate(data)


async def get_all_llm_query_vectors(
    db: AsyncClient, user_did: str
) -> list[LlmQueryVectorDocument]:
    """Return all LLM query vector documents for a user."""
    query = (
        db.collection(USERS_COLLECTION)
        .document(user_doc_id(user_did))
        .collection(LLM_QUERY_VECTORS_SUBCOLLECTION)
    )
    docs: list[LlmQueryVectorDocument] = []
    async for doc in query.stream():
        data = doc.to_dict()
        if data is not None:
            docs.append(LlmQueryVectorDocument.model_validate(data))
    return docs


async def get_latest_llm_query_vector(
    db: AsyncClient, user_did: str
) -> LlmQueryVectorDocument | None:
    """Return the most recently updated LLM query vector for a user, or None."""
    query = (
        db.collection(USERS_COLLECTION)
        .document(user_doc_id(user_did))
        .collection(LLM_QUERY_VECTORS_SUBCOLLECTION)
        .order_by("updated_at", direction=Query.DESCENDING)
        .limit(1)
    )
    async for doc in query.stream():
        data = doc.to_dict()
        if data is not None:
            return LlmQueryVectorDocument.model_validate(data)
    return None


async def add_llm_query_vector(
    db: AsyncClient,
    user_did: str,
    query_vector: list[float],
    prompt: str,
) -> LlmQueryVectorDocument:
    """Add a new LLM query vector document for a user.

    Each call creates a new document with an auto-generated ID so that
    multiple vectors can coexist for the same user.
    """
    now = datetime.now(UTC)
    doc_ref = (
        db.collection(USERS_COLLECTION)
        .document(user_doc_id(user_did))
        .collection(LLM_QUERY_VECTORS_SUBCOLLECTION)
        .document()
    )
    record = LlmQueryVectorDocument(
        prompt_key=doc_ref.id,
        user_did=user_did,
        query_vector=query_vector,
        prompt=prompt,
        created_at=now,
        updated_at=now,
    )
    await doc_ref.set(record.model_dump())
    return record
