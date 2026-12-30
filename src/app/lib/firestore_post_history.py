"""Seen and discarded posts: per-user daily buckets of post URIs."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from google.cloud.firestore import ArrayUnion, AsyncClient

from .firestore import USERS_COLLECTION, user_doc_id

SEEN_POSTS_COLLECTION = "seen_posts"
DISCARDED_POSTS_COLLECTION = "discarded_posts"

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
        # Known bug, api#713: this reads the day oldest first, so past
        # ``max_uris`` it is the most recent URIs that are left out.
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


async def delete_most_recent_seen_bucket(db: AsyncClient, user_did: str) -> None:
    """Delete the current UTC day's seen-posts bucket for the user.

    Idempotent: no-op if the bucket does not exist. Called on settings changes so
    the user sees fresh candidates after adjusting their feed controls; repeated
    settings changes within the same day are safe because the document is already
    gone after the first call.
    """
    bucket_id = datetime.now(UTC).strftime("%Y-%m-%d")
    ref = (
        db.collection(USERS_COLLECTION)
        .document(user_doc_id(user_did))
        .collection(SEEN_POSTS_COLLECTION)
        .document(bucket_id)
    )
    await ref.delete()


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
