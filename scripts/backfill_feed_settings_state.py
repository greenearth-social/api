#!/usr/bin/env python3
"""Seed PostHog Settings state from the existing Firestore presumed-pinned cohort."""

import argparse
import asyncio
import os
from datetime import UTC, datetime
from threading import Event

from backfill_user_classification import close_firestore_client
from google.cloud.firestore import AsyncClient, FieldFilter
from posthog import Posthog

from app.documents import UserDocument
from app.lib.account_deletion import suppressed
from app.lib.feed_settings_analytics import track_feed_settings_state
from app.lib.firestore import USERS_COLLECTION, init_firestore_client

FLUSH_EVERY = 500


async def backfill_feed_settings_state(
    db: AsyncClient, client: Posthog | None, *, observed_at: datetime
) -> int:
    """Stream the persisted cohort, optionally sending a snapshot per real user."""
    query = db.collection(USERS_COLLECTION).where(filter=FieldFilter("presumed_pinned", "==", True))
    count = 0
    async for snapshot in query.stream():
        user = UserDocument.model_validate(snapshot.to_dict())
        if user.created_by_load_test or await suppressed(db, user.user_did, observed_at.timestamp()):
            continue
        count += 1
        if client is not None:
            if track_feed_settings_state(client, user, observed_at) is None:
                raise RuntimeError("PostHog did not queue a Settings snapshot")
            if count % FLUSH_EVERY == 0:
                await asyncio.to_thread(client.flush, None)
    return count


async def run(*, execute: bool) -> None:
    api_key = os.environ.get("GE_POSTHOG_API_KEY")
    if execute and not api_key:
        raise SystemExit("GE_POSTHOG_API_KEY is required with --execute")

    failed = Event()
    client = None
    db = init_firestore_client()
    try:
        if execute and api_key:
            client = Posthog(
                project_api_key=api_key,
                host=os.environ.get("GE_POSTHOG_HOST", "https://us.i.posthog.com"),
                on_error=lambda _error, _batch: failed.set(),
            )
        count = await backfill_feed_settings_state(db, client, observed_at=datetime.now(UTC))
    finally:
        try:
            if client is not None:
                await asyncio.to_thread(client.shutdown)
        finally:
            await close_firestore_client(db)

    if failed.is_set():
        raise SystemExit("PostHog failed to upload some snapshots. The backfill can be rerun.")
    action = "Queued and flushed" if execute else "Would send"
    print(f"{action} Settings snapshots for {count} presumed-pinned Firestore users.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--execute", action="store_true", help="Send events (default: dry run)")
    asyncio.run(run(execute=parser.parse_args().execute))
