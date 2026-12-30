"""Tests for Explore previews, and what they share with full feed loads."""

import asyncio
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi import Request

from ...documents import (
    FeedActivityDocument,
    FeedCacheDocument,
    FeedSnapshotDocument,
    ModelScoreMeta,
    PipelineItemMeta,
    UserDocument,
)
from ...lib import cursor_session, exclusions, feed_load_records, feed_pipeline, interactions
from ...lib.background_tasks import _background_tasks
from ...lib.feed_cache import FeedCache
from ...lib.feed_context import decode_feed_context
from ...lib.feed_generation_config import _configured_generation
from ...lib.initial_requests import _clear_initial_request_cache
from ...lib.user_history_cache import get_user_history_policy
from ...main import app
from ...models import FeedCursor
from ...models_xrpc import Interaction, SendInteractionsRequest
from .. import xrpc
from .support import _scored_items_meta

# ---------------------------------------------------------------------------
# Explore previews
# ---------------------------------------------------------------------------

USER_DID = "did:plc:exploreuser"
EXPLORE_FEED_URI = "at://did:plc:publisher/app.bsky.feed.generator/your-feed"
PIN_URI = "at://ux/full-feed"
EXPLORE_PIN_URI = "at://ux/explore"
RETURNING_PIN_URI = "at://ux/returning"
SURVEY_URI = "at://ux/survey"
POST_URIS = [f"at://posts/{index}" for index in range(40)]
FEED_MODULES = (
    xrpc,
    cursor_session,
    exclusions,
    feed_load_records,
    feed_pipeline,
    interactions,
)


def _assert_session_contexts(response, uris: list[str], request_id: str):
    expected = {uri: (index / 100, f"did:plc:author{index}") for index, uri in enumerate(uris)}
    for item in response.feed:
        assert item.feed_context is not None
        context = decode_feed_context(item.feed_context)
        assert context is not None
        assert context.did == USER_DID
        assert context.feed == "your-feed"
        assert context.rid == request_id
        assert context.uri == item.post
        assert (context.hrs, context.adid) == expected.get(item.post, (None, None))


@pytest.fixture
def feed_session(monkeypatch):
    monkeypatch.setenv("GE_FEED_GENERATOR_DID", "did:web:test.example.com")
    monkeypatch.setenv("GE_FEED_CONTEXT_SECRET", "explore-test-secret")
    _clear_initial_request_cache()

    feed_cfg = xrpc.FEEDS["your-feed"].model_copy(
        update={
            "pinned_post_uri": PIN_URI,
            "explore_pinned_post_uri": EXPLORE_PIN_URI,
            "returning_pinned_post_uri": RETURNING_PIN_URI,
            "survey_post_uri": SURVEY_URI,
        }
    )
    monkeypatch.setitem(xrpc.FEEDS, "your-feed", feed_cfg)
    db = AsyncMock()
    cache = AsyncMock(spec=FeedCache)
    cache.retrieve_document.return_value = None
    # Background cursor prefetch is covered by its own tests; here it never claims.
    cache.claim_prefetch.return_value = False
    # Patch State's backing dict: monkeypatch.setattr can't see State's attributes
    # and deletes them on undo instead of restoring them (pytest >= 9.2).
    monkeypatch.setitem(app.state._state, "firestore", db)
    monkeypatch.setitem(app.state._state, "feed_cache", cache)
    request = Request({"type": "http", "app": app, "headers": []})
    now = datetime.now(UTC)
    snapshot = FeedSnapshotDocument(
        request_id="generated-preview",
        items=POST_URIS,
        # Metadata order is independent of the rendered order; attribution is by URI.
        items_meta=list(reversed(_scored_items_meta(POST_URIS))),
        feed_name="your-feed",
        generated_at=now,
        expires_at=now + timedelta(hours=24),
    )
    # Give this user saved preferences and a debug opt-in: Explore still honors both.
    user = UserDocument(user_did=USER_DID, freshness=0, debug_feeds=True)
    mocks = {
        "verify_auth_header": AsyncMock(return_value=USER_DID),
        "_resolve_username": AsyncMock(return_value="exploreuser.bsky.app"),
        "get_user": AsyncMock(return_value=user),
        "upsert_user": AsyncMock(),
        "upsert_feed_activity": AsyncMock(),
        "get_feed_activity": AsyncMock(
            return_value=FeedActivityDocument(feed_name="your-feed", load_count=10)
        ),
        "claim_accepted_feed_slate": AsyncMock(return_value=None),
        "_write_feed_snapshot_background": AsyncMock(),
        "_run_pipeline_capturing_with_timeout": AsyncMock(
            return_value=(snapshot, ["at://newly-discarded"])
        ),
        "get_recent_seen_uris": AsyncMock(return_value=["at://seen"]),
        "get_recent_discarded_uris": AsyncMock(return_value=["at://discarded"]),
        "record_discarded_posts": AsyncMock(),
        "get_posthog_client": MagicMock(return_value=None),
        "track_session": MagicMock(),
    }
    # Patch each mock in every module that looks the name up.
    for name, mock in mocks.items():
        holders = [module for module in FEED_MODULES if hasattr(module, name)]
        assert holders, name
        for module in holders:
            monkeypatch.setattr(module, name, mock)

    async def load(limit, cursor=None):
        response = await xrpc.get_feed_skeleton(
            request=request, feed=EXPLORE_FEED_URI, limit=limit, cursor=cursor
        )
        # Wait for the real session/discard background handlers before checking writes.
        await asyncio.gather(*_background_tasks)
        return response

    yield SimpleNamespace(
        db=db, cache=cache, user=user, request=request, snapshot=snapshot, load=load, **mocks
    )
    _clear_initial_request_cache()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("limit", "paginated", "expected_policy"),
    [
        (2, False, "explore"),
        (8, False, "explore"),
        (1, False, "normal"),
        (9, False, "normal"),
        (8, True, "normal"),
    ],
)
async def test_feed_generation_selects_user_history_policy(
    feed_session, limit, paginated, expected_policy
):
    state = feed_session
    observed = []

    async def read_policy():
        observed.append(get_user_history_policy())

    async def generate(*args, **kwargs):
        # Pipeline branches run in child tasks, as do background refreshes.
        await asyncio.gather(read_policy(), read_policy())
        return state.snapshot, []

    state._run_pipeline_capturing_with_timeout.side_effect = generate
    cursor = FeedCursor(id="expired-feed", offset=9).encode() if paginated else None

    await state.load(limit, cursor)

    assert observed == [expected_policy, expected_policy]
    assert get_user_history_policy() == "normal"


@pytest.mark.asyncio
async def test_concurrent_explore_and_full_feed_history_policies_are_isolated(feed_session):
    state = feed_session
    both_started = asyncio.Event()
    started = []
    finished = []

    async def generate(*args, **kwargs):
        started.append(get_user_history_policy())
        if len(started) == 2:
            both_started.set()
        await both_started.wait()
        finished.append(get_user_history_policy())
        return state.snapshot, []

    state._run_pipeline_capturing_with_timeout.side_effect = generate

    await asyncio.wait_for(asyncio.gather(state.load(8), state.load(30)), timeout=1)

    assert sorted(started) == ["explore", "normal"]
    assert sorted(finished) == ["explore", "normal"]
    assert get_user_history_policy() == "normal"


@pytest.mark.asyncio
@pytest.mark.parametrize("error_type", [RuntimeError, asyncio.CancelledError])
async def test_explore_history_policy_resets_after_pipeline_failure(feed_session, error_type):
    state = feed_session

    async def fail(*args, **kwargs):
        assert get_user_history_policy() == "explore"
        raise error_type()

    state._run_pipeline_capturing_with_timeout.side_effect = fail

    with pytest.raises(error_type):
        await state.load(8)
    await asyncio.gather(*_background_tasks)

    assert get_user_history_policy() == "normal"


@pytest.mark.asyncio
@pytest.mark.parametrize("limit", [2, 8])
@pytest.mark.parametrize("empty", [False, True])
async def test_explore_skips_feed_state_but_keeps_personalization_and_analytics(
    feed_session, limit, empty
):
    state = feed_session
    if empty:
        state._run_pipeline_capturing_with_timeout.return_value = (
            state.snapshot.model_copy(update={"items": [], "items_meta": []}),
            ["at://newly-discarded"],
        )

    response = await state.load(limit)

    expected = [EXPLORE_PIN_URI, *(POST_URIS[: limit - 1] if not empty else [])]
    assert [item.post for item in response.feed] == expected
    assert response.cursor is None
    state.cache.store_document.assert_not_awaited()
    state.cache.retrieve_document.assert_not_awaited()
    state.claim_accepted_feed_slate.assert_not_awaited()
    state._write_feed_snapshot_background.assert_not_awaited()
    state.upsert_feed_activity.assert_not_awaited()
    state.get_feed_activity.assert_not_awaited()
    state.get_recent_seen_uris.assert_not_awaited()
    state.get_recent_discarded_uris.assert_not_awaited()
    state.record_discarded_posts.assert_not_awaited()

    state.get_user.assert_awaited_once_with(state.db, USER_DID)
    state.upsert_user.assert_awaited_once_with(
        state.db, USER_DID, "exploreuser.bsky.app", is_load_test=False
    )
    state.track_session.assert_called_once()
    assert state.track_session.call_args.kwargs == {
        "requested_limit": limit,
        "has_cursor": False,
    }
    pipeline_call = state._run_pipeline_capturing_with_timeout.await_args
    generation = pipeline_call.args[3]
    assert generation.num_candidates == limit * 5
    assert generation.max_age_hours == 6
    assert set(generation.exclude_uris) == {PIN_URI, EXPLORE_PIN_URI, RETURNING_PIN_URI}
    assert pipeline_call.kwargs["debug_enabled"] is True
    # Interaction attribution does not depend on a cache or snapshot being stored.
    context = decode_feed_context(response.feed[0].feed_context)
    assert context is not None
    assert context.did == USER_DID
    assert context.feed == "your-feed"
    assert context.rid == pipeline_call.kwargs["request_id"]
    _assert_session_contexts(response, POST_URIS, pipeline_call.kwargs["request_id"])


@pytest.mark.asyncio
@pytest.mark.parametrize("limit", [9, 30])
async def test_full_feed_load_still_records_feed_state_and_shows_eligible_survey(
    feed_session, limit
):
    state = feed_session
    response = await state.load(limit)

    assert len(response.feed) == limit
    assert response.feed[0].post == PIN_URI
    assert response.feed[5].post == SURVEY_URI
    state.claim_accepted_feed_slate.assert_awaited_once()
    state.upsert_feed_activity.assert_awaited_once_with(
        state.db, USER_DID, "your-feed", is_initial_load=True
    )
    state.get_feed_activity.assert_awaited_once_with(state.db, USER_DID, "your-feed")
    state._write_feed_snapshot_background.assert_awaited_once()
    assert state._write_feed_snapshot_background.await_args.kwargs["injected_post_count"] == 2
    served_snapshot = state._write_feed_snapshot_background.await_args.args[3]
    assert served_snapshot.items == POST_URIS[: limit - 2]
    state.cache.store_document.assert_awaited_once()
    stored_id, stored_document = state.cache.store_document.await_args.args
    assert stored_document.items == POST_URIS
    cursor = FeedCursor.decode(response.cursor)
    assert cursor.id == stored_id
    assert cursor.offset == limit - 2
    _assert_session_contexts(response, POST_URIS, stored_id)
    assert stored_document.items_meta == _scored_items_meta(POST_URIS)
    state.get_recent_seen_uris.assert_awaited_once_with(state.db, USER_DID)
    state.get_recent_discarded_uris.assert_awaited_once_with(state.db, USER_DID)
    generation = state._run_pipeline_capturing_with_timeout.await_args.args[3]
    assert {"at://seen", "at://discarded"}.issubset(generation.exclude_uris)
    state.record_discarded_posts.assert_awaited_once_with(
        state.db, USER_DID, ["at://newly-discarded"], load_test=False
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("limit", [2, 8])
async def test_small_cursor_page_still_reads_cache_and_records_activity(feed_session, limit):
    state = feed_session
    state.cache.retrieve_document.return_value = FeedCacheDocument(
        items=POST_URIS,
        items_meta=state.snapshot.items_meta,
        user_did=USER_DID,
        feed_name="your-feed",
        generated_at=state.snapshot.generated_at,
        expires_at=state.snapshot.expires_at,
        preference_fingerprint=_configured_generation(
            "your-feed", state.user
        ).preference_fingerprint,
    )

    response = await state.load(limit, FeedCursor(id="existing-feed", offset=9).encode())

    assert [item.post for item in response.feed] == POST_URIS[9 : 9 + limit]
    assert FeedCursor.decode(response.cursor) == FeedCursor(id="existing-feed", offset=9 + limit)
    _assert_session_contexts(response, POST_URIS, "existing-feed")
    state.cache.retrieve_document.assert_awaited_once_with("existing-feed")
    state._run_pipeline_capturing_with_timeout.assert_not_awaited()
    state._write_feed_snapshot_background.assert_awaited_once()
    state.upsert_feed_activity.assert_awaited_once_with(
        state.db, USER_DID, "your-feed", is_initial_load=False
    )
    assert state.track_session.call_args.kwargs["has_cursor"] is True


@pytest.mark.asyncio
async def test_cached_effective_scores_without_raw_scores_are_not_forwarded(feed_session):
    state = feed_session
    uri = POST_URIS[0]
    state.cache.retrieve_document.return_value = FeedCacheDocument(
        items=[uri],
        items_meta=[
            PipelineItemMeta(
                at_uri=uri,
                author_did="did:plc:author",
                model_scores=[ModelScoreMeta(name="heavy_ranker", weight=1.0, score=0.25)],
            )
        ],
        user_did=USER_DID,
        feed_name="your-feed",
        generated_at=state.snapshot.generated_at,
        expires_at=state.snapshot.expires_at,
        preference_fingerprint=_configured_generation(
            "your-feed", state.user
        ).preference_fingerprint,
    )

    response = await state.load(8, FeedCursor(id="legacy-feed", offset=0).encode())

    assert [item.post for item in response.feed] == [uri]
    context = decode_feed_context(response.feed[0].feed_context)
    assert context is not None
    assert context.hrs is None
    assert context.adid == "did:plc:author"
    state._run_pipeline_capturing_with_timeout.assert_not_awaited()


@pytest.mark.asyncio
async def test_small_expired_cursor_regenerates_with_normal_persistence(feed_session):
    state = feed_session
    response = await state.load(8, FeedCursor(id="expired-feed", offset=9).encode())

    assert response.cursor is not None
    _assert_session_contexts(response, POST_URIS, FeedCursor.decode(response.cursor).id)
    state.cache.retrieve_document.assert_awaited_once_with("expired-feed")
    state.cache.store_document.assert_awaited_once()
    state._write_feed_snapshot_background.assert_awaited_once()
    state.upsert_feed_activity.assert_awaited_once_with(
        state.db, USER_DID, "your-feed", is_initial_load=False
    )
    state.claim_accepted_feed_slate.assert_not_awaited()
    state.get_recent_seen_uris.assert_awaited_once_with(state.db, USER_DID)
    state.get_recent_discarded_uris.assert_awaited_once_with(state.db, USER_DID)
    generation = state._run_pipeline_capturing_with_timeout.await_args.args[3]
    assert {"at://seen", "at://discarded"}.issubset(generation.exclude_uris)
    state.record_discarded_posts.assert_awaited_once_with(
        state.db, USER_DID, ["at://newly-discarded"], load_test=False
    )


@pytest.mark.asyncio
async def test_exhausted_cursor_carries_new_post_metadata_and_retains_it_in_cache(feed_session):
    state = feed_session
    state.cache.retrieve_document.return_value = FeedCacheDocument(
        items=["at://already/served"],
        items_meta=_scored_items_meta(["at://already/served"]),
        user_did=USER_DID,
        feed_name="your-feed",
        generated_at=state.snapshot.generated_at,
        expires_at=state.snapshot.expires_at,
        preference_fingerprint=_configured_generation(
            "your-feed", state.user
        ).preference_fingerprint,
    )

    response = await state.load(8, FeedCursor(id="existing-feed", offset=1).encode())

    assert [item.post for item in response.feed] == POST_URIS[:8]
    _assert_session_contexts(response, POST_URIS, "existing-feed")
    state._run_pipeline_capturing_with_timeout.assert_awaited_once()
    assert state._run_pipeline_capturing_with_timeout.await_args.kwargs["regenerated"] is True
    state.cache.append_document.assert_awaited_once()
    assert state.cache.append_document.await_args.args[2] == _scored_items_meta(POST_URIS)


@pytest.mark.asyncio
async def test_full_feed_generation_after_explore_resumes_history_reads_and_writes(feed_session):
    state = feed_session
    policies = []

    async def generate(*args, **kwargs):
        policies.append(get_user_history_policy())
        return state.snapshot, ["at://newly-discarded"]

    state._run_pipeline_capturing_with_timeout.side_effect = generate
    await state.load(8)

    state.get_recent_seen_uris.assert_not_awaited()
    state.get_recent_discarded_uris.assert_not_awaited()
    state.record_discarded_posts.assert_not_awaited()

    await state.load(30)

    assert policies == ["explore", "normal"]
    assert get_user_history_policy() == "normal"
    assert state._run_pipeline_capturing_with_timeout.await_count == 2
    preview_generation, full_generation = [
        call.args[3] for call in state._run_pipeline_capturing_with_timeout.await_args_list
    ]
    assert set(preview_generation.exclude_uris) == {PIN_URI, EXPLORE_PIN_URI, RETURNING_PIN_URI}
    assert {"at://seen", "at://discarded"}.issubset(full_generation.exclude_uris)
    state.get_recent_seen_uris.assert_awaited_once_with(state.db, USER_DID)
    state.get_recent_discarded_uris.assert_awaited_once_with(state.db, USER_DID)
    state.record_discarded_posts.assert_awaited_once_with(
        state.db, USER_DID, ["at://newly-discarded"], load_test=False
    )


@pytest.mark.asyncio
async def test_reported_explore_impression_still_records_interaction_and_seen_history(
    feed_session, monkeypatch
):
    state = feed_session
    response = await state.load(8)
    post = response.feed[1]
    record_interactions = AsyncMock()
    record_seen_posts = AsyncMock()
    record_user_post_seen = AsyncMock()
    monkeypatch.setattr(interactions, "record_interactions", record_interactions)
    monkeypatch.setattr(interactions, "record_seen_posts", record_seen_posts)
    monkeypatch.setattr(interactions, "record_user_post_seen", record_user_post_seen)
    track_interaction = MagicMock()
    monkeypatch.setattr(interactions, "track_interaction", track_interaction)

    await xrpc.send_interactions(
        request=state.request,
        body=SendInteractionsRequest(
            interactions=[
                Interaction(
                    item=post.post,
                    event="app.bsky.feed.defs#interactionSeen",
                    feed_context=post.feed_context,
                )
            ]
        ),
    )
    await asyncio.gather(*_background_tasks)

    record_interactions.assert_awaited_once()
    assert record_interactions.await_args is not None
    (interaction,) = record_interactions.await_args.args[1]
    assert interaction.item_uri == post.post
    assert interaction.user_did == USER_DID
    assert interaction.event == "interactionSeen"
    assert interaction.heavy_ranker_score == 0.0
    assert interaction.author_did == "did:plc:author0"
    track_interaction.assert_called_once()
    assert track_interaction.call_args.kwargs["heavy_ranker_score"] == 0.0
    assert track_interaction.call_args.kwargs["author_did"] == "did:plc:author0"
    record_seen_posts.assert_awaited_once_with(state.db, USER_DID, [post.post], load_test=False)
    record_user_post_seen.assert_awaited_once_with(state.db, USER_DID)


@pytest.mark.asyncio
async def test_explore_preserves_accepted_settings_slate_for_next_full_feed_load(feed_session):
    state = feed_session
    accepted_id = "accepted-settings"
    accepted_uris = [f"at://accepted/{index}" for index in range(40)]
    state.claim_accepted_feed_slate.return_value = accepted_id
    state.cache.retrieve_document.return_value = FeedCacheDocument(
        items=accepted_uris,
        items_meta=_scored_items_meta(accepted_uris),
        user_did=USER_DID,
        feed_name="your-feed",
        generated_at=state.snapshot.generated_at,
        expires_at=state.snapshot.expires_at,
        mode="accepted",
    )

    preview = await state.load(8)
    state.claim_accepted_feed_slate.assert_not_awaited()
    state.cache.retrieve_document.assert_not_awaited()
    assert preview.cursor is None
    assert [item.post for item in preview.feed] == [EXPLORE_PIN_URI, *POST_URIS[:7]]

    full_feed = await state.load(30)

    assert [item.post for item in full_feed.feed] == [PIN_URI, *accepted_uris[:29]]
    assert FeedCursor.decode(full_feed.cursor).id == accepted_id
    _assert_session_contexts(full_feed, accepted_uris, accepted_id)
    state.claim_accepted_feed_slate.assert_awaited_once()
    state.cache.retrieve_document.assert_awaited_once_with(accepted_id)
    state._write_feed_snapshot_background.assert_awaited_once()
    assert state._write_feed_snapshot_background.await_args.kwargs["injected_post_count"] == 1
    state.upsert_feed_activity.assert_awaited_once()
    state._run_pipeline_capturing_with_timeout.assert_awaited_once()
