"""generate_feed_preview writes the preview pile after a ranked full run (step 4 of #143)."""

import logging
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import Request

from ..documents import (
    FeedPreferencesDocument,
    FeedSnapshotDocument,
    LlmPromptStateDocument,
    PipelineItemMeta,
    UserDocument,
)
from ..lib.feed_cache import InMemoryFeedCache
from ..lib.preview_pile import generation_inputs, generation_key
from ..lib.preview_pile_test import FakeDb, make_capture
from ..main import app

USER_DID = "did:plc:testuser"
FEED = "your-feed"


async def _preview(capture, *, store_pile=None, build_pile=None, user=None):
    """Run generate_feed_preview with a pipeline that hands *capture* to on_capture.

    Returns the preview, the pipeline mock, and the background coroutines,
    which the caller awaits.
    """
    from .xrpc import generate_feed_preview

    now = datetime.now(UTC)
    snapshot = FeedSnapshotDocument(
        request_id="preview-request",
        items=["at://preview/0"],
        feed_name=FEED,
        generated_at=now,
        expires_at=now + timedelta(days=1),
        items_meta=[PipelineItemMeta(at_uri="at://preview/0")],
    )
    app.state.firestore = MagicMock()
    app.state.feed_cache = InMemoryFeedCache()
    request = Request({"type": "http", "app": app})
    user = user or UserDocument(
        user_did=USER_DID,
        llm_prompt_state=LlmPromptStateDocument(active_prompt_key="k1", revision=4),
    )
    spawned = []

    async def pipeline_result(*_args, **kwargs):
        if capture is not None:
            kwargs["on_capture"](capture)
        return snapshot.model_copy(update={"request_id": kwargs["request_id"]}), []

    pipeline = AsyncMock(side_effect=pipeline_result)
    extra = []
    if store_pile is not None:
        extra.append(patch("app.routers.xrpc.store_pile", store_pile))
    if build_pile is not None:
        extra.append(patch("app.routers.xrpc.build_pile", build_pile))
    with (
        patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=user),
        patch("app.routers.xrpc.get_posthog_client", return_value=None),
        patch("app.routers.xrpc._generation_exclusions", AsyncMock(return_value=[])),
        patch("app.routers.xrpc._run_pipeline_capturing_with_timeout", pipeline),
        patch("app.routers.xrpc._spawn_background", side_effect=spawned.append),
    ):
        for p in extra:
            p.start()
        try:
            result = await generate_feed_preview(
                request, USER_DID, FEED, FeedPreferencesDocument()
            )
            for coro in spawned:
                await coro
        finally:
            for p in extra:
                p.stop()
    return result, pipeline, spawned


@pytest.mark.asyncio
async def test_a_ranked_preview_stores_one_pile_keyed_by_its_generation_inputs():
    store = AsyncMock(return_value="stored")

    result, pipeline, spawned = await _preview(make_capture(3), store_pile=store)

    assert result.items == ["at://preview/0"]
    assert len(spawned) == 1
    store.assert_awaited_once()
    db, pile = store.await_args.args
    assert db is app.state.firestore
    assert pile.user_did == USER_DID
    assert pile.feed_name == FEED
    assert len(pile.candidates) == 3
    gen_request = pipeline.await_args.args[3]
    expected = generation_inputs(
        feed_name=FEED,
        generators=gen_request.generators,
        max_age_hours=gen_request.max_age_hours,
        prompt_state=LlmPromptStateDocument(active_prompt_key="k1", revision=4),
    )
    assert pile.generation_inputs == expected
    assert pile.generation_key == generation_key(expected)


@pytest.mark.asyncio
async def test_a_legacy_prompt_state_is_keyed_as_null():
    store = AsyncMock(return_value="stored")

    await _preview(make_capture(2), store_pile=store, user=UserDocument(user_did=USER_DID))

    pile = store.await_args.args[1]
    assert pile.generation_inputs["prompt"] is None


@pytest.mark.asyncio
async def test_no_pile_after_a_ranking_fail_open(caplog):
    store = AsyncMock(return_value="stored")

    with caplog.at_level(logging.INFO, logger="app.routers.xrpc"):
        result, _pipeline, _spawned = await _preview(
            make_capture(3, ranked=False), store_pile=store
        )

    assert result.items == ["at://preview/0"]
    store.assert_not_awaited()
    assert "Preview pile not stored: slate not model-ranked" in caplog.text


@pytest.mark.asyncio
async def test_no_pile_task_when_the_pipeline_gave_no_capture():
    # Existing mocks of the capture helper never call on_capture.
    store = AsyncMock(return_value="stored")

    result, _pipeline, spawned = await _preview(None, store_pile=store)

    assert result.items == ["at://preview/0"]
    assert spawned == []
    store.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_pile_build_error_is_logged_and_the_preview_still_served(caplog):
    store = AsyncMock(return_value="stored")
    build = MagicMock(side_effect=ValueError("bad capture"))

    with caplog.at_level(logging.ERROR, logger="app.routers.xrpc"):
        result, _pipeline, _spawned = await _preview(
            make_capture(3), store_pile=store, build_pile=build
        )

    assert result.items == ["at://preview/0"]
    store.assert_not_awaited()
    assert "Preview pile build failed" in caplog.text


@pytest.mark.asyncio
async def test_a_pile_write_error_does_not_fail_the_preview(caplog):
    db = FakeDb()
    db.fail_writes = True

    with (
        patch.object(app.state, "firestore", db, create=True),
        caplog.at_level(logging.ERROR, logger="app.lib.preview_pile"),
    ):
        from .xrpc import _store_preview_pile

        await _store_preview_pile(
            db, make_capture(3), user_did=USER_DID, feed_name=FEED, inputs={}
        )

    assert db.store == {}
    assert "Preview pile write failed" in caplog.text
