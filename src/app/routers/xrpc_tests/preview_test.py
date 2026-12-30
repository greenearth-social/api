"""Tests for generate_feed_preview. The preview pile has its own file, xrpc_preview_pile_test.py."""

import logging
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import Request

from ...documents import (
    FeedPreferencesDocument,
    FeedSnapshotDocument,
    PipelineItemMeta,
    SourceWeightsDocument,
    UserDocument,
)
from ...feeds import FEEDS
from ...lib.feed_cache import InMemoryFeedCache
from ...main import app
from .support import _feature_flags


@pytest.mark.asyncio
async def test_preview_exclusions_ignore_seen_and_retain_discarded():
    from ...lib.exclusions import _generation_exclusions
    from ...lib.injected_posts import _pinned_post_uris

    feed_cfg = FEEDS["your-feed"].model_copy(
        update={"exclude_seen_posts": True, "min_rank_score": 0.1}
    )
    with (
        patch(
            "app.lib.exclusions.get_recent_seen_uris",
            new_callable=AsyncMock,
            return_value=["at://seen"],
        ) as seen,
        patch(
            "app.lib.exclusions.get_recent_discarded_uris",
            new_callable=AsyncMock,
            return_value=["at://discarded"],
        ) as discarded,
    ):
        exclusions = await _generation_exclusions(
            MagicMock(),
            "did:plc:testuser",
            feed_cfg,
            include_seen=False,
        )

    assert exclusions == [*sorted(_pinned_post_uris(feed_cfg)), "at://discarded"]
    seen.assert_not_awaited()
    discarded.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("precompute_artifacts", [True, False])
async def test_feed_generation_knows_whether_the_job_owns_follows_refresh(
    precompute_artifacts: bool,
):
    """Generators see the user's precompute_artifacts flag, so the followed-users
    cache leaves their TTL refresh to the hourly job."""
    from ...lib import followed_users_cache
    from ...lib.feed_preview import generate_feed_preview

    now = datetime.now(UTC)
    snapshot = FeedSnapshotDocument(
        request_id="preview-request",
        items=["at://preview/0"],
        feed_name="your-feed",
        generated_at=now,
        expires_at=now + timedelta(days=1),
        items_meta=[PipelineItemMeta(at_uri="at://preview/0")],
    )
    app.state.firestore = MagicMock()
    app.state.feed_cache = InMemoryFeedCache()
    request = Request({"type": "http", "app": app})
    user = UserDocument(user_did="did:plc:testuser", precompute_artifacts=precompute_artifacts)
    seen_by_generation: list[bool] = []

    async def pipeline_result(*_args, **kwargs):
        seen_by_generation.append(followed_users_cache._precompute_user.get())
        return snapshot.model_copy(update={"request_id": kwargs["request_id"]}), []

    with (
        patch("app.lib.feed_preview.get_user", new_callable=AsyncMock, return_value=user),
        patch("app.lib.feed_preview.get_posthog_client", return_value=None),
        patch("app.lib.feed_preview._generation_exclusions", AsyncMock(return_value=[])),
        patch(
            "app.lib.feed_preview._run_pipeline_capturing_with_timeout",
            AsyncMock(side_effect=pipeline_result),
        ),
        patch("app.lib.exclusions.record_discarded_posts", new_callable=AsyncMock),
        patch("app.lib.feed_load_records.upsert_user", new_callable=AsyncMock),
        patch("app.lib.feed_load_records.upsert_feed_activity", new_callable=AsyncMock),
        patch("app.lib.feed_load_records.track_session"),
    ):
        await generate_feed_preview(
            request, "did:plc:testuser", "your-feed", FeedPreferencesDocument()
        )

    assert seen_by_generation == [precompute_artifacts]


@pytest.mark.asyncio
@pytest.mark.parametrize("has_posthog_client", [False, True])
@pytest.mark.parametrize(
    ("flag_value", "expected_fail_fast"), [(True, True), (False, False), (None, False)]
)
async def test_generate_feed_preview_applies_draft_and_only_writes_preview_cache(
    has_posthog_client: bool,
    flag_value: bool | None,
    expected_fail_fast: bool,
    caplog,
):
    from ...lib.feed_preview import generate_feed_preview

    now = datetime.now(UTC)
    uris = [f"at://preview/{index}" for index in range(35)]
    snapshot = FeedSnapshotDocument(
        request_id="preview-request",
        items=uris,
        feed_name="your-feed",
        generated_at=now,
        expires_at=now + timedelta(days=1),
        items_meta=[PipelineItemMeta(at_uri=uri) for uri in uris],
    )
    cache = InMemoryFeedCache()
    app.state.firestore = MagicMock()
    app.state.feed_cache = cache
    request = Request({"type": "http", "app": app})
    user = UserDocument(
        user_did="did:plc:testuser",
        feed_preferences={
            "your-feed": FeedPreferencesDocument(
                freshness=5,
                politics=0.75,
                purpose=0.5,
                source_weights=SourceWeightsDocument(
                    following=0.3,
                    network_likes=0.2,
                    authors_topics=0.25,
                    popular=0.25,
                ),
            )
        },
    )
    draft = FeedPreferencesDocument(
        freshness=2,
        politics=1.5,
        purpose=0.8,
        author_penalty=0.2,
        topic_penalty=0.9,
        source_weights=SourceWeightsDocument(
            following=0.5,
            network_likes=0.1,
            authors_topics=0.2,
            popular=0.2,
        ),
    )

    async def pipeline_result(*_args, **kwargs):
        return (
            snapshot.model_copy(update={"request_id": kwargs["request_id"]}),
            ["at://discarded-by-cutoff"],
        )

    pipeline = AsyncMock(side_effect=pipeline_result)
    exclusions = AsyncMock(return_value=["at://already-discarded"])
    flags = _feature_flags(flag_value)

    with (
        patch("app.lib.feed_preview.get_user", new_callable=AsyncMock, return_value=user),
        patch(
            "app.lib.feed_preview.get_posthog_client",
            return_value=MagicMock() if has_posthog_client else None,
        ),
        patch(
            "app.lib.feed_preview.evaluate_feature_flags",
            return_value=flags,
        ) as evaluate_flags,
        patch("app.lib.feed_preview.set_fail_fast_for_request") as set_fail_fast,
        patch("app.lib.feed_preview._generation_exclusions", exclusions),
        patch("app.lib.feed_preview._run_pipeline_capturing_with_timeout", pipeline),
        patch(
            "app.lib.exclusions.record_discarded_posts", new_callable=AsyncMock
        ) as record_discarded,
        patch("app.lib.feed_load_records.upsert_user", new_callable=AsyncMock) as upsert_user,
        patch(
            "app.lib.feed_load_records.upsert_feed_activity", new_callable=AsyncMock
        ) as feed_activity,
        patch("app.lib.feed_load_records.track_session") as track_session,
        caplog.at_level(logging.INFO, logger="app.lib.feed_preview"),
    ):
        result = await generate_feed_preview(
            request,
            "did:plc:testuser",
            "your-feed",
            draft,
        )

    [preview_log] = [r for r in caplog.records if r.getMessage() == "Generated settings preview"]
    assert preview_log.__dict__["path"] == "full"
    assert pipeline.await_args is not None
    feed_cfg = pipeline.await_args.args[2]
    gen_request = pipeline.await_args.args[3]
    model_weights = {model.name: model.weight for model in feed_cfg.rank_request_template.models}
    assert model_weights["perspective"] == pytest.approx(0.8)
    assert feed_cfg.rank_request_template.politics == 1.5
    assert feed_cfg.author_penalty_setting == 0.2
    assert feed_cfg.topic_penalty_setting == 0.9
    assert gen_request.max_age_hours == 24
    assert [(generator.name, generator.weight) for generator in gen_request.generators] == [
        ("followed_users", 0.5),
        ("two_tower", 0.2),
        ("popularity", 0.2),
        ("network_likes", 0.1),
    ]
    assert gen_request.exclude_uris == ["at://already-discarded"]
    assert gen_request.num_candidates == 200
    if has_posthog_client:
        assert evaluate_flags.call_args.args[1:] == ("did:plc:testuser", ["fail-fast-feed"])
        evaluate_flags.assert_called_once()
        flags.get_flag.assert_called_once_with("fail-fast-feed")
    else:
        evaluate_flags.assert_not_called()
        flags.get_flag.assert_not_called()
    set_fail_fast.assert_called_once_with(expected_fail_fast if has_posthog_client else False)
    exclusions.assert_awaited_once()
    assert exclusions.await_args is not None
    assert exclusions.await_args.kwargs == {"include_seen": False}
    assert len(result.items) == 35
    stored = cache._docs[result.request_id]
    assert stored.mode == "preview"
    assert stored.preference_patch == draft
    assert stored.preference_fingerprint is not None
    assert stored.user_did == "did:plc:testuser"
    assert stored.feed_name == "your-feed"
    assert len(stored.items) == 35
    assert [meta.at_uri for meta in stored.items_meta] == uris
    record_discarded.assert_not_awaited()
    upsert_user.assert_not_awaited()
    feed_activity.assert_not_awaited()
    track_session.assert_not_called()
