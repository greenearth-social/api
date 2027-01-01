"""Tests for the XRPC feed generator endpoints."""

import asyncio
import logging
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import Request
from fastapi.testclient import TestClient
from posthog.feature_flag_evaluations import FeatureFlagEvaluations

from ..documents import (
    FeedActivityDocument,
    FeedCacheDocument,
    FeedPreferencesDocument,
    FeedSnapshotDocument,
    ModelScoreMeta,
    PipelineItemMeta,
    SourceWeightsDocument,
    UserDocument,
)
from ..feeds import FEEDS, LOGGED_OUT_POST_URI
from ..lib.candidates.base import CandidateResult
from ..lib.embeddings import encode_float32_b64
from ..lib.feed_cache import FeedCache, InMemoryFeedCache
from ..lib.feed_context import decode_feed_context
from ..lib.metrics import MetricCollector, set_metric_collector
from ..lib.user_history_cache import get_user_history_policy
from ..main import app
from ..models import (
    CandidateGenerateRequest,
    CandidatePost,
    FeedConfig,
    FeedCursor,
    GeneratorSpec,
    RankedCandidate,
    RankModelSpec,
    RankPredictRequest,
    RankPredictResult,
)
from . import xrpc

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _feature_flags(value: bool | str | None) -> MagicMock:
    flags = MagicMock(spec=FeatureFlagEvaluations)
    flags.get_flag.return_value = value
    return flags


def _scored_items_meta(uris: list[str]) -> list[PipelineItemMeta]:
    return [
        PipelineItemMeta(
            at_uri=uri,
            author_did=f"did:plc:author{index}",
            model_scores=[
                ModelScoreMeta(name="perspective", weight=1.0, score=0.9),
                ModelScoreMeta(
                    name="heavy_ranker", weight=1.0, score=0.5 + index / 100, raw_score=index / 100
                ),
            ],
        )
        for index, uri in enumerate(uris)
    ]


@pytest.fixture(autouse=True)
def _isolate_initial_request_reuse():
    from ..routers.xrpc import _clear_initial_request_cache

    _clear_initial_request_cache()
    yield
    _clear_initial_request_cache()


SERVICE_DID = "did:web:test.example.com"
PUBLISHER_DID = "did:plc:publisherabc123"
FEED_RKEY = "unranked-your-feed"
FEED_URI = f"at://{SERVICE_DID}/app.bsky.feed.generator/{FEED_RKEY}"
RANDOM_FEED_RKEY = "random"
RANDOM_FEED_URI = f"at://{SERVICE_DID}/app.bsky.feed.generator/{RANDOM_FEED_RKEY}"
RANKED_FEED_RKEY = "your-feed"
RANKED_FEED_URI = f"at://{SERVICE_DID}/app.bsky.feed.generator/{RANKED_FEED_RKEY}"
CUTOFF_PREVIEW_FEED_URI = f"at://{SERVICE_DID}/app.bsky.feed.generator/cutoff-preview"
COLD_START_FEED_RKEY = "cold-start"
COLD_START_FEED_URI = f"at://{SERVICE_DID}/app.bsky.feed.generator/{COLD_START_FEED_RKEY}"
BEST_OF_FRIENDS_FEED_RKEY = "best-of-friends"
BEST_OF_FRIENDS_FEED_URI = f"at://{SERVICE_DID}/app.bsky.feed.generator/{BEST_OF_FRIENDS_FEED_RKEY}"
# The AppView sends the publisher DID in the feed URI, not the service DID.
FEED_URI_FROM_APPVIEW = f"at://{PUBLISHER_DID}/app.bsky.feed.generator/{FEED_RKEY}"
TEST_USERNAME = "testuser.bsky.app"
CANDIDATE_ONLY_FEEDS = (
    ("followed-users", "followed_users"),
    ("network-likes", "network_likes"),
    ("popularity", "popularity"),
    ("two-tower", "two_tower"),
    ("two-tower-empty-history", "two_tower_empty_history"),
)
TEST_EMBEDDING = encode_float32_b64([1.0, 0.0, 0.0])


class TestContextualPinnedPostSelection:
    def test_uses_explore_preview_and_settings_visit_without_presumed_pinned(self):
        from ..routers.xrpc import _select_pinned_post_uri

        cfg = FEEDS["your-feed"].model_copy(
            update={
                "pinned_post_uri": "at://first-time",
                "explore_pinned_post_uri": "at://explore",
                "returning_pinned_post_uri": "at://returning",
            }
        )
        new_user = UserDocument(user_did="did:plc:new", presumed_pinned=True)
        returning_user = UserDocument(
            user_did="did:plc:returning",
            settings_visited_at=datetime(2026, 9, 20, tzinfo=UTC),
        )

        assert _select_pinned_post_uri("your-feed", cfg, False, new_user) == "at://first-time"
        assert _select_pinned_post_uri("your-feed", cfg, True, new_user) == "at://explore"
        assert _select_pinned_post_uri("your-feed", cfg, True, returning_user) == "at://explore"
        assert _select_pinned_post_uri("your-feed", cfg, False, returning_user) == "at://returning"

    def test_other_feeds_keep_their_existing_pin(self):
        from ..routers.xrpc import _select_pinned_post_uri

        cfg = FEEDS["random"].model_copy(update={"pinned_post_uri": "at://random"})
        assert _select_pinned_post_uri("random", cfg, True, None) == "at://random"


def _make_candidates(
    prefix: str, n: int, generator_name: str = "test", with_embedding: bool = False
) -> list[CandidatePost]:
    embedding = TEST_EMBEDDING if with_embedding else None
    return [
        CandidatePost(
            at_uri=f"at://{prefix}/{i}",
            content=f"post {i}",
            minilm_l12_embedding=embedding,
            score=None,
            generator_name=generator_name,
        )
        for i in range(n)
    ]


def _patch_unranked_your_feed_generators(
    two_tower_candidates,
    followed_users_candidates=None,
    infill_candidates=None,
):
    """Patch generators used by the unranked-your-feed feed.

    Most tests care about feed endpoint behavior rather than the exact mix of
    candidate sources, so followed_users defaults to the same candidates as
    two_tower. The pipeline then deduplicates them back to the expected
    output shape.
    """
    two_tower_gen = AsyncMock()
    two_tower_gen.generate.return_value = CandidateResult(
        generator_name="two_tower",
        candidates=two_tower_candidates,
    )
    followed_users_gen = AsyncMock()
    followed_users_gen.generate.return_value = CandidateResult(
        generator_name="followed_users",
        candidates=(
            two_tower_candidates if followed_users_candidates is None else followed_users_candidates
        ),
    )
    network_likes_gen = AsyncMock()
    network_likes_gen.generate.return_value = CandidateResult(
        generator_name="network_likes",
        candidates=two_tower_candidates,
    )
    infill_gen = AsyncMock()
    infill_gen.generate.return_value = CandidateResult(
        generator_name="popularity",
        candidates=infill_candidates or [],
    )

    def fake_get_generator(name):
        if name == "two_tower":
            return two_tower_gen
        if name == "followed_users":
            return followed_users_gen
        if name == "network_likes":
            return network_likes_gen
        if name == "popularity":
            return infill_gen
        return None

    return patch("app.lib.candidates.generate.get_generator", side_effect=fake_get_generator)


class FakeMetricCollector:
    def __init__(self):
        self.calls: list[tuple[str, float, dict[str, str]]] = []

    def record(self, name: str, value: float, **attributes: str) -> None:
        self.calls.append((name, value, dict(attributes)))


@pytest.mark.asyncio
async def test_preview_exclusions_ignore_seen_and_retain_discarded():
    from .xrpc import _generation_exclusions, _pinned_post_uris

    feed_cfg = FEEDS["your-feed"].model_copy(
        update={"exclude_seen_posts": True, "min_rank_score": 0.1}
    )
    with (
        patch(
            "app.routers.xrpc.get_recent_seen_uris",
            new_callable=AsyncMock,
            return_value=["at://seen"],
        ) as seen,
        patch(
            "app.routers.xrpc.get_recent_discarded_uris",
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
    from ..lib import followed_users_cache
    from .xrpc import generate_feed_preview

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
        patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=user),
        patch("app.routers.xrpc.get_posthog_client", return_value=None),
        patch("app.routers.xrpc._generation_exclusions", AsyncMock(return_value=[])),
        patch(
            "app.routers.xrpc._run_pipeline_capturing_with_timeout",
            AsyncMock(side_effect=pipeline_result),
        ),
        patch("app.routers.xrpc.record_discarded_posts", new_callable=AsyncMock),
        patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock),
        patch("app.routers.xrpc.upsert_feed_activity", new_callable=AsyncMock),
        patch("app.routers.xrpc.track_session"),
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
    from .xrpc import generate_feed_preview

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
        patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=user),
        patch(
            "app.routers.xrpc.get_posthog_client",
            return_value=MagicMock() if has_posthog_client else None,
        ),
        patch(
            "app.routers.xrpc.evaluate_feature_flags",
            return_value=flags,
        ) as evaluate_flags,
        patch("app.routers.xrpc.set_fail_fast_for_request") as set_fail_fast,
        patch("app.routers.xrpc._generation_exclusions", exclusions),
        patch("app.routers.xrpc._run_pipeline_capturing_with_timeout", pipeline),
        patch(
            "app.routers.xrpc.record_discarded_posts", new_callable=AsyncMock
        ) as record_discarded,
        patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock) as upsert_user,
        patch("app.routers.xrpc.upsert_feed_activity", new_callable=AsyncMock) as feed_activity,
        patch("app.routers.xrpc.track_session") as track_session,
        caplog.at_level(logging.INFO, logger="app.routers.xrpc"),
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


@pytest.mark.parametrize(
    ("weights", "expected_generator"),
    [
        (
            SourceWeightsDocument(
                following=1.0,
                network_likes=0.0,
                authors_topics=0.0,
                popular=0.0,
            ),
            "followed_users",
        ),
        (
            SourceWeightsDocument(
                following=0.0,
                network_likes=1.0,
                authors_topics=0.0,
                popular=0.0,
            ),
            "network_likes",
        ),
        (
            SourceWeightsDocument(
                following=0.0,
                network_likes=0.0,
                authors_topics=1.0,
                popular=0.0,
            ),
            "two_tower",
        ),
        (
            SourceWeightsDocument(
                following=0.0,
                network_likes=0.0,
                authors_topics=0.0,
                popular=0.0,
                llm=1.0,
            ),
            "llm_query_vector",
        ),
    ],
)
def test_configured_generation_preserves_exact_single_source_weights(
    weights: SourceWeightsDocument,
    expected_generator: str,
):
    from .xrpc import _configured_generation

    user = UserDocument(
        user_did="did:plc:testuser",
        feed_preferences={
            "your-feed": FeedPreferencesDocument(
                source_weights=weights,
                freshness=5,
                purpose=0.5,
            )
        },
    )

    configured = _configured_generation("your-feed", user)

    assert [
        (generator.name, generator.weight)
        for generator in configured.generators_override["generators"]
    ] == [(expected_generator, 1.0)]
    assert configured.effective_preferences.source_weights == weights
    assert configured.preference_fingerprint


@pytest.mark.parametrize("politics", [0.0, 1.0, 2.0])
def test_configured_generation_applies_politics_to_request_local_rank_template(politics):
    from .xrpc import _configured_generation

    original_rank_template = FEEDS["your-feed"].rank_request_template
    user = UserDocument(
        user_did="did:plc:testuser",
        feed_preferences={
            "your-feed": FeedPreferencesDocument(politics=politics),
        },
    )

    configured = _configured_generation("your-feed", user)
    defaults = _configured_generation("your-feed", None)

    assert configured.effective_preferences.politics == politics
    assert configured.feed_cfg.rank_request_template is not None
    assert configured.feed_cfg.rank_request_template.politics == politics
    assert defaults.feed_cfg.rank_request_template is not None
    assert defaults.feed_cfg.rank_request_template.politics == 0.5
    assert configured.preference_fingerprint != defaults.preference_fingerprint
    assert FEEDS["your-feed"].rank_request_template is original_rank_template
    assert original_rank_template is not None
    assert original_rank_template.politics == 1.0


def test_100_percent_following_and_best_of_friends_share_pipeline_configuration():
    from .xrpc import _configured_generation

    shared = FeedPreferencesDocument(freshness=3, purpose=0.65)
    user = UserDocument(
        user_did="did:plc:testuser",
        feed_preferences={
            "your-feed": shared.model_copy(
                update={
                    "source_weights": SourceWeightsDocument(
                        following=1.0,
                        network_likes=0.0,
                        authors_topics=0.0,
                        popular=0.0,
                    )
                }
            ),
            "best-of-friends": shared,
        },
    )

    following = _configured_generation("your-feed", user)
    friends = _configured_generation("best-of-friends", user)

    assert (
        following.generators_override["generators"]
        == friends.feed_cfg.gen_request_template.generators
    )
    assert following.max_age_hours == friends.max_age_hours
    assert following.feed_cfg.max_render_share == friends.feed_cfg.max_render_share
    assert following.feed_cfg.min_rank_score == friends.feed_cfg.min_rank_score
    assert following.feed_cfg.min_mmr_score == friends.feed_cfg.min_mmr_score
    assert following.feed_cfg.rank_request_template == friends.feed_cfg.rank_request_template


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("failed_index", "failure_mode", "expected_embedded_indices"),
    [
        (None, None, [0, 2, 3]),
        ("posts", "error", [0, 3]),
        ("replies", "error", [2]),
        ("posts", "timeout", [0, 3]),
        ("replies", "timeout", [2]),
    ],
)
async def test_feed_pipeline_shares_history_between_two_tower_and_heavy_ranker(
    monkeypatch,
    failed_index,
    failure_mode,
    expected_embedded_indices,
):
    from unittest.mock import call

    from ..lib import inference as inference_module
    from ..lib import user_history_cache as user_history_module
    from ..lib.candidates import two_tower as candidate_two_tower_module
    from ..lib.rankers import heavy_ranker as heavy_ranker_module
    from ..lib.slate_pipeline import run_ranking_pipeline
    from ..lib.user_history_cache import (
        UserHistory,
        UserHistoryCache,
        UserHistoryCacheEntry,
        UserHistoryItem,
        get_user_history_cache,
        set_user_history_cache,
    )

    test_user_did = "did:plc:cache-test-user"
    fetched_history = UserHistory(
        items=[
            UserHistoryItem(
                at_uri="at://did:plc:reply-new/app.bsky.feed.post/1",
                liked_at="2026-01-04T00:00:00+00:00",
                embedding=[0.75] * 384,
                author_did="did:plc:reply-new",
                like_count=9,
            ),
            UserHistoryItem(
                at_uri="at://did:plc:missing/app.bsky.feed.post/1",
                liked_at="2026-01-03T00:00:00+00:00",
                embedding=None,
            ),
            UserHistoryItem(
                at_uri="at://did:plc:liked/app.bsky.feed.post/1",
                liked_at="2026-01-02T00:00:00+00:00",
                embedding=[0.25] * 384,
                author_did="did:plc:liked",
                like_count=5,
            ),
            UserHistoryItem(
                at_uri="at://did:plc:reply-old/app.bsky.feed.post/1",
                liked_at="2026-01-01T00:00:00+00:00",
                embedding=[0.5] * 384,
                author_did="did:plc:reply-old",
                like_count=3,
            ),
        ],
        raw_like_count=4,
    )
    expected_history = UserHistory(
        items=[fetched_history.items[i] for i in expected_embedded_indices],
        raw_like_count=4,
    )

    class CountingHistoryCache(UserHistoryCache):
        def __init__(self) -> None:
            super().__init__()
            self.retrieve_calls = 0
            self.store_calls = 0

        async def retrieve(self, user_did: str) -> UserHistoryCacheEntry | None:
            assert user_did == test_user_did
            self.retrieve_calls += 1
            return None

        async def store(self, user_did: str, history: UserHistory) -> None:
            assert user_did == test_user_did
            assert history == expected_history
            self.store_calls += 1

    history_cache = CountingHistoryCache()
    previous_cache = get_user_history_cache()
    set_user_history_cache(history_cache)

    candidate_uri = "at://did:plc:candidate/app.bsky.feed.post/1"
    candidate = CandidatePost(
        at_uri=candidate_uri,
        minilm_l12_embedding=encode_float32_b64([0.5, 0.5]),
        author_did="did:plc:candidate",
        like_count=10,
        generator_name="two_tower",
    )
    predict_user_tower = AsyncMock(
        return_value={
            "outputs": [[0.1, 0.2]],
            "model_type": "user-tower",
            "model_uuid": "1" * 32,
            "paired_post_model_uuid": "2" * 32,
        }
    )
    predict_heavy_ranker = AsyncMock(return_value=[0.9])
    fetch_recent_likes = AsyncMock(
        return_value=(
            fetched_history.liked_uris,
            [item.liked_at for item in fetched_history.items],
        )
    )

    cancelled_indexes: list[str] = []

    async def hydrate_history(es, liked_uris, *, index):
        if index == failed_index:
            if failure_mode == "timeout":
                try:
                    await asyncio.Event().wait()
                except asyncio.CancelledError:
                    cancelled_indexes.append(index)
                    raise
            raise RuntimeError(f"{index} unavailable")
        indices = {"posts": [2], "replies": [3, 0]}[index]
        return [
            (item.at_uri, item.embedding, item.author_did, item.like_count)
            for item in (fetched_history.items[i] for i in indices)
        ]

    fetch_history_metadata = AsyncMock(side_effect=hydrate_history)

    monkeypatch.setattr(
        candidate_two_tower_module,
        "get_inference_settings",
        lambda: ("https://inference.test", "secret"),
    )
    monkeypatch.setattr(
        candidate_two_tower_module,
        "get_average_user_embedding",
        lambda: None,
    )
    monkeypatch.setattr(
        candidate_two_tower_module,
        "knn_search_posts",
        AsyncMock(return_value=[candidate]),
    )
    monkeypatch.setattr(
        inference_module,
        "predict_user_tower_single",
        predict_user_tower,
    )
    monkeypatch.setattr(
        user_history_module,
        "fetch_recent_liked_post_uris_and_times",
        fetch_recent_likes,
    )
    monkeypatch.setattr(
        user_history_module,
        "fetch_post_embeddings_and_metadata",
        fetch_history_metadata,
    )
    monkeypatch.setattr(
        user_history_module, "USER_HISTORY_ES_FETCH_TIMEOUT_SECONDS", 0.02
    )
    monkeypatch.setattr(
        heavy_ranker_module,
        "get_inference_settings",
        lambda: ("https://inference.test", "secret"),
    )
    monkeypatch.setattr(
        heavy_ranker_module,
        "predict_heavy_ranker_single_user",
        predict_heavy_ranker,
    )

    gen_request = CandidateGenerateRequest(
        generators=[GeneratorSpec(name="two_tower", weight=1.0)],
        user_did=test_user_did,
        num_candidates=1,
        video_only=False,
        max_age_hours=168,
        exclude_uris=[],
        infill=None,
    )
    feed_cfg = FeedConfig(
        display_name="Cache test",
        description="",
        public=False,
        internal_rkey="cache-test",
        internal_display_name="cache-test",
        logged_out="deny",
        logged_out_post_uri=None,
        controls=(),
        preference_source=None,
        author_penalty_setting=0.7,
        topic_penalty_setting=0.7,
        gen_request_template=gen_request,
        rank_request_template=RankPredictRequest(
            candidates=[],
            models=[RankModelSpec(name="heavy_ranker", weight=1.0)],
            user_did=test_user_did,
        ),
        diversify=False,
        accepts_interactions=True,
        exclude_seen_posts=True,
        pinned_post_uri=None,
        survey_post_uri=None,
        max_render_share=None,
        min_rank_score=None,
        min_mmr_score=None,
        avatar=None,
    )

    es = object()
    try:
        result = await asyncio.wait_for(
            run_ranking_pipeline(
                feed_cfg,
                gen_request,
                es,
                feed_name="cache-test",
            ),
            timeout=1,
        )
    finally:
        await history_cache.drain()
        set_user_history_cache(previous_cache)

    assert result.uris == [candidate_uri]
    assert history_cache.retrieve_calls == 1
    assert history_cache.store_calls == (1 if failed_index is None else 0)
    assert cancelled_indexes == ([failed_index] if failure_mode == "timeout" else [])
    fetch_recent_likes.assert_awaited_once()
    assert fetch_history_metadata.await_count == 2
    fetch_history_metadata.assert_has_awaits(
        [
            call(es, fetched_history.liked_uris, index="posts"),
            call(es, fetched_history.liked_uris, index="replies"),
        ],
        any_order=True,
    )
    expected_embedded = expected_history.items
    predict_user_tower.assert_awaited_once()
    user_tower_call = predict_user_tower.await_args
    assert user_tower_call is not None
    assert user_tower_call.args[:2] == (
        [item.embedding for item in expected_embedded],
        [item.author_did for item in expected_embedded],
    )
    predict_heavy_ranker.assert_awaited_once()
    heavy_ranker_call = predict_heavy_ranker.await_args
    assert heavy_ranker_call is not None
    assert heavy_ranker_call.args[:4] == (
        [item.embedding for item in expected_embedded],
        [item.author_did for item in expected_embedded],
        [item.liked_at for item in expected_embedded],
        [item.like_count for item in expected_embedded],
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("politics", "political_score", "political_relevance", "neutral_relevance"),
    [(2.0, 1.2, 1.0, 0.5), (0.5, 0.3, 0.5, 1.0)],
)
async def test_politics_explanation_survives_pipeline_cache_and_pagination(
    politics, political_score, political_relevance, neutral_relevance
):
    from ..lib.feed_cache import FirestoreFeedCache
    from ..lib.rankers.base import RankerResult
    from .xrpc import _run_pipeline_capturing, _snapshot_page

    neutral_uri = "at://did:plc:neutral/app.bsky.feed.post/1"
    political_uri = "at://did:plc:political/app.bsky.feed.post/1"
    candidates = [
        CandidatePost(
            at_uri=neutral_uri,
            generator_name="two_tower",
            politics_score=0.0,
            minilm_l12_embedding=encode_float32_b64([1.0, 0.0]),
        ),
        CandidatePost(
            at_uri=political_uri,
            generator_name="two_tower",
            politics_score=1.0,
            minilm_l12_embedding=encode_float32_b64([0.0, 1.0]),
        ),
    ]
    generator = AsyncMock()
    generator.generate.return_value = CandidateResult(
        generator_name="two_tower", candidates=candidates
    )
    ranker = MagicMock()
    ranker.predict = AsyncMock(
        return_value=RankerResult(
            model="heavy_ranker",
            result=RankPredictResult(
                rankings=[
                    RankedCandidate(at_uri=neutral_uri, rank=1, rank_score=0.6),
                    RankedCandidate(at_uri=political_uri, rank=2, rank_score=0.6),
                ]
            ),
        )
    )
    gen_request = CandidateGenerateRequest(
        generators=[GeneratorSpec(name="two_tower", weight=1.0)],
        user_did="did:plc:testuser",
        num_candidates=2,
        video_only=False,
        max_age_hours=168,
        infill=None,
    )
    feed_cfg = FEEDS["your-feed"].model_copy(
        update={
            "rank_request_template": RankPredictRequest(
                candidates=[],
                models=[RankModelSpec(name="heavy_ranker", weight=1.0)],
                user_did=gen_request.user_did,
                politics=politics,
            ),
            "diversify": True,
            "min_rank_score": None,
            "min_mmr_score": None,
            "max_render_share": None,
            # Relevance below is checked against the raw adjusted scores.
            "normalize_rank_by_generator": False,
        }
    )

    with (
        patch("app.lib.candidates.generate.get_generator", return_value=generator),
        patch("app.lib.rankers.predict.get_ranker", return_value=ranker),
    ):
        snapshot, discarded = await _run_pipeline_capturing(
            Request({"type": "http", "app": app}),
            app.state.firestore,
            feed_cfg,
            gen_request,
            feed_name="your-feed",
            user_did=gen_request.user_did,
            request_id="politics-explanation",
            regenerated=False,
            debug_enabled=False,
        )

    assert discarded == []
    expected_order = (
        [political_uri, neutral_uri] if politics > 1.0 else [neutral_uri, political_uri]
    )
    assert snapshot.items == expected_order
    expected_by_uri = {
        political_uri: (1.0, politics, political_score, political_relevance),
        neutral_uri: (0.0, 1.0, 0.6, neutral_relevance),
    }
    for meta in snapshot.items_meta:
        topic_score, multiplier, adjusted_score, relevance = expected_by_uri[meta.at_uri]
        adjustment = meta.politics_adjustment
        assert adjustment is not None
        assert adjustment.model_dump() == {
            "setting": politics,
            "topic_score": topic_score,
            "score_multiplier": multiplier,
            "score_before": 0.6,
            "score_after": adjusted_score,
        }
        assert meta.rank_score == pytest.approx(adjusted_score)
        assert meta.model_scores[0].score == pytest.approx(0.6)
        assert meta.diversification is not None
        assert meta.diversification.relevance == pytest.approx(relevance)
        # Every post must explain its relevance against the same strongest
        # adjusted score in the batch, even though their base scores are tied.
        assert adjustment.score_after / meta.diversification.relevance == pytest.approx(
            max(0.6, political_score)
        )

    db = MagicMock()
    doc_ref = AsyncMock()
    db.collection.return_value.document.return_value = doc_ref
    cache = FirestoreFeedCache(db)
    await cache.store_document(
        snapshot.request_id,
        FeedCacheDocument(
            items=snapshot.items,
            items_meta=snapshot.items_meta,
            expires_at=snapshot.expires_at,
        ),
    )
    stored = doc_ref.set.call_args.args[0]
    # Existing cache entries may contain older items without politics metadata.
    legacy_uri = "at://did:plc:legacy/app.bsky.feed.post/1"
    stored["items"].append(legacy_uri)
    stored["items_meta"].append({"at_uri": legacy_uri})
    cached_document = MagicMock(exists=True)
    cached_document.to_dict.return_value = stored
    doc_ref.get.return_value = cached_document

    restored = await cache.retrieve_document(snapshot.request_id)
    assert restored is not None
    cached_snapshot = snapshot.model_copy(
        update={"items": restored.items, "items_meta": restored.items_meta}
    )
    page = _snapshot_page(cached_snapshot, [expected_order[1], legacy_uri])
    assert page.items == [expected_order[1], legacy_uri]
    assert page.items_meta[0] == snapshot.items_meta[1]
    assert page.items_meta[0].politics_adjustment is not None
    assert page.items_meta[0].politics_adjustment.setting == politics
    assert page.items_meta[1].politics_adjustment is None


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

FEED_CONTEXT_SECRET = "test-feed-context-secret"


@pytest.fixture(autouse=True)
def set_feed_generator_did(monkeypatch):
    """Ensure a deterministic service DID for all tests."""
    monkeypatch.setenv("GE_FEED_GENERATOR_DID", SERVICE_DID)


@pytest.fixture(autouse=True)
def set_feed_context_secret(monkeypatch):
    """getFeedSkeleton now signs a feedContext on every item, so the signing
    secret must be present for the endpoint to serve a response."""
    monkeypatch.setenv("GE_FEED_CONTEXT_SECRET", FEED_CONTEXT_SECRET)


@pytest.fixture(autouse=True)
def fake_app_es():
    """Attach a fake ES client so the app doesn't need a real connection."""
    app.state.es = AsyncMock()
    app.state.id_resolver = AsyncMock()
    did_doc = MagicMock()
    did_doc.get_handle.return_value = TEST_USERNAME
    app.state.id_resolver.did.resolve = AsyncMock(return_value=did_doc)
    app.state.firestore = AsyncMock()
    app.state.feed_cache = InMemoryFeedCache()
    with patch(
        "app.routers.xrpc.claim_accepted_feed_slate",
        new_callable=AsyncMock,
        return_value=None,
    ):
        yield
    try:
        delattr(app.state, "es")
    except Exception:
        pass
    try:
        delattr(app.state, "id_resolver")
    except Exception:
        pass
    try:
        delattr(app.state, "firestore")
    except Exception:
        pass
    try:
        delattr(app.state, "feed_cache")
    except Exception:
        pass


client = TestClient(app)


# ---------------------------------------------------------------------------
# /.well-known/did.json
# ---------------------------------------------------------------------------


class TestWellKnownDid:
    def test_returns_200(self):
        resp = client.get("/.well-known/did.json")
        assert resp.status_code == 200

    def test_content_type_is_json(self):
        resp = client.get("/.well-known/did.json")
        assert "application/json" in resp.headers["content-type"]

    def test_did_document_id(self):
        data = client.get("/.well-known/did.json").json()
        assert data["id"] == SERVICE_DID

    def test_did_document_context(self):
        data = client.get("/.well-known/did.json").json()
        assert "https://www.w3.org/ns/did/v1" in data["@context"]

    def test_did_document_service_entry(self):
        data = client.get("/.well-known/did.json").json()
        services = data["service"]
        assert len(services) == 1
        svc = services[0]
        assert svc["id"] == "#bsky_fg"
        assert svc["type"] == "BskyFeedGenerator"
        assert svc["serviceEndpoint"] == "https://test.example.com"

    def test_hostname_derived_from_did(self):
        """The service endpoint hostname comes from the did:web DID."""
        data = client.get("/.well-known/did.json").json()
        assert data["service"][0]["serviceEndpoint"] == "https://test.example.com"


# ---------------------------------------------------------------------------
# /xrpc/app.bsky.feed.describeFeedGenerator
# ---------------------------------------------------------------------------


class TestDescribeFeedGenerator:
    def test_returns_200(self):
        resp = client.get("/xrpc/app.bsky.feed.describeFeedGenerator")
        assert resp.status_code == 200

    def test_response_did(self):
        data = client.get("/xrpc/app.bsky.feed.describeFeedGenerator").json()
        assert data["did"] == SERVICE_DID

    def test_feeds_list_contains_unranked_your_feed(self):
        data = client.get("/xrpc/app.bsky.feed.describeFeedGenerator").json()
        uris = [f["uri"] for f in data["feeds"]]
        assert FEED_URI in uris

    def test_feeds_list_contains_random(self):
        data = client.get("/xrpc/app.bsky.feed.describeFeedGenerator").json()
        uris = [f["uri"] for f in data["feeds"]]
        assert RANDOM_FEED_URI in uris

    def test_feeds_list_contains_your_feed(self):
        data = client.get("/xrpc/app.bsky.feed.describeFeedGenerator").json()
        uris = [f["uri"] for f in data["feeds"]]
        assert RANKED_FEED_URI in uris

    def test_feeds_list_contains_best_of_friends(self):
        data = client.get("/xrpc/app.bsky.feed.describeFeedGenerator").json()
        uris = [f["uri"] for f in data["feeds"]]
        assert BEST_OF_FRIENDS_FEED_URI in uris

    @pytest.mark.parametrize("feed_name", [feed_name for feed_name, _ in CANDIDATE_ONLY_FEEDS])
    def test_feeds_list_contains_candidate_only_feed(self, feed_name):
        data = client.get("/xrpc/app.bsky.feed.describeFeedGenerator").json()
        uris = [f["uri"] for f in data["feeds"]]
        assert f"at://{SERVICE_DID}/app.bsky.feed.generator/{feed_name}" in uris

    def test_feeds_list_length(self):
        data = client.get("/xrpc/app.bsky.feed.describeFeedGenerator").json()
        assert len(data["feeds"]) == len(FEEDS)


# ---------------------------------------------------------------------------
# /xrpc/app.bsky.feed.getFeedSkeleton
# ---------------------------------------------------------------------------


def test_skeleton_items_support_missing_metadata_and_preserve_load_test_attribution():
    uris = ["at://post/missing", "at://post/legacy", "at://post/imputed", "at://post/scored"]
    items = xrpc._skeleton_items(
        uris,
        [
            PipelineItemMeta(at_uri=uris[1]),
            PipelineItemMeta(
                at_uri=uris[2],
                author_did="did:plc:imputed-author",
                model_scores=[ModelScoreMeta(name="heavy_ranker", weight=1.0, score=0.5)],
            ),
            *_scored_items_meta([uris[3]]),
        ],
        user_did="did:plc:testuser",
        feed_name="your-feed",
        request_id="request-with-injected-post",
        load_test=True,
    )

    assert [item.post for item in items] == uris
    for item, expected in zip(
        items,
        [(None, None), (None, None), (None, "did:plc:imputed-author"), (0.0, "did:plc:author0")],
    ):
        assert item.feed_context is not None
        context = decode_feed_context(item.feed_context)
        assert context is not None
        assert context.did == "did:plc:testuser"
        assert context.rid == "request-with-injected-post"
        assert context.lt is True
        assert context.uri == item.post
        assert (context.hrs, context.adid) == expected


def test_skeleton_items_omit_anonymous_tokens_even_with_metadata(monkeypatch):
    monkeypatch.delenv("GE_FEED_CONTEXT_SECRET")
    uris = ["at://post/anonymous"]
    items = xrpc._skeleton_items(
        uris,
        _scored_items_meta(uris),
        user_did=None,
        feed_name="random",
        request_id="anonymous-request",
    )

    assert [item.model_dump(by_alias=True, exclude_none=True) for item in items] == [
        {"post": uris[0]}
    ]


class TestGetFeedSkeleton:
    """Tests for the getFeedSkeleton endpoint."""

    @pytest.fixture(autouse=True)
    def _mock_authenticated_user(self):
        """Default to an authenticated caller for non-auth-focused tests."""
        with patch(
            "app.routers.xrpc.verify_auth_header",
            new_callable=AsyncMock,
            return_value="did:plc:testuser",
        ):
            yield

    @pytest.fixture(autouse=True)
    def _mock_firestore_upsert(self):
        """Keep Firestore I/O out of generic feed skeleton tests."""
        with (
            patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock),
            patch("app.routers.xrpc.upsert_feed_activity", new_callable=AsyncMock),
        ):
            yield

    def _patch_generators(self, primary_candidates, infill_candidates=None):
        """Return a context-manager that patches get_generator.

        ``primary_candidates`` and ``infill_candidates`` are lists of
        ``CandidatePost`` (or ``None`` to simulate an unregistered generator).
        """
        return _patch_unranked_your_feed_generators(
            primary_candidates,
            infill_candidates=infill_candidates,
        )

    # --- basic happy path ---

    def test_returns_200(self):
        with self._patch_generators(_make_candidates("p", 3)):
            resp = client.get("/xrpc/app.bsky.feed.getFeedSkeleton", params={"feed": FEED_URI})
        assert resp.status_code == 200

    def test_returns_feed_items(self):
        with self._patch_generators(_make_candidates("p", 3)):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton", params={"feed": FEED_URI}
            ).json()
        assert len(data["feed"]) == 3
        assert data["feed"][0]["post"] == "at://p/0"

    def test_appview_one_item_check_does_not_create_history_or_consume_accepted_slate(self):
        now = datetime.now(UTC)
        snapshot = FeedSnapshotDocument(
            request_id="appview-check",
            items=["at://p/0"],
            items_meta=[PipelineItemMeta(at_uri="at://p/0")],
            feed_name=FEED_RKEY,
            generated_at=now,
            expires_at=now + timedelta(minutes=10),
        )
        with (
            patch(
                "app.routers.xrpc._run_pipeline_capturing_with_timeout",
                new_callable=AsyncMock,
                return_value=(snapshot, ["at://discarded"]),
            ),
            patch(
                "app.routers.xrpc.claim_accepted_feed_slate",
                new_callable=AsyncMock,
            ) as claim,
            patch(
                "app.routers.xrpc._write_feed_snapshot_background",
                new_callable=AsyncMock,
            ) as write_snapshot,
            patch("app.routers.xrpc._record_session", new_callable=AsyncMock) as record_session,
            patch("app.routers.xrpc._record_discarded", new_callable=AsyncMock) as record_discarded,
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI_FROM_APPVIEW, "limit": 1},
                headers={"User-Agent": "BskyAppView"},
            )

        assert response.status_code == 200
        claim.assert_not_awaited()
        write_snapshot.assert_not_awaited()
        record_session.assert_not_awaited()
        record_discarded.assert_not_awaited()

    def test_appview_one_item_check_stamps_last_check_at(self):
        # The ready-slate shadow metric (issue #633) needs to know when the
        # AppView last polled, since a poll would refresh a stale slate.
        with (
            self._patch_generators(_make_candidates("p", 3)),
            patch("app.routers.xrpc._stamp_feed_activity", new_callable=AsyncMock) as stamp,
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 1},
            )

        assert response.status_code == 200
        stamp.assert_awaited_once()
        assert stamp.await_args is not None
        assert stamp.await_args.args[1:] == ("did:plc:testuser", FEED_RKEY, "last_check_at")

    def test_first_page_reads_exclusions_while_reading_the_user(self):
        # Which exclusions apply depends only on the feed's static config, so the
        # seen/discarded reads start before the user document arrives.
        exclusions_started = asyncio.Event()
        overlapped: list[bool] = []

        async def slow_get_user(*_args, **_kwargs):
            try:
                await asyncio.wait_for(exclusions_started.wait(), timeout=1)
                overlapped.append(True)
            except TimeoutError:
                overlapped.append(False)
            return None

        async def exclusions(*_args, **_kwargs):
            exclusions_started.set()
            return []

        with (
            self._patch_generators(_make_candidates("p", 3)),
            patch("app.routers.xrpc.get_user", side_effect=slow_get_user),
            patch("app.routers.xrpc._generation_exclusions", side_effect=exclusions) as excl,
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
            )

        assert response.status_code == 200
        excl.assert_called_once()
        assert overlapped == [True]

    def test_request_page_size_and_cursor_reach_the_session_record(self):
        # The Bluesky app's surfaces are distinguishable only by the page size
        # they ask for, so the handler must forward the request's own limit and
        # cursor state rather than a pipeline-internal value.
        with (
            self._patch_generators(_make_candidates("p", 3)),
            patch("app.routers.xrpc._record_session", new_callable=AsyncMock) as record_session,
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 12},
            )

        assert response.status_code == 200
        assert record_session.await_args is not None
        assert record_session.await_args.kwargs["requested_limit"] == 12
        assert record_session.await_args.kwargs["is_initial_load"] is True

    def test_all_one_item_requests_skip_feed_history(self):
        with (
            self._patch_generators(_make_candidates("p", 3)),
            patch(
                "app.routers.xrpc.claim_accepted_feed_slate",
                new_callable=AsyncMock,
                return_value=None,
            ),
            patch(
                "app.routers.xrpc._write_feed_snapshot_background",
                new_callable=AsyncMock,
            ) as write_snapshot,
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 1},
            )

        assert response.status_code == 200
        write_snapshot.assert_not_awaited()

    def test_accepted_slate_is_served_in_order_across_cursor_pages(self):
        from .xrpc import _configured_generation

        request_id = "accepted-settings-slate"
        uris = [f"at://accepted/{index}" for index in range(15)]
        app.state.feed_cache._docs[request_id] = FeedCacheDocument(
            items=uris,
            items_meta=[PipelineItemMeta(at_uri=uri) for uri in uris],
            user_did="did:plc:testuser",
            feed_name=FEED_RKEY,
            generated_at=datetime.now(UTC),
            expires_at=datetime.now(UTC) + timedelta(minutes=10),
            mode="accepted",
            preference_fingerprint=_configured_generation(FEED_RKEY, None).preference_fingerprint,
        )

        with (
            patch(
                "app.routers.xrpc.claim_accepted_feed_slate",
                new_callable=AsyncMock,
                return_value=request_id,
            ) as claim,
            patch(
                "app.routers.xrpc._write_feed_snapshot_background",
                new_callable=AsyncMock,
            ) as write_snapshot,
            patch(
                "app.routers.xrpc._run_pipeline_capturing_with_timeout",
                new_callable=AsyncMock,
            ) as pipeline,
        ):
            first = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 9},
            ).json()
            refreshed = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                # The first request is complete, so this identical shape is a
                # real refresh. Accepted-slate grace remains independent.
                params={"feed": FEED_URI, "limit": 9},
            ).json()

        second = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": FEED_URI, "limit": 2, "cursor": first["cursor"]},
        ).json()

        assert [item["post"] for item in first["feed"]] == uris[:9]
        assert [item["post"] for item in refreshed["feed"]] == uris[:9]
        assert [item["post"] for item in second["feed"]] == uris[9:11]
        assert claim.await_count == 2
        claim_call = claim.await_args
        assert claim_call is not None
        assert claim_call.args[1:] == ("did:plc:testuser", FEED_RKEY)
        assert claim_call.kwargs == {
            "claim_grace_seconds": 5,
            "cache_ttl_seconds": 600,
        }
        assert write_snapshot.await_count == 2
        pipeline.assert_not_awaited()

    def test_accepted_ranked_slate_keeps_the_pinned_post_outside_its_order(self):
        request_id = "accepted-ranked-slate"
        uris = [f"at://accepted/{index}" for index in range(10)]
        app.state.feed_cache._docs[request_id] = FeedCacheDocument(
            items=uris,
            items_meta=[PipelineItemMeta(at_uri=uri) for uri in uris],
            user_did="did:plc:testuser",
            feed_name="your-feed",
            generated_at=datetime.now(UTC),
            expires_at=datetime.now(UTC) + timedelta(minutes=10),
            mode="accepted",
        )

        with (
            patch(
                "app.routers.xrpc.claim_accepted_feed_slate",
                new_callable=AsyncMock,
                return_value=request_id,
            ),
            patch(
                "app.routers.xrpc._write_feed_snapshot_background",
                new_callable=AsyncMock,
            ),
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI, "limit": 9},
            ).json()

        assert [item["post"] for item in response["feed"]] == [
            FEEDS["your-feed"].pinned_post_uri,
            *uris[:8],
        ]
        assert FeedCursor.decode(response["cursor"]).offset == 8

    def test_seen_uris_excluded_on_fresh_request(self):
        """A fresh feed load excludes the user's recently-seen posts."""
        primary_gen = AsyncMock()
        primary_gen.generate.return_value = CandidateResult(
            generator_name="two_tower",
            candidates=_make_candidates("p", 2),
        )
        followed_gen = AsyncMock()
        followed_gen.generate.return_value = CandidateResult(
            generator_name="followed_users",
            candidates=[],
        )
        network_likes_gen = AsyncMock()
        network_likes_gen.generate.return_value = CandidateResult(
            generator_name="network_likes",
            candidates=[],
        )
        infill_gen = AsyncMock()
        infill_gen.generate.return_value = CandidateResult(
            generator_name="popularity",
            candidates=[],
        )

        def fake_get(name):
            return {
                "two_tower": primary_gen,
                "followed_users": followed_gen,
                "network_likes": network_likes_gen,
                "popularity": infill_gen,
            }.get(name)

        with (
            patch("app.lib.candidates.generate.get_generator", side_effect=fake_get),
            patch(
                "app.routers.xrpc.get_recent_seen_uris",
                new_callable=AsyncMock,
                return_value=["at://seen/1", "at://seen/2"],
            ),
        ):
            resp = client.get("/xrpc/app.bsky.feed.getFeedSkeleton", params={"feed": FEED_URI})

        assert resp.status_code == 200
        assert primary_gen.generate.call_args.kwargs.get("exclude_uris") == [
            "at://seen/1",
            "at://seen/2",
        ]

    def test_seen_not_excluded_when_feed_disables_it(self, monkeypatch):
        """A feed with exclude_seen_posts off neither fetches nor excludes seen posts."""
        monkeypatch.setattr(FEEDS[FEED_RKEY], "exclude_seen_posts", False)

        primary_gen = AsyncMock()
        primary_gen.generate.return_value = CandidateResult(
            generator_name="two_tower",
            candidates=_make_candidates("p", 2),
        )
        followed_gen = AsyncMock()
        followed_gen.generate.return_value = CandidateResult(
            generator_name="followed_users",
            candidates=[],
        )
        network_likes_gen = AsyncMock()
        network_likes_gen.generate.return_value = CandidateResult(
            generator_name="network_likes",
            candidates=[],
        )
        infill_gen = AsyncMock()
        infill_gen.generate.return_value = CandidateResult(
            generator_name="popularity",
            candidates=[],
        )

        def fake_get(name):
            return {
                "two_tower": primary_gen,
                "followed_users": followed_gen,
                "network_likes": network_likes_gen,
                "popularity": infill_gen,
            }.get(name)

        with (
            patch("app.lib.candidates.generate.get_generator", side_effect=fake_get),
            patch("app.routers.xrpc.get_recent_seen_uris", new_callable=AsyncMock) as seen_fetch,
        ):
            resp = client.get("/xrpc/app.bsky.feed.getFeedSkeleton", params={"feed": FEED_URI})

        assert resp.status_code == 200
        seen_fetch.assert_not_called()
        assert not primary_gen.generate.call_args.kwargs.get("exclude_uris")

    # --- feedContext ---

    def test_items_carry_signed_feed_context(self):
        from app.lib.feed_context import decode_feed_context

        with self._patch_generators(_make_candidates("p", 3)):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton", params={"feed": FEED_URI}
            ).json()

        for item in data["feed"]:
            payload = decode_feed_context(item["feedContext"])
            assert payload is not None
            assert payload.did == "did:plc:testuser"
            assert payload.feed == FEED_RKEY

    def test_all_items_share_one_request_id(self):
        from app.lib.feed_context import decode_feed_context

        with self._patch_generators(_make_candidates("p", 3)):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton", params={"feed": FEED_URI}
            ).json()

        payloads = [decode_feed_context(i["feedContext"]) for i in data["feed"]]
        assert all(p is not None for p in payloads)
        rids = {p.rid for p in payloads if p is not None}
        assert len(rids) == 1

    def test_sequential_initial_requests_start_new_sessions_immediately(self):
        candidates = _make_candidates("p", 8)
        with (
            self._patch_generators(candidates) as mock_get,
            patch(
                "app.routers.xrpc.merge_feed_snapshot",
                new_callable=AsyncMock,
                return_value=False,
            ) as snapshot_write,
        ):
            first = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 9},
            )
            second = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 9},
            )

        first_context = decode_feed_context(first.json()["feed"][0]["feedContext"])
        second_context = decode_feed_context(second.json()["feed"][0]["feedContext"])
        assert first_context is not None
        assert second_context is not None
        assert first_context.rid != second_context.rid
        assert mock_get.side_effect("two_tower").generate.await_count == 2
        assert snapshot_write.await_count == 2

    def test_overlapping_initial_requests_share_only_until_completion(self):
        from app.routers import xrpc as xrpc_mod

        args = ("did:plc:testuser", FEED_RKEY, 3)
        is_leader, leader_future = xrpc_mod._claim_initial_request(*args, False)
        is_follower, follower_future = xrpc_mod._claim_initial_request(*args, False)
        is_load_test_leader, load_test_future = xrpc_mod._claim_initial_request(*args, True)

        assert is_leader is True
        assert is_follower is False
        assert follower_future is leader_future
        assert is_load_test_leader is True
        assert load_test_future is not leader_future

        response = MagicMock()
        xrpc_mod._complete_initial_request(*args, False, leader_future, response=response)
        assert leader_future.result() is response

        is_next_leader, next_future = xrpc_mod._claim_initial_request(*args, False)
        assert is_next_leader is True
        assert next_future is not leader_future

        xrpc_mod._complete_initial_request(*args, False, next_future, response=MagicMock())
        xrpc_mod._complete_initial_request(*args, True, load_test_future, response=MagicMock())

    # --- rkey matching ---

    def test_matches_feed_by_rkey_regardless_of_did(self):
        """The AppView sends the publisher DID, not the service DID."""
        with self._patch_generators(_make_candidates("p", 2)):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI_FROM_APPVIEW},
            )
        assert resp.status_code == 200
        assert len(resp.json()["feed"]) == 2

    def test_matches_feed_by_internal_rkey(self):
        """Feeds published under their Caterpie internal_rkey are still served."""
        feed_cfg = FEEDS["unranked-your-feed"]
        internal_uri = f"at://{SERVICE_DID}/app.bsky.feed.generator/{feed_cfg.internal_rkey}"
        with self._patch_generators(_make_candidates("p", 2)):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": internal_uri},
            )
        assert resp.status_code == 200
        assert len(resp.json()["feed"]) == 2

    # --- unknown feed ---

    def test_unknown_feed_returns_400(self):
        with self._patch_generators([]):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": f"at://{SERVICE_DID}/app.bsky.feed.generator/nonexistent"},
            )
        assert resp.status_code == 400

    def test_malformed_feed_uri_returns_400(self):
        with self._patch_generators([]):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": "not-a-valid-uri"},
            )
        assert resp.status_code == 400

    def test_wrong_collection_returns_400(self):
        with self._patch_generators([]):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": f"at://{SERVICE_DID}/app.bsky.feed.post/{FEED_RKEY}"},
            )
        assert resp.status_code == 400

    # --- cursor is excluded when None ---

    def test_cursor_omitted_when_none(self):
        """AT Protocol requires cursor to be absent, not null.

        A fresh request that generates nothing is the no-cursor case (any
        non-empty slate now issues a cursor so paging can restart the session).
        """
        with self._patch_generators([]):
            resp = client.get("/xrpc/app.bsky.feed.getFeedSkeleton", params={"feed": FEED_URI})
        assert "cursor" not in resp.json()

    # --- limit ---

    def test_respects_limit_parameter(self):
        with self._patch_generators(_make_candidates("p", 10)):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 3},
            ).json()
        assert len(data["feed"]) == 3

    def test_default_limit_is_30(self):
        with self._patch_generators(_make_candidates("p", 50)):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
            ).json()
        assert len(data["feed"]) == 30

    @pytest.mark.parametrize(
        ("limit", "expected"),
        (
            (10, 50),
            (20, 100),
            (30, 150),
            (50, 200),
        ),
    )
    def test_candidate_batch_size(self, limit, expected):
        from .xrpc import _batch_size

        assert _batch_size(limit) == expected

    # --- de-duplication ---

    def test_deduplicates_by_at_uri(self):
        duped = [
            CandidatePost(
                at_uri="at://dup/1",
                content="a",
                minilm_l12_embedding=None,
                score=None,
                generator_name="g",
            ),
            CandidatePost(
                at_uri="at://dup/1",
                content="a",
                minilm_l12_embedding=None,
                score=None,
                generator_name="g",
            ),
            CandidatePost(
                at_uri="at://dup/2",
                content="b",
                minilm_l12_embedding=None,
                score=None,
                generator_name="g",
            ),
        ]
        with self._patch_generators(duped):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton", params={"feed": FEED_URI}
            ).json()
        uris = [item["post"] for item in data["feed"]]
        assert uris == ["at://dup/1", "at://dup/2"]

    # --- infill ---

    def test_infill_called_when_primary_short(self):
        primary = _make_candidates("prim", 2, "two_tower")
        infill = _make_candidates("infill", 5, "popularity")
        with self._patch_generators(primary, infill):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 5},
            ).json()
        posts = [item["post"] for item in data["feed"]]
        assert "at://prim/0" in posts
        assert "at://infill/0" in posts
        assert len(posts) == 5

    def test_infill_not_called_when_primary_sufficient(self):
        # The pipeline pre-generates a batch larger than limit (limit * 5),
        # so we supply enough candidates to cover the full batch.
        primary = _make_candidates("prim", 25, "two_tower")
        with self._patch_generators(primary) as mock_get:
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 5},
            ).json()
        assert len(data["feed"]) == 5
        # popularity is a primary generator for this feed; no extra infill call should happen.
        popularity_gen = mock_get.side_effect("popularity")
        popularity_gen.generate.assert_awaited_once()

    def test_unranked_your_feed_uses_followed_users_generator(self):
        two_tower = _make_candidates("tower", 3, "two_tower")
        followed = _make_candidates("followed", 3, "followed_users")

        with _patch_unranked_your_feed_generators(
            two_tower,
            followed_users_candidates=followed,
        ) as mock_get:
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 6},
            ).json()

        posts = [item["post"] for item in data["feed"]]
        assert "at://tower/0" in posts
        assert "at://followed/0" in posts
        mock_get.side_effect("followed_users").generate.assert_awaited_once()

    # --- primary generator failure ---

    def test_primary_failure_falls_back_to_infill(self):
        """If primary raises, we still get infill results.

        The XRPC handler installs a PipelineContext for every render, so a failing
        primary generator is recorded as a degradation event rather than raising,
        and the feed is served with partial results from infill/other generators.
        """
        infill = _make_candidates("infill", 3, "popularity")

        primary_gen = AsyncMock()
        primary_gen.generate.side_effect = RuntimeError("ES down")

        infill_gen = AsyncMock()
        infill_gen.generate.return_value = CandidateResult(
            generator_name="popularity",
            candidates=infill,
        )

        followed_users_gen = AsyncMock()
        followed_users_gen.generate.return_value = CandidateResult(
            generator_name="followed_users",
            candidates=[],
        )
        network_likes_gen = AsyncMock()
        network_likes_gen.generate.return_value = CandidateResult(
            generator_name="network_likes",
            candidates=[],
        )

        def fake_get(name):
            return {
                "two_tower": primary_gen,
                "followed_users": followed_users_gen,
                "network_likes": network_likes_gen,
                "popularity": infill_gen,
            }.get(name)

        with patch("app.lib.candidates.generate.get_generator", side_effect=fake_get):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 5},
            ).json()

        assert len(data["feed"]) == 3
        assert data["feed"][0]["post"] == "at://infill/0"

    # --- empty feed ---

    def test_empty_feed_returns_empty_list(self):
        with self._patch_generators([]):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton", params={"feed": FEED_URI}
            ).json()
        assert data["feed"] == []

    # --- MMR diversification ---

    def test_same_author_candidates_are_spread_in_feed(self):
        """MMR should interleave candidates from the same author with others."""
        candidates = [
            CandidatePost(
                at_uri="at://alice/1",
                score=1.0,
                author_did="did:plc:alice",
                content=None,
                minilm_l12_embedding=None,
                generator_name="g",
            ),
            CandidatePost(
                at_uri="at://alice/2",
                score=0.9,
                author_did="did:plc:alice",
                content=None,
                minilm_l12_embedding=None,
                generator_name="g",
            ),
            CandidatePost(
                at_uri="at://alice/3",
                score=0.8,
                author_did="did:plc:alice",
                content=None,
                minilm_l12_embedding=None,
                generator_name="g",
            ),
            CandidatePost(
                at_uri="at://bob/1",
                score=0.5,
                author_did="did:plc:bob",
                content=None,
                minilm_l12_embedding=None,
                generator_name="g",
            ),
        ]
        with self._patch_generators(candidates):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton", params={"feed": FEED_URI}
            ).json()
        uris = [item["post"] for item in data["feed"]]
        assert uris[0] == "at://alice/1"
        assert uris.index("at://bob/1") < uris.index("at://alice/2")

    # --- posts with no at_uri are skipped ---

    def test_posts_without_at_uri_are_skipped(self):
        candidates = [
            CandidatePost(
                at_uri=None,
                content="no uri",
                minilm_l12_embedding=None,
                score=None,
                generator_name="g",
            ),
            CandidatePost(
                at_uri="at://good/1",
                content="has uri",
                minilm_l12_embedding=None,
                score=None,
                generator_name="g",
            ),
        ]
        with self._patch_generators(candidates):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton", params={"feed": FEED_URI}
            ).json()
        assert len(data["feed"]) == 1
        assert data["feed"][0]["post"] == "at://good/1"


# ---------------------------------------------------------------------------
# Candidate-generator-only feeds
# ---------------------------------------------------------------------------


class TestCandidateGeneratorOnlyFeeds:
    """Tests for private feeds that expose one candidate generator directly."""

    @pytest.fixture(autouse=True)
    def _mock_authenticated_user(self):
        with patch(
            "app.routers.xrpc.verify_auth_header",
            new_callable=AsyncMock,
            return_value="did:plc:testuser",
        ):
            yield

    @pytest.fixture(autouse=True)
    def _mock_firestore_upsert(self):
        with (
            patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock),
            patch("app.routers.xrpc.upsert_feed_activity", new_callable=AsyncMock),
        ):
            yield

    @pytest.mark.parametrize("feed_name,expected_generator", CANDIDATE_ONLY_FEEDS)
    def test_routes_to_expected_generator(self, feed_name, expected_generator):
        generator_mocks = {}
        for _, generator_name in CANDIDATE_ONLY_FEEDS:
            gen = AsyncMock()
            gen.generate.return_value = CandidateResult(
                generator_name=generator_name,
                candidates=[
                    CandidatePost(
                        at_uri=f"at://{generator_name}/{i}",
                        content=f"post {i}",
                        minilm_l12_embedding="fake-embedding",
                        score=None,
                        generator_name=generator_name,
                    )
                    for i in range(2)
                ],
            )
            generator_mocks[generator_name] = gen

        with patch(
            "app.lib.candidates.generate.get_generator",
            side_effect=lambda name: generator_mocks.get(name),
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={
                    "feed": f"at://{SERVICE_DID}/app.bsky.feed.generator/{feed_name}",
                    "limit": 3,
                },
            )

        assert resp.status_code == 200
        posts = [item["post"] for item in resp.json()["feed"]]
        assert posts == [f"at://{expected_generator}/0", f"at://{expected_generator}/1"]
        generator_mocks[expected_generator].generate.assert_awaited_once()
        for generator_name, gen in generator_mocks.items():
            if generator_name != expected_generator:
                gen.generate.assert_not_awaited()


# ---------------------------------------------------------------------------
# Cursor / pagination
# ---------------------------------------------------------------------------


class TestFeedSkeletonCursor:
    """Tests for cursor-based feed pagination."""

    @pytest.fixture(autouse=True)
    def _mock_authenticated_user(self):
        with patch(
            "app.routers.xrpc.verify_auth_header",
            new_callable=AsyncMock,
            return_value="did:plc:testuser",
        ):
            yield

    @pytest.fixture(autouse=True)
    def _mock_firestore_upsert(self):
        with (
            patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock),
            patch("app.routers.xrpc.upsert_feed_activity", new_callable=AsyncMock),
        ):
            yield

    def _patch_generators(self, primary_candidates, infill_candidates=None):
        return _patch_unranked_your_feed_generators(
            primary_candidates,
            infill_candidates=infill_candidates,
        )

    def test_first_page_returns_cursor_when_more_available(self):
        candidates = _make_candidates("p", 10)
        with self._patch_generators(candidates):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 9},
            ).json()
        assert len(data["feed"]) == 9
        assert "cursor" in data
        parsed = FeedCursor.decode(data["cursor"])
        assert parsed.offset == 9

    def test_cursor_returned_when_all_results_fit_in_one_page(self):
        """Even a single-page batch gets a cursor: following it past the end
        regenerates (restarts the ranking session) instead of ending the feed."""
        candidates = _make_candidates("p", 3)
        with self._patch_generators(candidates):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 9},
            ).json()
        assert len(data["feed"]) == 3
        assert "cursor" in data
        parsed = FeedCursor.decode(data["cursor"])
        assert parsed.offset == 3

        # Following the cursor regenerates with the shown posts excluded.
        fresh = _make_candidates("fresh", 2)
        with self._patch_generators(fresh):
            second = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 5, "cursor": data["cursor"]},
            ).json()
        assert [item["post"] for item in second["feed"]] == ["at://fresh/0", "at://fresh/1"]

    def test_second_page_via_cursor(self):
        candidates = _make_candidates("p", 13)
        with self._patch_generators(candidates):
            first = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 9},
            ).json()

        assert len(first["feed"]) == 9
        cursor = first["cursor"]

        # Second page — no generator call needed (served from cache).
        with self._patch_generators([]):
            second = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 4, "cursor": cursor},
            ).json()

        assert len(second["feed"]) == 4
        assert second["feed"][0]["post"] == "at://p/9"

    def test_changed_preferences_replace_an_active_cursor_cache(self):
        cache_id = "old-preference-cache"
        old_uris = [f"at://old/{index}" for index in range(6)]
        app.state.feed_cache._docs[cache_id] = FeedCacheDocument(
            items=old_uris,
            items_meta=[PipelineItemMeta(at_uri=uri) for uri in old_uris],
            user_did="did:plc:testuser",
            feed_name=FEED_RKEY,
            generated_at=datetime.now(UTC),
            expires_at=datetime.now(UTC) + timedelta(minutes=10),
            preference_fingerprint="settings-before-edit",
        )
        user = UserDocument(
            user_did="did:plc:testuser",
            feed_preferences={
                "your-feed": FeedPreferencesDocument(
                    source_weights=SourceWeightsDocument(
                        following=1.0,
                        network_likes=0.0,
                        authors_topics=0.0,
                        popular=0.0,
                    ),
                    freshness=5,
                    purpose=0.5,
                )
            },
        )
        replacement_uris = [f"at://new/{index}" for index in range(4)]
        now = datetime.now(UTC)
        replacement = FeedSnapshotDocument(
            request_id="replacement",
            items=replacement_uris,
            items_meta=_scored_items_meta(replacement_uris),
            feed_name=FEED_RKEY,
            generated_at=now,
            expires_at=now + timedelta(minutes=10),
        )
        pipeline = AsyncMock(return_value=(replacement, []))
        cursor = FeedCursor(id=cache_id, offset=2).encode()

        with (
            patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=user),
            patch(
                "app.routers.xrpc._generation_exclusions",
                new_callable=AsyncMock,
                return_value=["at://seen/one"],
            ),
            patch(
                "app.routers.xrpc._run_pipeline_capturing_with_timeout",
                pipeline,
            ),
            patch(
                "app.routers.xrpc._write_feed_snapshot_background",
                new_callable=AsyncMock,
            ),
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 2, "cursor": cursor},
            )

        assert response.status_code == 200
        data = response.json()
        assert [item["post"] for item in data["feed"]] == replacement_uris[:2]
        replacement_cursor = FeedCursor.decode(data["cursor"])
        assert replacement_cursor.id != cache_id
        assert replacement_cursor.offset == 2
        for index, item in enumerate(data["feed"]):
            context = decode_feed_context(item["feedContext"])
            assert context is not None
            assert context.rid == replacement_cursor.id
            assert context.hrs == index / 100
            assert context.adid == f"did:plc:author{index}"
        assert pipeline.await_args is not None
        request_body = pipeline.await_args.args[3]
        assert request_body.exclude_uris == [*old_uris[:2], "at://seen/one"]
        assert [(generator.name, generator.weight) for generator in request_body.generators] == [
            ("followed_users", 1.0)
        ]
        replacement_cache = app.state.feed_cache._docs[replacement_cursor.id]
        assert replacement_cache.items == replacement_uris
        assert replacement_cache.preference_fingerprint != "settings-before-edit"

    def test_last_page_has_no_cursor(self):
        candidates = _make_candidates("p", 11)
        with self._patch_generators(candidates):
            first = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 9},
            ).json()

        with self._patch_generators([]):
            second = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 4, "cursor": first["cursor"]},
            ).json()

        assert len(second["feed"]) == 2
        # Last cache page still returns a cursor so the client can
        # request more; following it with no new candidates ends the feed.
        assert "cursor" in second

        with self._patch_generators([]):
            third = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 4, "cursor": second["cursor"]},
            ).json()

        assert third["feed"] == []

    def test_empty_cursor_regeneration_merges_snapshot_diagnostics(self):
        from .xrpc import _configured_generation

        cache_id = "empty-later-page"
        app.state.feed_cache._docs[cache_id] = FeedCacheDocument(
            items=["at://already/served"],
            items_meta=[PipelineItemMeta(at_uri="at://already/served")],
            user_did="did:plc:testuser",
            feed_name=FEED_RKEY,
            generated_at=datetime.now(UTC),
            expires_at=datetime.now(UTC) + timedelta(minutes=10),
            preference_fingerprint=_configured_generation(FEED_RKEY, None).preference_fingerprint,
        )
        empty = FeedSnapshotDocument(
            request_id=cache_id,
            items=[],
            feed_name=FEED_RKEY,
            generated_at=datetime.now(UTC),
            expires_at=datetime.now(UTC) + timedelta(minutes=10),
        )
        cursor = FeedCursor(id=cache_id, offset=1).encode()

        with (
            patch(
                "app.routers.xrpc._run_pipeline_capturing_with_timeout",
                new_callable=AsyncMock,
                return_value=(empty, []),
            ),
            patch(
                "app.routers.xrpc._write_feed_snapshot_background",
                new_callable=AsyncMock,
            ) as write_snapshot,
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 4, "cursor": cursor},
            )

        assert response.status_code == 200
        assert response.json()["feed"] == []
        written = write_snapshot.await_args
        assert written is not None
        assert written.args[2] == cache_id
        assert written.args[3].items == []

    def test_full_scroll_returns_all_items(self):
        """Scrolling through all pages collects every generated post."""
        candidates = _make_candidates("p", 16)
        all_posts: list[str] = []

        with self._patch_generators(candidates):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 9},
            ).json()
        all_posts.extend(item["post"] for item in data["feed"])

        while "cursor" in data:
            with self._patch_generators([]):
                data = client.get(
                    "/xrpc/app.bsky.feed.getFeedSkeleton",
                    params={"feed": FEED_URI, "limit": 5, "cursor": data["cursor"]},
                ).json()
            all_posts.extend(item["post"] for item in data["feed"])

        assert all_posts == [f"at://p/{i}" for i in range(16)]

    def test_invalid_cursor_returns_400(self):
        with self._patch_generators([]):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "cursor": "not-valid-base64!@#"},
            )
        assert resp.status_code == 400
        assert "Invalid cursor" in resp.json()["detail"]

    def test_cursor_cannot_be_reused_for_another_feed(self):
        expires_at = datetime.now(UTC) + timedelta(minutes=5)
        app.state.feed_cache._docs["feed-bound-cache"] = FeedCacheDocument(
            items=["at://private/1"],
            expires_at=expires_at,
            user_did="did:plc:testuser",
            feed_name="your-feed",
        )
        cursor = FeedCursor(id="feed-bound-cache", offset=0).encode()

        response = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": RANDOM_FEED_URI, "cursor": cursor},
        )

        assert response.status_code == 400
        assert response.json()["detail"] == "Invalid cursor"

    def test_cursor_cannot_be_reused_for_another_user(self):
        expires_at = datetime.now(UTC) + timedelta(minutes=5)
        app.state.feed_cache._docs["user-bound-cache"] = FeedCacheDocument(
            items=["at://private/1"],
            expires_at=expires_at,
            user_did="did:plc:someone-else",
            feed_name="unranked-your-feed",
        )
        cursor = FeedCursor(id="user-bound-cache", offset=0).encode()

        response = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": FEED_URI, "cursor": cursor},
        )

        assert response.status_code == 400
        assert response.json()["detail"] == "Invalid cursor"

    def test_slate_api_session_cannot_be_used_as_a_public_cursor(self):
        """A partner session for the same user and an identically-named feed stays private."""
        cache_id = "slate-api-session"
        app.state.feed_cache._docs[cache_id] = FeedCacheDocument(
            items=["at://partner/1"],
            expires_at=datetime.now(UTC) + timedelta(minutes=5),
            user_did="did:plc:testuser",
            feed_name=FEED_RKEY,
            mode="accepted",
            api_key_id="partnerkey",
        )
        cursor = FeedCursor(id=cache_id, offset=0).encode()

        with patch(
            "app.routers.xrpc.verify_auth_header",
            new_callable=AsyncMock,
            return_value="did:plc:testuser",
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "cursor": cursor},
            )

        assert response.status_code == 400
        assert response.json()["detail"] == "Invalid cursor"

    def test_unaccepted_preview_cannot_be_used_as_a_public_cursor(self):
        cache_id = "unaccepted-preview"
        app.state.feed_cache._docs[cache_id] = FeedCacheDocument(
            items=["at://preview/1"],
            expires_at=datetime.now(UTC) + timedelta(minutes=5),
            user_did="did:plc:testuser",
            feed_name=FEED_RKEY,
            mode="preview",
        )
        cursor = FeedCursor(id=cache_id, offset=0).encode()

        response = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": FEED_URI, "cursor": cursor},
        )

        assert response.status_code == 400
        assert response.json()["detail"] == "Invalid cursor"

    def test_expired_cursor_generates_fresh_results(self):
        """When the cache entry is gone, a fresh batch is generated."""
        candidates = _make_candidates("p", 12)
        with self._patch_generators(candidates):
            first = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 9},
            ).json()

        # Simulate cache eviction.
        app.state.feed_cache._store.clear()
        app.state.feed_cache._docs.clear()

        fresh = _make_candidates("fresh", 5)
        with self._patch_generators(fresh):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 3, "cursor": first["cursor"]},
            ).json()

        # Should have generated fresh results, not errored.
        assert len(data["feed"]) == 3
        assert data["feed"][0]["post"] == "at://fresh/0"

    def test_missing_feed_cache_returns_500(self):
        saved = app.state.feed_cache
        app.state.feed_cache = None
        try:
            with self._patch_generators(_make_candidates("p", 1)):
                resp = client.get(
                    "/xrpc/app.bsky.feed.getFeedSkeleton",
                    params={"feed": FEED_URI},
                )
            assert resp.status_code == 500
            assert resp.json()["detail"] == "Feed cache unavailable"
        finally:
            app.state.feed_cache = saved

    def test_end_of_cache_regenerates_with_exclusions(self):
        """Regenerate with exclusions when the cursor is past the cached posts."""
        candidates = _make_candidates("p", 11)
        with self._patch_generators(candidates):
            first = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 9},
            ).json()

        # Exhaust the cache — still returns a cursor for regeneration.
        with self._patch_generators([]):
            second = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 4, "cursor": first["cursor"]},
            ).json()
        assert len(second["feed"]) == 2
        assert "cursor" in second

    def test_scroll_past_end_returns_new_posts(self):
        """Scrolling past the end of the first batch fetches a new batch with dedup."""
        # The initial request is outside Explore; later cursor pages can be small.
        initial = _make_candidates("p", 11)
        with self._patch_generators(initial):
            first = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 9},
            ).json()

        assert len(first["feed"]) == 9
        cur = first["cursor"]

        # Second page (p/9, p/10) — exhausts the cache but returns a cursor.
        with self._patch_generators([]):
            second = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 3, "cursor": cur},
            ).json()

        assert len(second["feed"]) == 2
        assert "cursor" in second

    def test_regeneration_extends_cache(self):
        """After regeneration, new items are appended and further paging works."""
        initial = _make_candidates("p", 11)
        with self._patch_generators(initial):
            first = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 9},
            ).json()

        assert len(first["feed"]) == 9
        cur = first["cursor"]

        # Consume the rest of the cached items (p/9, p/10).
        with self._patch_generators([]):
            second = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 3, "cursor": cur},
            ).json()

        assert len(second["feed"]) == 2
        # Cursor returned so client will request more — triggers regeneration.
        assert "cursor" in second

        # Following the cursor should trigger regeneration.
        fresh = _make_candidates("fresh", 4)
        with self._patch_generators(fresh):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 3, "cursor": second["cursor"]},
            ).json()

        assert len(data["feed"]) == 3
        assert data["feed"][0]["post"] == "at://fresh/0"
        assert "cursor" in data

        # Continue paging into the appended results.
        with self._patch_generators([]):
            more = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 3, "cursor": data["cursor"]},
            ).json()

        assert len(more["feed"]) == 1
        assert more["feed"][0]["post"] == "at://fresh/3"

    def test_regeneration_with_no_new_results_ends_feed(self):
        """When regeneration returns nothing new, the feed ends gracefully."""
        initial = _make_candidates("p", 11)
        with self._patch_generators(initial):
            first = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 9},
            ).json()

        cur = first["cursor"]
        parsed = FeedCursor.decode(cur)
        end_cursor = FeedCursor(id=parsed.id, offset=11).encode()

        # Regeneration returns empty.
        with self._patch_generators([]):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 3, "cursor": end_cursor},
            ).json()

        assert data["feed"] == []
        assert "cursor" not in data

    def test_session_at_item_cap_ends_feed(self):
        """A session whose cache is full ends instead of regenerating."""
        initial = _make_candidates("p", 11)
        with self._patch_generators(initial):
            first = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 9},
            ).json()

        parsed = FeedCursor.decode(first["cursor"])
        end_cursor = FeedCursor(id=parsed.id, offset=11).encode()

        with (
            patch("app.routers.xrpc.MAX_CURSOR_SESSION_ITEMS", 11),
            self._patch_generators(_make_candidates("fresh", 4)),
        ):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 3, "cursor": end_cursor},
            ).json()

        assert data["feed"] == []
        assert "cursor" not in data

    def test_regeneration_is_trimmed_to_session_item_cap(self):
        """The append that reaches the cap keeps only what fits, then the feed ends."""
        initial = _make_candidates("p", 11)
        with self._patch_generators(initial):
            first = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 9},
            ).json()

        parsed = FeedCursor.decode(first["cursor"])
        end_cursor = FeedCursor(id=parsed.id, offset=11).encode()

        with patch("app.routers.xrpc.MAX_CURSOR_SESSION_ITEMS", 13):
            with self._patch_generators(_make_candidates("fresh", 4)):
                data = client.get(
                    "/xrpc/app.bsky.feed.getFeedSkeleton",
                    params={"feed": FEED_URI, "limit": 3, "cursor": end_cursor},
                ).json()

            assert [item["post"] for item in data["feed"]] == ["at://fresh/0", "at://fresh/1"]
            assert "cursor" in data

            with self._patch_generators(_make_candidates("more", 4)):
                more = client.get(
                    "/xrpc/app.bsky.feed.getFeedSkeleton",
                    params={"feed": FEED_URI, "limit": 3, "cursor": data["cursor"]},
                ).json()

        assert more["feed"] == []
        assert "cursor" not in more

    def test_exclude_uris_passed_to_generator_on_regen(self):
        """Verify exclude_uris is populated with previously-shown URIs."""
        initial = _make_candidates("p", 5)
        with self._patch_generators(initial):
            first = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 9},
            ).json()

        cur = first["cursor"]
        parsed = FeedCursor.decode(cur)
        end_cursor = FeedCursor(id=parsed.id, offset=5).encode()

        # Track what the generator receives.
        primary_gen = AsyncMock()
        primary_gen.generate.return_value = CandidateResult(
            generator_name="two_tower",
            candidates=_make_candidates("new", 2),
        )
        infill_gen = AsyncMock()
        infill_gen.generate.return_value = CandidateResult(
            generator_name="popularity",
            candidates=[],
        )
        followed_users_gen = AsyncMock()
        followed_users_gen.generate.return_value = CandidateResult(
            generator_name="followed_users",
            candidates=[],
        )
        network_likes_gen = AsyncMock()
        network_likes_gen.generate.return_value = CandidateResult(
            generator_name="network_likes",
            candidates=[],
        )

        def fake_get(name):
            return {
                "two_tower": primary_gen,
                "followed_users": followed_users_gen,
                "network_likes": network_likes_gen,
                "popularity": infill_gen,
            }.get(name)

        with patch("app.lib.candidates.generate.get_generator", side_effect=fake_get):
            client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 3, "cursor": end_cursor},
            )

        # The primary generator should have been called with exclude_uris
        # containing the 5 initial URIs.
        call_kwargs = primary_gen.generate.call_args
        assert call_kwargs.kwargs.get("exclude_uris") == [
            "at://p/0",
            "at://p/1",
            "at://p/2",
            "at://p/3",
            "at://p/4",
        ]
        followed_call_kwargs = followed_users_gen.generate.call_args
        assert followed_call_kwargs.kwargs.get("exclude_uris") == [
            "at://p/0",
            "at://p/1",
            "at://p/2",
            "at://p/3",
            "at://p/4",
        ]


class TestGetFeedSkeletonAuth:
    """Tests that getFeedSkeleton correctly passes through the authenticated DID."""

    def _patch_generators(self, primary_candidates):
        return _patch_unranked_your_feed_generators(primary_candidates)

    @pytest.fixture(autouse=True)
    def _mock_firestore_upsert(self):
        """Avoid real Firestore interactions unless a test explicitly patches it."""
        with (
            patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock),
            patch("app.routers.xrpc.upsert_feed_activity", new_callable=AsyncMock),
        ):
            yield

    def test_authenticated_user_did_passed_to_generator(self):
        """When a valid JWT is present, the user's DID flows to the generator."""
        from unittest.mock import MagicMock

        mock_payload = MagicMock()
        mock_payload.iss = "did:plc:autheduser"

        with (
            self._patch_generators(_make_candidates("p", 2)),
            patch(
                "app.lib.atproto_auth.verify_jwt_async",
                new_callable=AsyncMock,
                return_value=mock_payload,
            ),
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
                headers={"Authorization": "Bearer valid.jwt.token"},
            )
        assert resp.status_code == 200

    def test_unauthenticated_request_uses_empty_did(self):
        """Without auth header, endpoint should reject the request."""
        with self._patch_generators(_make_candidates("p", 2)):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
            )
        assert resp.status_code == 401

    def test_invalid_jwt_still_returns_feed(self):
        """Invalid JWT should be rejected."""
        from atproto_server.exceptions import TokenInvalidSignatureError

        with (
            self._patch_generators(_make_candidates("p", 2)),
            patch(
                "app.lib.atproto_auth.verify_jwt_async",
                new_callable=AsyncMock,
                side_effect=TokenInvalidSignatureError("bad sig"),
            ),
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
                headers={"Authorization": "Bearer bad.jwt.token"},
            )
        assert resp.status_code == 401

    def test_authenticated_request_upserts_user(self):
        """Authenticated requests should upsert the user in Firestore."""
        from unittest.mock import MagicMock

        mock_payload = MagicMock()
        mock_payload.iss = "did:plc:autheduser"

        with (
            self._patch_generators(_make_candidates("p", 2)),
            patch(
                "app.lib.atproto_auth.verify_jwt_async",
                new_callable=AsyncMock,
                return_value=mock_payload,
            ),
            patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock) as mock_upsert,
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
                headers={"Authorization": "Bearer valid.jwt.token"},
            )

        assert resp.status_code == 200
        mock_upsert.assert_awaited_once_with(
            app.state.firestore,
            "did:plc:autheduser",
            TEST_USERNAME,
            is_load_test=False,
        )

    def test_username_resolution_failure_is_logged_but_non_fatal(self, caplog):
        """Username resolution runs in a background task; failures are logged
        but don't block the response, and the session is still recorded
        without the handle."""
        from unittest.mock import MagicMock

        mock_payload = MagicMock()
        mock_payload.iss = "did:plc:autheduser"

        with (
            self._patch_generators(_make_candidates("p", 2)),
            patch(
                "app.lib.atproto_auth.verify_jwt_async",
                new_callable=AsyncMock,
                return_value=mock_payload,
            ),
            patch.object(
                app.state.id_resolver.did, "resolve", new_callable=AsyncMock, return_value=None
            ),
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
                headers={"Authorization": "Bearer valid.jwt.token"},
            )

        assert resp.status_code == 200
        assert "Could not resolve handle" in caplog.text

    def test_firestore_upsert_failure_is_logged_but_non_fatal(self, caplog):
        """Firestore user upserts run in a background task; failures are
        logged but don't block the response."""
        from unittest.mock import MagicMock

        mock_payload = MagicMock()
        mock_payload.iss = "did:plc:autheduser"

        with (
            self._patch_generators(_make_candidates("p", 2)),
            patch(
                "app.lib.atproto_auth.verify_jwt_async",
                new_callable=AsyncMock,
                return_value=mock_payload,
            ),
            patch(
                "app.routers.xrpc.upsert_user",
                new_callable=AsyncMock,
                side_effect=RuntimeError("firestore down"),
            ),
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
                headers={"Authorization": "Bearer valid.jwt.token"},
            )

        assert resp.status_code == 200
        assert "Failed to upsert user" in caplog.text

    def test_missing_firestore_client_is_fatal(self):
        """Missing Firestore client should fail the request."""
        from unittest.mock import MagicMock

        mock_payload = MagicMock()
        mock_payload.iss = "did:plc:autheduser"

        with (
            self._patch_generators(_make_candidates("p", 2)),
            patch(
                "app.lib.atproto_auth.verify_jwt_async",
                new_callable=AsyncMock,
                return_value=mock_payload,
            ),
            patch.object(app.state, "firestore", None),
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
                headers={"Authorization": "Bearer valid.jwt.token"},
            )

        assert resp.status_code == 500
        assert resp.json()["detail"] == "Firestore unavailable"

    def test_unauthenticated_request_does_not_upsert_user(self):
        """Unauthenticated requests should not write to Firestore."""
        with (
            self._patch_generators(_make_candidates("p", 2)),
            patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock) as mock_upsert,
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
            )

        assert resp.status_code == 401
        mock_upsert.assert_not_awaited()

    def test_authenticated_request_records_feed_activity(self):
        """Authenticated requests should record feed activity in Firestore."""
        mock_payload = MagicMock()
        mock_payload.iss = "did:plc:autheduser"

        with (
            self._patch_generators(_make_candidates("p", 2)),
            patch(
                "app.lib.atproto_auth.verify_jwt_async",
                new_callable=AsyncMock,
                return_value=mock_payload,
            ),
            patch("app.routers.xrpc.upsert_feed_activity", new_callable=AsyncMock) as mock_activity,
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
                headers={"Authorization": "Bearer valid.jwt.token"},
            )

        assert resp.status_code == 200
        mock_activity.assert_awaited_once_with(
            app.state.firestore, "did:plc:autheduser", FEED_RKEY, is_initial_load=True
        )

    def test_feed_activity_failure_is_logged_but_non_fatal(self, caplog):
        """Feed-activity upserts run in a background task; failures are
        logged but don't block the response."""
        mock_payload = MagicMock()
        mock_payload.iss = "did:plc:autheduser"

        with (
            self._patch_generators(_make_candidates("p", 2)),
            patch(
                "app.lib.atproto_auth.verify_jwt_async",
                new_callable=AsyncMock,
                return_value=mock_payload,
            ),
            patch(
                "app.routers.xrpc.upsert_feed_activity",
                new_callable=AsyncMock,
                side_effect=RuntimeError("firestore down"),
            ),
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
                headers={"Authorization": "Bearer valid.jwt.token"},
            )

        assert resp.status_code == 200
        assert "Failed to record feed activity" in caplog.text


# ---------------------------------------------------------------------------
# _get_service_did / _get_hostname helpers
# ---------------------------------------------------------------------------


class TestConfigHelpers:
    def test_get_service_did_from_env(self):
        from ..routers.xrpc import _get_service_did

        assert _get_service_did() == SERVICE_DID

    def test_get_service_did_default(self, monkeypatch):
        from ..routers.xrpc import _get_service_did

        monkeypatch.delenv("GE_FEED_GENERATOR_DID", raising=False)
        assert _get_service_did() == "did:web:localhost"

    def test_get_hostname_from_did_web(self):
        from ..routers.xrpc import _get_hostname

        assert _get_hostname() == "test.example.com"

    def test_get_hostname_non_web_did(self, monkeypatch):
        from ..routers.xrpc import _get_hostname

        monkeypatch.setenv("GE_FEED_GENERATOR_DID", "did:plc:abc123")
        assert _get_hostname() == "localhost"


# ---------------------------------------------------------------------------
# Ranked feed
# ---------------------------------------------------------------------------


class TestRankedFeed:
    """Tests for feeds with a rank_request_template wired in."""

    @pytest.fixture(autouse=True)
    def _mock_authenticated_user(self):
        with patch(
            "app.routers.xrpc.verify_auth_header",
            new_callable=AsyncMock,
            return_value="did:plc:testuser",
        ):
            yield

    @pytest.fixture(autouse=True)
    def _mock_firestore_upsert(self):
        with (
            patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock),
            patch("app.routers.xrpc.upsert_feed_activity", new_callable=AsyncMock),
        ):
            yield

    @pytest.fixture(autouse=True)
    def _clear_pinned_post(self, monkeypatch):
        """Isolate ranking tests from the pinned post — that's tested in TestPinnedPost."""
        monkeypatch.setattr(FEEDS["your-feed"], "pinned_post_uri", None)

    @pytest.fixture(autouse=True)
    def _disable_slate_cutoffs(self, monkeypatch):
        """Isolate ranking tests from the slate cutoffs — tested in TestSlateCutoffs."""
        monkeypatch.setattr(FEEDS["your-feed"], "max_render_share", None)
        monkeypatch.setattr(FEEDS["your-feed"], "min_rank_score", None)
        monkeypatch.setattr(FEEDS["your-feed"], "min_mmr_score", None)

    def _patch_generators(self, candidates):
        primary_gen = AsyncMock()
        primary_gen.generate.return_value = CandidateResult(
            generator_name="two_tower", candidates=candidates
        )
        followed_gen = AsyncMock()
        followed_gen.generate.return_value = CandidateResult(
            generator_name="followed_users", candidates=[]
        )
        network_likes_gen = AsyncMock()
        network_likes_gen.generate.return_value = CandidateResult(
            generator_name="network_likes", candidates=[]
        )
        infill_gen = AsyncMock()
        infill_gen.generate.return_value = CandidateResult(
            generator_name="popularity", candidates=[]
        )

        def fake_get(name):
            return {
                "two_tower": primary_gen,
                "followed_users": followed_gen,
                "network_likes": network_likes_gen,
                "popularity": infill_gen,
            }.get(name)

        return patch("app.lib.candidates.generate.get_generator", side_effect=fake_get)

    def test_ranking_applied_to_candidates(self):
        """When ranking succeeds, posts are returned in ranked order."""
        candidates = _make_candidates("p", 3, with_embedding=True)
        # Ranker reverses the order: p/2, p/1, p/0
        reversed_rankings = [
            RankedCandidate(at_uri=f"at://p/{i}", rank=r + 1, rank_score=float(3 - r))
            for r, i in enumerate([2, 1, 0])
        ]
        rank_result = RankPredictResult(rankings=reversed_rankings)

        with (
            self._patch_generators(candidates),
            patch(
                "app.lib.slate_pipeline.run_predict",
                new_callable=AsyncMock,
                return_value=rank_result,
            ),
        ):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI},
            ).json()

        posts = [item["post"] for item in data["feed"]]
        assert posts == ["at://p/2", "at://p/1", "at://p/0"]

    def test_user_politics_preference_is_passed_to_ranker(self):
        candidates = [
            CandidatePost(
                at_uri="at://p/0",
                minilm_l12_embedding=TEST_EMBEDDING,
                politics_score=0.8,
                generator_name="two_tower",
            )
        ]
        user = UserDocument(
            user_did="did:plc:testuser",
            feed_preferences={
                "your-feed": FeedPreferencesDocument(politics=1.75),
            },
        )
        rank_result = RankPredictResult(
            rankings=[RankedCandidate(at_uri="at://p/0", rank=1, rank_score=1.0)]
        )

        with (
            self._patch_generators(candidates),
            patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=user),
            patch(
                "app.lib.slate_pipeline.run_predict",
                new_callable=AsyncMock,
                return_value=rank_result,
            ) as mock_run,
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI},
            )

        assert response.status_code == 200
        assert mock_run.await_args is not None
        rank_request = mock_run.await_args.args[0]
        assert rank_request.politics == 1.75
        assert rank_request.candidates[0].politics_score == 0.8

    def test_hydrates_lightweight_candidates_before_ranking(self):
        """Embedding-free generated candidates are hydrated before ranking."""
        candidates = _make_candidates("p", 1)
        rank_result = RankPredictResult(
            rankings=[
                RankedCandidate(at_uri="at://p/0", rank=1, rank_score=1.0),
            ]
        )

        with (
            self._patch_generators(candidates),
            patch(
                "app.lib.candidates.generate.fetch_post_embeddings_and_politics_scores",
                new_callable=AsyncMock,
                return_value=[("at://p/0", [1.0, 0.0, 0.0], 0.75)],
            ) as mock_fetch,
            patch(
                "app.lib.slate_pipeline.run_predict",
                new_callable=AsyncMock,
                return_value=rank_result,
            ) as mock_run,
        ):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI},
            ).json()

        mock_fetch.assert_awaited_once()
        assert mock_fetch.await_args
        assert mock_run.await_args
        assert mock_fetch.await_args.args[1] == ["at://p/0"]
        rank_req = mock_run.await_args.args[0]
        assert rank_req.candidates[0].minilm_l12_embedding == TEST_EMBEDDING
        assert rank_req.candidates[0].politics_score == 0.75
        assert [item["post"] for item in data["feed"]] == ["at://p/0"]

    def test_drops_candidates_missing_embeddings_before_ranking(self):
        """Candidates still missing embeddings after hydration are not sent to ranking."""
        candidates = [
            CandidatePost(
                at_uri="at://p/0",
                content=None,
                minilm_l12_embedding=TEST_EMBEDDING,
                score=None,
                generator_name="g",
            ),
            CandidatePost(
                at_uri="at://p/1",
                content=None,
                minilm_l12_embedding=None,
                score=None,
                generator_name="g",
            ),
        ]
        rank_result = RankPredictResult(
            rankings=[
                RankedCandidate(at_uri="at://p/0", rank=1, rank_score=1.0),
                RankedCandidate(at_uri="at://p/1", rank=2, rank_score=0.5),
            ]
        )

        with (
            self._patch_generators(candidates),
            patch(
                "app.lib.candidates.generate.hydrate_posts",
                new_callable=AsyncMock,
                return_value=candidates,
            ),
            patch(
                "app.lib.slate_pipeline.run_predict",
                new_callable=AsyncMock,
                return_value=rank_result,
            ) as mock_run,
        ):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI},
            ).json()

        assert mock_run.await_args
        rank_req = mock_run.await_args.args[0]
        assert [c.at_uri for c in rank_req.candidates] == ["at://p/0"]
        assert [item["post"] for item in data["feed"]] == ["at://p/0"]

    def test_mmr_uses_rank_score_not_generator_score(self):
        """MMR should weight by the model's rank_score, not the generator's ES score.

        Candidates are given generator scores that disagree with the ranker's
        ordering.  With identical embeddings, MMR's content penalty is tied, so
        the output order reveals which score is used.
        """
        # Generator scores: p/0 highest, p/1 middle, p/2 lowest.
        candidates = [
            CandidatePost(
                at_uri="at://p/0",
                score=3.0,
                content=None,
                minilm_l12_embedding=TEST_EMBEDDING,
                generator_name="g",
            ),
            CandidatePost(
                at_uri="at://p/1",
                score=2.0,
                content=None,
                minilm_l12_embedding=TEST_EMBEDDING,
                generator_name="g",
            ),
            CandidatePost(
                at_uri="at://p/2",
                score=1.0,
                content=None,
                minilm_l12_embedding=TEST_EMBEDDING,
                generator_name="g",
            ),
        ]
        # Ranker reverses the order: p/2 best, p/1 middle, p/0 worst.
        rank_result = RankPredictResult(
            rankings=[
                RankedCandidate(at_uri="at://p/2", rank=1, rank_score=3.0),
                RankedCandidate(at_uri="at://p/1", rank=2, rank_score=2.0),
                RankedCandidate(at_uri="at://p/0", rank=3, rank_score=1.0),
            ]
        )

        with (
            self._patch_generators(candidates),
            patch(
                "app.lib.slate_pipeline.run_predict",
                new_callable=AsyncMock,
                return_value=rank_result,
            ),
        ):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI},
            ).json()

        posts = [item["post"] for item in data["feed"]]
        # Should follow rank_score order (p/2 first), not generator score (p/0 first).
        assert posts == ["at://p/2", "at://p/1", "at://p/0"]

    def test_ranking_failure_soft_fails_to_unranked(self):
        """When ranking raises, the feed soft-fails and returns candidates in unranked order."""
        candidates = _make_candidates("p", 3, with_embedding=True)

        with (
            self._patch_generators(candidates),
            patch(
                "app.lib.slate_pipeline.run_predict",
                new_callable=AsyncMock,
                side_effect=RuntimeError("inference down"),
            ),
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI},
            )

        assert resp.status_code == 200
        posts = [item["post"] for item in resp.json()["feed"]]
        assert len(posts) == 3


# ---------------------------------------------------------------------------
# Slate cutoffs (max_render_share / min_rank_score / min_mmr_score)
# ---------------------------------------------------------------------------


class TestSlateCutoffs:
    """The quality gates cut the slate and drive session restarts + discards."""

    @pytest.fixture(autouse=True)
    def _mock_authenticated_user(self):
        with patch(
            "app.routers.xrpc.verify_auth_header",
            new_callable=AsyncMock,
            return_value="did:plc:testuser",
        ):
            yield

    @pytest.fixture(autouse=True)
    def _mock_firestore_upsert(self):
        with (
            patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock),
            patch("app.routers.xrpc.upsert_feed_activity", new_callable=AsyncMock),
        ):
            yield

    @pytest.fixture(autouse=True)
    def _reset_feed_config(self, monkeypatch):
        """Start each test from a clean your-feed: no pin, no cutoffs, no MMR.

        Individual tests re-enable exactly the gate under test.
        """
        monkeypatch.setattr(FEEDS["your-feed"], "pinned_post_uri", None)
        monkeypatch.setattr(FEEDS["your-feed"], "diversify", False)
        monkeypatch.setattr(FEEDS["your-feed"], "max_render_share", None)
        monkeypatch.setattr(FEEDS["your-feed"], "min_rank_score", None)
        monkeypatch.setattr(FEEDS["your-feed"], "min_mmr_score", None)

    def _patch_generators(self, candidates):
        primary_gen = AsyncMock()
        primary_gen.generate.return_value = CandidateResult(
            generator_name="two_tower", candidates=candidates
        )
        followed_gen = AsyncMock()
        followed_gen.generate.return_value = CandidateResult(
            generator_name="followed_users", candidates=[]
        )
        network_likes_gen = AsyncMock()
        network_likes_gen.generate.return_value = CandidateResult(
            generator_name="network_likes", candidates=[]
        )
        infill_gen = AsyncMock()
        infill_gen.generate.return_value = CandidateResult(
            generator_name="popularity", candidates=[]
        )

        def fake_get(name):
            return {
                "two_tower": primary_gen,
                "followed_users": followed_gen,
                "network_likes": network_likes_gen,
                "popularity": infill_gen,
            }.get(name)

        return (
            patch("app.lib.candidates.generate.get_generator", side_effect=fake_get),
            primary_gen,
        )

    @staticmethod
    def _rank_result(scores: list[float]) -> RankPredictResult:
        """Rank p/0..p/n-1 with the given scores, in descending-score order."""
        order = sorted(range(len(scores)), key=lambda i: -scores[i])
        return RankPredictResult(
            rankings=[
                RankedCandidate(at_uri=f"at://p/{i}", rank=r + 1, rank_score=scores[i])
                for r, i in enumerate(order)
            ]
        )

    def _get_feed(self, candidates, rank_result, discarded_mock=None):
        gen_patch, _ = self._patch_generators(candidates)
        discarded_mock = discarded_mock if discarded_mock is not None else AsyncMock()
        with (
            gen_patch,
            patch(
                "app.lib.slate_pipeline.run_predict",
                new_callable=AsyncMock,
                return_value=rank_result,
            ),
            patch("app.routers.xrpc.record_discarded_posts", discarded_mock),
        ):
            return client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI},
            ).json()

    def test_rank_floor_cuts_low_scores_and_records_discards(self, monkeypatch):
        """Sub-floor candidates are cut (boundary-equal kept) and persisted as discarded."""
        monkeypatch.setattr(FEEDS["your-feed"], "min_rank_score", 0.5)
        candidates = _make_candidates("p", 4, with_embedding=True)
        discarded = AsyncMock()

        data = self._get_feed(candidates, self._rank_result([0.8, 0.6, 0.5, 0.4]), discarded)

        posts = [item["post"] for item in data["feed"]]
        assert posts == ["at://p/0", "at://p/1", "at://p/2"]
        discarded.assert_awaited_once()
        assert discarded.await_args
        assert discarded.await_args.args[1] == "did:plc:testuser"
        assert discarded.await_args.args[2] == ["at://p/3"]
        # Real traffic writes to the real bucket.
        assert discarded.await_args.kwargs.get("load_test") is False

    def test_load_test_discards_routed_to_load_test_bucket(self, monkeypatch):
        """Discards are still written under load test (exercising the exclusion
        path) but routed to the user's separate load-test bucket."""
        monkeypatch.setenv("GE_LOAD_TEST_SECRET", "lt-secret")
        monkeypatch.setattr(FEEDS["your-feed"], "min_rank_score", 0.5)
        candidates = _make_candidates("p", 4, with_embedding=True)
        discarded = AsyncMock()

        gen_patch, _ = self._patch_generators(candidates)
        with (
            gen_patch,
            patch(
                "app.lib.slate_pipeline.run_predict",
                new_callable=AsyncMock,
                return_value=self._rank_result([0.8, 0.6, 0.5, 0.4]),
            ),
            patch("app.routers.xrpc.record_discarded_posts", discarded),
        ):
            client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI},
                headers={
                    "X-Load-Test-Secret": "lt-secret",
                    "X-Load-Test-DID": "did:plc:loadtestuser",
                },
            )

        discarded.assert_awaited_once()
        assert discarded.await_args is not None
        assert discarded.await_args.args[2] == ["at://p/3"]
        assert discarded.await_args.kwargs.get("load_test") is True

    def test_share_cap_limits_slate(self, monkeypatch):
        """At most max_render_share of the retrieved candidates are rendered."""
        monkeypatch.setattr(FEEDS["your-feed"], "max_render_share", 0.2)
        candidates = _make_candidates("p", 10, with_embedding=True)

        data = self._get_feed(candidates, self._rank_result([1.0 - i / 10 for i in range(10)]))

        posts = [item["post"] for item in data["feed"]]
        assert posts == ["at://p/0", "at://p/1"]
        # The shortened slate still cursors so paging restarts the session.
        parsed = FeedCursor.decode(data["cursor"])
        assert parsed.offset == 2

    def test_mmr_floor_cuts_slate(self, monkeypatch):
        """With diversify on, the slate stops at the first sub-floor MMR pick."""
        monkeypatch.setattr(FEEDS["your-feed"], "diversify", True)
        monkeypatch.setattr(FEEDS["your-feed"], "min_mmr_score", 0.0)
        # Same author + identical embeddings: pick 2 carries maximal author and
        # content penalties, dropping its MMR score below 0.
        candidates = [
            CandidatePost(
                at_uri=f"at://p/{i}",
                content=f"post {i}",
                minilm_l12_embedding=TEST_EMBEDDING,
                score=None,
                author_did="did:plc:same",
                generator_name="test",
            )
            for i in range(3)
        ]
        discarded = AsyncMock()

        data = self._get_feed(candidates, self._rank_result([1.0, 1.0, 1.0]), discarded)

        assert len(data["feed"]) == 1
        # MMR-cut posts are not discarded — they may fit a future slate.
        discarded.assert_not_awaited()

    def test_mmr_metrics_record_input_size_and_duration(self, monkeypatch):
        from opentelemetry.sdk.metrics.export import InMemoryMetricReader

        from ..lib.metrics import MetricCollector, set_metric_collector

        monkeypatch.setattr(FEEDS["your-feed"], "diversify", True)
        candidates = _make_candidates("p", 4, with_embedding=True)
        reader = InMemoryMetricReader()
        set_metric_collector(MetricCollector._from_reader(reader, service_name="t", env="test"))
        try:
            self._get_feed(candidates, self._rank_result([0.8, 0.7, 0.6, 0.5]))

            metrics = {}
            metrics_data = reader.get_metrics_data()
            assert metrics_data is not None
            for rm in metrics_data.resource_metrics:
                for sm in rm.scope_metrics:
                    for metric in sm.metrics:
                        metrics[metric.name] = metric

            input_size = metrics["feed.mmr.input_size"]
            (input_point,) = input_size.data.data_points
            assert input_point.count == 1
            assert input_point.sum == 4
            assert input_point.attributes["feed_name"] == "your-feed"
            assert input_point.attributes["traffic"] == "real"

            duration = metrics["feed.mmr.duration_ms"]
            (duration_point,) = duration.data.data_points
            assert duration_point.count == 1
            assert duration_point.sum >= 0
            assert duration_point.attributes["feed_name"] == "your-feed"
            assert duration_point.attributes["traffic"] == "real"
        finally:
            set_metric_collector(None)

    def test_fail_open_serves_precut_slate_when_everything_cut(self, monkeypatch):
        """If the gates reject everything retrieved, the pre-cutoff slate is served."""
        monkeypatch.setattr(FEEDS["your-feed"], "min_rank_score", 0.5)
        candidates = _make_candidates("p", 3, with_embedding=True)
        discarded = AsyncMock()

        data = self._get_feed(candidates, self._rank_result([0.4, 0.3, 0.2]), discarded)

        posts = [item["post"] for item in data["feed"]]
        assert posts == ["at://p/0", "at://p/1", "at://p/2"]
        # Still recorded as discarded so the next session stops retrieving them.
        discarded.assert_awaited_once()
        assert discarded.await_args
        assert discarded.await_args.args[2] == ["at://p/0", "at://p/1", "at://p/2"]

    def test_fail_closed_returns_empty_feed_when_constant_flipped(self, monkeypatch):
        from app.lib import slate_pipeline as pipeline_mod

        monkeypatch.setattr(pipeline_mod, "EMPTY_SLATE_FAIL_OPEN", False)
        monkeypatch.setattr(FEEDS["your-feed"], "min_rank_score", 0.5)
        candidates = _make_candidates("p", 3, with_embedding=True)

        data = self._get_feed(candidates, self._rank_result([0.4, 0.3, 0.2]))

        assert data["feed"] == []
        assert "cursor" not in data

    def test_discarded_uris_excluded_on_fresh_request(self, monkeypatch):
        """Feeds with a rank floor exclude previously-discarded posts from generation."""
        monkeypatch.setattr(FEEDS["your-feed"], "min_rank_score", 0.5)
        candidates = _make_candidates("p", 2, with_embedding=True)
        gen_patch, primary_gen = self._patch_generators(candidates)

        rank_result = self._rank_result([0.7, 0.6])
        with (
            gen_patch,
            patch(
                "app.lib.slate_pipeline.run_predict",
                new_callable=AsyncMock,
                return_value=rank_result,
            ),
            patch("app.routers.xrpc.record_discarded_posts", new_callable=AsyncMock),
            patch(
                "app.routers.xrpc.get_recent_seen_uris",
                new_callable=AsyncMock,
                return_value=["at://seen/1"],
            ),
            patch(
                "app.routers.xrpc.get_recent_discarded_uris",
                new_callable=AsyncMock,
                return_value=["at://disc/1"],
            ),
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton", params={"feed": RANKED_FEED_URI}
            )

        assert resp.status_code == 200
        assert primary_gen.generate.call_args.kwargs.get("exclude_uris") == [
            "at://seen/1",
            "at://disc/1",
        ]

    def test_missing_embedding_discard_is_excluded_on_next_cursor(self, monkeypatch):
        """Confirmed unrankable posts stop consuming slots on the next generation."""
        monkeypatch.setattr(FEEDS["your-feed"], "min_rank_score", 0.5)
        monkeypatch.setattr(FEEDS["your-feed"], "favorite_video_post_uri", None)
        monkeypatch.setattr(FEEDS["your-feed"], "survey_post_uri", None)
        invalid_uri = "at://unrankable/1"
        candidates = [
            CandidatePost(at_uri=invalid_uri, content="No stored embedding"),
            *[
                candidate.model_copy(update={"politics_score": 0.5})
                for candidate in _make_candidates("p", 2, with_embedding=True)
            ],
        ]
        gen_patch, primary_gen = self._patch_generators(candidates)
        persisted_discards: list[str] = []

        async def generate(**kwargs):
            excluded = set(kwargs.get("exclude_uris") or [])
            # A bounded source query must get past the unrankable result to
            # retrieve the next eligible post when this cursor regenerates.
            available = [candidate for candidate in candidates if candidate.at_uri not in excluded]
            return CandidateResult(generator_name="two_tower", candidates=available[:2])

        async def record_discards(_db, _user_did, uris, **_kwargs):
            persisted_discards.extend(uris)

        async def read_discards(_db, _user_did):
            return list(persisted_discards)

        async def rank(request, _es):
            return RankPredictResult(
                rankings=[
                    RankedCandidate(at_uri=candidate.at_uri, rank=index, rank_score=0.8)
                    for index, candidate in enumerate(request.candidates, start=1)
                ]
            )

        primary_gen.generate.side_effect = generate
        with (
            gen_patch,
            patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=None),
            patch(
                "app.lib.candidates.generate.fetch_post_embeddings_and_politics_scores",
                new_callable=AsyncMock,
                return_value=[],
            ) as hydrate,
            patch("app.lib.slate_pipeline.run_predict", side_effect=rank) as predict,
            patch("app.routers.xrpc.record_discarded_posts", side_effect=record_discards),
            patch("app.routers.xrpc.get_recent_discarded_uris", side_effect=read_discards),
            patch("app.routers.xrpc.merge_feed_snapshot", new_callable=AsyncMock),
            patch("app.routers.xrpc.stamp_feed_activity", new_callable=AsyncMock),
            patch(
                "app.routers.xrpc.get_recent_seen_uris",
                new_callable=AsyncMock,
                return_value=["at://seen/1"],
            ),
        ):
            first = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI, "limit": 30},
            )
            assert first.status_code == 200
            assert [item["post"] for item in first.json()["feed"]] == ["at://p/0"]
            assert persisted_discards == [invalid_uri]

            second = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI, "limit": 30, "cursor": first.json()["cursor"]},
            )

        assert second.status_code == 200
        assert [item["post"] for item in second.json()["feed"]] == ["at://p/1"]
        assert {invalid_uri, "at://seen/1", "at://p/0"}.issubset(
            primary_gen.generate.await_args_list[1].kwargs["exclude_uris"]
        )
        hydrate.assert_awaited_once()
        assert hydrate.await_args is not None
        assert hydrate.await_args.args[1] == [invalid_uri]
        assert [
            [candidate.at_uri for candidate in call.args[0].candidates]
            for call in predict.await_args_list
        ] == [["at://p/0"], ["at://p/1"]]
        assert persisted_discards == [invalid_uri]

    def test_discarded_not_fetched_without_rank_floor(self):
        """Feeds without a min_rank_score never pay for the discarded-posts read."""
        gen_patch, _ = self._patch_generators(_make_candidates("p", 2, with_embedding=True))

        rank_result = self._rank_result([0.5, 0.4])
        with (
            gen_patch,
            patch(
                "app.lib.slate_pipeline.run_predict",
                new_callable=AsyncMock,
                return_value=rank_result,
            ),
            patch(
                "app.routers.xrpc.get_recent_discarded_uris", new_callable=AsyncMock
            ) as discarded_fetch,
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton", params={"feed": RANKED_FEED_URI}
            )

        assert resp.status_code == 200
        discarded_fetch.assert_not_called()

    def test_cutoff_metrics_recorded(self, monkeypatch):
        """Hitting a gate emits feed.slate.cutoff_count and feed.slate.kept_share."""
        from opentelemetry.sdk.metrics.export import InMemoryMetricReader

        from ..lib.metrics import MetricCollector, set_metric_collector

        reader = InMemoryMetricReader()
        set_metric_collector(MetricCollector._from_reader(reader, service_name="t", env="test"))
        try:
            monkeypatch.setattr(FEEDS["your-feed"], "min_rank_score", 0.5)
            candidates = _make_candidates("p", 4, with_embedding=True)
            self._get_feed(candidates, self._rank_result([0.8, 0.6, 0.5, 0.4]))

            metrics = {}
            metrics_data = reader.get_metrics_data()
            assert metrics_data is not None
            for rm in metrics_data.resource_metrics:
                for sm in rm.scope_metrics:
                    for metric in sm.metrics:
                        metrics[metric.name] = metric

            cutoff = metrics["feed.slate.cutoff_count"]
            (point,) = cutoff.data.data_points
            assert point.value == 1
            assert point.attributes["feed_name"] == "your-feed"
            assert point.attributes["reason"] == "rank_score"

            kept = metrics["feed.slate.kept_share"]
            (kept_point,) = kept.data.data_points
            assert kept_point.sum == pytest.approx(3 / 4)

            assert "candidates.generate.retrieved_share" in metrics
            assert "feed.slate.exclusion_size" in metrics
        finally:
            set_metric_collector(None)


# ---------------------------------------------------------------------------
# Best-of-friends feed
# ---------------------------------------------------------------------------


class TestBestOfFriendsFeed:
    """Tests for the best-of-friends feed (followed_users candidates + personalized ranking)."""

    @pytest.fixture(autouse=True)
    def _mock_authenticated_user(self):
        with patch(
            "app.routers.xrpc.verify_auth_header",
            new_callable=AsyncMock,
            return_value="did:plc:testuser",
        ):
            yield

    @pytest.fixture(autouse=True)
    def _mock_firestore_upsert(self):
        with (
            patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock),
            patch("app.routers.xrpc.upsert_feed_activity", new_callable=AsyncMock),
        ):
            yield

    @pytest.fixture(autouse=True)
    def _clear_pinned_post(self, monkeypatch):
        """Isolate ranking tests from the pinned post — that's tested in TestPinnedPost."""
        monkeypatch.setattr(FEEDS["best-of-friends"], "pinned_post_uri", None)

    @pytest.fixture(autouse=True)
    def _disable_slate_cutoffs(self, monkeypatch):
        """Isolate ranking tests from the slate cutoffs — tested in TestSlateCutoffs."""
        monkeypatch.setattr(FEEDS["best-of-friends"], "max_render_share", None)
        monkeypatch.setattr(FEEDS["best-of-friends"], "min_rank_score", None)
        monkeypatch.setattr(FEEDS["best-of-friends"], "min_mmr_score", None)

    def _patch_generators(self, candidates):
        primary_gen = AsyncMock()
        primary_gen.generate.return_value = CandidateResult(
            generator_name="followed_users", candidates=candidates
        )

        def fake_get(name):
            return {"followed_users": primary_gen}.get(name)

        return patch("app.lib.candidates.generate.get_generator", side_effect=fake_get)

    def test_ranking_applied_to_candidates(self):
        """Candidates from followed_users are returned in ranked order."""
        candidates = _make_candidates("p", 3, with_embedding=True)
        reversed_rankings = [
            RankedCandidate(at_uri=f"at://p/{i}", rank=r + 1, rank_score=float(3 - r))
            for r, i in enumerate([2, 1, 0])
        ]
        rank_result = RankPredictResult(rankings=reversed_rankings)

        with (
            self._patch_generators(candidates),
            patch(
                "app.lib.slate_pipeline.run_predict",
                new_callable=AsyncMock,
                return_value=rank_result,
            ),
        ):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": BEST_OF_FRIENDS_FEED_URI},
            ).json()

        posts = [item["post"] for item in data["feed"]]
        assert posts == ["at://p/2", "at://p/1", "at://p/0"]

    def test_ranking_failure_soft_fails_to_unranked(self):
        """A ranking failure returns candidates in unranked order."""
        candidates = _make_candidates("p", 3, with_embedding=True)

        with (
            self._patch_generators(candidates),
            patch(
                "app.lib.slate_pipeline.run_predict",
                new_callable=AsyncMock,
                side_effect=RuntimeError("inference down"),
            ),
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": BEST_OF_FRIENDS_FEED_URI},
            )

        assert resp.status_code == 200
        posts = [item["post"] for item in resp.json()["feed"]]
        assert len(posts) == 3

    def test_pipeline_timeout_returns_504(self, monkeypatch):
        """When the pipeline exceeds GE_FEED_REQUEST_TIMEOUT_SEC, the feed
        returns HTTP 504 instead of hanging until the Cloud Run request
        timeout kills the connection."""
        monkeypatch.setenv("GE_FEED_REQUEST_TIMEOUT_SEC", "0.05")
        candidates = _make_candidates("p", 3, with_embedding=True)

        async def _slow_run_predict(*args, **kwargs):
            await asyncio.sleep(1)

        with (
            self._patch_generators(candidates),
            patch("app.lib.slate_pipeline.run_predict", side_effect=_slow_run_predict),
        ):
            resp = TestClient(app, raise_server_exceptions=False).get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": BEST_OF_FRIENDS_FEED_URI},
            )

        assert resp.status_code == 504


# ---------------------------------------------------------------------------
# /xrpc/app.bsky.feed.sendInteractions
# ---------------------------------------------------------------------------


def _make_token(did="did:plc:interactor", feed="your-feed", rid="req-1", iat=1730000000, lt=False):
    from app.lib.feed_context import FeedContextPayload, encode_feed_context

    return encode_feed_context(FeedContextPayload(did=did, feed=feed, rid=rid, iat=iat, lt=lt))


class TestShortEvent:
    def test_strips_defs_prefix(self):
        from app.routers.xrpc import _short_event

        assert _short_event("app.bsky.feed.defs#interactionLike") == "interactionLike"

    def test_passes_through_unprefixed(self):
        from app.routers.xrpc import _short_event

        assert _short_event("interactionLike") == "interactionLike"

    def test_falls_back_to_original_when_suffix_empty(self):
        from app.routers.xrpc import _short_event

        assert _short_event("app.bsky.feed.defs#") == "app.bsky.feed.defs#"

    def test_empty_input_returns_empty(self):
        from app.routers.xrpc import _short_event

        assert _short_event(None) == ""
        assert _short_event("") == ""


class TestDrainBackgroundTasks:
    @pytest.mark.asyncio
    async def test_waits_for_in_flight_writes(self, monkeypatch):
        monkeypatch.setattr(xrpc, "_background_tasks", set())
        finished = []

        async def write():
            await asyncio.sleep(0.01)
            finished.append(True)

        xrpc._spawn_background(write())
        await xrpc.drain_background_tasks(timeout=1)

        assert finished == [True]

    @pytest.mark.asyncio
    async def test_does_not_wait_for_tasks_spawned_after_the_snapshot(self, monkeypatch):
        monkeypatch.setattr(xrpc, "_background_tasks", set())
        release = asyncio.Event()
        children = []

        async def child():
            await release.wait()

        async def producer():
            children.append(xrpc._spawn_background(child()))

        xrpc._spawn_background(producer())
        try:
            await xrpc.drain_background_tasks(timeout=1)
            assert len(children) == 1
            assert not children[0].done()
        finally:
            release.set()
            await asyncio.gather(*children, return_exceptions=True)
        assert not xrpc._background_tasks

    @pytest.mark.asyncio
    @pytest.mark.parametrize("cancel_drain", [False, True])
    async def test_timeout_and_cancellation_leave_background_writes_running(
        self, monkeypatch, caplog, cancel_drain
    ):
        monkeypatch.setattr(xrpc, "_background_tasks", set())
        started = asyncio.Event()
        release = asyncio.Event()
        finished = []

        async def write():
            started.set()
            await release.wait()
            finished.append(True)

        task = xrpc._spawn_background(write())
        await started.wait()
        drain = asyncio.create_task(
            xrpc.drain_background_tasks(timeout=1 if cancel_drain else 0.01)
        )
        try:
            if cancel_drain:
                await asyncio.sleep(0)
                drain.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await drain
            else:
                await drain
                assert "Abandoning 1 background tasks" in caplog.text
            assert not task.done()
        finally:
            release.set()
            await asyncio.gather(task, return_exceptions=True)

        assert finished == [True]
        assert not xrpc._background_tasks


class TestSendInteractions:
    def test_returns_empty_object(self):
        resp = client.post("/xrpc/app.bsky.feed.sendInteractions", json={"interactions": []})
        assert resp.status_code == 200
        assert resp.json() == {}

    def test_accepts_well_formed_payload(self):
        # Patch the background recorder so the endpoint wiring is tested without
        # touching the (mock) Firestore client. The coroutine is created
        # synchronously when the endpoint calls it, so the call is recorded
        # before the request returns.
        with patch("app.routers.xrpc._record_interactions", new_callable=AsyncMock) as rec:
            resp = client.post(
                "/xrpc/app.bsky.feed.sendInteractions",
                json={
                    "interactions": [
                        {
                            "item": "at://post/1",
                            "event": "app.bsky.feed.defs#interactionLike",
                            "feedContext": _make_token(),
                        }
                    ]
                },
            )

        assert resp.status_code == 200
        assert resp.json() == {}
        rec.assert_called_once()
        interactions = rec.call_args[0][1]
        assert len(interactions) == 1
        assert interactions[0].item == "at://post/1"

    @pytest.mark.asyncio
    async def test_records_valid_interaction(self):
        from app.routers.xrpc import Interaction, _record_interactions

        ix = Interaction(
            item="at://post/1",
            event="app.bsky.feed.defs#interactionLike",
            feed_context=_make_token(did="did:plc:u", feed="your-feed", rid="r1"),
        )
        db = MagicMock()
        with patch("app.routers.xrpc.record_interactions", new_callable=AsyncMock) as rec:
            await _record_interactions(db, [ix])

        rec.assert_called_once()
        (doc,) = rec.call_args[0][1]
        assert doc.user_did == "did:plc:u"
        assert doc.feed_name == "your-feed"
        assert doc.request_id == "r1"
        assert doc.item_uri == "at://post/1"
        # The app.bsky.feed.defs# prefix is stripped before storage.
        assert doc.event == "interactionLike"
        assert doc.feed_generated_at is not None

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("raw_score", "author_did", "contains_images", "contains_video"),
        [
            (0.0, "did:plc:author", True, False),
            (0.25, "did:plc:author", False, True),
            (None, "did:plc:author", False, False),
            (0.0, None, None, True),
            (0.25, None, False, None),
            (None, None, None, None),
        ],
    )
    async def test_post_metadata_round_trips_to_storage_and_posthog(
        self, raw_score, author_did, contains_images, contains_video
    ):
        (post,) = xrpc._skeleton_items(
            ["at://post/1"],
            [
                PipelineItemMeta(
                    at_uri="at://post/1",
                    author_did=author_did,
                    contains_images=contains_images,
                    contains_video=contains_video,
                    model_scores=[
                        ModelScoreMeta(
                            name="heavy_ranker", weight=1.0, score=0.25, raw_score=raw_score
                        )
                    ],
                )
            ],
            user_did="did:plc:u",
            feed_name="your-feed",
            request_id="request-1",
        )
        interaction = xrpc.Interaction(
            item=post.post,
            event="app.bsky.feed.defs#interactionLike",
            feed_context=post.feed_context,
        )
        posthog = MagicMock()
        with (
            patch("app.routers.xrpc.record_interactions", new_callable=AsyncMock) as rec,
            patch("app.routers.xrpc.get_posthog_client", return_value=posthog),
            patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=None),
        ):
            await xrpc._record_interactions(MagicMock(), [interaction])

        rec.assert_awaited_once()
        assert rec.await_args is not None
        (doc,) = rec.await_args.args[1]
        assert doc.heavy_ranker_score == raw_score
        assert doc.author_did == author_did
        assert doc.contains_images is contains_images
        assert doc.contains_video is contains_video
        posthog.capture.assert_called_once()
        properties = posthog.capture.call_args.kwargs["properties"]
        assert properties["heavy_ranker_score"] == raw_score
        assert properties["author_did"] == author_did
        assert properties["contains_images"] is contains_images
        assert properties["contains_video"] is contains_video

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("token_post_uri", "item_uri"),
        [
            ("at://post/other", "at://post/1"),
            (None, "at://post/1"),
            ("at://post/1", None),
            (None, None),
        ],
    )
    async def test_unbound_metadata_is_null_but_interaction_is_recorded(self, token_post_uri, item_uri):
        from ..lib.feed_context import FeedContextPayload, encode_feed_context

        token = encode_feed_context(FeedContextPayload(
            did="did:plc:u", feed="your-feed", rid="request-1", iat=1730000000,
            uri=token_post_uri, hrs=0.75, adid="did:plc:author", ci=True, cv=False,
        ))
        interaction = xrpc.Interaction(
            item=item_uri,
            event="app.bsky.feed.defs#interactionLike",
            feed_context=token,
        )
        posthog = MagicMock()
        with (
            patch("app.routers.xrpc.record_interactions", new_callable=AsyncMock) as rec,
            patch("app.routers.xrpc.get_posthog_client", return_value=posthog),
            patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=None),
        ):
            await xrpc._record_interactions(MagicMock(), [interaction])

        rec.assert_awaited_once()
        assert rec.await_args is not None
        (doc,) = rec.await_args.args[1]
        assert doc.user_did == "did:plc:u"
        assert doc.item_uri == item_uri
        assert doc.event == "interactionLike"
        assert doc.heavy_ranker_score is None
        assert doc.author_did is None
        assert doc.contains_images is None
        assert doc.contains_video is None
        posthog.capture.assert_called_once()
        properties = posthog.capture.call_args.kwargs["properties"]
        assert properties.get("item_uri") == item_uri
        assert properties["heavy_ranker_score"] is None
        assert properties["author_did"] is None
        assert properties["contains_images"] is None
        assert properties["contains_video"] is None

    @pytest.mark.asyncio
    async def test_drops_forged_token(self):
        from app.routers.xrpc import Interaction, _record_interactions

        ix = Interaction(
            item="at://post/1",
            event="app.bsky.feed.defs#interactionLike",
            feed_context="forged.token",
        )
        db = MagicMock()
        with patch("app.routers.xrpc.record_interactions", new_callable=AsyncMock) as rec:
            await _record_interactions(db, [ix])

        rec.assert_not_called()

    @pytest.mark.asyncio
    async def test_drops_missing_token(self):
        from app.routers.xrpc import Interaction, _record_interactions

        ix = Interaction(item="at://post/1", event="app.bsky.feed.defs#interactionLike")
        db = MagicMock()
        with patch("app.routers.xrpc.record_interactions", new_callable=AsyncMock) as rec:
            await _record_interactions(db, [ix])

        rec.assert_not_called()

    @pytest.mark.asyncio
    async def test_records_only_valid_interactions_in_mixed_batch(self):
        from app.routers.xrpc import Interaction, _record_interactions

        like = "app.bsky.feed.defs#interactionLike"
        repost = "app.bsky.feed.defs#interactionRepost"
        less = "app.bsky.feed.defs#requestLess"
        interactions = [
            Interaction(item="at://post/1", event=like, feed_context=_make_token()),
            Interaction(item="at://post/2", event=repost, feed_context="bad"),
            Interaction(item="at://post/3", event=less, feed_context=_make_token()),
        ]
        db = MagicMock()
        with patch("app.routers.xrpc.record_interactions", new_callable=AsyncMock) as rec:
            await _record_interactions(db, interactions)

        # The valid two, in one write.
        rec.assert_awaited_once()
        assert rec.await_args is not None
        assert [doc.item_uri for doc in rec.await_args.args[1]] == ["at://post/1", "at://post/3"]

    @pytest.mark.asyncio
    async def test_request_less_groups_users_and_keeps_latest_receipt_time(self):
        from ..documents import InteractionDocument

        now = datetime(2026, 10, 26, tzinfo=UTC)
        receipt_times = iter([
            now + timedelta(seconds=3), now, now, now + timedelta(seconds=1),
        ])
        interactions = [
            xrpc.Interaction(item=uri, event="app.bsky.feed.defs#requestLess",
                             feed_context=_make_token(did=did))
            for did, uri in [
                ("did:plc:first", "at://post/1"),
                ("did:plc:first", "at://post/2"),
                ("did:plc:second", "at://post/3"),
                ("did:plc:first", "at://post/1"),
            ]
        ]
        service = MagicMock(record=AsyncMock())
        with (
            patch("app.routers.xrpc.get_request_less_history_service", return_value=service),
            patch("app.routers.xrpc.InteractionDocument", side_effect=lambda **fields:
                  InteractionDocument(**fields, created_at=next(receipt_times))),
            patch("app.routers.xrpc.record_interactions", new_callable=AsyncMock) as raw,
            patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=None),
        ):
            await xrpc._record_interactions(MagicMock(), interactions)

        raw.assert_awaited_once()
        assert raw.await_args is not None
        assert [doc.item_uri for doc in raw.await_args.args[1]] == [ix.item for ix in interactions]
        assert service.record.await_count == 2
        service.record.assert_any_await("did:plc:first", {
            "at://post/1": now + timedelta(seconds=3), "at://post/2": now,
        })
        service.record.assert_any_await("did:plc:second", {"at://post/3": now})

    @pytest.mark.asyncio
    async def test_request_less_persists_through_real_history_service(self, monkeypatch):
        from ..lib.request_less_history import HISTORY_COLLECTION, RequestLessHistoryService

        db = MagicMock()
        ref = db.collection.return_value.document.return_value
        ref.get = AsyncMock(return_value=MagicMock(exists=False))
        transaction = MagicMock()
        service = RequestLessHistoryService(db, object())

        async def run_transaction(body):
            return await body(transaction)

        monkeypatch.setattr(service, "_run_transaction", run_transaction)
        schedule = MagicMock()
        monkeypatch.setattr(service, "_start_hydration", schedule)
        interaction = xrpc.Interaction(
            item="at://post/less",
            event="requestLess",
            feed_context=_make_token(did="did:plc:feedback-user"),
        )
        with (
            patch("app.routers.xrpc.get_request_less_history_service", return_value=service),
            patch("app.routers.xrpc.record_interactions", new_callable=AsyncMock) as raw,
            patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=None),
        ):
            await xrpc._record_interactions(db, [interaction])

        db.collection.assert_called_once_with(HISTORY_COLLECTION)
        transaction.set.assert_called_once()
        stored = transaction.set.call_args.args[1]
        assert stored["user_did"] == "did:plc:feedback-user"
        assert len(stored["items"]) == 1
        assert stored["items"][0]["at_uri"] == "at://post/less"
        raw.assert_awaited_once()
        assert raw.await_args is not None
        (doc,) = raw.await_args.args[1]
        assert stored["items"][0]["received_at"] == doc.created_at
        assert stored["items"][0]["attempt_count"] == 0
        schedule.assert_called_once_with("did:plc:feedback-user")

    @pytest.mark.asyncio
    async def test_mixed_interactions_continue_after_request_less_shutdown(self, monkeypatch):
        from ..lib.request_less_history import RequestLessHistoryService

        monkeypatch.setattr(xrpc, "_background_tasks", set())
        db = MagicMock()
        service = RequestLessHistoryService(db, object())
        history_write = AsyncMock()
        monkeypatch.setattr(service, "_run_transaction", history_write)
        started = asyncio.Event()
        release = asyncio.Event()

        async def get_user(*_args):
            # Pause before history recording so shutdown can close admission
            # while the interaction task still has work to finish.
            started.set()
            await release.wait()

        interactions = [
            xrpc.Interaction(item="at://post/less", event="requestLess",
                             feed_context=_make_token()),
            xrpc.Interaction(item="at://post/seen", event="interactionSeen",
                             feed_context=_make_token()),
        ]
        with (
            # Keep a reference to the closing service to exercise its admission guard.
            patch("app.routers.xrpc.get_request_less_history_service", return_value=service),
            patch("app.routers.xrpc.record_interactions", new_callable=AsyncMock) as raw,
            patch("app.routers.xrpc.get_user", side_effect=get_user),
            patch("app.routers.xrpc.track_interaction") as analytics,
            patch("app.routers.xrpc.record_seen_posts", new_callable=AsyncMock) as seen,
            patch("app.routers.xrpc.record_user_post_seen", return_value=False),
        ):
            task = xrpc._spawn_background(xrpc._record_interactions(db, interactions))
            try:
                await asyncio.wait_for(started.wait(), timeout=1)
                await xrpc.drain_background_tasks(timeout=0.01)
                assert not task.done()
                await service.drain()
            finally:
                release.set()
                await asyncio.wait_for(task, timeout=1)

        history_write.assert_not_awaited()
        db.collection.assert_not_called()
        raw.assert_awaited_once()
        assert raw.await_args is not None
        assert [doc.item_uri for doc in raw.await_args.args[1]] == [ix.item for ix in interactions]
        assert analytics.call_count == 2
        seen.assert_awaited_once_with(
            db, "did:plc:interactor", ["at://post/seen"], load_test=False
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("case", [
        "missing_item", "empty_item", "load_test", "forged_token", "missing_token", "like",
    ])
    async def test_request_less_ignores_ineligible_interactions(self, case):
        item = None if case == "missing_item" else "" if case == "empty_item" else "at://post/1"
        token = _make_token(lt=case == "load_test")
        if case == "forged_token":
            token = "forged.token"
        elif case == "missing_token":
            token = None
        interaction = xrpc.Interaction(
            item=item,
            event="interactionLike" if case == "like" else "requestLess",
            feed_context=token,
        )
        service = MagicMock(record=AsyncMock())
        with (
            patch("app.routers.xrpc.get_request_less_history_service", return_value=service),
            patch("app.routers.xrpc.record_interactions", new_callable=AsyncMock),
            patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=None),
        ):
            await xrpc._record_interactions(MagicMock(), [interaction])

        service.record.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_request_less_survives_raw_failure_and_continues_after_history_failure(self):
        service = MagicMock(record=AsyncMock(side_effect=[RuntimeError("write failed"), None]))
        interactions = [
            xrpc.Interaction(item="at://post/1", event="requestLess",
                             feed_context=_make_token(did=did))
            for did in ("did:plc:first", "did:plc:second")
        ]
        with (
            patch("app.routers.xrpc.get_request_less_history_service", return_value=service),
            patch("app.routers.xrpc.record_interactions", new_callable=AsyncMock,
                  side_effect=RuntimeError("raw write failed")) as raw,
            patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=None),
        ):
            await xrpc._record_interactions(MagicMock(), interactions)

        raw.assert_awaited_once()
        assert raw.await_args is not None
        assert [doc.user_did for doc in raw.await_args.args[1]] == [
            "did:plc:first", "did:plc:second",
        ]
        assert [call.args[0] for call in service.record.await_args_list] == [
            "did:plc:first", "did:plc:second",
        ]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("newly_pinned", [False, True])
    async def test_seen_event_records_seen_posts(self, newly_pinned):
        from app.routers.xrpc import Interaction, _record_interactions

        seen = "app.bsky.feed.defs#interactionSeen"
        interactions = [
            Interaction(item="at://post/1", event=seen, feed_context=_make_token(did="did:plc:u")),
            Interaction(item="at://post/2", event=seen, feed_context=_make_token(did="did:plc:u")),
        ]
        db = MagicMock()
        with (
            patch("app.routers.xrpc.record_interactions", new_callable=AsyncMock),
            patch("app.routers.xrpc.record_seen_posts", new_callable=AsyncMock) as seen_rec,
            patch("app.routers.xrpc.record_user_post_seen", return_value=newly_pinned) as classify,
            patch("app.routers.xrpc.record_feed_settings_state") as track,
        ):
            await _record_interactions(db, interactions)

        seen_rec.assert_called_once_with(
            db, "did:plc:u", ["at://post/1", "at://post/2"], load_test=False
        )
        classify.assert_awaited_once_with(db, "did:plc:u")
        if newly_pinned:
            track.assert_awaited_once_with(db, "did:plc:u")
        else:
            track.assert_not_called()

    @pytest.mark.asyncio
    async def test_interaction_and_seen_post_writes_run_together(self):
        """A report's writes overlap rather than queueing one after another."""
        from app.routers.xrpc import Interaction, _record_interactions

        seen = "app.bsky.feed.defs#interactionSeen"
        interactions = [
            Interaction(item="at://post/1", event=seen, feed_context=_make_token(did="did:plc:a")),
            Interaction(item="at://post/2", event=seen, feed_context=_make_token(did="did:plc:b")),
        ]
        started: set[str] = set()
        finished: set[str] = set()
        all_started = asyncio.Event()

        async def write(name: str) -> None:
            started.add(name)
            if len(started) == 3:
                all_started.set()
            # Each write finishes only once every write has begun: run one
            # after another, the first times out (and is logged, not raised).
            await asyncio.wait_for(all_started.wait(), timeout=1)
            finished.add(name)

        async def record_interactions(db, docs) -> None:
            await write("interactions")

        async def record_seen_posts(db, did, uris, *, load_test) -> None:
            await write(did)

        with (
            patch("app.routers.xrpc.record_interactions", side_effect=record_interactions),
            patch("app.routers.xrpc.record_seen_posts", side_effect=record_seen_posts),
            patch("app.routers.xrpc.record_user_post_seen", new_callable=AsyncMock),
        ):
            await _record_interactions(MagicMock(), interactions)

        assert finished == {"interactions", "did:plc:a", "did:plc:b"}

    @pytest.mark.asyncio
    @pytest.mark.parametrize("failing", ["interactions", "seen_posts"])
    async def test_a_failed_write_is_logged_and_the_other_still_happens(self, failing, caplog):
        from app.routers.xrpc import Interaction, _record_interactions

        seen = "app.bsky.feed.defs#interactionSeen"
        ix = Interaction(item="at://post/1", event=seen, feed_context=_make_token(did="did:plc:u"))
        failure = RuntimeError("firestore unavailable")
        with (
            patch(
                "app.routers.xrpc.record_interactions",
                new_callable=AsyncMock,
                side_effect=failure if failing == "interactions" else None,
            ) as rec,
            patch(
                "app.routers.xrpc.record_seen_posts",
                new_callable=AsyncMock,
                side_effect=failure if failing == "seen_posts" else None,
            ) as seen_rec,
            patch("app.routers.xrpc.record_user_post_seen", new_callable=AsyncMock) as classify,
            caplog.at_level(logging.ERROR, logger="app.routers.xrpc"),
        ):
            await _record_interactions(MagicMock(), [ix])

        rec.assert_awaited_once()
        seen_rec.assert_awaited_once()
        # Later bookkeeping still runs.
        classify.assert_awaited_once()
        expected = (
            "Failed to record 1 interaction(s) for 1 user(s)"
            if failing == "interactions"
            else "Failed to record seen posts for user 'did:plc:u'"
        )
        assert [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR] == [expected]

    @pytest.mark.asyncio
    async def test_non_seen_events_do_not_record_seen_posts(self):
        from app.routers.xrpc import Interaction, _record_interactions

        like = "app.bsky.feed.defs#interactionLike"
        ix = Interaction(item="at://post/1", event=like, feed_context=_make_token())
        db = MagicMock()
        with (
            patch("app.routers.xrpc.record_interactions", new_callable=AsyncMock),
            patch("app.routers.xrpc.record_seen_posts", new_callable=AsyncMock) as seen_rec,
        ):
            await _record_interactions(db, [ix])

        seen_rec.assert_not_called()

    @pytest.mark.asyncio
    async def test_seen_not_denormalized_when_feed_disables_it(self, monkeypatch):
        """A feed with exclude_seen_posts off still stores the interaction but
        does not denormalize seen posts onto the user record."""
        from app.feeds import FEEDS
        from app.routers.xrpc import Interaction, _record_interactions

        monkeypatch.setattr(FEEDS["your-feed"], "exclude_seen_posts", False)
        seen = "app.bsky.feed.defs#interactionSeen"
        ix = Interaction(
            item="at://post/1",
            event=seen,
            feed_context=_make_token(feed="your-feed"),
        )
        db = MagicMock()
        with (
            patch("app.routers.xrpc.record_interactions", new_callable=AsyncMock) as rec,
            patch("app.routers.xrpc.record_seen_posts", new_callable=AsyncMock) as seen_rec,
            patch("app.routers.xrpc.record_user_post_seen", new_callable=AsyncMock) as classify,
        ):
            await _record_interactions(db, [ix])

        rec.assert_called_once()  # raw interaction is still stored
        seen_rec.assert_not_called()  # but not denormalized
        classify.assert_awaited_once_with(db, "did:plc:interactor")

    @pytest.mark.asyncio
    async def test_seen_recorded_for_slate_feed(self):
        """A token for a feed outside FEEDS came from the slate API, which always
        excludes seen posts, so seen posts are denormalized for it."""
        from app.routers.xrpc import Interaction, _record_interactions

        seen = "app.bsky.feed.defs#interactionSeen"
        ix = Interaction(
            item="at://post/1", event=seen, feed_context=_make_token(feed="partner-feed")
        )
        db = MagicMock()
        with (
            patch("app.routers.xrpc.record_interactions", new_callable=AsyncMock),
            patch("app.routers.xrpc.record_seen_posts", new_callable=AsyncMock) as seen_rec,
            patch("app.routers.xrpc.record_user_post_seen", new_callable=AsyncMock),
        ):
            await _record_interactions(db, [ix])

        seen_rec.assert_called_once_with(db, "did:plc:interactor", ["at://post/1"], load_test=False)

    @pytest.mark.asyncio
    async def test_load_test_interaction_is_tagged_and_skips_analytics(self):
        """An lt=True token tags the stored doc and never reaches PostHog."""
        from app.routers.xrpc import Interaction, _record_interactions

        like = "app.bsky.feed.defs#interactionLike"
        ix = Interaction(item="at://post/1", event=like, feed_context=_make_token(lt=True))
        db = MagicMock()
        with (
            patch("app.routers.xrpc.record_interactions", new_callable=AsyncMock) as rec,
            patch("app.routers.xrpc.get_posthog_client", return_value=MagicMock()),
            patch("app.routers.xrpc.track_interaction") as track,
        ):
            await _record_interactions(db, [ix])

        rec.assert_awaited_once()
        assert rec.await_args is not None
        assert [doc.load_test for doc in rec.await_args.args[1]] == [True]
        track.assert_not_called()

    @pytest.mark.asyncio
    async def test_interaction_carries_the_handle_from_firestore(self):
        """The handle already stored by upsert_user is attached to the event,
        so interactions identify the user the same way feedLoaded does."""
        from app.routers.xrpc import Interaction, _record_interactions

        like = "app.bsky.feed.defs#interactionLike"
        ix = Interaction(item="at://post/1", event=like, feed_context=_make_token())
        db = MagicMock()
        user = MagicMock()
        user.username = "alice.bsky.app"
        with (
            patch("app.routers.xrpc.record_interactions", new_callable=AsyncMock),
            patch("app.routers.xrpc.get_posthog_client", return_value=MagicMock()),
            patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=user),
            patch("app.routers.xrpc.track_interaction") as track,
        ):
            await _record_interactions(db, [ix])

        track.assert_called_once()
        assert track.call_args.kwargs["username"] == "alice.bsky.app"

    @pytest.mark.asyncio
    async def test_interaction_handle_is_looked_up_once_per_user(self):
        """A batch of interactions from one user costs a single Firestore read —
        this runs per sendInteractions call, so it must not scale with batch size."""
        from app.routers.xrpc import Interaction, _record_interactions

        like = "app.bsky.feed.defs#interactionLike"
        interactions = [
            Interaction(item=f"at://post/{i}", event=like, feed_context=_make_token())
            for i in range(4)
        ]
        db = MagicMock()
        user = MagicMock()
        user.username = "alice.bsky.app"
        with (
            patch("app.routers.xrpc.record_interactions", new_callable=AsyncMock),
            patch("app.routers.xrpc.get_posthog_client", return_value=MagicMock()),
            patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=user) as get_u,
            patch("app.routers.xrpc.track_interaction") as track,
        ):
            await _record_interactions(db, interactions)

        assert get_u.await_count == 1
        assert track.call_count == 4

    @pytest.mark.asyncio
    async def test_interaction_is_still_tracked_when_the_handle_lookup_fails(self):
        """Identity enrichment is best-effort: losing the handle must not also
        lose the behavioural event."""
        from app.routers.xrpc import Interaction, _record_interactions

        like = "app.bsky.feed.defs#interactionLike"
        ix = Interaction(item="at://post/1", event=like, feed_context=_make_token())
        db = MagicMock()
        with (
            patch("app.routers.xrpc.record_interactions", new_callable=AsyncMock),
            patch("app.routers.xrpc.get_posthog_client", return_value=MagicMock()),
            patch(
                "app.routers.xrpc.get_user",
                new_callable=AsyncMock,
                side_effect=RuntimeError("firestore down"),
            ),
            patch("app.routers.xrpc.track_interaction") as track,
        ):
            await _record_interactions(db, [ix])

        track.assert_called_once()
        assert track.call_args.kwargs["username"] is None

    @pytest.mark.asyncio
    async def test_interaction_handle_is_none_for_an_unknown_user(self):
        from app.routers.xrpc import Interaction, _record_interactions

        like = "app.bsky.feed.defs#interactionLike"
        ix = Interaction(item="at://post/1", event=like, feed_context=_make_token())
        db = MagicMock()
        with (
            patch("app.routers.xrpc.record_interactions", new_callable=AsyncMock),
            patch("app.routers.xrpc.get_posthog_client", return_value=MagicMock()),
            patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=None),
            patch("app.routers.xrpc.track_interaction") as track,
        ):
            await _record_interactions(db, [ix])

        track.assert_called_once()
        assert track.call_args.kwargs["username"] is None

    @pytest.mark.asyncio
    async def test_load_test_interaction_skips_the_handle_lookup(self):
        """Load-test traffic never reaches PostHog, so it shouldn't pay for a
        Firestore read it has no use for."""
        from app.routers.xrpc import Interaction, _record_interactions

        like = "app.bsky.feed.defs#interactionLike"
        ix = Interaction(item="at://post/1", event=like, feed_context=_make_token(lt=True))
        db = MagicMock()
        with (
            patch("app.routers.xrpc.record_interactions", new_callable=AsyncMock),
            patch("app.routers.xrpc.get_posthog_client", return_value=MagicMock()),
            patch("app.routers.xrpc.get_user", new_callable=AsyncMock) as get_u,
            patch("app.routers.xrpc.track_interaction") as track,
        ):
            await _record_interactions(db, [ix])

        get_u.assert_not_awaited()
        track.assert_not_called()

    @pytest.mark.asyncio
    async def test_load_test_seen_recorded_to_separate_bucket(self, monkeypatch):
        """Load-test 'seen' events are recorded, but into the user's load-test
        bucket (load_test=True), never mixed with their real seen posts.

        A mixed batch produces two record_seen_posts calls — real and load-test —
        each routed by the feedContext lt claim.
        """
        from app.feeds import FEEDS
        from app.routers.xrpc import Interaction, _record_interactions

        monkeypatch.setattr(FEEDS["your-feed"], "exclude_seen_posts", True)
        seen = "app.bsky.feed.defs#interactionSeen"
        interactions = [
            Interaction(
                item="at://post/lt",
                event=seen,
                feed_context=_make_token(did="did:plc:u", feed="your-feed", lt=True),
            ),
            Interaction(
                item="at://post/real",
                event=seen,
                feed_context=_make_token(did="did:plc:u", feed="your-feed", lt=False),
            ),
        ]
        db = MagicMock()
        with (
            patch("app.routers.xrpc.record_interactions", new_callable=AsyncMock),
            patch("app.routers.xrpc.record_seen_posts", new_callable=AsyncMock) as seen_rec,
            patch("app.routers.xrpc.record_user_post_seen", new_callable=AsyncMock) as classify,
        ):
            await _record_interactions(db, interactions)

        seen_rec.assert_any_call(db, "did:plc:u", ["at://post/real"], load_test=False)
        seen_rec.assert_any_call(db, "did:plc:u", ["at://post/lt"], load_test=True)
        assert seen_rec.await_count == 2
        classify.assert_awaited_once_with(db, "did:plc:u")


# ---------------------------------------------------------------------------
# Feed debug capture
# ---------------------------------------------------------------------------


class TestFeedDebugCapture:
    """getFeedSkeleton always writes a lightweight snapshot; full debug is gated on debug_feeds."""

    @pytest.fixture(autouse=True)
    def _mock_auth_and_session(self):
        with (
            patch(
                "app.routers.xrpc.verify_auth_header",
                new_callable=AsyncMock,
                return_value="did:plc:testuser",
            ),
            patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock),
            patch("app.routers.xrpc.upsert_feed_activity", new_callable=AsyncMock),
        ):
            yield

    def _patch_generators(self, candidates):
        return _patch_unranked_your_feed_generators(candidates)

    def _user_doc(self, debug_feeds):
        from ..documents import UserDocument

        return UserDocument(
            user_did="did:plc:testuser", username=TEST_USERNAME, debug_feeds=debug_feeds
        )

    @staticmethod
    async def _drain(coros):
        for coro in coros:
            await coro

    @pytest.mark.asyncio
    async def test_empty_snapshot_is_written_to_firestore(self):
        from ..routers.xrpc import _write_feed_snapshot_background

        snapshot = MagicMock(items=[], feed_name="your-feed", generator_diagnostics=[])
        with patch(
            "app.routers.xrpc.merge_feed_snapshot", new_callable=AsyncMock, return_value=False
        ) as merge:
            await _write_feed_snapshot_background(
                MagicMock(), "did:plc:testuser", "r1", snapshot, limit=30
            )

        merge.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_truncated_snapshot_records_metric(self, caplog):
        from ..routers.xrpc import _write_feed_snapshot_background

        snapshot = MagicMock(items=["at://a"], feed_name="your-feed")
        collector = MagicMock()
        with (
            patch(
                "app.routers.xrpc.merge_feed_snapshot", new_callable=AsyncMock, return_value=True
            ),
            patch("app.routers.xrpc.get_metric_collector", return_value=collector),
        ):
            await _write_feed_snapshot_background(
                MagicMock(), "did:plc:testuser", "r1", snapshot, limit=30
            )

        collector.record.assert_any_call("feed.snapshot.truncated_count", 1, feed_name="your-feed")
        assert "reached item limit" in caplog.text

    @pytest.mark.asyncio
    async def test_posts_returned_count_metric_emitted(self):
        from ..routers.xrpc import _write_feed_snapshot_background

        snapshot = MagicMock(items=["at://a", "at://b", "at://c"], feed_name="your-feed")
        collector = MagicMock()
        with (
            patch(
                "app.routers.xrpc.merge_feed_snapshot", new_callable=AsyncMock, return_value=False
            ),
            patch("app.routers.xrpc.get_metric_collector", return_value=collector),
        ):
            await _write_feed_snapshot_background(
                MagicMock(), "did:plc:testuser", "r1", snapshot, limit=30
            )

        collector.record.assert_any_call(
            "feed.snapshot.posts_returned_count", 3, feed_name="your-feed"
        )

    @pytest.mark.asyncio
    async def test_posts_requested_count_metric_emitted(self):
        from ..routers.xrpc import _write_feed_snapshot_background

        snapshot = MagicMock(items=["at://a", "at://b", "at://c"], feed_name="your-feed")
        collector = MagicMock()
        with (
            patch(
                "app.routers.xrpc.merge_feed_snapshot", new_callable=AsyncMock, return_value=False
            ),
            patch("app.routers.xrpc.get_metric_collector", return_value=collector),
        ):
            await _write_feed_snapshot_background(
                MagicMock(), "did:plc:testuser", "r1", snapshot, limit=30
            )

        collector.record.assert_any_call(
            "feed.snapshot.posts_requested_count", 30, feed_name="your-feed"
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("requested_count", "returned_count", "injected_post_count", "expected_ratio"),
        [
            (30, 3, 0, 0.1),
            (30, 29, 1, 1.0),
            (30, 28, 2, 1.0),
            (30, 14, 2, 0.5),
            (30, 0, 1, 0.0),
            (1, 0, 1, 1.0),
        ],
    )
    async def test_posts_fulfilled_ratio_metric_emitted(
        self, requested_count, returned_count, injected_post_count, expected_ratio
    ):
        from ..routers.xrpc import _write_feed_snapshot_background

        snapshot = MagicMock(
            items=[f"at://post/{index}" for index in range(returned_count)],
            feed_name="your-feed",
        )
        collector = MagicMock()
        with (
            patch(
                "app.routers.xrpc.merge_feed_snapshot", new_callable=AsyncMock, return_value=False
            ) as merge,
            patch("app.routers.xrpc.get_metric_collector", return_value=collector),
        ):
            await _write_feed_snapshot_background(
                MagicMock(),
                "did:plc:testuser",
                "r1",
                snapshot,
                limit=requested_count,
                injected_post_count=injected_post_count,
            )

        merge.assert_awaited_once()
        collector.record.assert_any_call(
            "feed.snapshot.posts_fulfilled_ratio", expected_ratio, feed_name="your-feed"
        )
        collector.record.assert_any_call(
            "feed.snapshot.posts_requested_count", requested_count, feed_name="your-feed"
        )
        collector.record.assert_any_call(
            "feed.snapshot.posts_returned_count", returned_count, feed_name="your-feed"
        )

    @pytest.mark.asyncio
    async def test_posts_fulfilled_ratio_is_zero_on_empty_snapshot(self):
        from ..routers.xrpc import _write_feed_snapshot_background

        snapshot = MagicMock(items=[], feed_name="your-feed", generator_diagnostics=[])
        collector = MagicMock()
        with (
            patch(
                "app.routers.xrpc.merge_feed_snapshot", new_callable=AsyncMock, return_value=False
            ),
            patch("app.routers.xrpc.get_metric_collector", return_value=collector),
        ):
            await _write_feed_snapshot_background(
                MagicMock(), "did:plc:testuser", "r1", snapshot, limit=30
            )

        collector.record.assert_any_call(
            "feed.snapshot.posts_fulfilled_ratio", 0.0, feed_name="your-feed"
        )
        collector.record.assert_any_call(
            "feed.snapshot.posts_returned_count", 0, feed_name="your-feed"
        )
        collector.record.assert_any_call(
            "feed.snapshot.posts_requested_count", 30, feed_name="your-feed"
        )

    def test_snapshot_written_for_full_feed_without_debug(self):
        """Full feed snapshots are written regardless of debug flag."""
        with (
            self._patch_generators(_make_candidates("p", 3)),
            patch(
                "app.routers.xrpc.get_user",
                new_callable=AsyncMock,
                return_value=self._user_doc(False),
            ),
            patch(
                "app.routers.xrpc.merge_feed_snapshot", new_callable=AsyncMock, return_value=False
            ) as mock_snapshot,
            patch("app.routers.xrpc.write_feed_debug", new_callable=AsyncMock) as mock_debug,
        ):
            resp = client.get("/xrpc/app.bsky.feed.getFeedSkeleton", params={"feed": FEED_URI})
            assert resp.status_code == 200

        mock_snapshot.assert_awaited_once()
        mock_debug.assert_not_awaited()

    def test_snapshot_contains_only_posts_returned_on_initial_page(self):
        candidates = _make_candidates("p", 15)
        with (
            self._patch_generators(candidates),
            patch(
                "app.routers.xrpc.get_user",
                new_callable=AsyncMock,
                return_value=self._user_doc(False),
            ),
            patch(
                "app.routers.xrpc.merge_feed_snapshot", new_callable=AsyncMock, return_value=False
            ) as mock_snapshot,
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 9},
            )

        returned = [item["post"] for item in response.json()["feed"]]
        assert mock_snapshot.await_args is not None
        snapshot = mock_snapshot.await_args.args[3]
        assert snapshot.items == returned
        assert snapshot.items == [f"at://p/{index}" for index in range(9)]
        assert [meta.at_uri for meta in snapshot.items_meta] == snapshot.items
        assert snapshot.expires_at - snapshot.generated_at == timedelta(hours=24)

    def test_full_debug_record_when_enabled(self):
        """Full debug record written in background when debug_feeds is on."""
        spawned: list = []
        with (
            self._patch_generators(_make_candidates("p", 3)),
            patch(
                "app.routers.xrpc.get_user",
                new_callable=AsyncMock,
                return_value=self._user_doc(True),
            ),
            patch(
                "app.routers.xrpc._spawn_background", side_effect=lambda coro: spawned.append(coro)
            ),
            patch(
                "app.routers.xrpc.merge_feed_snapshot", new_callable=AsyncMock, return_value=False
            ) as mock_snapshot,
            patch("app.routers.xrpc.write_feed_debug", new_callable=AsyncMock) as mock_debug,
        ):
            resp = client.get("/xrpc/app.bsky.feed.getFeedSkeleton", params={"feed": FEED_URI})
            assert resp.status_code == 200
            asyncio.run(self._drain(spawned))

        mock_snapshot.assert_awaited_once()
        mock_debug.assert_awaited_once()
        doc = mock_debug.call_args[0][1]
        assert doc.user_did == "did:plc:testuser"
        assert doc.feed_name == FEED_RKEY
        assert doc.final_order == ["at://p/0", "at://p/1", "at://p/2"]
        assert any(r.generator_name == "two_tower" for r in doc.generator_outputs)

    def test_flag_read_failure_is_non_fatal(self, caplog):
        """Snapshot still written even when user lookup fails."""
        with (
            self._patch_generators(_make_candidates("p", 2)),
            patch(
                "app.routers.xrpc.get_user",
                new_callable=AsyncMock,
                side_effect=RuntimeError("boom"),
            ),
            patch(
                "app.routers.xrpc.merge_feed_snapshot", new_callable=AsyncMock, return_value=False
            ) as mock_snapshot,
            patch("app.routers.xrpc.write_feed_debug", new_callable=AsyncMock) as mock_debug,
        ):
            resp = client.get("/xrpc/app.bsky.feed.getFeedSkeleton", params={"feed": FEED_URI})
            assert resp.status_code == 200

        mock_snapshot.assert_awaited_once()
        mock_debug.assert_not_awaited()


# ---------------------------------------------------------------------------
# Probe bypass (Cloud Scheduler)
# ---------------------------------------------------------------------------


class TestGetFeedSkeletonProbe:
    """Cloud Scheduler hits the endpoint without AT Protocol auth.

    When GE_PROBE_SECRET is set and the request carries the matching
    X-Probe-Secret header, auth is bypassed and a synthetic DID is used.
    """

    PROBE_SECRET = "test-probe-secret-xyz"

    @pytest.fixture(autouse=True)
    def _set_probe_secret(self, monkeypatch):
        monkeypatch.setenv("GE_PROBE_SECRET", self.PROBE_SECRET)

    @pytest.fixture(autouse=True)
    def _no_at_proto_auth(self):
        """Simulate requests with no AT Protocol Bearer token."""
        with patch(
            "app.routers.xrpc.verify_auth_header", new_callable=AsyncMock, return_value=None
        ):
            yield

    @pytest.fixture(autouse=True)
    def _mock_firestore(self):
        with (
            patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock),
            patch("app.routers.xrpc.upsert_feed_activity", new_callable=AsyncMock),
        ):
            yield

    def test_correct_probe_secret_returns_200(self):
        """Matching X-Probe-Secret bypasses 401 and returns a feed."""
        with _patch_unranked_your_feed_generators(_make_candidates("p", 3)):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
                headers={"X-Probe-Secret": self.PROBE_SECRET},
            )
        assert resp.status_code == 200

    def test_probe_does_not_write_observability_snapshot(self):
        with (
            _patch_unranked_your_feed_generators(_make_candidates("p", 3)),
            patch(
                "app.routers.xrpc.merge_feed_snapshot",
                new_callable=AsyncMock,
            ) as snapshot_write,
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
                headers={"X-Probe-Secret": self.PROBE_SECRET},
            )

        assert resp.status_code == 200
        snapshot_write.assert_not_awaited()

    def test_wrong_probe_secret_returns_401(self):
        """Wrong X-Probe-Secret still 401s (no bypass)."""
        resp = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": FEED_URI},
            headers={"X-Probe-Secret": "wrong-secret"},
        )
        assert resp.status_code == 401

    def test_missing_probe_header_returns_401(self):
        """No header at all still 401s."""
        resp = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": FEED_URI},
        )
        assert resp.status_code == 401

    def test_probe_secret_env_unset_ignores_header(self, monkeypatch):
        """When GE_PROBE_SECRET is not configured, any header value is ignored."""
        monkeypatch.delenv("GE_PROBE_SECRET", raising=False)
        resp = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": FEED_URI},
            headers={"X-Probe-Secret": self.PROBE_SECRET},
        )
        assert resp.status_code == 401


class TestLoadTestSession:
    """Simulated load-test traffic (load_test_did).

    Unlike the probe, a load-test request is treated as a real session
    downstream (writes snapshots and user records) so the cold-start path is
    exercised — but every record is tagged as test data and analytics are
    skipped. Enabled by GE_LOAD_TEST_SECRET, which — unlike the dev session — is
    allowed in deployed environments.
    """

    LT_SECRET = "test-load-test-secret-abc"
    LT_DID = "did:plc:loadtestuser"

    def _headers(self, secret: str | None = None, did: str | None = None) -> dict[str, str]:
        return {
            "X-Load-Test-Secret": secret if secret is not None else self.LT_SECRET,
            "X-Load-Test-DID": did if did is not None else self.LT_DID,
        }

    @pytest.fixture(autouse=True)
    def _set_secret(self, monkeypatch):
        monkeypatch.setenv("GE_LOAD_TEST_SECRET", self.LT_SECRET)

    @pytest.fixture(autouse=True)
    def _no_at_proto_auth(self):
        with patch(
            "app.routers.xrpc.verify_auth_header", new_callable=AsyncMock, return_value=None
        ):
            yield

    @pytest.fixture(autouse=True)
    def _mock_firestore(self):
        with (
            patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock),
            patch("app.routers.xrpc.upsert_feed_activity", new_callable=AsyncMock),
        ):
            yield

    # --- load_test_did header parsing (unit) ------------------------------

    def _request(self, headers: dict[str, str]):
        request = MagicMock()
        request.headers = headers
        return request

    def test_helper_disabled_without_secret(self, monkeypatch):
        from ..routers.xrpc import load_test_did

        monkeypatch.delenv("GE_LOAD_TEST_SECRET", raising=False)
        assert load_test_did(self._request(self._headers())) is None

    def test_helper_returns_did_on_match(self):
        from ..routers.xrpc import load_test_did

        assert load_test_did(self._request(self._headers())) == self.LT_DID

    def test_helper_rejects_non_plc_did(self):
        from fastapi import HTTPException

        from ..routers.xrpc import load_test_did

        with pytest.raises(HTTPException) as excinfo:
            load_test_did(self._request(self._headers(did="alice.bsky.social")))
        assert excinfo.value.status_code == 400

    # --- endpoint behavior ------------------------------------------------

    def test_correct_secret_returns_200(self):
        with _patch_unranked_your_feed_generators(_make_candidates("p", 3)):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
                headers=self._headers(),
            )
        assert resp.status_code == 200

    def test_wrong_secret_returns_401(self):
        resp = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": FEED_URI},
            headers=self._headers(secret="nope"),
        )
        assert resp.status_code == 401

    def test_env_unset_ignores_header(self, monkeypatch):
        monkeypatch.delenv("GE_LOAD_TEST_SECRET", raising=False)
        resp = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": FEED_URI},
            headers=self._headers(),
        )
        assert resp.status_code == 401

    def test_writes_then_deletes_observability_snapshot(self):
        """Load test performs the snapshot write (contrast with the probe, which
        skips it) but deletes it immediately so it never reaches the user-facing
        transparency feed."""
        with (
            _patch_unranked_your_feed_generators(_make_candidates("p", 3)),
            patch("app.routers.xrpc.merge_feed_snapshot", new_callable=AsyncMock) as snapshot_write,
            patch("app.routers.xrpc.delete_feed_snapshot", new_callable=AsyncMock) as snapshot_del,
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
                headers=self._headers(),
            )
        assert resp.status_code == 200
        snapshot_write.assert_awaited()
        assert snapshot_write.await_args is not None
        assert snapshot_write.await_args.kwargs["enforce_document_cap"] is False
        snapshot_del.assert_awaited()

    def test_real_request_snapshot_not_deleted(self):
        """A real session's snapshot is written and kept (no delete-after)."""
        with (
            _patch_unranked_your_feed_generators(_make_candidates("p", 3)),
            patch(
                "app.routers.xrpc.verify_auth_header",
                new_callable=AsyncMock,
                return_value="did:plc:realuser",
            ),
            patch("app.routers.xrpc.merge_feed_snapshot", new_callable=AsyncMock) as snapshot_write,
            patch("app.routers.xrpc.delete_feed_snapshot", new_callable=AsyncMock) as snapshot_del,
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
            )
        assert resp.status_code == 200
        snapshot_write.assert_awaited()
        assert snapshot_write.await_args is not None
        assert snapshot_write.await_args.kwargs["enforce_document_cap"] is True
        snapshot_del.assert_not_awaited()

    def test_dedup_key_isolates_real_from_load_test(self):
        """A real and a load-test initial request for the same (did, feed, limit)
        must not share a response — otherwise the follower inherits the leader's
        lt provenance."""
        from app.routers import xrpc as xrpc_mod

        # Point both traffic classes at the same DID so only the traffic flag
        # differs in the reuse key.
        with (
            _patch_unranked_your_feed_generators(_make_candidates("p", 3)),
            patch(
                "app.routers.xrpc.verify_auth_header",
                new_callable=AsyncMock,
                return_value=self.LT_DID,
            ),
        ):
            real = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 3},
            ).json()
            lt = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 3},
                headers=self._headers(),
            ).json()

        # Completed requests release both in-flight keys immediately.
        assert xrpc_mod._initial_requests == {}
        real_ctx = decode_feed_context(real["feed"][0]["feedContext"])
        lt_ctx = decode_feed_context(lt["feed"][0]["feedContext"])
        assert real_ctx is not None and lt_ctx is not None
        assert real_ctx.lt is False
        assert lt_ctx.lt is True

    def test_feed_context_carries_lt_flag(self):
        with _patch_unranked_your_feed_generators(_make_candidates("p", 3)):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
                headers=self._headers(),
            )
        assert resp.status_code == 200
        token = resp.json()["feed"][0]["feedContext"]
        payload = decode_feed_context(token)
        assert payload is not None
        assert payload.lt is True

    def test_real_request_feed_context_lt_false(self):
        """Same feed with a real (JWT) session yields lt=False tokens."""
        with (
            _patch_unranked_your_feed_generators(_make_candidates("p", 3)),
            patch(
                "app.routers.xrpc.verify_auth_header",
                new_callable=AsyncMock,
                return_value="did:plc:realuser",
            ),
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
            )
        assert resp.status_code == 200
        payload = decode_feed_context(resp.json()["feed"][0]["feedContext"])
        assert payload is not None
        assert payload.lt is False

    def test_dev_session_outranks_load_test(self, monkeypatch):
        """Both header sets present → dev session wins, is_load_test off."""
        monkeypatch.setenv("GE_DEV_SESSION_SECRET", "dev-secret")
        with _patch_unranked_your_feed_generators(_make_candidates("p", 3)):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
                headers={
                    **self._headers(),
                    "X-Dev-Session": "dev-secret",
                    "X-Dev-Session-DID": "did:plc:devuser",
                },
            )
        assert resp.status_code == 200
        payload = decode_feed_context(resp.json()["feed"][0]["feedContext"])
        assert payload is not None
        assert payload.did == "did:plc:devuser"
        assert payload.lt is False

    @pytest.mark.asyncio
    async def test_record_session_tags_user_and_skips_analytics(self):
        """upsert_user gets is_load_test=True; feed-activity and PostHog skipped."""
        from ..routers.xrpc import _record_session

        db = AsyncMock()
        request = MagicMock()
        request.app.state.id_resolver = AsyncMock()
        did_doc = MagicMock()
        did_doc.get_handle.return_value = "lt.bsky.app"
        request.app.state.id_resolver.did.resolve = AsyncMock(return_value=did_doc)

        with (
            patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock) as upsert,
            patch("app.routers.xrpc.upsert_feed_activity", new_callable=AsyncMock) as activity,
            patch("app.routers.xrpc.get_posthog_client", return_value=MagicMock()),
            patch("app.routers.xrpc.track_session") as track,
        ):
            await _record_session(
                request, self.LT_DID, "your-feed", db, requested_limit=30, is_load_test=True
            )

        upsert.assert_awaited_once()
        assert upsert.await_args is not None
        assert upsert.await_args.kwargs.get("is_load_test") is True
        activity.assert_not_awaited()
        track.assert_not_called()

    def test_traffic_label_set_per_mode(self):
        """set_traffic is stamped with the right class for a load-test request."""
        with (
            _patch_unranked_your_feed_generators(_make_candidates("p", 3)),
            patch("app.routers.xrpc.set_traffic") as set_traffic,
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
                headers=self._headers(),
            )
        assert resp.status_code == 200
        set_traffic.assert_called_with("load_test")


# ---------------------------------------------------------------------------
# Diversity score metric
# ---------------------------------------------------------------------------


class TestDiversityScoreMetric:
    @pytest.fixture(autouse=True)
    def _mock_auth_and_session(self):
        with (
            patch(
                "app.routers.xrpc.verify_auth_header",
                new_callable=AsyncMock,
                return_value="did:plc:testuser",
            ),
            patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock),
            patch("app.routers.xrpc.upsert_feed_activity", new_callable=AsyncMock),
        ):
            yield

    def _make_candidates(self, n: int) -> list[CandidatePost]:
        return [
            CandidatePost(
                at_uri=f"at://test/{i}",
                score=1.0 - i * 0.02,
                author_did=f"did:plc:{i}",
            )
            for i in range(n)
        ]

    def test_metric_emitted_on_initial_request(self):
        """The real MMR pipeline runs; the served page's mean similarity score
        (from items_meta) is emitted for batch 0."""
        collector = FakeMetricCollector()
        set_metric_collector(cast(MetricCollector, collector))

        candidates = self._make_candidates(35)
        with _patch_unranked_your_feed_generators(candidates):
            client = TestClient(app)
            resp = client.get(
                f"/xrpc/app.bsky.feed.getFeedSkeleton?feed={FEED_URI_FROM_APPVIEW}&limit=5"
            )

        set_metric_collector(None)
        assert resp.status_code == 200
        metric_calls = [c for c in collector.calls if c[0] == "feed.mean_similarity_score"]
        assert len(metric_calls) == 1
        _, value, attrs = metric_calls[0]
        assert attrs["feed_name"] == FEED_RKEY
        assert attrs["batch"] == "0"
        # Every candidate has a distinct author and no embedding, so no pick is
        # similar to anything selected before it.
        assert value == pytest.approx(0.0)

    def test_metric_emitted_on_cursor_request_from_cache_items_meta(self):
        """A cursor page served purely from FeedCache (no pipeline call) reads
        its similarity scores from items_meta already stored on the cache
        document, requiring no extra Firestore read."""
        collector = FakeMetricCollector()
        set_metric_collector(cast(MetricCollector, collector))

        candidates = self._make_candidates(35)
        with _patch_unranked_your_feed_generators(candidates):
            client = TestClient(app)
            resp1 = client.get(
                f"/xrpc/app.bsky.feed.getFeedSkeleton?feed={FEED_URI_FROM_APPVIEW}&limit=9"
            )
            assert resp1.status_code == 200
            cursor = resp1.json().get("cursor")
            assert cursor is not None

            resp2 = client.get(
                f"/xrpc/app.bsky.feed.getFeedSkeleton?feed={FEED_URI_FROM_APPVIEW}&limit=5&cursor={cursor}"
            )

        set_metric_collector(None)
        assert resp2.status_code == 200
        metric_calls = [c for c in collector.calls if c[0] == "feed.mean_similarity_score"]
        assert len(metric_calls) == 2
        batches = {c[2]["batch"] for c in metric_calls}
        assert batches == {"0", "1"}
        batch_1_value = next(v for _, v, attrs in metric_calls if attrs["batch"] == "1")
        # Distinct authors, no embeddings — nothing on this page is similar to
        # anything selected before it.
        assert batch_1_value == pytest.approx(0.0)

    def test_metric_not_emitted_when_no_scores(self):
        """When diversification is off, no items carry diversification info,
        so no metric fires."""
        collector = FakeMetricCollector()
        set_metric_collector(cast(MetricCollector, collector))

        # Use random feed — no diversification
        candidates = [
            CandidatePost(at_uri=f"at://test/{i}", score=float(i), author_did=f"did:plc:{i}")
            for i in range(5)
        ]
        random_gen = AsyncMock()
        random_gen.generate.return_value = CandidateResult(
            generator_name="random_posts", candidates=candidates
        )
        with patch("app.lib.candidates.generate.get_generator", return_value=random_gen):
            client = TestClient(app)
            resp = client.get(f"/xrpc/app.bsky.feed.getFeedSkeleton?feed={RANDOM_FEED_URI}&limit=5")

        set_metric_collector(None)
        assert resp.status_code == 200
        metric_calls = [c for c in collector.calls if c[0] == "feed.mean_similarity_score"]
        assert len(metric_calls) == 0

    def test_metric_excludes_pinned_post_from_mean(self):
        """The pinned post is forced to the front regardless of its similarity
        score, so it must not be averaged into the mean-similarity metric,
        even when it happens to also be one of the organically-generated
        candidates (and so does carry a real similarity score)."""
        from app.routers import xrpc as xrpc_mod

        from ..lib.diversify import mmr_rerank as real_mmr_rerank
        from ..lib.feed_debug import FeedDebugRecorder, feed_debug_scope

        collector = FakeMetricCollector()
        set_metric_collector(cast(MetricCollector, collector))

        pinned_uri = "at://did:plc:pinauthor/app.bsky.feed.post/pinnedpost"
        pinned_candidate = CandidatePost(at_uri=pinned_uri, score=1.0, author_did="did:plc:pin")
        others = [
            CandidatePost(at_uri=f"at://test/{i}", score=0.9 - i * 0.1, author_did="did:plc:same")
            for i in range(5)
        ]
        candidates = [pinned_candidate, *others]

        random_gen = AsyncMock()
        random_gen.generate.return_value = CandidateResult(
            generator_name="random_posts", candidates=candidates
        )

        def fake_get_generator(name):
            return random_gen if name == "random_posts" else None

        pinned_cfg = FEEDS["random"].model_copy(
            update={"pinned_post_uri": pinned_uri, "diversify": True}
        )
        patched_feeds = {"random": pinned_cfg, **{k: v for k, v in FEEDS.items() if k != "random"}}

        with (
            patch("app.lib.candidates.generate.get_generator", side_effect=fake_get_generator),
            patch.object(xrpc_mod, "FEEDS", patched_feeds),
        ):
            client = TestClient(app)
            resp = client.get(f"/xrpc/app.bsky.feed.getFeedSkeleton?feed={RANDOM_FEED_URI}&limit=5")

        set_metric_collector(None)
        assert resp.status_code == 200
        post_uris = [item["post"] for item in resp.json()["feed"]]
        assert post_uris[0] == pinned_uri
        assert len(post_uris) == 5

        # Ground truth: run the same production diversification independently
        # (same input, same order) to know each candidate's real similarity
        # score, then compute the expected mean over the served non-pinned
        # items only.
        ordered = sorted(candidates, key=lambda c: c.score or 0.0, reverse=True)
        rec = FeedDebugRecorder(feed_name="random", regenerated=False)
        with feed_debug_scope(rec):
            real_mmr_rerank(ordered)
        similarity_by_uri = {uri: s for uri, _, _, _, _, s in rec.diversification}

        non_pinned_scores = [similarity_by_uri[uri] for uri in post_uris[1:]]
        expected_mean = sum(non_pinned_scores) / len(non_pinned_scores)

        metric_calls = [c for c in collector.calls if c[0] == "feed.mean_similarity_score"]
        assert len(metric_calls) == 1
        _, value, attrs = metric_calls[0]
        assert attrs["batch"] == "0"
        assert value == pytest.approx(expected_mean)
        # Pinned is always the first MMR pick here (highest score), so its
        # own similarity score is 0.0 — distinct from the computed mean (the
        # rest share an author, so they score above 0), proving the exclusion
        # is actually doing something.
        assert similarity_by_uri[pinned_uri] == 0.0
        assert value > 0.0


# ---------------------------------------------------------------------------
# Pinned post
# ---------------------------------------------------------------------------


class TestPinnedPost:
    PINNED_URI = "at://did:plc:pinauthor/app.bsky.feed.post/pinnedpost"

    def _make_random_feed_with_pin(self):
        cfg = FEEDS["random"].model_copy(update={"pinned_post_uri": self.PINNED_URI})
        return {"random": cfg, **{k: v for k, v in FEEDS.items() if k != "random"}}

    @patch(
        "app.routers.xrpc.verify_auth_header",
        new_callable=AsyncMock,
        return_value="did:plc:testuser",
    )
    @patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=None)
    @patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock)
    @patch("app.routers.xrpc.upsert_feed_activity", new_callable=AsyncMock)
    def test_pinned_post_is_first_on_first_page(self, *mocks):
        """Pinned post appears as the first item when no cursor is sent."""
        from app.routers import xrpc as xrpc_mod

        candidates = _make_candidates("did:plc:a", 5, "random_posts")
        random_gen = AsyncMock()
        random_gen.generate.return_value = CandidateResult(
            generator_name="random_posts", candidates=candidates
        )

        def fake_get_generator(name):
            return random_gen if name == "random_posts" else None

        patched_feeds = self._make_random_feed_with_pin()
        with (
            patch("app.lib.candidates.generate.get_generator", side_effect=fake_get_generator),
            patch.object(xrpc_mod, "FEEDS", patched_feeds),
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANDOM_FEED_URI, "limit": 10},
            )

        assert resp.status_code == 200
        assert resp.json()["feed"][0]["post"] == self.PINNED_URI

    @patch(
        "app.routers.xrpc.verify_auth_header",
        new_callable=AsyncMock,
        return_value="did:plc:testuser",
    )
    @patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=None)
    @patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock)
    @patch("app.routers.xrpc.upsert_feed_activity", new_callable=AsyncMock)
    def test_pinned_post_is_excluded_from_observability_snapshot(self, *mocks):
        from app.routers import xrpc as xrpc_mod

        candidates = _make_candidates("did:plc:a", 12, "random_posts")
        random_gen = AsyncMock()
        random_gen.generate.return_value = CandidateResult(
            generator_name="random_posts", candidates=candidates
        )
        patched_feeds = self._make_random_feed_with_pin()
        with (
            patch(
                "app.lib.candidates.generate.get_generator",
                return_value=random_gen,
            ),
            patch.object(xrpc_mod, "FEEDS", patched_feeds),
            patch(
                "app.routers.xrpc.merge_feed_snapshot",
                new_callable=AsyncMock,
                return_value=False,
            ) as snapshot_write,
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANDOM_FEED_URI, "limit": 9},
            )

        assert response.json()["feed"][0]["post"] == self.PINNED_URI
        assert snapshot_write.await_args is not None
        snapshot = snapshot_write.await_args.args[3]
        assert self.PINNED_URI not in snapshot.items
        assert snapshot.items == [f"at://did:plc:a/{index}" for index in range(8)]
        assert all(meta.at_uri != self.PINNED_URI for meta in snapshot.items_meta)

    @patch(
        "app.routers.xrpc.verify_auth_header",
        new_callable=AsyncMock,
        return_value="did:plc:testuser",
    )
    @patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=None)
    @patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock)
    @patch("app.routers.xrpc.upsert_feed_activity", new_callable=AsyncMock)
    def test_pinned_post_not_duplicated_if_in_candidates(self, *mocks):
        """If the pinned URI is already in generated candidates, it appears only once."""
        from app.routers import xrpc as xrpc_mod

        candidates = [
            CandidatePost(
                at_uri=self.PINNED_URI, content="pinned", score=None, generator_name="random_posts"
            ),
            *_make_candidates("did:plc:a", 4, "random_posts"),
        ]
        random_gen = AsyncMock()
        random_gen.generate.return_value = CandidateResult(
            generator_name="random_posts", candidates=candidates
        )

        def fake_get_generator(name):
            return random_gen if name == "random_posts" else None

        patched_feeds = self._make_random_feed_with_pin()
        with (
            patch("app.lib.candidates.generate.get_generator", side_effect=fake_get_generator),
            patch.object(xrpc_mod, "FEEDS", patched_feeds),
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANDOM_FEED_URI, "limit": 10},
            )

        assert resp.status_code == 200
        post_uris = [item["post"] for item in resp.json()["feed"]]
        assert post_uris.count(self.PINNED_URI) == 1
        assert post_uris[0] == self.PINNED_URI

    @patch(
        "app.routers.xrpc.verify_auth_header",
        new_callable=AsyncMock,
        return_value="did:plc:testuser",
    )
    @patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=None)
    @patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock)
    @patch("app.routers.xrpc.upsert_feed_activity", new_callable=AsyncMock)
    def test_pinned_page_cursor_does_not_skip_a_post(self, *mocks):
        """The pinned first page consumes limit-1 generated posts; the cursor
        must account for that so page 2 continues without skipping one."""
        from app.routers import xrpc as xrpc_mod

        candidates = _make_candidates("did:plc:a", 20, "random_posts")
        random_gen = AsyncMock()
        random_gen.generate.return_value = CandidateResult(
            generator_name="random_posts", candidates=candidates
        )

        def fake_get_generator(name):
            return random_gen if name == "random_posts" else None

        patched_feeds = self._make_random_feed_with_pin()
        with (
            patch("app.lib.candidates.generate.get_generator", side_effect=fake_get_generator),
            patch.object(xrpc_mod, "FEEDS", patched_feeds),
        ):
            first = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANDOM_FEED_URI, "limit": 10},
            ).json()

        assert first["feed"][0]["post"] == self.PINNED_URI
        assert first["feed"][-1]["post"] == "at://did:plc:a/8"
        assert FeedCursor.decode(first["cursor"]).offset == 9

        with patch.object(xrpc_mod, "FEEDS", patched_feeds):
            second = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANDOM_FEED_URI, "limit": 10, "cursor": first["cursor"]},
            ).json()

        assert second["feed"][0]["post"] == "at://did:plc:a/9"

    @patch(
        "app.routers.xrpc.verify_auth_header",
        new_callable=AsyncMock,
        return_value="did:plc:testuser",
    )
    @patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=None)
    @patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock)
    @patch("app.routers.xrpc.upsert_feed_activity", new_callable=AsyncMock)
    def test_pinned_post_not_on_subsequent_pages(self, *mocks):
        """Pinned post does not appear when a cursor is sent (subsequent pages)."""
        from app.routers import xrpc as xrpc_mod

        patched_feeds = self._make_random_feed_with_pin()
        cache = InMemoryFeedCache()
        cached_uris = [f"at://did:plc:a/{i}" for i in range(20)]
        cache._store["testcacheid"] = cached_uris
        cache._docs["testcacheid"] = FeedCacheDocument(
            items=cached_uris,
            expires_at=datetime.now(UTC) + timedelta(minutes=10),
            user_did="did:plc:testuser",
            feed_name=RANDOM_FEED_RKEY,
        )
        app.state.feed_cache = cache

        cursor = FeedCursor(id="testcacheid", offset=10).encode()
        with patch.object(xrpc_mod, "FEEDS", patched_feeds):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANDOM_FEED_URI, "limit": 10, "cursor": cursor},
            )

        assert resp.status_code == 200
        post_uris = [item["post"] for item in resp.json()["feed"]]
        assert self.PINNED_URI not in post_uris


# ---------------------------------------------------------------------------
# Survey post injection
# ---------------------------------------------------------------------------


class TestSurveyPost:
    SURVEY_URI = "at://did:plc:notifyauthor/app.bsky.feed.post/surveypost"

    def _patched_feeds(self):
        cfg = FEEDS["your-feed"].model_copy(update={"survey_post_uri": self.SURVEY_URI})
        return {"your-feed": cfg, **{k: v for k, v in FEEDS.items() if k != "your-feed"}}

    def _eligible_activity(self):
        from ..documents import FeedActivityDocument

        return FeedActivityDocument(
            feed_name="your-feed",
            first_seen_at=datetime.now(UTC),
            last_seen_at=datetime.now(UTC),
            load_count=5,
        )

    def _eligible_user(self):
        from ..documents import UserDocument

        return UserDocument(user_did="did:plc:testuser", survey_post_last_seen_at=None)

    def _make_snapshot(self, uris: list[str], feed_name: str = "your-feed"):
        from ..documents import FeedSnapshotDocument

        return FeedSnapshotDocument(
            request_id="testid",
            items=uris,
            feed_name=feed_name,
            generated_at=datetime.now(UTC),
            expires_at=datetime.now(UTC) + timedelta(days=1),
        )

    @patch(
        "app.routers.xrpc.verify_auth_header",
        new_callable=AsyncMock,
        return_value="did:plc:testuser",
    )
    @patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock)
    @patch("app.routers.xrpc.upsert_feed_activity", new_callable=AsyncMock)
    @patch("app.routers.xrpc._run_pipeline_capturing_with_timeout", new_callable=AsyncMock)
    @patch("app.routers.xrpc.get_feed_activity", new_callable=AsyncMock)
    @patch("app.routers.xrpc.get_user", new_callable=AsyncMock)
    def test_one_item_probe_skips_survey(
        self,
        mock_get_user,
        mock_get_activity,
        mock_pipeline,
        *_,
    ):
        """A freshness probe returns only its standalone pin and has no survey side effects."""
        from app.routers import xrpc as xrpc_mod

        mock_get_user.return_value = self._eligible_user()
        mock_get_activity.return_value = self._eligible_activity()
        mock_pipeline.return_value = (
            self._make_snapshot(["at://did:plc:a/0"]),
            [],
        )
        patched = self._patched_feeds()
        patched["your-feed"] = patched["your-feed"].model_copy(
            update={"pinned_post_uri": "at://first-time"}
        )

        with patch.object(xrpc_mod, "FEEDS", patched):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI, "limit": 1},
            )

        assert resp.status_code == 200
        assert [item["post"] for item in resp.json()["feed"]] == ["at://first-time"]
        mock_get_activity.assert_not_awaited()

    @patch(
        "app.routers.xrpc.verify_auth_header",
        new_callable=AsyncMock,
        return_value="did:plc:testuser",
    )
    @patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock)
    @patch("app.routers.xrpc.upsert_feed_activity", new_callable=AsyncMock)
    @patch("app.routers.xrpc._run_pipeline_capturing_with_timeout", new_callable=AsyncMock)
    @patch("app.routers.xrpc.get_feed_activity", new_callable=AsyncMock)
    @patch("app.routers.xrpc.get_user", new_callable=AsyncMock)
    def test_survey_post_injected_at_position_6(
        self, mock_get_user, mock_get_activity, mock_pipeline, *_
    ):
        """Survey post appears at position 6 for eligible users."""
        from app.routers import xrpc as xrpc_mod

        mock_get_user.return_value = self._eligible_user()
        mock_get_activity.return_value = self._eligible_activity()
        uris = [f"at://did:plc:a/{i}" for i in range(20)]
        mock_pipeline.return_value = (self._make_snapshot(uris), [])

        with patch.object(xrpc_mod, "FEEDS", self._patched_feeds()):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI, "limit": 10},
            )

        assert resp.status_code == 200
        posts = [item["post"] for item in resp.json()["feed"]]
        assert posts[5] == self.SURVEY_URI
        assert len(posts) == 10
        assert self.SURVEY_URI not in posts[:5]
        assert self.SURVEY_URI not in posts[6:]

    @patch(
        "app.routers.xrpc.verify_auth_header",
        new_callable=AsyncMock,
        return_value="did:plc:testuser",
    )
    @patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock)
    @patch("app.routers.xrpc.upsert_feed_activity", new_callable=AsyncMock)
    @patch("app.routers.xrpc._run_pipeline_capturing_with_timeout", new_callable=AsyncMock)
    @patch("app.routers.xrpc.get_feed_activity", new_callable=AsyncMock)
    @patch("app.routers.xrpc.get_user", new_callable=AsyncMock)
    def test_survey_not_shown_when_load_count_below_threshold(
        self, mock_get_user, mock_get_activity, mock_pipeline, *_
    ):
        """Survey post is suppressed when the user has fewer than 3 loads."""
        from app.routers import xrpc as xrpc_mod

        from ..documents import FeedActivityDocument

        mock_get_user.return_value = self._eligible_user()
        mock_get_activity.return_value = FeedActivityDocument(
            feed_name="your-feed",
            first_seen_at=datetime.now(UTC),
            last_seen_at=datetime.now(UTC),
            load_count=2,
        )
        uris = [f"at://did:plc:a/{i}" for i in range(20)]
        mock_pipeline.return_value = (self._make_snapshot(uris), [])

        with patch.object(xrpc_mod, "FEEDS", self._patched_feeds()):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI, "limit": 10},
            )

        assert resp.status_code == 200
        posts = [item["post"] for item in resp.json()["feed"]]
        assert self.SURVEY_URI not in posts

    @patch(
        "app.routers.xrpc.verify_auth_header",
        new_callable=AsyncMock,
        return_value="did:plc:testuser",
    )
    @patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock)
    @patch("app.routers.xrpc.upsert_feed_activity", new_callable=AsyncMock)
    @patch("app.routers.xrpc._run_pipeline_capturing_with_timeout", new_callable=AsyncMock)
    @patch("app.routers.xrpc.get_feed_activity", new_callable=AsyncMock)
    @patch("app.routers.xrpc.get_user", new_callable=AsyncMock)
    def test_survey_not_shown_when_seen_within_7_days(
        self, mock_get_user, mock_get_activity, mock_pipeline, *_
    ):
        """Survey post is suppressed if the user saw it within the past 7 days."""
        from app.routers import xrpc as xrpc_mod

        from ..documents import UserDocument

        recently = datetime.now(UTC) - timedelta(days=3)
        mock_get_user.return_value = UserDocument(
            user_did="did:plc:testuser", survey_post_last_seen_at=recently
        )
        mock_get_activity.return_value = self._eligible_activity()
        uris = [f"at://did:plc:a/{i}" for i in range(20)]
        mock_pipeline.return_value = (self._make_snapshot(uris), [])

        with patch.object(xrpc_mod, "FEEDS", self._patched_feeds()):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI, "limit": 10},
            )

        assert resp.status_code == 200
        posts = [item["post"] for item in resp.json()["feed"]]
        assert self.SURVEY_URI not in posts

    @patch(
        "app.routers.xrpc.verify_auth_header",
        new_callable=AsyncMock,
        return_value="did:plc:testuser",
    )
    @patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock)
    @patch("app.routers.xrpc.upsert_feed_activity", new_callable=AsyncMock)
    @patch("app.routers.xrpc._run_pipeline_capturing_with_timeout", new_callable=AsyncMock)
    @patch("app.routers.xrpc.get_feed_activity", new_callable=AsyncMock)
    @patch("app.routers.xrpc.get_user", new_callable=AsyncMock)
    def test_survey_shown_after_cooldown_expires(
        self, mock_get_user, mock_get_activity, mock_pipeline, *_
    ):
        """Survey post reappears after the 7-day cooldown."""
        from app.routers import xrpc as xrpc_mod

        from ..documents import UserDocument

        long_ago = datetime.now(UTC) - timedelta(days=8)
        mock_get_user.return_value = UserDocument(
            user_did="did:plc:testuser", survey_post_last_seen_at=long_ago
        )
        mock_get_activity.return_value = self._eligible_activity()
        uris = [f"at://did:plc:a/{i}" for i in range(20)]
        mock_pipeline.return_value = (self._make_snapshot(uris), [])

        with patch.object(xrpc_mod, "FEEDS", self._patched_feeds()):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI, "limit": 10},
            )

        assert resp.status_code == 200
        posts = [item["post"] for item in resp.json()["feed"]]
        assert posts[5] == self.SURVEY_URI

    @patch(
        "app.routers.xrpc.verify_auth_header",
        new_callable=AsyncMock,
        return_value="did:plc:testuser",
    )
    @patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock)
    @patch("app.routers.xrpc.upsert_feed_activity", new_callable=AsyncMock)
    @patch("app.routers.xrpc._run_pipeline_capturing_with_timeout", new_callable=AsyncMock)
    @patch("app.routers.xrpc.get_feed_activity", new_callable=AsyncMock)
    @patch("app.routers.xrpc.get_user", new_callable=AsyncMock)
    def test_survey_not_in_observability_snapshot(
        self, mock_get_user, mock_get_activity, mock_pipeline, *_
    ):
        """Survey URI is excluded from the feed snapshot written for the transparency API."""
        from app.routers import xrpc as xrpc_mod

        mock_get_user.return_value = self._eligible_user()
        mock_get_activity.return_value = self._eligible_activity()
        uris = [f"at://did:plc:a/{i}" for i in range(20)]
        mock_pipeline.return_value = (self._make_snapshot(uris), [])

        with (
            patch.object(xrpc_mod, "FEEDS", self._patched_feeds()),
            patch(
                "app.routers.xrpc.merge_feed_snapshot", new_callable=AsyncMock, return_value=False
            ) as snap,
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI, "limit": 10},
            )

        assert resp.status_code == 200
        assert snap.await_args is not None
        snapshot = snap.await_args.args[3]
        assert self.SURVEY_URI not in snapshot.items

    @patch(
        "app.routers.xrpc.verify_auth_header",
        new_callable=AsyncMock,
        return_value="did:plc:testuser",
    )
    @patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock)
    @patch("app.routers.xrpc.upsert_feed_activity", new_callable=AsyncMock)
    @patch("app.routers.xrpc._run_pipeline_capturing_with_timeout", new_callable=AsyncMock)
    @patch("app.routers.xrpc.get_feed_activity", new_callable=AsyncMock)
    @patch("app.routers.xrpc.get_user", new_callable=AsyncMock)
    def test_survey_cursor_offset_excludes_survey_uri(
        self, mock_get_user, mock_get_activity, mock_pipeline, *_
    ):
        """Cursor offset counts only generated posts so page 2 continues correctly."""
        from app.routers import xrpc as xrpc_mod

        mock_get_user.return_value = self._eligible_user()
        mock_get_activity.return_value = self._eligible_activity()
        uris = [f"at://did:plc:a/{i}" for i in range(20)]
        mock_pipeline.return_value = (self._make_snapshot(uris), [])

        patched = self._patched_feeds()
        # Disable pinned post so we control slot math precisely.
        patched["your-feed"] = patched["your-feed"].model_copy(update={"pinned_post_uri": None})

        with patch.object(xrpc_mod, "FEEDS", patched):
            first = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI, "limit": 10},
            ).json()

        posts = [item["post"] for item in first["feed"]]
        assert posts[5] == self.SURVEY_URI
        assert len(posts) == 10
        # 9 generated posts consumed (limit=10 minus 1 for survey)
        assert FeedCursor.decode(first["cursor"]).offset == 9

        with patch.object(xrpc_mod, "FEEDS", patched):
            second = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI, "limit": 10, "cursor": first["cursor"]},
            ).json()

        second_posts = [item["post"] for item in second["feed"]]
        # Page 2 starts immediately after the last generated post on page 1.
        assert second_posts[0] == "at://did:plc:a/9"
        assert self.SURVEY_URI not in second_posts


# ---------------------------------------------------------------------------
# "How to favorite this feed" video post injection
# ---------------------------------------------------------------------------


class TestFavoriteVideoPostSelection:
    VIDEO_URI = "at://did:plc:notifyauthor/app.bsky.feed.post/favoritevideo"

    def _cfg(self):
        return FEEDS["your-feed"].model_copy(update={"favorite_video_post_uri": self.VIDEO_URI})

    def test_offered_to_pre_settings_users_when_the_roll_succeeds(self):
        from ..routers.xrpc import FAVORITE_VIDEO_POST_PROBABILITY, _select_favorite_video_post_uri

        new_user = UserDocument(user_did="did:plc:new")
        with patch("app.routers.xrpc.random") as rng:
            rng.random.return_value = FAVORITE_VIDEO_POST_PROBABILITY - 0.01
            assert _select_favorite_video_post_uri(self._cfg(), False, new_user) == self.VIDEO_URI
            assert _select_favorite_video_post_uri(self._cfg(), False, None) == self.VIDEO_URI

    def test_skipped_when_the_roll_fails(self):
        from ..routers.xrpc import FAVORITE_VIDEO_POST_PROBABILITY, _select_favorite_video_post_uri

        new_user = UserDocument(user_did="did:plc:new")
        with patch("app.routers.xrpc.random") as rng:
            rng.random.return_value = FAVORITE_VIDEO_POST_PROBABILITY
            assert _select_favorite_video_post_uri(self._cfg(), False, new_user) is None

    def test_never_offered_to_explore_or_settings_visitors(self):
        from ..routers.xrpc import _select_favorite_video_post_uri

        new_user = UserDocument(user_did="did:plc:new")
        returning_user = UserDocument(
            user_did="did:plc:returning",
            settings_visited_at=datetime(2026, 9, 20, tzinfo=UTC),
        )
        with patch("app.routers.xrpc.random") as rng:
            rng.random.return_value = 0.0
            assert _select_favorite_video_post_uri(self._cfg(), True, new_user) is None
            assert _select_favorite_video_post_uri(self._cfg(), False, returning_user) is None

    def test_skipped_when_the_feed_has_no_video_post(self):
        from ..routers.xrpc import _select_favorite_video_post_uri

        cfg = FEEDS["your-feed"].model_copy(update={"favorite_video_post_uri": None})
        with patch("app.routers.xrpc.random") as rng:
            rng.random.return_value = 0.0
            assert _select_favorite_video_post_uri(cfg, False, None) is None

    def test_registered_as_a_managed_video_post(self):
        from .. import ux_posts

        assert ux_posts.FAVORITE_YOUR_FEED in ux_posts.MANAGED_POSTS
        assert ux_posts.FAVORITE_YOUR_FEED in ux_posts.VIDEO_POSTS


@patch(
    "app.routers.xrpc.verify_auth_header",
    new_callable=AsyncMock,
    return_value="did:plc:testuser",
)
@patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock)
@patch("app.routers.xrpc.upsert_feed_activity", new_callable=AsyncMock)
@patch("app.routers.xrpc._run_pipeline_capturing_with_timeout", new_callable=AsyncMock)
@patch("app.routers.xrpc.get_feed_activity", new_callable=AsyncMock)
@patch("app.routers.xrpc.get_user", new_callable=AsyncMock)
class TestFavoriteVideoPost:
    VIDEO_URI = "at://did:plc:notifyauthor/app.bsky.feed.post/favoritevideo"
    SURVEY_URI = "at://did:plc:notifyauthor/app.bsky.feed.post/surveypost"
    PINNED_URI = "at://did:plc:notifyauthor/app.bsky.feed.post/pinned"
    GENERATED = [f"at://did:plc:a/{i}" for i in range(40)]

    def _patched_feeds(self, *, survey: bool = False, pinned: bool = True):
        cfg = FEEDS["your-feed"].model_copy(
            update={
                "favorite_video_post_uri": self.VIDEO_URI,
                "survey_post_uri": self.SURVEY_URI if survey else None,
                "pinned_post_uri": self.PINNED_URI if pinned else None,
                "explore_pinned_post_uri": None,
                "returning_pinned_post_uri": None,
            }
        )
        return {"your-feed": cfg, **{k: v for k, v in FEEDS.items() if k != "your-feed"}}

    def _snapshot(self):
        from ..documents import FeedSnapshotDocument

        return FeedSnapshotDocument(
            request_id="testid",
            items=list(self.GENERATED),
            feed_name="your-feed",
            generated_at=datetime.now(UTC),
            expires_at=datetime.now(UTC) + timedelta(days=1),
        )

    def _activity(self, load_count: int = 5):
        from ..documents import FeedActivityDocument

        return FeedActivityDocument(
            feed_name="your-feed",
            first_seen_at=datetime.now(UTC),
            last_seen_at=datetime.now(UTC),
            load_count=load_count,
        )

    def _load(self, feeds, *, limit: int = 30, roll: float = 0.0, position=min, cursor=None):
        from app.routers import xrpc as xrpc_mod

        params: dict[str, str | int] = {"feed": RANKED_FEED_URI, "limit": limit}
        if cursor is not None:
            params["cursor"] = cursor
        with (
            patch.object(xrpc_mod, "FEEDS", feeds),
            patch("app.routers.xrpc.random") as rng,
        ):
            rng.random.return_value = roll
            rng.randint.side_effect = lambda lo, hi: position(lo, hi)
            resp = client.get("/xrpc/app.bsky.feed.getFeedSkeleton", params=params)
        assert resp.status_code == 200
        return resp.json()

    def test_injected_directly_below_the_top_five(
        self, mock_get_user, mock_get_activity, mock_pipeline, *_
    ):
        mock_get_user.return_value = UserDocument(user_did="did:plc:testuser")
        mock_get_activity.return_value = self._activity()
        mock_pipeline.return_value = (self._snapshot(), [])

        with patch(
            "app.routers.xrpc._write_feed_snapshot_background", new_callable=AsyncMock
        ) as write_snapshot:
            posts = [item["post"] for item in self._load(self._patched_feeds())["feed"]]

        assert len(posts) == 30
        assert posts[0] == self.PINNED_URI
        assert posts[5] == self.VIDEO_URI
        assert posts.count(self.VIDEO_URI) == 1
        write_snapshot.assert_awaited_once()
        assert write_snapshot.await_args is not None
        assert write_snapshot.await_args.kwargs["injected_post_count"] == 2

    def test_random_position_can_reach_the_end_of_the_first_page(
        self, mock_get_user, mock_get_activity, mock_pipeline, *_
    ):
        mock_get_user.return_value = UserDocument(user_did="did:plc:testuser")
        mock_get_activity.return_value = self._activity()
        mock_pipeline.return_value = (self._snapshot(), [])

        posts = [item["post"] for item in self._load(self._patched_feeds(), position=max)["feed"]]

        assert len(posts) == 30
        assert posts[-1] == self.VIDEO_URI
        assert posts.count(self.VIDEO_URI) == 1

    def test_not_injected_when_the_roll_fails(
        self, mock_get_user, mock_get_activity, mock_pipeline, *_
    ):
        from app.routers.xrpc import FAVORITE_VIDEO_POST_PROBABILITY

        mock_get_user.return_value = UserDocument(user_did="did:plc:testuser")
        mock_get_activity.return_value = self._activity()
        mock_pipeline.return_value = (self._snapshot(), [])

        posts = [
            item["post"]
            for item in self._load(self._patched_feeds(), roll=FAVORITE_VIDEO_POST_PROBABILITY)[
                "feed"
            ]
        ]

        assert self.VIDEO_URI not in posts
        assert len(posts) == 30

    def test_not_injected_after_settings_visit(
        self, mock_get_user, mock_get_activity, mock_pipeline, *_
    ):
        mock_get_user.return_value = UserDocument(
            user_did="did:plc:testuser", settings_visited_at=datetime.now(UTC)
        )
        mock_get_activity.return_value = self._activity()
        mock_pipeline.return_value = (self._snapshot(), [])

        posts = [item["post"] for item in self._load(self._patched_feeds())["feed"]]

        assert self.VIDEO_URI not in posts

    def test_not_injected_into_explore_previews(
        self, mock_get_user, mock_get_activity, mock_pipeline, *_
    ):
        mock_get_user.return_value = UserDocument(user_did="did:plc:testuser")
        mock_get_activity.return_value = self._activity()
        mock_pipeline.return_value = (self._snapshot(), [])

        posts = [item["post"] for item in self._load(self._patched_feeds(), limit=8)["feed"]]

        assert self.VIDEO_URI not in posts

    def test_survey_takes_the_slot_when_both_are_eligible(
        self, mock_get_user, mock_get_activity, mock_pipeline, *_
    ):
        mock_get_user.return_value = UserDocument(user_did="did:plc:testuser")
        mock_get_activity.return_value = self._activity()
        mock_pipeline.return_value = (self._snapshot(), [])

        posts = [item["post"] for item in self._load(self._patched_feeds(survey=True))["feed"]]

        assert posts[5] == self.SURVEY_URI
        assert self.VIDEO_URI not in posts

    def test_injected_when_the_survey_is_not_eligible(
        self, mock_get_user, mock_get_activity, mock_pipeline, *_
    ):
        mock_get_user.return_value = UserDocument(user_did="did:plc:testuser")
        mock_get_activity.return_value = self._activity(load_count=1)
        mock_pipeline.return_value = (self._snapshot(), [])

        posts = [item["post"] for item in self._load(self._patched_feeds(survey=True))["feed"]]

        assert self.SURVEY_URI not in posts
        assert posts[5] == self.VIDEO_URI

    def test_excluded_from_snapshot_and_cursor_offset(
        self, mock_get_user, mock_get_activity, mock_pipeline, *_
    ):
        mock_get_user.return_value = UserDocument(user_did="did:plc:testuser")
        mock_get_activity.return_value = self._activity()
        mock_pipeline.return_value = (self._snapshot(), [])
        feeds = self._patched_feeds(pinned=False)

        with patch(
            "app.routers.xrpc.merge_feed_snapshot", new_callable=AsyncMock, return_value=False
        ) as snap:
            first = self._load(feeds, limit=10)

        posts = [item["post"] for item in first["feed"]]
        assert posts[5] == self.VIDEO_URI
        assert len(posts) == 10
        assert snap.await_args is not None
        assert self.VIDEO_URI not in snap.await_args.args[3].items
        assert FeedCursor.decode(first["cursor"]).offset == 9

        second = self._load(feeds, limit=10, cursor=first["cursor"])
        second_posts = [item["post"] for item in second["feed"]]
        assert second_posts[0] == "at://did:plc:a/9"
        assert self.VIDEO_URI not in second_posts


# ---------------------------------------------------------------------------
# Source-weight override and Social Radius migration
# ---------------------------------------------------------------------------


class TestSourceWeightsOverride:
    """Generator weights resolve from atomic settings or legacy presets."""

    @pytest.fixture(autouse=True)
    def _mock_auth(self):
        with patch(
            "app.routers.xrpc.verify_auth_header",
            new_callable=AsyncMock,
            return_value="did:plc:testuser",
        ):
            yield

    @pytest.fixture(autouse=True)
    def _mock_upsert(self):
        with (
            patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock),
            patch("app.routers.xrpc.upsert_feed_activity", new_callable=AsyncMock),
        ):
            yield

    @patch("app.routers.xrpc.get_user")
    @patch("app.lib.slate_pipeline.run_ranking_pipeline", new_callable=AsyncMock)
    def test_applies_social_radius_preset_0(self, mock_pipeline, mock_get_user):
        """social_radius=0 (Friends) → followed_users-heavy weights."""
        from ..documents import UserDocument
        from ..feeds import SOCIAL_RADIUS_PRESETS
        from ..lib.slate_pipeline import PipelineResult

        mock_get_user.return_value = UserDocument(
            user_did="did:plc:testuser",
            social_radius=0,
            freshness=1,
        )
        mock_pipeline.return_value = PipelineResult(["at://dummy/1", "at://dummy/2"], [])

        resp = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": RANKED_FEED_URI, "limit": 30},
        )

        assert resp.status_code == 200
        gen_request = mock_pipeline.call_args.args[1]
        assert gen_request.generators == SOCIAL_RADIUS_PRESETS[0]
        assert gen_request.max_age_hours == 12

    @patch("app.routers.xrpc.get_user")
    @patch("app.lib.slate_pipeline.run_ranking_pipeline", new_callable=AsyncMock)
    def test_applies_social_radius_preset_4(self, mock_pipeline, mock_get_user):
        """social_radius=4 (Everyone) → popularity-heavy weights."""
        from ..documents import UserDocument
        from ..feeds import SOCIAL_RADIUS_PRESETS
        from ..lib.slate_pipeline import PipelineResult

        mock_get_user.return_value = UserDocument(
            user_did="did:plc:testuser",
            social_radius=4,
        )
        mock_pipeline.return_value = PipelineResult(["at://dummy/1", "at://dummy/2"], [])

        resp = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": RANKED_FEED_URI, "limit": 30},
        )

        assert resp.status_code == 200
        gen_request = mock_pipeline.call_args.args[1]
        assert gen_request.generators == SOCIAL_RADIUS_PRESETS[4]

    @patch("app.routers.xrpc.get_user")
    @patch("app.lib.slate_pipeline.run_ranking_pipeline", new_callable=AsyncMock)
    def test_applies_custom_source_weights(self, mock_pipeline, mock_get_user):
        from ..documents import (
            FeedPreferencesDocument,
            SourceWeightsDocument,
            UserDocument,
        )
        from ..lib.slate_pipeline import PipelineResult

        mock_get_user.return_value = UserDocument(
            user_did="did:plc:testuser",
            feed_preferences={
                "your-feed": FeedPreferencesDocument(
                    source_weights=SourceWeightsDocument(
                        following=0.4,
                        network_likes=0.2,
                        authors_topics=0.15,
                        popular=0.25,
                    )
                )
            },
        )
        mock_pipeline.return_value = PipelineResult(["at://dummy/1"], [])

        response = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": RANKED_FEED_URI, "limit": 30},
        )

        assert response.status_code == 200
        gen_request = mock_pipeline.call_args.args[1]
        assert [(g.name, g.weight) for g in gen_request.generators] == [
            ("followed_users", 0.4),
            ("two_tower", 0.15),
            ("popularity", 0.25),
            ("network_likes", 0.2),
        ]

    @patch("app.routers.xrpc.evaluate_feature_flags")
    @patch("app.routers.xrpc.get_user")
    @patch("app.lib.slate_pipeline.run_ranking_pipeline", new_callable=AsyncMock)
    def test_cold_start_ignores_social_radius(
        self,
        mock_pipeline,
        mock_get_user,
        mock_feature_flags,
    ):
        """Cold-start keeps its fixed popularity and average-embedding mix."""
        from ..documents import UserDocument
        from ..lib.slate_pipeline import PipelineResult

        mock_get_user.return_value = UserDocument(
            user_did="did:plc:testuser",
            social_radius=4,
        )
        mock_pipeline.return_value = PipelineResult(["at://dummy/1"], [])

        resp = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": COLD_START_FEED_URI, "limit": 30},
        )

        assert resp.status_code == 200
        gen_request = mock_pipeline.call_args.args[1]
        assert [(generator.name, generator.weight) for generator in gen_request.generators] == [
            ("popularity", 0.5),
            ("two_tower_empty_history", 0.5),
        ]
        mock_feature_flags.assert_not_called()

    @patch("app.routers.xrpc.get_user")
    @patch("app.lib.slate_pipeline.run_ranking_pipeline", new_callable=AsyncMock)
    def test_default_radius_when_missing(self, mock_pipeline, mock_get_user):
        """User doc without social_radius field → defaults to 3 (balanced)."""
        from ..documents import UserDocument
        from ..feeds import DEFAULT_SOCIAL_RADIUS, SOCIAL_RADIUS_PRESETS
        from ..lib.slate_pipeline import PipelineResult

        mock_get_user.return_value = UserDocument(
            user_did="did:plc:testuser",
        )
        mock_pipeline.return_value = PipelineResult(["at://dummy/1"], [])

        resp = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": RANKED_FEED_URI, "limit": 30},
        )

        assert resp.status_code == 200
        gen_request = mock_pipeline.call_args.args[1]
        assert gen_request.generators == SOCIAL_RADIUS_PRESETS[DEFAULT_SOCIAL_RADIUS]
        assert gen_request.max_age_hours == 168

    @patch("app.routers.xrpc.get_user")
    @patch("app.lib.slate_pipeline.run_ranking_pipeline", new_callable=AsyncMock)
    def test_no_override_for_non_your_feed(self, mock_pipeline, mock_get_user):
        """best-of-friends is unaffected by social_radius."""
        from ..documents import UserDocument
        from ..lib.slate_pipeline import PipelineResult

        mock_get_user.return_value = UserDocument(
            user_did="did:plc:testuser",
            social_radius=0,
        )
        mock_pipeline.return_value = PipelineResult(["at://dummy/1"], [])

        resp = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": BEST_OF_FRIENDS_FEED_URI, "limit": 30},
        )

        assert resp.status_code == 200
        gen_request = mock_pipeline.call_args.args[1]
        assert len(gen_request.generators) == 1
        assert gen_request.generators[0].name == "followed_users"
        assert gen_request.generators[0].weight == 1.0

    @patch("app.routers.xrpc.get_user")
    @patch("app.lib.slate_pipeline.run_ranking_pipeline", new_callable=AsyncMock)
    def test_fallen_back_to_defaults_when_user_has_no_doc(self, mock_pipeline, mock_get_user):
        """User doc is None → no override, defaults used."""
        from ..feeds import DEFAULT_SOCIAL_RADIUS, SOCIAL_RADIUS_PRESETS
        from ..lib.slate_pipeline import PipelineResult

        mock_get_user.return_value = None
        mock_pipeline.return_value = PipelineResult(["at://dummy/1"], [])

        resp = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": RANKED_FEED_URI, "limit": 30},
        )

        assert resp.status_code == 200
        gen_request = mock_pipeline.call_args.args[1]
        assert gen_request.generators == SOCIAL_RADIUS_PRESETS[DEFAULT_SOCIAL_RADIUS]

    @pytest.mark.parametrize(
        "feed_uri",
        (RANKED_FEED_URI, FEED_URI, CUTOFF_PREVIEW_FEED_URI),
    )
    @patch(
        "app.routers.xrpc.evaluate_feature_flags",
        return_value=_feature_flags(False),
    )
    @patch("app.routers.xrpc.get_posthog_client")
    @patch("app.routers.xrpc.get_user")
    @patch("app.lib.slate_pipeline.run_ranking_pipeline", new_callable=AsyncMock)
    def test_network_likes_presets_only_evaluate_fail_fast_flag(
        self,
        mock_pipeline,
        mock_get_user,
        mock_get_posthog_client,
        mock_feature_flags,
        feed_uri,
    ):
        from ..documents import UserDocument
        from ..feeds import SOCIAL_RADIUS_PRESETS
        from ..lib.slate_pipeline import PipelineResult

        mock_get_user.return_value = UserDocument(
            user_did="did:plc:testuser",
            social_radius=3,
        )
        mock_pipeline.return_value = PipelineResult(["at://dummy/1"], [])

        resp = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": feed_uri, "limit": 30},
        )

        assert resp.status_code == 200
        gen_request = mock_pipeline.call_args.args[1]
        assert gen_request.generators == SOCIAL_RADIUS_PRESETS[3]
        mock_feature_flags.assert_called_once_with(
            mock_get_posthog_client.return_value,
            "did:plc:testuser",
            ["fail-fast-feed"],
        )

    @pytest.mark.parametrize(
        "feed_uri",
        (RANKED_FEED_URI, FEED_URI, CUTOFF_PREVIEW_FEED_URI),
    )
    @patch("app.routers.xrpc.evaluate_feature_flags")
    @patch("app.routers.xrpc.get_posthog_client", return_value=None)
    @patch("app.routers.xrpc.get_user")
    @patch("app.lib.slate_pipeline.run_ranking_pipeline", new_callable=AsyncMock)
    def test_missing_posthog_client_uses_network_likes_defaults(
        self,
        mock_pipeline,
        mock_get_user,
        mock_get_posthog_client,
        mock_feature_flags,
        feed_uri,
    ):
        from ..documents import UserDocument
        from ..feeds import SOCIAL_RADIUS_PRESETS
        from ..lib.slate_pipeline import PipelineResult

        mock_get_user.return_value = UserDocument(
            user_did="did:plc:testuser",
            social_radius=3,
        )
        mock_pipeline.return_value = PipelineResult(["at://dummy/1"], [])

        resp = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": feed_uri, "limit": 30},
        )

        assert resp.status_code == 200
        gen_request = mock_pipeline.call_args.args[1]
        assert gen_request.generators == SOCIAL_RADIUS_PRESETS[3]
        mock_get_posthog_client.assert_any_call()
        mock_feature_flags.assert_not_called()

    @patch(
        "app.routers.xrpc.evaluate_feature_flags",
        return_value=_feature_flags(False),
    )
    @patch("app.routers.xrpc.get_posthog_client")
    @patch("app.routers.xrpc.get_user")
    @patch("app.lib.slate_pipeline.run_ranking_pipeline", new_callable=AsyncMock)
    def test_posthog_client_preserves_explicit_custom_weights(
        self,
        mock_pipeline,
        mock_get_user,
        _mock_get_posthog_client,
        _mock_feature_flags,
    ):
        from ..documents import (
            FeedPreferencesDocument,
            SourceWeightsDocument,
            UserDocument,
        )
        from ..lib.slate_pipeline import PipelineResult

        mock_get_user.return_value = UserDocument(
            user_did="did:plc:testuser",
            feed_preferences={
                "your-feed": FeedPreferencesDocument(
                    source_weights=SourceWeightsDocument(
                        following=0.4,
                        network_likes=0.2,
                        authors_topics=0.1,
                        popular=0.3,
                    )
                )
            },
        )
        mock_pipeline.return_value = PipelineResult(["at://dummy/1"], [])

        response = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": RANKED_FEED_URI, "limit": 30},
        )

        assert response.status_code == 200
        generators = mock_pipeline.call_args.args[1].generators
        assert [(generator.name, generator.weight) for generator in generators] == [
            ("followed_users", 0.4),
            ("two_tower", 0.1),
            ("popularity", 0.3),
            ("network_likes", 0.2),
        ]


class TestPurposeOverride:
    """Ranker weights are overridden based on user_doc.purpose."""

    @pytest.mark.parametrize(
        ("feed_name", "engaging_name"),
        [
            ("your-feed", "heavy_ranker"),
            ("best-of-friends", "heavy_ranker"),
            ("cutoff-preview", "heavy_ranker"),
            ("cold-start", "heavy_ranker_empty_history"),
        ],
    )
    @pytest.mark.parametrize("purpose", [0.0, 0.5, 1.0])
    def test_applies_complementary_weights_to_ranked_feeds(self, feed_name, engaging_name, purpose):
        from .xrpc import _with_purpose_weights

        original = FEEDS[feed_name]
        adjusted = _with_purpose_weights(original, purpose)
        assert adjusted.rank_request_template is not None
        weights = {model.name: model.weight for model in adjusted.rank_request_template.models}

        assert weights[engaging_name] == pytest.approx(1.0 - purpose)
        assert weights["perspective"] == pytest.approx(purpose)
        assert original.rank_request_template is not None
        assert [model.weight for model in original.rank_request_template.models] == [1.0, 1.0]

    def test_unranked_feed_is_unchanged(self):
        from .xrpc import _with_purpose_weights

        original = FEEDS["random"]
        assert _with_purpose_weights(original, 0.8) is original

    @pytest.fixture(autouse=True)
    def _mock_auth(self):
        with patch(
            "app.routers.xrpc.verify_auth_header",
            new_callable=AsyncMock,
            return_value="did:plc:testuser",
        ):
            yield

    @pytest.fixture(autouse=True)
    def _mock_upsert(self):
        with (
            patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock),
            patch("app.routers.xrpc.upsert_feed_activity", new_callable=AsyncMock),
        ):
            yield

    @patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=None)
    @patch("app.lib.slate_pipeline.run_ranking_pipeline", new_callable=AsyncMock)
    def test_missing_user_uses_balanced_weights(self, mock_pipeline, _mock_get_user):
        from ..lib.slate_pipeline import PipelineResult

        mock_pipeline.return_value = PipelineResult(["at://dummy/1"], [])

        response = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": RANKED_FEED_URI, "limit": 30},
        )

        assert response.status_code == 200
        feed_cfg = mock_pipeline.call_args.args[0]
        assert feed_cfg.rank_request_template is not None
        assert [model.weight for model in feed_cfg.rank_request_template.models] == [0.5, 0.5]


class TestFeedScopedControls:
    @pytest.fixture(autouse=True)
    def _mock_auth_and_upserts(self):
        with (
            patch(
                "app.routers.xrpc.verify_auth_header",
                new_callable=AsyncMock,
                return_value="did:plc:testuser",
            ),
            patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock),
            patch("app.routers.xrpc.upsert_feed_activity", new_callable=AsyncMock),
        ):
            yield

    @pytest.mark.parametrize(
        ("feed_uri", "expected_hours", "expected_weights"),
        [
            (RANKED_FEED_URI, 6, [0.2, 0.8]),
            (BEST_OF_FRIENDS_FEED_URI, 24, [0.65, 0.35]),
            (RANDOM_FEED_URI, 72, None),
            (COLD_START_FEED_URI, 168, [1.0, 1.0]),
            (FEED_URI, 6, None),
        ],
    )
    @patch("app.routers.xrpc.get_user", new_callable=AsyncMock)
    @patch("app.lib.slate_pipeline.run_ranking_pipeline", new_callable=AsyncMock)
    def test_pipeline_uses_only_the_selected_feed_preferences(
        self,
        mock_pipeline,
        mock_get_user,
        feed_uri,
        expected_hours,
        expected_weights,
    ):
        from ..documents import FeedPreferencesDocument, UserDocument
        from ..lib.slate_pipeline import PipelineResult

        mock_get_user.return_value = UserDocument(
            user_did="did:plc:testuser",
            # Legacy values deliberately differ so configured nested values
            # prove they win, while the unconfigured internal feed uses defaults.
            freshness=1,
            purpose=0.5,
            feed_preferences={
                "your-feed": FeedPreferencesDocument(social_radius=4, freshness=0, purpose=0.8),
                "best-of-friends": FeedPreferencesDocument(freshness=2, purpose=0.35),
                "random": FeedPreferencesDocument(freshness=4),
            },
        )
        mock_pipeline.return_value = PipelineResult(["at://dummy/1"], [])

        response = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": feed_uri, "limit": 30},
        )

        assert response.status_code == 200
        feed_cfg = mock_pipeline.call_args.args[0]
        gen_request = mock_pipeline.call_args.args[1]
        assert gen_request.max_age_hours == expected_hours
        if expected_weights is not None:
            assert feed_cfg.rank_request_template is not None
            assert [
                model.weight for model in feed_cfg.rank_request_template.models
            ] == pytest.approx(expected_weights)
        elif feed_cfg.rank_request_template is not None:
            assert [model.weight for model in feed_cfg.rank_request_template.models] == [1.0, 1.0]


class TestGetFeedSkeletonMetrics:
    """Feed renders emit exactly one success or failure counter."""

    @pytest.fixture(autouse=True)
    def _fake_metric_collector(self):
        from typing import cast

        self.mc = FakeMetricCollector()
        set_metric_collector(cast(MetricCollector, self.mc))
        yield
        set_metric_collector(None)

    @pytest.fixture(autouse=True)
    def _mock_firestore_upsert(self):
        with (
            patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock),
            patch("app.routers.xrpc.upsert_feed_activity", new_callable=AsyncMock),
        ):
            yield

    def test_success_records_success_count(self):
        with (
            _patch_unranked_your_feed_generators(_make_candidates("p", 2)),
            patch(
                "app.routers.xrpc.verify_auth_header",
                new_callable=AsyncMock,
                return_value="did:plc:user",
            ),
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
            )

        assert response.status_code == 200
        success_calls = [call for call in self.mc.calls if call[0] == "feed.render.success_count"]
        assert len(success_calls) == 1
        assert success_calls[0][2]["feed_name"] == FEED_RKEY

    def test_degraded_render_records_primary_stage_and_component(self):
        candidates = [
            candidate.model_copy(update={"politics_score": 0.1})
            for candidate in _make_candidates("p", 3, with_embedding=True)
        ]

        with (
            _patch_unranked_your_feed_generators(candidates),
            patch(
                "app.lib.slate_pipeline.run_predict",
                new_callable=AsyncMock,
                side_effect=RuntimeError("inference down"),
            ),
            patch(
                "app.routers.xrpc.verify_auth_header",
                new_callable=AsyncMock,
                return_value="did:plc:user",
            ),
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI},
            )

        assert response.status_code == 200
        degraded_calls = [call for call in self.mc.calls if call[0] == "feed.render.degraded_count"]
        assert degraded_calls == [
            (
                "feed.render.degraded_count",
                1,
                {
                    "feed_name": RANKED_FEED_RKEY,
                    "stage": "rank",
                    "component": "RuntimeError",
                },
            )
        ]

    def test_unknown_feed_records_failure_count_400(self):
        response = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": f"at://{SERVICE_DID}/app.bsky.feed.generator/nonexistent"},
        )

        assert response.status_code == 400
        failure_calls = [call for call in self.mc.calls if call[0] == "feed.render.failure_count"]
        assert len(failure_calls) == 1
        assert failure_calls[0][2] == {
            "feed_name": "unknown",
            "status_code": "400",
        }

    def test_auth_failure_records_failure_count_401(self):
        with patch(
            "app.routers.xrpc.verify_auth_header",
            new_callable=AsyncMock,
            return_value=None,
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
            )

        assert response.status_code == 401
        failure_calls = [call for call in self.mc.calls if call[0] == "feed.render.failure_count"]
        assert len(failure_calls) == 1
        assert failure_calls[0][2] == {
            "feed_name": FEED_RKEY,
            "status_code": "401",
        }

    def test_logged_out_render_records_success_not_failure(self):
        """A public feed's explainer is a served feed, not a failed one — logged-out
        traffic must not read as a failure spike on the dashboards (issue #384)."""
        response = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": RANKED_FEED_URI},
        )

        assert response.status_code == 200
        assert not [call for call in self.mc.calls if call[0] == "feed.render.failure_count"]
        success_calls = [call for call in self.mc.calls if call[0] == "feed.render.success_count"]
        assert len(success_calls) == 1
        assert success_calls[0][2]["feed_name"] == RANKED_FEED_RKEY

    def test_pipeline_timeout_records_failure_count_504(self, monkeypatch):
        monkeypatch.setenv("GE_FEED_REQUEST_TIMEOUT_SEC", "0.05")

        async def _slow_generate(*args, **kwargs):
            await asyncio.sleep(1)

        with (
            patch(
                "app.lib.candidates.generate.get_generator",
                side_effect=lambda name: AsyncMock(generate=_slow_generate),
            ),
            patch(
                "app.routers.xrpc.verify_auth_header",
                new_callable=AsyncMock,
                return_value="did:plc:user",
            ),
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
            )

        assert response.status_code == 504
        failure_calls = [call for call in self.mc.calls if call[0] == "feed.render.failure_count"]
        assert len(failure_calls) == 1
        assert failure_calls[0][2] == {
            "feed_name": FEED_RKEY,
            "status_code": "504",
        }

    def test_failure_records_no_success_count(self):
        client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": f"at://{SERVICE_DID}/app.bsky.feed.generator/nonexistent"},
        )

        assert [call for call in self.mc.calls if call[0] == "feed.render.success_count"] == []

    def _request_calls(self):
        return [call for call in self.mc.calls if call[0] == "feed.request.duration_ms"]

    @pytest.mark.parametrize(
        ("params", "labels"),
        [
            ({}, {"page": "first", "surface": "feed", "status": "2xx"}),
            ({"limit": 8}, {"page": "first", "surface": "explore", "status": "2xx"}),
            ({"limit": 1}, {"page": "check", "surface": "feed", "status": "2xx"}),
            ({"cursor": "not-a-cursor"}, {"page": "cursor", "surface": "feed", "status": "4xx"}),
        ],
    )
    def test_request_duration_carries_request_shape(self, params, labels):
        with (
            _patch_unranked_your_feed_generators(_make_candidates("p", 2)),
            patch(
                "app.routers.xrpc.verify_auth_header",
                new_callable=AsyncMock,
                return_value="did:plc:user",
            ),
        ):
            client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, **params},
            )

        ((_, duration_ms, attrs),) = self._request_calls()
        assert duration_ms >= 0
        assert attrs == {"traffic": "real", **labels}

    def test_request_duration_excludes_auth(self):
        async def _slow_auth(*args, **kwargs):
            await asyncio.sleep(0.2)
            return "did:plc:user"

        with (
            _patch_unranked_your_feed_generators(_make_candidates("p", 2)),
            patch("app.routers.xrpc.verify_auth_header", side_effect=_slow_auth),
        ):
            client.get("/xrpc/app.bsky.feed.getFeedSkeleton", params={"feed": FEED_URI})

        ((_, duration_ms, _),) = self._request_calls()
        assert duration_ms < 200

    def test_no_request_duration_before_authentication(self):
        """A request rejected at auth never started generating, so it is not timed."""
        with patch(
            "app.routers.xrpc.verify_auth_header",
            new_callable=AsyncMock,
            return_value=None,
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
            )

        assert response.status_code == 401
        assert self._request_calls() == []


class TestDevSession:
    """The development stand-in for a signed-in user (dev_session_did).

    Distinct from the probe bypass on purpose: a probe is monitoring traffic
    excluded from user data, while this has to be indistinguishable from a real
    session downstream so the snapshot/user-record path can be exercised
    locally.
    """

    def _request(self, headers: dict[str, str]):
        from unittest.mock import MagicMock

        request = MagicMock()
        request.headers = headers
        return request

    def test_disabled_when_no_secret_is_configured(self, monkeypatch):
        from ..routers.xrpc import dev_session_did

        monkeypatch.delenv("GE_DEV_SESSION_SECRET", raising=False)
        request = self._request({"X-Dev-Session": "anything", "X-Dev-Session-DID": "did:plc:abc"})
        assert dev_session_did(request) is None

    def test_ignores_a_wrong_secret(self, monkeypatch):
        from ..routers.xrpc import dev_session_did

        monkeypatch.setenv("GE_DEV_SESSION_SECRET", "correct")
        request = self._request({"X-Dev-Session": "wrong", "X-Dev-Session-DID": "did:plc:abc"})
        assert dev_session_did(request) is None

    def test_ignores_a_request_with_no_headers(self, monkeypatch):
        from ..routers.xrpc import dev_session_did

        monkeypatch.setenv("GE_DEV_SESSION_SECRET", "correct")
        assert dev_session_did(self._request({})) is None

    def test_returns_the_did_when_the_secret_matches(self, monkeypatch):
        from ..routers.xrpc import dev_session_did

        monkeypatch.setenv("GE_DEV_SESSION_SECRET", "correct")
        request = self._request({"X-Dev-Session": "correct", "X-Dev-Session-DID": "did:plc:abc"})
        assert dev_session_did(request) == "did:plc:abc"

    def test_rejects_a_did_that_is_not_did_plc(self, monkeypatch):
        # The secret matched, so this is a developer mistake worth reporting
        # rather than stray traffic to ignore.
        from fastapi import HTTPException

        from ..routers.xrpc import dev_session_did

        monkeypatch.setenv("GE_DEV_SESSION_SECRET", "correct")
        request = self._request(
            {"X-Dev-Session": "correct", "X-Dev-Session-DID": "alice.bsky.social"}
        )
        with pytest.raises(HTTPException) as excinfo:
            dev_session_did(request)
        assert excinfo.value.status_code == 400


class TestDevSessionStartupGuard:
    """It must be impossible to serve deployed traffic with this enabled."""

    @pytest.mark.asyncio
    async def test_refuses_to_start_when_enabled_in_a_deployed_environment(self, monkeypatch):
        from ..main import app, lifespan

        monkeypatch.setenv("GE_DEV_SESSION_SECRET", "anything")
        monkeypatch.setenv("GE_ELASTICSEARCH_API_KEY", "k")
        monkeypatch.setenv("GE_FEED_CONTEXT_SECRET", "s")
        monkeypatch.setenv("ENVIRONMENT", "prod")

        with pytest.raises(RuntimeError, match="GE_DEV_SESSION_SECRET"):
            async with lifespan(app):
                pass

    def test_deployed_environment_is_fine_without_it(self, monkeypatch):
        # Guard must key on the variable, not merely on being deployed. This
        # calls the guard directly rather than entering the lifespan: a clean
        # startup goes on to build real GCP clients, which needs credentials
        # CI doesn't have.
        from ..main import _reject_dev_session_secret_in_deployment

        monkeypatch.delenv("GE_DEV_SESSION_SECRET", raising=False)
        monkeypatch.setenv("ENVIRONMENT", "prod")

        _reject_dev_session_secret_in_deployment()

    def test_local_environment_may_set_it(self, monkeypatch):
        from ..main import _reject_dev_session_secret_in_deployment

        monkeypatch.setenv("GE_DEV_SESSION_SECRET", "anything")
        monkeypatch.delenv("ENVIRONMENT", raising=False)
        monkeypatch.delenv("GE_ENVIRONMENT", raising=False)

        _reject_dev_session_secret_in_deployment()


class TestPosthogTracking:
    """Verify PostHog events are emitted from XRPC background handlers."""

    @pytest.mark.asyncio
    async def test_record_session_calls_track_session(self):
        from unittest.mock import AsyncMock, MagicMock, patch

        from ..routers.xrpc import _record_session

        db = AsyncMock()
        request = MagicMock()
        request.app.state.id_resolver = AsyncMock()
        did_doc = MagicMock()
        did_doc.get_handle.return_value = "alice.bsky.app"
        request.app.state.id_resolver.did.resolve = AsyncMock(return_value=did_doc)

        mock_client = MagicMock()
        with patch("app.routers.xrpc.get_posthog_client", return_value=mock_client):
            with patch("app.routers.xrpc.track_session") as mock_track:
                await _record_session(request, "did:plc:abc", "your-feed", db, requested_limit=30)
                mock_track.assert_called_once()
                call_kwargs = mock_track.call_args
                assert call_kwargs.args[0] is mock_client
                assert call_kwargs.args[1] == "did:plc:abc"
                assert call_kwargs.args[2] == "alice.bsky.app"
                assert call_kwargs.args[3] == "your-feed"

    @pytest.mark.asyncio
    async def test_record_session_reports_page_size_and_cursor_state(self):
        """The limit and cursor presence ride along on feedLoaded.

        They are how traffic is attributed to a surface in the Bluesky app:
        each one asks for a different number of posts.
        """
        from unittest.mock import AsyncMock, MagicMock, patch

        from ..routers.xrpc import _record_session

        db = AsyncMock()
        request = MagicMock()
        request.app.state.id_resolver = AsyncMock()
        did_doc = MagicMock()
        did_doc.get_handle.return_value = "alice.bsky.app"
        request.app.state.id_resolver.did.resolve = AsyncMock(return_value=did_doc)

        with (
            patch("app.routers.xrpc.get_posthog_client", return_value=MagicMock()),
            patch("app.routers.xrpc.upsert_user", new=AsyncMock()),
            patch("app.routers.xrpc.upsert_feed_activity", new=AsyncMock()),
            patch("app.routers.xrpc.track_session") as mock_track,
        ):
            await _record_session(
                request,
                "did:plc:abc",
                "your-feed",
                db,
                requested_limit=15,
                is_initial_load=False,
            )

        assert mock_track.call_args.kwargs["requested_limit"] == 15
        assert mock_track.call_args.kwargs["has_cursor"] is True

    @pytest.mark.asyncio
    async def test_record_session_survives_handle_resolution_failure(self):
        """A DID that won't resolve must not cost us the session record.

        Resolution goes over the network to the PLC directory, so it fails for
        reasons unrelated to the user existing. Before this, one such failure
        skipped the user upsert, the feed-activity write and the analytics
        event outright.
        """
        from unittest.mock import AsyncMock, MagicMock, patch

        from ..routers.xrpc import _record_session

        db = AsyncMock()
        request = MagicMock()
        request.app.state.id_resolver = AsyncMock()
        request.app.state.id_resolver.did.resolve = AsyncMock(
            side_effect=RuntimeError("PLC directory unavailable")
        )

        with patch("app.routers.xrpc.get_posthog_client", return_value=MagicMock()):
            with patch("app.routers.xrpc.track_session") as mock_track:
                with patch("app.routers.xrpc.upsert_user", new=AsyncMock()) as mock_upsert:
                    with patch(
                        "app.routers.xrpc.upsert_feed_activity", new=AsyncMock()
                    ) as mock_activity:
                        await _record_session(
                            request, "did:plc:abc", "your-feed", db, requested_limit=30
                        )

        mock_upsert.assert_awaited_once()
        upsert_args = mock_upsert.await_args
        assert upsert_args is not None
        # The DID is the identity; the handle is enrichment we simply lack.
        assert upsert_args.args[1] == "did:plc:abc"
        assert upsert_args.args[2] is None
        mock_activity.assert_awaited_once()
        mock_track.assert_called_once()
        assert mock_track.call_args.args[2] is None

    @pytest.mark.asyncio
    async def test_record_interactions_calls_track_interaction(self):
        from unittest.mock import AsyncMock, MagicMock, patch

        from ..lib.feed_context import FeedContextPayload, encode_feed_context
        from ..routers.xrpc import Interaction, _record_interactions

        feed_context = encode_feed_context(
            FeedContextPayload(did="did:plc:abc", feed="your-feed", rid="reqid123", iat=0)
        )

        ix = Interaction(
            item="at://did/post/1",
            event="app.bsky.feed.defs#interactionLike",
            feed_context=feed_context,
        )

        db = AsyncMock()
        mock_client = MagicMock()
        with patch("app.routers.xrpc.get_posthog_client", return_value=mock_client):
            with patch("app.routers.xrpc.track_interaction") as mock_track:
                await _record_interactions(db, [ix])
                mock_track.assert_called_once()
                call_kwargs = mock_track.call_args
                assert call_kwargs.args[0] is mock_client
                assert call_kwargs.args[1] == "did:plc:abc"
                assert call_kwargs.args[2] == "interactionLike"
                assert call_kwargs.args[3] == "your-feed"
                assert call_kwargs.args[4] == "at://did/post/1"


class TestCandidateBatch:
    """Every authenticated feed uses the same 200-candidate cap."""

    @pytest.fixture(autouse=True)
    def _mock_authenticated_user(self):
        with patch(
            "app.routers.xrpc.verify_auth_header",
            new_callable=AsyncMock,
            return_value="did:plc:testuser",
        ):
            yield

    @pytest.fixture(autouse=True)
    def _mock_firestore(self):
        with (
            patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock),
            patch("app.routers.xrpc.upsert_feed_activity", new_callable=AsyncMock),
            patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=None),
        ):
            yield

    @pytest.mark.parametrize("has_posthog_client", [False, True])
    def test_initial_candidate_batch(self, has_posthog_client):
        from ..lib.slate_pipeline import PipelineResult

        pipeline = AsyncMock(return_value=PipelineResult([], []))
        flags = _feature_flags(False)
        with (
            patch(
                "app.routers.xrpc.get_posthog_client",
                return_value=MagicMock() if has_posthog_client else None,
            ),
            patch("app.routers.xrpc.evaluate_feature_flags", return_value=flags),
            patch("app.lib.slate_pipeline.run_ranking_pipeline", pipeline),
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI, "limit": 50},
            )

        assert response.status_code == 200
        assert pipeline.call_args.args[1].num_candidates == 200

    def test_cursor_regeneration_batch(self):
        from ..lib.slate_pipeline import PipelineResult

        cache_id = "candidate-batch-regeneration"
        app.state.feed_cache._docs[cache_id] = FeedCacheDocument(
            items=["at://cached/1"],
            expires_at=datetime.now(UTC) + timedelta(minutes=10),
            user_did="did:plc:testuser",
            feed_name=RANKED_FEED_RKEY,
        )
        cursor = FeedCursor(id=cache_id, offset=1).encode()
        pipeline = AsyncMock(return_value=PipelineResult([], []))
        flags = _feature_flags(False)
        with (
            patch("app.routers.xrpc.get_posthog_client", return_value=MagicMock()),
            patch("app.routers.xrpc.evaluate_feature_flags", return_value=flags),
            patch("app.lib.slate_pipeline.run_ranking_pipeline", pipeline),
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={
                    "feed": RANKED_FEED_URI,
                    "limit": 50,
                    "cursor": cursor,
                },
            )

        assert response.status_code == 200
        assert pipeline.call_args.args[1].num_candidates == 200

    def test_candidate_batch_for_other_feeds(self):
        from ..lib.slate_pipeline import PipelineResult

        pipeline = AsyncMock(return_value=PipelineResult([], []))
        evaluate_flags = MagicMock(return_value=_feature_flags(False))
        posthog_client = MagicMock()
        with (
            patch("app.routers.xrpc.get_posthog_client", return_value=posthog_client),
            patch("app.routers.xrpc.evaluate_feature_flags", evaluate_flags),
            patch("app.lib.slate_pipeline.run_ranking_pipeline", pipeline),
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": BEST_OF_FRIENDS_FEED_URI, "limit": 50},
            )

        assert response.status_code == 200
        evaluate_flags.assert_called_once_with(
            posthog_client,
            "did:plc:testuser",
            ["fail-fast-feed"],
        )
        assert pipeline.call_args.args[1].num_candidates == 200


class TestFailFastFeatureFlag:
    """Verify that get_feed_skeleton evaluates the PostHog flag and wires it to fail_fast()."""

    @pytest.fixture(autouse=True)
    def _mock_authenticated_user(self):
        with patch(
            "app.routers.xrpc.verify_auth_header",
            new_callable=AsyncMock,
            return_value="did:plc:testuser",
        ):
            yield

    @pytest.fixture(autouse=True)
    def _mock_firestore_upsert(self):
        with (
            patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock),
            patch("app.routers.xrpc.upsert_feed_activity", new_callable=AsyncMock),
            patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=None),
        ):
            yield

    @pytest.fixture(autouse=True)
    def _mock_pipeline(self):
        empty_snapshot = MagicMock()
        empty_snapshot.items = []
        empty_snapshot.generator_diagnostics = []
        empty_snapshot.items_meta = []
        with patch(
            "app.routers.xrpc._run_pipeline_capturing",
            new_callable=AsyncMock,
            return_value=(empty_snapshot, []),
        ):
            yield

    @pytest.mark.parametrize("limit", [1, 9, 30])
    def test_flag_enabled_calls_set_fail_fast_true(self, limit):
        """When PostHog returns True for the user, set_fail_fast_for_request(True) is called."""
        mock_ph = MagicMock()
        flags = _feature_flags(True)

        with (
            patch("app.routers.xrpc.get_posthog_client", return_value=mock_ph),
            patch(
                "app.routers.xrpc.evaluate_feature_flags",
                return_value=flags,
            ) as evaluate_flags,
            patch("app.routers.xrpc.set_fail_fast_for_request") as mock_set,
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI, "limit": limit},
            )

        assert response.status_code == 200
        evaluate_flags.assert_called_once_with(mock_ph, "did:plc:testuser", ["fail-fast-feed"])
        flags.get_flag.assert_called_once_with("fail-fast-feed")
        mock_set.assert_called_once_with(True)

    @pytest.mark.parametrize("feed_uri", [RANKED_FEED_URI, BEST_OF_FRIENDS_FEED_URI])
    @pytest.mark.parametrize("limit", [2, 8])
    def test_explore_previews_use_defaults_without_evaluating_flags(self, feed_uri, limit):
        """Explore prefetches skip PostHog even for users whose flag would be enabled."""
        flags = _feature_flags(True)
        with (
            patch("app.routers.xrpc.get_posthog_client", return_value=MagicMock()),
            patch(
                "app.routers.xrpc.evaluate_feature_flags",
                return_value=flags,
            ) as evaluate_flags,
            patch("app.routers.xrpc.set_fail_fast_for_request") as mock_set,
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": feed_uri, "limit": limit},
            )

        assert response.status_code == 200
        evaluate_flags.assert_not_called()
        flags.get_flag.assert_not_called()
        mock_set.assert_called_once_with(False)

    @pytest.mark.parametrize("limit", [2, 8])
    def test_small_cursor_pages_still_evaluate_flags(self, limit):
        from .xrpc import _configured_generation

        # A small continuation page is scrolling, so it still uses the user's flags.
        cache_id = "small-cursor-feature-flags"
        uris = [f"at://cached/{index}" for index in range(10)]
        app.state.feed_cache._docs[cache_id] = FeedCacheDocument(
            items=uris,
            expires_at=datetime.now(UTC) + timedelta(minutes=10),
            user_did="did:plc:testuser",
            feed_name=RANKED_FEED_RKEY,
            preference_fingerprint=_configured_generation(
                RANKED_FEED_RKEY, None
            ).preference_fingerprint,
        )
        cursor = FeedCursor(id=cache_id, offset=1).encode()
        mock_ph = MagicMock()
        flags = _feature_flags(True)

        with (
            patch("app.routers.xrpc.get_posthog_client", return_value=mock_ph),
            patch(
                "app.routers.xrpc.evaluate_feature_flags",
                return_value=flags,
            ) as evaluate_flags,
            patch("app.routers.xrpc.set_fail_fast_for_request") as mock_set,
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI, "limit": limit, "cursor": cursor},
            )

        assert response.status_code == 200
        assert [item["post"] for item in response.json()["feed"]] == uris[1 : 1 + limit]
        evaluate_flags.assert_called_once_with(mock_ph, "did:plc:testuser", ["fail-fast-feed"])
        flags.get_flag.assert_called_once_with("fail-fast-feed")
        mock_set.assert_called_once_with(True)

    @pytest.mark.parametrize(
        ("flag_value", "expected_fail_fast"),
        [(False, False), (None, False), ("enabled", True), ("", False)],
    )
    def test_flag_value_preserves_boolean_coercion(self, flag_value, expected_fail_fast):
        """Missing flags and multivariate values keep their previous boolean behavior."""
        mock_ph = MagicMock()
        flags = _feature_flags(flag_value)

        with (
            patch("app.routers.xrpc.get_posthog_client", return_value=mock_ph),
            patch(
                "app.routers.xrpc.evaluate_feature_flags",
                return_value=flags,
            ),
            patch("app.routers.xrpc.set_fail_fast_for_request") as mock_set,
        ):
            client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI},
            )

        flags.get_flag.assert_called_once_with("fail-fast-feed")
        mock_set.assert_called_once_with(expected_fail_fast)

    def test_failed_flag_evaluation_calls_set_fail_fast_false(self):
        with (
            patch("app.routers.xrpc.get_posthog_client", return_value=MagicMock()),
            patch("app.routers.xrpc.evaluate_feature_flags", return_value=None),
            patch("app.routers.xrpc.set_fail_fast_for_request") as mock_set,
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI},
            )

        assert response.status_code == 200
        mock_set.assert_called_once_with(False)

    def test_none_posthog_client_calls_set_fail_fast_false(self):
        """When PostHog client is None (local dev), set_fail_fast_for_request(False) is called."""
        flags = _feature_flags(True)
        with (
            patch("app.routers.xrpc.get_posthog_client", return_value=None),
            patch(
                "app.routers.xrpc.evaluate_feature_flags", return_value=flags
            ) as evaluate_flags,
            patch("app.routers.xrpc.set_fail_fast_for_request") as mock_set,
        ):
            client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI},
            )

        evaluate_flags.assert_not_called()
        flags.get_flag.assert_not_called()
        mock_set.assert_called_once_with(False)


# ---------------------------------------------------------------------------
# Logged-out requests
# ---------------------------------------------------------------------------


class TestLoggedOut:
    """What a signed-out Bluesky visitor gets from getFeedSkeleton (issue #384).

    Every request here has no Authorization header, which is exactly how the
    AppView calls us when nobody is signed in.
    """

    def _patch_random_generator(self, candidates):
        generator = AsyncMock()
        generator.generate.return_value = CandidateResult(
            generator_name="random_posts", candidates=candidates
        )
        return patch("app.lib.candidates.generate.get_generator", return_value=generator)

    @pytest.mark.parametrize("feed_uri", [RANKED_FEED_URI, BEST_OF_FRIENDS_FEED_URI])
    def test_personalized_feed_serves_only_the_explainer_post(self, feed_uri):
        with patch("app.lib.candidates.generate.get_generator") as get_generator:
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": feed_uri},
            )

        assert resp.status_code == 200
        # One post, no cursor (this is the whole feed) and no feedContext —
        # there is no user to attribute an interaction to.
        assert resp.json() == {"feed": [{"post": LOGGED_OUT_POST_URI}]}
        get_generator.assert_not_called()

    def test_feed_can_override_the_explainer_post(self):
        from app.routers import xrpc as xrpc_mod

        override = "at://did:plc:explainer/app.bsky.feed.post/loggedout"
        patched_feeds = {
            **FEEDS,
            "your-feed": FEEDS["your-feed"].model_copy(update={"logged_out_post_uri": override}),
        }
        with patch.object(xrpc_mod, "FEEDS", patched_feeds):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI},
            )

        assert [item["post"] for item in resp.json()["feed"]] == [override]

    def test_explainer_response_touches_no_user_data(self):
        with (
            patch("app.routers.xrpc.get_user", new_callable=AsyncMock) as get_user_mock,
            patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock) as upsert_mock,
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI},
            )

        assert resp.status_code == 200
        get_user_mock.assert_not_awaited()
        upsert_mock.assert_not_awaited()

    def test_private_feed_still_requires_auth(self):
        """Development feeds nobody should see stay 401 rather than explaining themselves."""
        resp = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": FEED_URI},
        )

        assert resp.status_code == 401

    def test_random_feed_serves_posts_without_auth(self):
        candidates = _make_candidates("did:plc:a", 5, "random_posts")
        with self._patch_random_generator(candidates):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANDOM_FEED_URI, "limit": 10},
            )

        assert resp.status_code == 200
        items = resp.json()["feed"]
        posts = [item["post"] for item in items]
        assert posts[0] == FEEDS["random"].pinned_post_uri
        assert "at://did:plc:a/0" in posts
        # No feedContext: interactions reported for these can't be attributed.
        assert all("feedContext" not in item for item in items)

    def test_random_feed_records_nothing_for_an_anonymous_caller(self):
        candidates = _make_candidates("did:plc:a", 5, "random_posts")
        flags = _feature_flags(True)
        with (
            self._patch_random_generator(candidates),
            patch("app.routers.xrpc.get_posthog_client", return_value=MagicMock()),
            patch(
                "app.routers.xrpc.evaluate_feature_flags", return_value=flags
            ) as evaluate_flags,
            patch("app.routers.xrpc.set_fail_fast_for_request") as set_fail_fast,
            patch("app.routers.xrpc.get_user", new_callable=AsyncMock) as get_user_mock,
            patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock) as upsert_mock,
            patch("app.routers.xrpc.merge_feed_snapshot", new_callable=AsyncMock) as snapshot_mock,
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANDOM_FEED_URI, "limit": 10},
            )

        assert resp.status_code == 200
        evaluate_flags.assert_not_called()
        flags.get_flag.assert_not_called()
        set_fail_fast.assert_called_once_with(False)
        get_user_mock.assert_not_awaited()
        upsert_mock.assert_not_awaited()
        snapshot_mock.assert_not_awaited()

    def test_random_feed_pages_without_auth(self):
        candidates = _make_candidates("did:plc:a", 12, "random_posts")
        with self._patch_random_generator(candidates):
            first = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANDOM_FEED_URI, "limit": 9},
            ).json()
            assert first["cursor"]
            second = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANDOM_FEED_URI, "limit": 5, "cursor": first["cursor"]},
            ).json()

        first_posts = [item["post"] for item in first["feed"]]
        second_posts = [item["post"] for item in second["feed"]]
        assert second_posts
        assert not set(first_posts) & set(second_posts)

    def test_explainer_is_tagged_as_logged_out_traffic(self):
        """Metrics recorded on this path carry traffic=logged_out, so signed-out
        views can be told apart from real ones on the dashboards."""
        with patch("app.routers.xrpc.set_traffic") as set_traffic_mock:
            client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI},
            )

        set_traffic_mock.assert_called_once_with("logged_out")

    def test_anonymous_feed_is_tagged_as_logged_out_traffic(self):
        candidates = _make_candidates("did:plc:a", 5, "random_posts")
        with (
            self._patch_random_generator(candidates),
            patch("app.routers.xrpc.set_traffic") as set_traffic_mock,
        ):
            client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANDOM_FEED_URI, "limit": 10},
            )

        set_traffic_mock.assert_called_once_with("logged_out")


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
    xrpc._clear_initial_request_cache()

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
    for name, mock in mocks.items():
        monkeypatch.setattr(xrpc, name, mock)

    async def load(limit, cursor=None):
        response = await xrpc.get_feed_skeleton(
            request=request, feed=EXPLORE_FEED_URI, limit=limit, cursor=cursor
        )
        # Wait for the real session/discard background handlers before checking writes.
        await asyncio.gather(*xrpc._background_tasks)
        return response

    yield SimpleNamespace(
        db=db, cache=cache, user=user, request=request, snapshot=snapshot, load=load, **mocks
    )
    xrpc._clear_initial_request_cache()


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
    await asyncio.gather(*xrpc._background_tasks)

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
        preference_fingerprint=xrpc._configured_generation(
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
        preference_fingerprint=xrpc._configured_generation(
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
        preference_fingerprint=xrpc._configured_generation(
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
    monkeypatch.setattr(xrpc, "record_interactions", record_interactions)
    monkeypatch.setattr(xrpc, "record_seen_posts", record_seen_posts)
    monkeypatch.setattr(xrpc, "record_user_post_seen", record_user_post_seen)
    track_interaction = MagicMock()
    monkeypatch.setattr(xrpc, "track_interaction", track_interaction)

    await xrpc.send_interactions(
        request=state.request,
        body=xrpc.SendInteractionsRequest(
            interactions=[
                xrpc.Interaction(
                    item=post.post,
                    event="app.bsky.feed.defs#interactionSeen",
                    feed_context=post.feed_context,
                )
            ]
        ),
    )
    await asyncio.gather(*xrpc._background_tasks)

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


class TestReadySlateShadowMetric:
    """``_record_ready_slate_shadow`` measures issue #633's would-be hit rate."""

    def _record(self, previous):
        collector = MagicMock()
        with patch("app.routers.xrpc.get_metric_collector", return_value=collector):
            xrpc._record_ready_slate_shadow(previous)
        return collector

    def _activity(self, **fields):
        from ..documents import FeedActivityDocument

        return FeedActivityDocument(feed_name="your-feed", **fields)

    def test_records_age_of_previous_render_and_newer_check(self):
        now = datetime.now(UTC)
        previous = self._activity(
            last_render_at=now - timedelta(minutes=40),
            last_check_at=now - timedelta(minutes=5),
        )

        collector = self._record(previous)

        calls = {
            call.kwargs["basis"]: call.args[1]
            for call in collector.record.call_args_list
            if call.args[0] == xrpc.READY_SLATE_SHADOW_METRIC
        }
        assert calls["renders"] == pytest.approx(40 * 60, abs=5)
        assert calls["renders_or_checks"] == pytest.approx(5 * 60, abs=5)

    def test_check_older_than_render_does_not_lower_the_age(self):
        now = datetime.now(UTC)
        previous = self._activity(
            last_render_at=now - timedelta(minutes=3),
            last_check_at=now - timedelta(hours=2),
        )

        collector = self._record(previous)

        ages = [
            call.args[1]
            for call in collector.record.call_args_list
            if call.args[0] == xrpc.READY_SLATE_SHADOW_METRIC
        ]
        assert ages == [pytest.approx(180, abs=5), pytest.approx(180, abs=5)]

    @pytest.mark.parametrize("has_document", [False, True])
    def test_no_prior_render_is_counted_not_timed(self, has_document):
        previous = self._activity() if has_document else None

        collector = self._record(previous)

        collector.record.assert_called_once_with("feed.ready_slate.shadow_no_prior_count", 1)


class TestCursorPrefetch:
    """The next batch of a cursor session is generated ahead of the reader."""

    @pytest.fixture(autouse=True)
    def _authenticated_caller(self):
        with (
            patch(
                "app.routers.xrpc.verify_auth_header",
                new_callable=AsyncMock,
                return_value="did:plc:testuser",
            ),
            patch("app.routers.xrpc.upsert_user", new_callable=AsyncMock),
            patch("app.routers.xrpc.upsert_feed_activity", new_callable=AsyncMock),
            patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=None),
        ):
            yield

    def _session(self, items: list[str], **update) -> FeedCacheDocument:
        now = datetime.now(UTC)
        return FeedCacheDocument(
            items=items,
            items_meta=[PipelineItemMeta(at_uri=uri) for uri in items],
            user_did="did:plc:testuser",
            feed_name=FEED_RKEY,
            generated_at=now,
            expires_at=now + timedelta(minutes=10),
            preference_fingerprint=xrpc._configured_generation(
                FEED_RKEY, None
            ).preference_fingerprint,
        ).model_copy(update=update)

    def _generated(self, uris: list[str]) -> FeedSnapshotDocument:
        now = datetime.now(UTC)
        return FeedSnapshotDocument(
            request_id="s",
            items=uris,
            items_meta=[PipelineItemMeta(at_uri=uri) for uri in uris],
            feed_name=FEED_RKEY,
            generated_at=now,
            expires_at=now + timedelta(minutes=10),
        )

    async def _prefetch(self, cache, pipeline_result, **overrides):
        kwargs: dict[str, Any] = dict(
            request_id="s",
            stored_items=["at://a", "at://b"],
            excluded_uris=["at://a", "at://b"],
            exclusions=AsyncMock(return_value=["at://seen"]),
            user_did="did:plc:testuser",
            feed_name=FEED_RKEY,
            limit=2,
            max_age_hours=168,
            generators_override={},
            contextual_pin_uris=set(),
            debug_enabled=False,
            load_test=False,
        )
        kwargs.update(overrides)
        with (
            patch(
                "app.routers.xrpc._run_pipeline_capturing_with_timeout",
                new_callable=AsyncMock,
                return_value=pipeline_result,
            ) as pipeline,
            patch("app.routers.xrpc._stamp_feed_activity", new_callable=AsyncMock),
            patch("app.routers.xrpc.merge_feed_snapshot", new_callable=AsyncMock),
            patch("app.routers.xrpc._record_discarded", new_callable=AsyncMock) as discarded,
        ):
            await xrpc._prefetch_next_batch(
                MagicMock(), MagicMock(), cache, FEEDS[FEED_RKEY], **kwargs
            )
        return pipeline, discarded

    @pytest.mark.asyncio
    async def test_appends_the_next_batch_and_holds_its_discards(self):
        cache = InMemoryFeedCache()
        await cache.store_document("s", self._session(["at://a", "at://b"]))

        pipeline, discarded = await self._prefetch(
            cache, (self._generated(["at://c", "at://d"]), ["at://low"])
        )

        stored = await cache.retrieve_document("s")
        assert stored is not None
        assert stored.items == ["at://a", "at://b", "at://c", "at://d"]
        assert stored.prefetch_started_at is None
        assert stored.pending_discards == ["at://low"]
        assert stored.pending_discards_from == 2
        # Same exclusions as an end-of-batch regeneration: the session plus seen posts.
        assert pipeline.await_args is not None
        gen_request = pipeline.await_args.args[3]
        assert gen_request.exclude_uris == ["at://a", "at://b", "at://seen"]
        discarded.assert_not_called()

    @pytest.mark.asyncio
    async def test_prefetch_labels_do_not_leak_onto_the_spawning_request(self):
        from ..lib.request_context import begin_feed_timing, reset_feed_timing

        timing, token = begin_feed_timing()
        try:
            xrpc.set_request_shape(page="cursor", surface="feed")
            cache = InMemoryFeedCache()
            await cache.store_document("s", self._session(["at://a", "at://b"]))
            await asyncio.create_task(
                self._prefetch(cache, (self._generated(["at://c"]), []))
            )
        finally:
            reset_feed_timing(token)

        assert timing.labels == {"page": "cursor", "surface": "feed"}

    @pytest.mark.asyncio
    async def test_does_nothing_while_another_prefetch_holds_the_lease(self):
        cache = InMemoryFeedCache()
        await cache.store_document(
            "s", self._session(["at://a"], prefetch_started_at=datetime.now(UTC))
        )

        pipeline, _ = await self._prefetch(cache, (self._generated(["at://c"]), []))

        pipeline.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_failed_generation_releases_the_lease(self):
        cache = InMemoryFeedCache()
        await cache.store_document("s", self._session(["at://a"]))
        with patch(
            "app.routers.xrpc._run_pipeline_capturing_with_timeout",
            new_callable=AsyncMock,
            side_effect=TimeoutError(),
        ):
            await xrpc._prefetch_next_batch(
                MagicMock(), MagicMock(), cache, FEEDS[FEED_RKEY],
                request_id="s", stored_items=["at://a"], excluded_uris=["at://a"],
                exclusions=AsyncMock(return_value=[]), user_did="did:plc:testuser",
                feed_name=FEED_RKEY, limit=2, max_age_hours=168, generators_override={},
                contextual_pin_uris=set(), debug_enabled=False, load_test=False,
            )

        stored = await cache.retrieve_document("s")
        assert stored is not None
        assert stored.prefetch_started_at is None
        assert stored.items == ["at://a"]

    @pytest.mark.asyncio
    async def test_held_discards_are_recorded_once_their_batch_is_served(self):
        doc = self._session(
            ["at://a", "at://b", "at://c"], pending_discards=["at://low"], pending_discards_from=2
        )
        spawned = []
        with patch("app.routers.xrpc._spawn_background", side_effect=spawned.append):
            xrpc._record_served_pending_discards(
                MagicMock(), MagicMock(), "s", doc,
                served_through=2, user_did="did:plc:testuser", load_test=False,
            )
            assert spawned == []
            xrpc._record_served_pending_discards(
                MagicMock(), MagicMock(), "s", doc,
                served_through=3, user_did="did:plc:testuser", load_test=False,
            )
        assert len(spawned) == 2
        for coro in spawned:
            coro.close()

    @pytest.mark.asyncio
    async def test_waiting_reader_gets_the_prefetched_batch(self, monkeypatch):
        cache = InMemoryFeedCache()
        await cache.store_document(
            "s", self._session(["at://a"], prefetch_started_at=datetime.now(UTC))
        )
        monkeypatch.setattr(xrpc, "PREFETCH_POLL_SECONDS", 0.01)

        async def finish_prefetch():
            await asyncio.sleep(0.03)
            await cache.append_document("s", ["at://b"], [PipelineItemMeta(at_uri="at://b")])

        finisher = asyncio.create_task(finish_prefetch())
        latest = await xrpc._wait_for_prefetch(cache, "s", offset=1)
        await finisher

        assert latest is not None
        assert latest.items == ["at://a", "at://b"]

    def test_last_full_page_starts_a_prefetch(self):
        uris = ["at://a", "at://b", "at://c", "at://d", "at://e"]
        app.state.feed_cache._docs["s"] = self._session(uris)
        with (
            patch("app.routers.xrpc._prefetch_next_batch", new_callable=AsyncMock) as prefetch,
            patch(
                "app.routers.xrpc._run_pipeline_capturing_with_timeout", new_callable=AsyncMock
            ) as pipeline,
        ):
            first = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={
                    "feed": FEED_URI,
                    "limit": 2,
                    "cursor": FeedCursor(id="s", offset=0).encode(),
                },
            ).json()
            after_first = prefetch.call_count
            second = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 2, "cursor": first["cursor"]},
            ).json()

        assert [item["post"] for item in first["feed"]] == ["at://a", "at://b"]
        assert [item["post"] for item in second["feed"]] == ["at://c", "at://d"]
        # Page 1 left two full pages in the session; page 2 left less than one.
        assert after_first == 0
        prefetch.assert_called_once()
        assert prefetch.call_args.kwargs["stored_items"] == uris
        pipeline.assert_not_awaited()

    def test_reader_at_the_end_is_served_the_in_flight_prefetch(self):
        app.state.feed_cache._docs["s"] = self._session(
            ["at://a", "at://b"], prefetch_started_at=datetime.now(UTC)
        )
        prefetched = self._session(["at://a", "at://b", "at://c", "at://d"])
        with (
            patch(
                "app.routers.xrpc._wait_for_prefetch",
                new_callable=AsyncMock,
                return_value=prefetched,
            ) as wait,
            patch("app.routers.xrpc._prefetch_next_batch", new_callable=AsyncMock),
            patch(
                "app.routers.xrpc._run_pipeline_capturing_with_timeout", new_callable=AsyncMock
            ) as pipeline,
        ):
            page = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={
                    "feed": FEED_URI,
                    "limit": 2,
                    "cursor": FeedCursor(id="s", offset=2).encode(),
                },
            ).json()

        wait.assert_awaited_once()
        assert [item["post"] for item in page["feed"]] == ["at://c", "at://d"]
        pipeline.assert_not_awaited()


def test_get_feed_skeleton_triggers_freshness_recording_for_probes(monkeypatch):
    record_mock = AsyncMock()
    monkeypatch.setattr("app.routers.xrpc.record_megastream_freshness", record_mock)
    monkeypatch.setenv("GE_PROBE_SECRET", "test-secret")

    app.state.es = AsyncMock()

    with patch("app.routers.xrpc._run_pipeline_capturing_with_timeout") as mock_pipeline:
        mock_pipeline.return_value = (
            FeedSnapshotDocument(
                request_id="test",
                items=["at://post/1"],
                feed_name="your-feed",
                generated_at=datetime.now(UTC),
                expires_at=datetime.now(UTC),
            ),
            [],
        )
        response = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": f"at://{SERVICE_DID}/app.bsky.feed.generator/your-feed"},
            headers={"X-Probe-Secret": "test-secret"},
        )
        assert response.status_code == 200
        record_mock.assert_awaited_once_with(app.state.es)
