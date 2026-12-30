"""Exercise Explore history reuse through both model consumers."""

import asyncio
from datetime import UTC, datetime
from unittest.mock import AsyncMock

import pytest

from ..models import (
    CandidateGenerateRequest,
    CandidatePost,
    FeedConfig,
    GeneratorSpec,
    RankModelSpec,
    RankPredictRequest,
)
from . import user_history_cache as history_module
from .average_user_embedding import AverageUserEmbedding
from .candidates import two_tower
from .embeddings import encode_float32_b64
from .inference import UserEmbeddingResult
from .rankers import heavy_ranker
from .request_cache import request_cache_scope
from .user_history_cache import UserHistory, UserHistoryCache, UserHistoryCacheEntry


class _MemoryHistoryCache(UserHistoryCache):
    def __init__(self):
        super().__init__()
        self.entry: UserHistoryCacheEntry | None = None
        self.reads = 0
        self.writes: list[UserHistory] = []

    async def retrieve(self, user_did: str) -> UserHistoryCacheEntry | None:
        self.reads += 1
        return self.entry

    async def store(self, user_did: str, history: UserHistory) -> None:
        self.writes.append(history)
        self.entry = UserHistoryCacheEntry(history, datetime.now(UTC))


@pytest.mark.asyncio
async def test_explore_consumers_wait_for_shared_history_then_reuse_it(monkeypatch):
    # Keep both consumers and the history loader real. Only persistence,
    # Elasticsearch, and model inference are replaced with local test doubles.
    cache = _MemoryHistoryCache()
    monkeypatch.setattr(history_module, "get_user_history_cache", lambda: cache)
    started = asyncio.Event()
    release = asyncio.Event()
    liked_at = "2026-11-01T00:00:00Z"

    async def fetch_likes(es, user_did, *, limit):
        started.set()
        await release.wait()
        return ["at://liked/1"], [liked_at]

    async def hydrate_history(es, uris, *, index):
        return [("at://liked/1", [0.0, 1.0], "did:plc:author", 12)] if index == "posts" else []

    likes = AsyncMock(side_effect=fetch_likes)
    hydrate = AsyncMock(side_effect=hydrate_history)
    monkeypatch.setattr(history_module, "fetch_recent_liked_post_uris_and_times", likes)
    monkeypatch.setattr(history_module, "fetch_post_embeddings_and_metadata", hydrate)

    prior = AverageUserEmbedding((1.0, 0.0), 2, "1" * 32, "2" * 32, "test-run", 2)
    monkeypatch.setattr(two_tower, "get_average_user_embedding", lambda: prior)
    monkeypatch.setattr(two_tower, "get_average_user_embedding_error", lambda: None)
    for module in (two_tower, heavy_ranker):
        monkeypatch.setattr(module, "get_inference_settings", lambda: ("http://inference", "key"))

    prediction = AsyncMock(
        return_value=UserEmbeddingResult(1, 1, [0.0, 1.0], "1" * 32, "2" * 32)
    )
    candidate = CandidatePost(
        at_uri="at://candidate/1",
        minilm_l12_embedding=encode_float32_b64([1.0, 0.0]),
        author_did="did:plc:candidate-author",
        like_count=3,
    )
    search = AsyncMock(return_value=[candidate])
    rank_prediction = AsyncMock(return_value=[0.5])
    candidate_hydration = AsyncMock()
    monkeypatch.setattr(two_tower, "predict_user_embedding", prediction)
    monkeypatch.setattr(two_tower, "knn_search_posts", search)
    monkeypatch.setattr(heavy_ranker, "predict_heavy_ranker_single_user", rank_prediction)
    monkeypatch.setattr(heavy_ranker, "fetch_post_embeddings_and_metadata", candidate_hydration)
    tower = two_tower.TwoTowerCandidateGenerator("two_tower", "actual")
    ranker = heavy_ranker.HeavyRanker("heavy_ranker", "actual")
    es = object()

    async def run_consumers():
        with history_module.user_history_policy_scope("explore"):
            async with request_cache_scope():
                return await asyncio.gather(
                    tower.generate(es, "did:plc:user"),
                    ranker.predict(es, "did:plc:user", [candidate]),
                )

    consumers = asyncio.create_task(run_consumers())
    try:
        await asyncio.wait_for(started.wait(), timeout=1)
        assert not consumers.done()
        assert cache.reads == 1
        assert cache.writes == []
        likes.assert_awaited_once()
        hydrate.assert_not_awaited()
        prediction.assert_not_awaited()
        search.assert_not_awaited()
        rank_prediction.assert_not_awaited()
        release.set()
        generated, ranked = await asyncio.wait_for(consumers, timeout=1)
    finally:
        release.set()
        await asyncio.gather(consumers, return_exceptions=True)
        await cache.drain()

    assert generated.candidates == [candidate]
    assert ranked.result.rankings[0].at_uri == candidate.at_uri
    assert len(cache.writes) == 1
    history = cache.writes[0]
    assert history.liked_uris == ["at://liked/1"]
    prediction.assert_awaited_once_with(history, base_url="http://inference", api_key="key")
    assert rank_prediction.await_args is not None
    assert rank_prediction.await_args.args[:4] == (
        [[0.0, 1.0]], ["did:plc:author"], [liked_at], [12]
    )
    await run_consumers()

    # A new request consults the shared cache once for both consumers and
    # reuses the history that already personalized the first preview.
    assert cache.reads == 2
    assert len(cache.writes) == 1
    likes.assert_awaited_once()
    assert hydrate.await_count == 2
    assert prediction.await_count == 2
    assert rank_prediction.await_count == 2
    assert rank_prediction.await_args is not None
    assert rank_prediction.await_args.args[:4] == (
        [[0.0, 1.0]], ["did:plc:author"], [liked_at], [12]
    )
    candidate_hydration.assert_not_awaited()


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
