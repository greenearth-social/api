"""Per-generator rank-score normalization in the slate pipeline (issue #572)."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from ..models import (
    CandidateGenerateRequest,
    CandidateGenerateResult,
    CandidatePost,
    GeneratorSpec,
    RankedCandidate,
    RankModelSpec,
    RankPredictRequest,
    RankPredictResult,
    SlateConfig,
)
from .candidates.base import CandidateGenerator, CandidateResult
from .candidates.generate import hydrate_posts
from .candidates.post_features_cache import remember_post_features
from .embeddings import encode_float32_b64
from .feed_debug import FeedDebugRecorder, feed_debug_scope
from .slate_pipeline import (
    finish_slate,
    normalize_scores_by_generator,
    run_pipeline_capturing,
    run_ranking_pipeline,
)

EMBEDDING = encode_float32_b64([0.0] * 383 + [1.0])


def _post(uri: str, score: float, generator: str | None) -> CandidatePost:
    return CandidatePost(
        at_uri=uri, score=score, generator_name=generator, minilm_l12_embedding=EMBEDDING
    )


def _scores(posts: list[CandidatePost]) -> dict[str, float]:
    return {p.at_uri: p.score for p in posts if p.at_uri and p.score is not None}


class TestNormalizeScoresByGenerator:
    def test_each_generator_spans_zero_to_one(self):
        ordered = [
            _post("at://f/1", 0.9, "followed_users"),
            _post("at://f/2", 0.7, "followed_users"),
            _post("at://f/3", 0.5, "followed_users"),
            _post("at://l/1", 0.4, "llm_query_vector"),
            _post("at://l/2", 0.2, "llm_query_vector"),
        ]

        out = normalize_scores_by_generator(ordered)

        assert _scores(out) == pytest.approx(
            {"at://f/1": 1.0, "at://f/2": 0.5, "at://f/3": 0.0, "at://l/1": 1.0, "at://l/2": 0.0}
        )

    def test_resorts_by_normalized_score_and_interleaves_generators(self):
        # Every LLM post scores below every followed-users post before
        # normalization; afterwards the LLM source's best post ties the top.
        ordered = [
            _post("at://f/1", 0.9, "followed_users"),
            _post("at://f/2", 0.7, "followed_users"),
            _post("at://f/3", 0.5, "followed_users"),
            _post("at://l/1", 0.4, "llm_query_vector"),
            _post("at://l/2", 0.3, "llm_query_vector"),
            _post("at://l/3", 0.2, "llm_query_vector"),
        ]

        out = [p.at_uri for p in normalize_scores_by_generator(ordered)]

        # Ties keep the incoming raw-score order (stable sort).
        assert out == ["at://f/1", "at://l/1", "at://f/2", "at://l/2", "at://f/3", "at://l/3"]

    def test_lone_and_constant_groups_map_to_one(self):
        ordered = [
            _post("at://f/1", 0.9, "followed_users"),
            _post("at://f/2", 0.1, "followed_users"),
            _post("at://p/1", 0.3, "popularity"),
            _post("at://t/1", 0.2, "two_tower"),
            _post("at://t/2", 0.2, "two_tower"),
        ]

        out = _scores(normalize_scores_by_generator(ordered))

        assert out["at://p/1"] == 1.0
        assert out["at://t/1"] == 1.0 and out["at://t/2"] == 1.0

    def test_missing_generator_name_forms_its_own_group(self):
        ordered = [
            _post("at://f/1", 0.9, "followed_users"),
            _post("at://x/1", 0.6, None),
            _post("at://x/2", 0.4, None),
            _post("at://f/2", 0.1, "followed_users"),
        ]

        out = _scores(normalize_scores_by_generator(ordered))

        assert out == pytest.approx(
            {"at://f/1": 1.0, "at://x/1": 1.0, "at://x/2": 0.0, "at://f/2": 0.0}
        )

    def test_returns_copies_and_leaves_input_untouched(self):
        ordered = [_post("at://f/1", 0.9, "f"), _post("at://f/2", 0.1, "f")]

        normalize_scores_by_generator(ordered)

        assert [p.score for p in ordered] == [0.9, 0.1]

    def test_empty_input(self):
        assert normalize_scores_by_generator([]) == []


# --- pipeline integration -------------------------------------------------

CANDIDATES = [
    _post("at://f/1", 0.0, "followed_users"),
    _post("at://f/2", 0.0, "followed_users"),
    _post("at://f/3", 0.0, "followed_users"),
    _post("at://l/1", 0.0, "llm_query_vector"),
    _post("at://l/2", 0.0, "llm_query_vector"),
    _post("at://l/3", 0.0, "llm_query_vector"),
]
# Heavy-ranker-style scores: every LLM post below every followed-users post,
# and the weakest LLM post below the 0.15 quality floor.
RANKINGS = RankPredictResult(
    rankings=[
        RankedCandidate(at_uri="at://f/1", rank=1, rank_score=0.9),
        RankedCandidate(at_uri="at://f/2", rank=2, rank_score=0.7),
        RankedCandidate(at_uri="at://f/3", rank=3, rank_score=0.5),
        RankedCandidate(at_uri="at://l/1", rank=4, rank_score=0.4),
        RankedCandidate(at_uri="at://l/2", rank=5, rank_score=0.3),
        RankedCandidate(at_uri="at://l/3", rank=6, rank_score=0.1),
    ]
)


def _slate(**overrides) -> SlateConfig:
    template = RankPredictRequest.model_construct(
        candidates=[],
        models=[RankModelSpec(name="heavy_ranker", weight=1.0)],
        user_did="",
        politics=1.0,
    )
    fields = {
        "rank_request_template": template,
        "diversify": False,
        "min_rank_score": 0.15,
        "max_render_share": 0.5,
    }
    fields.update(overrides)
    return SlateConfig(**fields)


def _gen_request() -> CandidateGenerateRequest:
    return CandidateGenerateRequest(
        generators=[
            GeneratorSpec(name="followed_users", weight=0.5),
            GeneratorSpec(name="llm_query_vector", weight=0.5),
        ],
        user_did="did:plc:user",
        num_candidates=6,
        video_only=False,
        max_age_hours=168,
        exclude_uris=[],
        infill=None,
    )


async def _run(slate: SlateConfig, recorder: FeedDebugRecorder | None = None):
    with (
        patch(
            "app.lib.slate_pipeline.run_generate",
            new_callable=AsyncMock,
            return_value=CandidateGenerateResult(candidates=CANDIDATES),
        ),
        patch(
            "app.lib.slate_pipeline.run_predict",
            new_callable=AsyncMock,
            return_value=RANKINGS,
        ),
    ):
        if recorder is None:
            return await run_ranking_pipeline(
                slate, _gen_request(), MagicMock(), feed_name="your-feed"
            )
        with feed_debug_scope(recorder):
            return await run_ranking_pipeline(
                slate, _gen_request(), MagicMock(), feed_name="your-feed"
            )


@pytest.mark.asyncio
async def test_candidate_fill_metrics_distinguish_feeds():
    collector = MagicMock()
    generator = MagicMock(spec=CandidateGenerator)
    generator.generate = AsyncMock(
        return_value=CandidateResult(generator_name="llm_query_vector", candidates=[])
    )
    request = _gen_request().model_copy(
        update={"generators": [GeneratorSpec(name="llm_query_vector", weight=1.0)]}
    )
    feed_names = ["your-feed", "llm-qv-dev"]

    # Empty retrievals must still identify the feed that requested them.
    with patch("app.lib.metrics._metric_collector", collector):
        for feed_name in feed_names:
            await run_ranking_pipeline(
                _slate(),
                request,
                es=None,
                feed_name=feed_name,
                extra_generators={"llm_query_vector": generator},
            )

    fill_calls = [
        call for call in collector.record.call_args_list
        if call.args[0] == "candidates.generate.fill_share"
    ]
    assert [call.kwargs["feed_name"] for call in fill_calls] == feed_names


@pytest.mark.asyncio
async def test_flag_off_serves_raw_rank_order():
    result = await _run(_slate())

    # Top half by raw score: the LLM source is shut out entirely.
    assert result.uris == ["at://f/1", "at://f/2", "at://f/3"]
    assert result.discarded_uris == ["at://l/3"]


@pytest.mark.asyncio
async def test_flag_on_cuts_on_raw_score_then_grades_each_generator_on_its_curve():
    recorder = FeedDebugRecorder(feed_name="your-feed", regenerated=False)

    result = await _run(_slate(normalize_rank_by_generator=True), recorder)

    # The absolute floor still applies to the raw score ...
    assert result.discarded_uris == ["at://l/3"]
    # ... then survivors interleave: both sources reach the served half.
    assert result.uris == ["at://f/1", "at://l/1", "at://f/2"]
    # Ties (f/1 & l/1 at 1.0, f/3 & l/2 at 0.0) keep the raw-score order.
    assert recorder.order_after_rank == [
        "at://f/1",
        "at://l/1",
        "at://f/2",
        "at://f/3",
        "at://l/2",
    ]
    assert recorder.rank_normalization == [
        ("at://f/1", "followed_users", 0.9, 1.0),
        ("at://l/1", "llm_query_vector", 0.4, 1.0),
        ("at://f/2", "followed_users", 0.7, pytest.approx(0.5)),
        ("at://f/3", "followed_users", 0.5, 0.0),
        ("at://l/2", "llm_query_vector", 0.3, 0.0),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("hydration_error", [None, TimeoutError(), RuntimeError("ES unavailable")])
async def test_only_confirmed_missing_embeddings_are_discarded(hydration_error):
    candidates = [
        *[c.model_copy(update={"politics_score": 0.5}) for c in CANDIDATES],
        CandidatePost(at_uri="at://missing", content="post without an embedding"),
    ]
    collector = MagicMock()

    async def generate(*args, **kwargs):
        return CandidateGenerateResult(candidates=await hydrate_posts(None, candidates))

    with (
        patch("app.lib.slate_pipeline.run_generate", side_effect=generate),
        patch("app.lib.slate_pipeline.run_predict", return_value=RANKINGS) as rank,
        patch("app.lib.slate_pipeline.get_metric_collector", return_value=collector),
        patch(
            "app.lib.candidates.generate.fetch_post_embeddings_and_politics_scores",
            return_value=[],
            side_effect=hydration_error,
        ),
    ):
        result = await run_ranking_pipeline(
            _slate(max_render_share=None), _gen_request(), None, feed_name="your-feed"
        )

    assert result.uris == [c.at_uri for c in CANDIDATES[:-1]]
    assert rank.await_args is not None
    assert [c.at_uri for c in rank.await_args.args[0].candidates] == [
        c.at_uri for c in CANDIDATES
    ]
    expected_invalid = ["at://missing"] if hydration_error is None else []
    assert result.discarded_uris == [*expected_invalid, "at://l/3"]
    # Embedding drops must not inflate the metric for the rank-score floor.
    cutoff_counts = {
        call.kwargs["reason"]: call.args[1]
        for call in collector.record.call_args_list
        if call.args[0] == "feed.slate.cutoff_count"
    }
    assert cutoff_counts == (
        {"missing_embedding": 1, "rank_score": 1}
        if hydration_error is None else {"rank_score": 1}
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("ranked", [True, False])
async def test_confirmed_invalid_posts_are_discarded_even_when_the_ranked_slate_is_empty(ranked):
    candidates = [CandidatePost(at_uri="at://missing", content="post without an embedding")]
    # Source generators that fetch embeddings themselves remember successful
    # lookups too, including posts that have no usable embedding.
    remember_post_features(candidates)
    with (
        patch(
            "app.lib.slate_pipeline.run_generate",
            return_value=CandidateGenerateResult(candidates=candidates),
        ),
        patch("app.lib.slate_pipeline.run_predict") as rank,
    ):
        slate = _slate() if ranked else _slate(rank_request_template=None)
        result = await run_ranking_pipeline(slate, _gen_request(), None, feed_name="your-feed")

    assert result.uris == ([] if ranked else ["at://missing"])
    assert result.discarded_uris == (["at://missing"] if ranked else [])
    rank.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("ranked", "diversify", "hydrates"),
    [(True, False, True), (False, True, True), (False, False, False)],
)
async def test_candidates_are_hydrated_only_when_a_stage_reads_their_features(
    ranked, diversify, hydrates
):
    """Embeddings and topic scores feed ranking and MMR; nothing else reads them."""
    slate = _slate(diversify=diversify) if ranked else _slate(
        rank_request_template=None, diversify=diversify, min_rank_score=None
    )
    generate = AsyncMock(return_value=CandidateGenerateResult(candidates=CANDIDATES))
    with (
        patch("app.lib.slate_pipeline.run_generate", new=generate),
        patch("app.lib.slate_pipeline.run_predict", new_callable=AsyncMock, return_value=RANKINGS),
        patch(
            "app.lib.slate_pipeline.mmr_rerank",
            side_effect=lambda c, **_: [(x, 1.0) for x in c],
        ),
    ):
        await run_ranking_pipeline(slate, _gen_request(), MagicMock(), feed_name="your-feed")

    assert generate.await_args is not None
    assert generate.await_args.kwargs["hydrate_per_generator"] is hydrates
    assert generate.await_args.kwargs["require_rankable"] is ranked


# --- finish_slate: the post-ranking tail ----------------------------------

RANKED_ORDER = ["at://f/1", "at://f/2", "at://f/3", "at://l/1", "at://l/2", "at://l/3"]


def _recorded(recorder: FeedDebugRecorder) -> tuple:
    return (
        recorder.rank_normalization,
        recorder.order_after_rank,
        recorder.cutoff_uris,
        recorder.diversification,
        recorder.final_order,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("normalize", [False, True])
async def test_pipeline_returns_scored_pre_cut_candidates_and_n_retrieved(normalize):
    result = await _run(_slate(normalize_rank_by_generator=normalize))

    assert result.n_retrieved == len(CANDIDATES)
    # Model scores stamped on, before the floor cut (l/3 is still there).
    assert [(c.at_uri, c.score) for c in result.scored_candidates] == [
        (r.at_uri, r.rank_score) for r in RANKINGS.rankings
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("diversify", [False, True])
@pytest.mark.parametrize("normalize", [False, True])
async def test_finish_slate_on_the_scored_candidates_reproduces_the_pipeline(
    normalize, diversify
):
    slate = _slate(normalize_rank_by_generator=normalize, diversify=diversify)
    pipeline_recorder = FeedDebugRecorder(feed_name="your-feed", regenerated=False)
    pipeline_result = await _run(slate, pipeline_recorder)

    tail_recorder = FeedDebugRecorder(feed_name="your-feed", regenerated=False)
    with feed_debug_scope(tail_recorder):
        tail_result = await finish_slate(
            slate,
            list(pipeline_result.scored_candidates),
            feed_name="your-feed",
            n_retrieved=pipeline_result.n_retrieved,
            ranked=True,
        )

    assert tail_result.uris == pipeline_result.uris
    assert tail_result.discarded_uris == pipeline_result.discarded_uris
    assert _recorded(tail_recorder) == _recorded(pipeline_recorder)


@pytest.mark.asyncio
async def test_finish_slate_measures_the_share_cut_against_n_retrieved():
    ordered = [_post(uri, 1.0 - i / 10, "followed_users") for i, uri in enumerate(RANKED_ORDER)]
    recorder = FeedDebugRecorder(feed_name="your-feed", regenerated=False)

    with feed_debug_scope(recorder):
        result = await finish_slate(
            _slate(max_render_share=0.5),
            ordered,
            feed_name="your-feed",
            n_retrieved=4,
            ranked=True,
        )

    assert result.uris == RANKED_ORDER[:2]
    assert recorder.cutoff_uris == {"share": RANKED_ORDER[2:]}


@pytest.mark.asyncio
async def test_finish_slate_fails_open_and_keeps_upstream_discards():
    ordered = [_post(uri, 0.5, "followed_users") for uri in RANKED_ORDER]
    upstream = ["at://missing"]
    collector = MagicMock()

    with patch("app.lib.slate_pipeline.get_metric_collector", return_value=collector):
        result = await finish_slate(
            _slate(min_rank_score=0.9),
            ordered,
            feed_name="your-feed",
            n_retrieved=6,
            ranked=True,
            discarded_uris=upstream,
        )

    # Every post fell below the floor: serve the pre-cut order anyway.
    assert result.uris == RANKED_ORDER
    assert result.discarded_uris == ["at://missing", *RANKED_ORDER]
    assert upstream == ["at://missing"]
    assert [c.score for c in ordered] == [0.5] * 6
    recorded = {call.args[0] for call in collector.record.call_args_list}
    assert "feed.slate.empty_after_cutoff_count" in recorded
    assert result.scored_candidates == ()
    assert result.n_retrieved == 0


@pytest.mark.asyncio
async def test_finish_slate_skips_normalization_for_an_unranked_order():
    # The fail-open ordering carries generator scores, which are not on the
    # model's scale, so per-generator normalization must not run.
    ordered = [
        _post("at://f/1", 0.9, "followed_users"),
        _post("at://f/2", 0.8, "followed_users"),
        _post("at://l/1", 0.3, "llm_query_vector"),
    ]
    recorder = FeedDebugRecorder(feed_name="your-feed", regenerated=False)

    with feed_debug_scope(recorder):
        result = await finish_slate(
            _slate(normalize_rank_by_generator=True, max_render_share=None),
            ordered,
            feed_name="your-feed",
            n_retrieved=3,
            ranked=False,
        )

    assert result.uris == ["at://f/1", "at://f/2", "at://l/1"]
    assert recorder.rank_normalization == []


@pytest.mark.asyncio
async def test_capture_returns_scored_candidates_and_n_retrieved():
    with (
        patch(
            "app.lib.slate_pipeline.run_generate",
            new_callable=AsyncMock,
            return_value=CandidateGenerateResult(candidates=CANDIDATES),
        ),
        patch(
            "app.lib.slate_pipeline.run_predict",
            new_callable=AsyncMock,
            return_value=RANKINGS,
        ),
    ):
        capture = await run_pipeline_capturing(
            MagicMock(),
            _slate(),
            _gen_request(),
            feed_name="your-feed",
            request_id="req-1",
            regenerated=False,
        )

    assert capture.n_retrieved == len(CANDIDATES)
    assert [c.at_uri for c in capture.scored_candidates] == RANKED_ORDER
    assert capture.discarded_uris == ["at://l/3"]


# --- rank input for the settings-preview pile ------------------------------


@pytest.mark.asyncio
async def test_ranked_run_returns_the_rank_input_in_generation_order():
    result = await _run(_slate())

    assert result.ranked is True
    assert list(result.rank_candidates) == CANDIDATES


@pytest.mark.asyncio
async def test_run_without_a_ranker_has_no_rank_input():
    result = await _run(_slate(rank_request_template=None, min_rank_score=None))

    assert result.ranked is False
    assert result.rank_candidates == ()


@pytest.mark.asyncio
async def test_capture_after_a_ranking_fail_open_is_not_ranked():
    with (
        patch(
            "app.lib.slate_pipeline.run_generate",
            new_callable=AsyncMock,
            return_value=CandidateGenerateResult(candidates=CANDIDATES),
        ),
        patch(
            "app.lib.slate_pipeline.run_predict",
            new_callable=AsyncMock,
            side_effect=RuntimeError("ranker down"),
        ),
    ):
        capture = await run_pipeline_capturing(
            MagicMock(),
            _slate(),
            _gen_request(),
            feed_name="your-feed",
            request_id="req-1",
            regenerated=False,
        )

    assert capture.ranked is False
    # The rank request was built, so its input is still reported.
    assert capture.rank_candidates == CANDIDATES
    assert capture.recorder.collected_scores is None
    assert capture.degradations
