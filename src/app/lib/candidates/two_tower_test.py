"""Tests for average-prior and actual-user two-tower retrieval."""

import asyncio
import logging
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, call, patch

import pytest

from ...models import CandidatePost
from ..average_user_embedding import AverageUserEmbedding
from ..candidates import get_generator, list_generators
from ..elasticsearch import POSTS_QUALITY_KNN_INDEX
from ..embeddings import GE_POST_EMBEDDING_FIELD
from ..inference import InferenceResponseFormatError, UserEmbeddingResult
from ..pipeline_context import PipelineContext, pipeline_context_scope
from ..request_context import reset_request_id, set_request_id
from ..user_history_cache import UserHistory, UserHistoryItem
from . import two_tower
from .two_tower import AVG_USER_EMBEDDING_WEIGHT, TwoTowerCandidateGenerator

USER_MODEL = "1" * 32
POST_MODEL = "2" * 32
INFERENCE_SETTINGS = ("https://inference", "api-key")


def make_history(count: int, missing: int = 0) -> UserHistory:
    # Separate retained likes from usable embeddings so tests can prove that
    # missing post vectors do not increase the actual user's blend weight.
    return UserHistory(
        [
            UserHistoryItem(
                at_uri=f"at://post/{i}",
                liked_at="2026-09-01T12:00:00Z",
                embedding=[0.3, 0.4] if i < count else None,
                author_did=f"did:plc:author{i}",
            )
            for i in range(count + missing)
        ],
        raw_like_count=count + missing,
    )


@pytest.fixture
def prior():
    return AverageUserEmbedding(
        embedding=(1.0, 0.0),
        dimension=2,
        user_model_uuid=USER_MODEL,
        post_model_uuid=POST_MODEL,
        run_id="20260921T202345.400236Z_a1796088",
        contributing_users=406,
    )


@pytest.fixture
def generator():
    return TwoTowerCandidateGenerator(name="two_tower", history_mode="actual")


@pytest.fixture
def dependencies(monkeypatch, prior):
    # Orthogonal unit vectors make the blend coordinates equal its two weights.
    # Mock I/O boundaries, leaving vector selection and fallback logic real.
    history = make_history(2)
    mocks = SimpleNamespace(
        history=AsyncMock(return_value=history),
        prediction=AsyncMock(
            return_value=UserEmbeddingResult(
                history_like_count=2,
                history_embedding_count=2,
                embedding=[0.0, 1.0],
                user_model_uuid=USER_MODEL,
                post_model_uuid=POST_MODEL,
            )
        ),
        settings=Mock(return_value=INFERENCE_SETTINGS),
        prior=Mock(return_value=prior),
        prior_error=Mock(return_value=None),
        recorder=Mock(),
        metrics=Mock(),
        knn=AsyncMock(
            return_value=[
                CandidatePost(at_uri="at://post/result", score=0.9, generator_name="two_tower")
            ]
        ),
    )
    monkeypatch.setattr(two_tower, "fetch_user_history_features", mocks.history)
    monkeypatch.setattr(two_tower, "predict_user_embedding", mocks.prediction)
    monkeypatch.setattr(two_tower, "get_inference_settings", mocks.settings)
    monkeypatch.setattr(two_tower, "get_average_user_embedding", mocks.prior)
    monkeypatch.setattr(two_tower, "get_average_user_embedding_error", mocks.prior_error)
    monkeypatch.setattr(two_tower, "current_recorder", lambda: mocks.recorder)
    monkeypatch.setattr(two_tower, "get_metric_collector", lambda: mocks.metrics)
    monkeypatch.setattr(two_tower, "knn_search_posts", mocks.knn)
    monkeypatch.delenv("GE_TWO_TOWER_KNN_INDEX", raising=False)
    return mocks


def test_registered_generators():
    for name, history_mode in (("two_tower", "actual"), ("two_tower_empty_history", "empty")):
        generator = get_generator(name)
        assert isinstance(generator, TwoTowerCandidateGenerator)
        assert generator.name == name
        assert generator.history_mode == history_mode
        assert name in list_generators()


@pytest.mark.asyncio
@pytest.mark.parametrize("count,raw_like_count", [(0, 0), (1, 1), (2, 2), (64, 64), (64, 80)])
async def test_exact_blend_uses_usable_history_count(generator, dependencies, count, raw_like_count):
    dependencies.history.return_value = replace(make_history(count), raw_like_count=raw_like_count)
    dependencies.prediction.return_value = replace(
        dependencies.prediction.return_value,
        history_like_count=raw_like_count,
        history_embedding_count=count,
    )
    es = object()
    result = await generator.generate(es, "did:plc:user1")

    expected = [
        AVG_USER_EMBEDDING_WEIGHT / (AVG_USER_EMBEDDING_WEIGHT + count),
        count / (AVG_USER_EMBEDDING_WEIGHT + count),
    ]
    assert dependencies.knn.await_args.args[1] == pytest.approx(expected)
    dependencies.history.assert_awaited_once_with(es, "did:plc:user1")
    dependencies.recorder.record_user_features.assert_called_once_with(
        "two_tower", dependencies.history.return_value.liked_uris, count
    )
    if count:
        dependencies.prediction.assert_awaited_once_with(
            dependencies.history.return_value, base_url="https://inference", api_key="api-key"
        )
    else:
        dependencies.prediction.assert_not_awaited()
        dependencies.settings.assert_not_called()
    assert result.reason is None
    assert result.mode == "primary"
    attrs = {
        "generator_name": "two_tower",
        "retrieval_mode": "blended" if count else "prior_only",
    }
    assert dependencies.metrics.record.call_args_list == [
        call("candidates.two_tower.history_size", count, generator_name="two_tower"),
        call("candidates.two_tower.mode_count", 1, **attrs, reason="none"),
        call("candidates.two_tower.prior_weight_ratio", pytest.approx(expected[0]), **attrs),
    ]


@pytest.mark.asyncio
async def test_blend_is_not_normalized(generator, dependencies):
    await generator.generate(object(), "did:plc:user1")
    # Two orthogonal unit inputs with equal weights retain magnitude sqrt(0.5).
    assert dependencies.knn.await_args.args[1] == [0.5, 0.5]


def _stage_samples(metrics):
    return [
        c for c in metrics.record.call_args_list
        if c.args[0] == "candidates.two_tower.stage.duration_ms"
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "history_mode,history_count,stages",
    [
        ("actual", 2, ["history", "user_tower", "knn"]),
        ("actual", 0, ["history", "knn"]),
        ("empty", 2, ["knn"]),
    ],
)
async def test_stage_timings_only_include_work_performed(
    dependencies, history_mode, history_count, stages
):
    generator = TwoTowerCandidateGenerator(name="two_tower", history_mode=history_mode)
    dependencies.history.return_value = make_history(history_count)
    with (
        patch("app.lib.metrics.get_metric_collector", return_value=dependencies.metrics),
        pipeline_context_scope(PipelineContext(feed_name="your-feed")),
    ):
        result = await generator.generate(object(), "did:plc:user1")
    assert result.candidates
    samples = _stage_samples(dependencies.metrics)
    assert [c.kwargs["stage"] for c in samples] == stages
    for sample in samples:
        assert sample.args[1] >= 0
        assert sample.kwargs == {
            "generator_name": "two_tower",
            "feed_name": "your-feed",
            "stage": sample.kwargs["stage"],
            "outcome": "success",
        }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "dependency,stage,completed",
    [
        ("history", "history", []),
        ("prediction", "user_tower", ["history"]),
        ("knn", "knn", ["history", "user_tower"]),
    ],
)
async def test_cancelled_stage_is_recorded_and_logged_with_request_id(
    generator, dependencies, dependency, stage, completed, caplog, monkeypatch
):
    monkeypatch.delenv("GE_TIMING_LOGS", raising=False)
    started = asyncio.Event()

    async def blocked(*args, **kwargs):
        started.set()
        await asyncio.Future()

    getattr(dependencies, dependency).side_effect = blocked
    token = set_request_id("abc123def456")
    try:
        with (
            patch("app.lib.metrics.get_metric_collector", return_value=dependencies.metrics),
            pipeline_context_scope(PipelineContext(feed_name="your-feed")),
        ):
            task = asyncio.create_task(generator.generate(object(), "did:plc:user1"))
            await started.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        samples = _stage_samples(dependencies.metrics)
        assert [(c.kwargs["stage"], c.kwargs["outcome"]) for c in samples] == [
            *((name, "success") for name in completed),
            (stage, "cancelled"),
        ]
        assert all(c.kwargs["feed_name"] == "your-feed" for c in samples)
        warnings = [r for r in caplog.records if r.msg.startswith("%s rid=")]
        assert len(warnings) == 1
        assert warnings[0].stage == stage
        assert warnings[0].rid == "abc123def456"
        assert warnings[0].outcome == "cancelled"
    finally:
        reset_request_id(token)


@pytest.mark.asyncio
async def test_history_dependency_timeout_is_distinct_from_cancellation(
    generator, dependencies, caplog
):
    error = TimeoutError("history deadline")
    dependencies.history.side_effect = error
    with patch("app.lib.metrics.get_metric_collector", return_value=dependencies.metrics):
        with pytest.raises(TimeoutError) as raised:
            await generator.generate(object(), "did:plc:user1")
    assert raised.value is error
    samples = _stage_samples(dependencies.metrics)
    assert len(samples) == 1
    assert samples[0].kwargs["stage"] == "history"
    assert samples[0].kwargs["outcome"] == "timeout"
    assert samples[0].kwargs["feed_name"] == ""
    dependencies.prediction.assert_not_awaited()
    dependencies.knn.assert_not_awaited()


@pytest.mark.asyncio
async def test_invalid_prediction_records_failed_user_tower_stage(generator, dependencies):
    dependencies.prediction.return_value = replace(
        dependencies.prediction.return_value, embedding=[0.0, 0.0]
    )
    with patch("app.lib.metrics.get_metric_collector", return_value=dependencies.metrics):
        with pytest.raises(InferenceResponseFormatError):
            await generator.generate(object(), "did:plc:user1")
    samples = _stage_samples(dependencies.metrics)
    assert [(c.kwargs["stage"], c.kwargs["outcome"]) for c in samples] == [
        ("history", "success"), ("user_tower", "error"),
    ]
    dependencies.knn.assert_not_awaited()


@pytest.mark.asyncio
async def test_concurrent_stage_timings_keep_their_feed_context(generator, dependencies):
    both_started = asyncio.Event()
    arrivals = 0

    async def shared_history(*args, **kwargs):
        nonlocal arrivals
        arrivals += 1
        if arrivals == 2:
            both_started.set()
        await both_started.wait()
        return make_history(2)

    dependencies.history.side_effect = shared_history

    async def run(feed_name):
        with pipeline_context_scope(PipelineContext(feed_name=feed_name)):
            return await generator.generate(object(), "did:plc:user1")

    with patch("app.lib.metrics.get_metric_collector", return_value=dependencies.metrics):
        await asyncio.gather(run("your-feed"), run("another-feed"))
    samples = _stage_samples(dependencies.metrics)
    assert len(samples) == 6
    for feed in ("your-feed", "another-feed"):
        assert [c.kwargs["stage"] for c in samples if c.kwargs["feed_name"] == feed] == [
            "history", "user_tower", "knn",
        ]


@pytest.mark.asyncio
async def test_missing_history_embeddings_do_not_increase_weight(generator, dependencies):
    dependencies.history.return_value = make_history(1, missing=4)
    dependencies.prediction.return_value = replace(
        dependencies.prediction.return_value, history_like_count=5, history_embedding_count=1
    )
    await generator.generate(object(), "did:plc:user1")
    assert dependencies.knn.await_args.args[1] == pytest.approx([2 / 3, 1 / 3])
    dependencies.recorder.record_user_features.assert_called_once_with(
        "two_tower", dependencies.history.return_value.liked_uris, 1
    )
    dependencies.metrics.record.assert_any_call(
        "candidates.two_tower.history_size", 1, generator_name="two_tower"
    )
    dependencies.metrics.record.assert_any_call(
        "candidates.two_tower.prior_weight_ratio",
        pytest.approx(2 / 3),
        generator_name="two_tower",
        retrieval_mode="blended",
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("missing", [0, 3])
async def test_prior_only_for_no_usable_history(generator, dependencies, prior, missing):
    dependencies.history.return_value = make_history(0, missing=missing)
    # No inference configuration is needed to serve an artifact alone.
    dependencies.settings.side_effect = RuntimeError("inference not configured")
    await generator.generate(object(), "did:plc:new-user")
    assert dependencies.knn.await_args.args[1] == list(prior.embedding)
    assert dependencies.knn.await_args.kwargs["ge_post_embedding_model_uuid"] == POST_MODEL
    dependencies.prediction.assert_not_awaited()
    dependencies.settings.assert_not_called()


@pytest.mark.asyncio
async def test_empty_variant_does_not_fetch_history_or_infer(dependencies, prior):
    generator = TwoTowerCandidateGenerator("two_tower_empty_history", "empty")
    await generator.generate(object(), "did:plc:user1")
    assert dependencies.knn.await_args.args[1] == list(prior.embedding)
    assert dependencies.knn.await_args.kwargs["generator_name"] == "two_tower_empty_history"
    dependencies.history.assert_not_awaited()
    dependencies.prediction.assert_not_awaited()
    dependencies.settings.assert_not_called()
    dependencies.recorder.record_user_features.assert_called_once_with(
        "two_tower_empty_history", [], 0
    )
    dependencies.metrics.record.assert_any_call(
        "candidates.two_tower.prior_weight_ratio",
        1.0,
        generator_name="two_tower_empty_history",
        retrieval_mode="prior_only",
    )


@pytest.mark.asyncio
async def test_different_users_with_no_history_use_the_same_prior(generator, dependencies):
    dependencies.history.return_value = make_history(0)
    await generator.generate(object(), "did:plc:first")
    await generator.generate(object(), "did:plc:second")
    assert (
        dependencies.knn.await_args_list[0].args[1] == (dependencies.knn.await_args_list[1].args[1])
    )
    dependencies.prediction.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("prior_error", [None, "not_configured"])
@pytest.mark.parametrize(
    "history_mode,reason",
    [
        ("actual", "no_user_like_history"),
        ("empty", "average_user_embedding_unavailable"),
    ],
)
async def test_no_history_and_no_prior_returns_no_candidates(
    dependencies, history_mode, reason, prior_error
):
    dependencies.history.return_value = make_history(0)
    dependencies.prior.return_value = None
    dependencies.prior_error.return_value = prior_error
    generator = TwoTowerCandidateGenerator("two_tower", history_mode)
    result = await generator.generate(object(), "did:plc:user1")
    assert result.candidates == []
    assert result.status == "not_run"
    assert result.reason == reason
    dependencies.knn.assert_not_awaited()
    dependencies.prediction.assert_not_awaited()
    dependencies.settings.assert_not_called()
    # A skipped retrieval must not look like an actual-only weight of zero.
    assert dependencies.metrics.record.call_args_list == [
        call("candidates.two_tower.history_size", 0, generator_name="two_tower"),
        call(
            "candidates.two_tower.mode_count",
            1,
            generator_name="two_tower",
            retrieval_mode="skipped",
            reason=reason,
        ),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("history_mode", ["actual", "empty"])
async def test_failed_prior_load_without_history_raises(dependencies, history_mode):
    dependencies.history.return_value = make_history(0)
    dependencies.prior.return_value = None
    dependencies.prior_error.return_value = "load_failed"
    generator = TwoTowerCandidateGenerator("two_tower", history_mode)

    with pytest.raises(RuntimeError, match="Average user embedding is unavailable: load_failed"):
        await generator.generate(object(), "did:plc:user1")

    dependencies.knn.assert_not_awaited()
    dependencies.prediction.assert_not_awaited()
    dependencies.settings.assert_not_called()
    assert dependencies.metrics.record.call_args_list == [
        call("candidates.two_tower.history_size", 0, generator_name="two_tower")
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("prior_error", ["load_failed", "Invalid artifact", "GCS unavailable"])
async def test_actual_only_when_prior_unavailable(generator, dependencies, caplog, prior_error):
    dependencies.prior.return_value = None
    dependencies.prior_error.return_value = prior_error
    with caplog.at_level(logging.WARNING):
        result = await generator.generate(object(), "did:plc:user1")
    assert dependencies.knn.await_args.args[1] == [0.0, 1.0]
    assert dependencies.knn.await_args.kwargs["ge_post_embedding_model_uuid"] == POST_MODEL
    assert result.status == "success"
    assert result.reason == "average_user_embedding_unavailable"
    assert prior_error in caplog.text
    attrs = {"generator_name": "two_tower", "retrieval_mode": "actual_only"}
    assert dependencies.metrics.record.call_args_list == [
        call("candidates.two_tower.history_size", 2, generator_name="two_tower"),
        call("candidates.two_tower.mode_count", 1, **attrs, reason=result.reason),
        call("candidates.two_tower.prior_weight_ratio", 0.0, **attrs),
    ]


@pytest.mark.asyncio
async def test_unconfigured_prior_is_not_a_warning(generator, dependencies, caplog):
    dependencies.prior.return_value = None
    dependencies.prior_error.return_value = "not_configured"
    with caplog.at_level(logging.INFO):
        result = await generator.generate(object(), "did:plc:user1")
    assert result.reason == "average_user_embedding_unavailable"
    assert "using actual embedding only" in caplog.text
    assert all(record.levelno < logging.WARNING for record in caplog.records)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "field,value,reason",
    [
        ("user_model_uuid", "3" * 32, "average_user_embedding_model_pair_mismatch"),
        ("post_model_uuid", "3" * 32, "average_user_embedding_model_pair_mismatch"),
        ("dimension", 3, "average_user_embedding_dimension_mismatch"),
    ],
)
async def test_incompatible_prior_falls_back_to_actual(
    generator, dependencies, prior, field, value, reason
):
    updates = {field: value}
    if field == "dimension":
        updates["embedding"] = (1.0, 0.0, 0.0)
    dependencies.prior.return_value = replace(prior, **updates)
    result = await generator.generate(object(), "did:plc:user1")
    assert dependencies.knn.await_args.args[1] == [0.0, 1.0]
    assert dependencies.knn.await_args.kwargs["ge_post_embedding_model_uuid"] == POST_MODEL
    assert result.reason == reason
    dependencies.metrics.record.assert_any_call(
        "candidates.two_tower.mode_count",
        1,
        generator_name="two_tower",
        retrieval_mode="actual_only",
        reason=reason,
    )
    dependencies.metrics.record.assert_any_call(
        "candidates.two_tower.prior_weight_ratio",
        0.0,
        generator_name="two_tower",
        retrieval_mode="actual_only",
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("actual", [[-1.0, 0.0], [1e308, 1e308]])
async def test_invalid_blend_falls_back_to_valid_actual(generator, dependencies, actual):
    # Opposing vectors cancel at equal weights; huge finite coordinates overflow
    # during weighting. Neither case should discard a valid actual-only vector.
    dependencies.prediction.return_value = replace(
        dependencies.prediction.return_value, embedding=actual
    )
    result = await generator.generate(object(), "did:plc:user1")
    assert dependencies.knn.await_args.args[1] == actual
    assert result.reason == "average_user_embedding_invalid_blend"
    dependencies.metrics.record.assert_any_call(
        "candidates.two_tower.prior_weight_ratio",
        0.0,
        generator_name="two_tower",
        retrieval_mode="actual_only",
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "vector", [None, [], [0.0, 0.0], [float("nan"), 1], [float("inf"), 1], [True, 1]]
)
async def test_invalid_actual_fails_instead_of_substituting_prior(generator, dependencies, vector):
    dependencies.prediction.return_value = replace(
        dependencies.prediction.return_value, embedding=vector
    )
    with pytest.raises(InferenceResponseFormatError, match="finite nonzero user embedding"):
        await generator.generate(object(), "did:plc:user1")
    dependencies.knn.assert_not_awaited()
    assert dependencies.metrics.record.call_args_list == [
        call("candidates.two_tower.history_size", 2, generator_name="two_tower")
    ]


@pytest.mark.asyncio
async def test_missing_prediction_metadata_fails(generator, dependencies):
    dependencies.prediction.return_value = replace(
        dependencies.prediction.return_value, post_model_uuid=None
    )
    with pytest.raises(InferenceResponseFormatError, match="model pair metadata"):
        await generator.generate(object(), "did:plc:user1")
    dependencies.knn.assert_not_awaited()


@pytest.mark.asyncio
async def test_does_not_call_readiness(generator, dependencies):
    # A prediction's model pair must drive retrieval even if /ready could report
    # a different model during a rollout. The readiness helper still exists for others.
    with patch("app.lib.inference.get_cached_post_tower_uuid", new_callable=AsyncMock) as ready:
        await generator.generate(object(), "did:plc:user1")
    ready.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("fresh_hours", [24, 168, 720, 876000])
async def test_forwards_all_retrieval_options(generator, dependencies, fresh_hours):
    es = object()
    result = await generator.generate(
        es,
        "did:plc:user1",
        num_candidates=12,
        video_only=True,
        exclude_uris=["at://seen/1"],
        max_age_hours=fresh_hours,
        require_rankable=True,
    )
    dependencies.knn.assert_awaited_once_with(
        es,
        [0.5, 0.5],
        12,
        search_field=GE_POST_EMBEDDING_FIELD,
        generator_name="two_tower",
        video_only=True,
        exclude_uris=["at://seen/1"],
        ge_post_embedding_model_uuid=POST_MODEL,
        min_like_count=None,
        max_age_hours=fresh_hours,
        index=POSTS_QUALITY_KNN_INDEX,
        require_rankable=True,
    )
    assert result.candidates == dependencies.knn.return_value


@pytest.mark.asyncio
async def test_defaults_and_zero_candidate_passthrough(generator, dependencies):
    await generator.generate(object(), "did:plc:user1", num_candidates=0)
    assert dependencies.knn.await_args.args[2] == 0
    options = dependencies.knn.await_args.kwargs
    assert options["video_only"] is False
    assert options["exclude_uris"] is None
    assert options["max_age_hours"] == 168


@pytest.mark.asyncio
async def test_empty_retrieval_reports_reason_without_second_search(generator, dependencies):
    dependencies.knn.return_value = []
    result = await generator.generate(object(), "did:plc:user1", exclude_uris=["at://seen/1"])
    dependencies.knn.assert_awaited_once()
    assert result.reason == "no_recent_authors_topics_posts"
    assert result.candidates == []


@pytest.mark.asyncio
@pytest.mark.parametrize("dependency", ["history", "settings", "prediction", "knn"])
async def test_dependency_errors_propagate(generator, dependencies, dependency):
    getattr(dependencies, dependency).side_effect = RuntimeError(f"{dependency} unavailable")
    with pytest.raises(RuntimeError, match=f"{dependency} unavailable"):
        await generator.generate(object(), "did:plc:user1")
    if dependency != "knn":
        dependencies.knn.assert_not_awaited()


@pytest.mark.asyncio
async def test_no_debug_recorder_or_metrics_collector_is_required(
    generator, dependencies, monkeypatch
):
    monkeypatch.setattr(two_tower, "current_recorder", lambda: None)
    monkeypatch.setattr(two_tower, "get_metric_collector", lambda: None)
    result = await generator.generate(object(), "did:plc:user1")
    assert result.status == "success"
