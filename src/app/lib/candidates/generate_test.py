"""Tests for run_generate pipeline degradation behavior."""

from __future__ import annotations

import asyncio
import logging
from contextlib import nullcontext
from typing import cast
from unittest.mock import AsyncMock, MagicMock

import pytest

from ...models import CandidateGenerateRequest, CandidatePost, GeneratorSpec, MaxAgeHours
from ..candidates import generate as generate_module
from ..candidates.base import CandidateGenerator, CandidateResult
from ..candidates.generate import GeneratorError, run_generate
from ..candidates.llm_query_vector import LlmQueryVectorCandidateGenerator
from ..config import set_fail_fast_for_request
from ..embeddings import MINILM_L12_EMBEDDING_FIELD, decode_float32_b64, encode_float32_b64
from ..feed_debug import FeedDebugRecorder, feed_debug_scope
from ..metrics import MetricCollector, set_metric_collector
from ..pipeline_context import (
    DegradationStage,
    PipelineContext,
    pipeline_context_scope,
)
from ..request_context import reset_request_id, set_request_id

# ---------------------------------------------------------------------------
# Test doubles
# ---------------------------------------------------------------------------


class _HangingGenerator(CandidateGenerator):
    def __init__(self, name: str = "hanging"):
        self._name = name

    @property
    def name(self) -> str:
        return self._name

    async def generate(
        self,
        es,
        user_did,
        num_candidates=100,
        video_only=False,
        exclude_uris=None,
        max_age_hours=168,
        require_rankable=False,
    ):
        await asyncio.sleep(9999)
        raise AssertionError("unreachable")


class _FailingGenerator(CandidateGenerator):
    def __init__(self, exc: Exception, name: str = "failing"):
        self._exc = exc
        self._name = name

    @property
    def name(self) -> str:
        return self._name

    async def generate(
        self,
        es,
        user_did,
        num_candidates=100,
        video_only=False,
        exclude_uris=None,
        max_age_hours=168,
        require_rankable=False,
    ):
        raise self._exc


class _EmptyGenerator(CandidateGenerator):
    def __init__(self, name: str = "empty"):
        self._name = name

    @property
    def name(self) -> str:
        return self._name

    async def generate(
        self,
        es,
        user_did,
        num_candidates=100,
        video_only=False,
        exclude_uris=None,
        max_age_hours=168,
        require_rankable=False,
    ):
        return CandidateResult(generator_name=self.name, candidates=[])


class _StaticGenerator(CandidateGenerator):
    def __init__(self, name: str, candidates: list[CandidatePost]):
        self._name = name
        self._candidates = candidates
        self.calls: list[dict] = []

    @property
    def name(self) -> str:
        return self._name

    async def generate(
        self,
        es,
        user_did,
        num_candidates=100,
        video_only=False,
        exclude_uris=None,
        max_age_hours=168,
        require_rankable=False,
    ):
        self.calls.append(
            {
                "num_candidates": num_candidates,
                "video_only": video_only,
                "exclude_uris": exclude_uris,
                "max_age_hours": max_age_hours,
            }
        )
        excluded = set(exclude_uris or [])
        candidates = [c for c in self._candidates if c.at_uri not in excluded]
        return CandidateResult(generator_name=self.name, candidates=candidates[:num_candidates])


class _FailThenReturnGenerator(CandidateGenerator):
    def __init__(self, name: str, candidates: list[CandidatePost]):
        self._name = name
        self._candidates = candidates
        self.calls = 0

    @property
    def name(self) -> str:
        return self._name

    async def generate(
        self,
        es,
        user_did,
        num_candidates=100,
        video_only=False,
        exclude_uris=None,
        max_age_hours=168,
        require_rankable=False,
    ):
        self.calls += 1
        if self.calls == 1:
            raise RuntimeError("primary failed")
        return CandidateResult(
            generator_name=self.name, candidates=self._candidates[:num_candidates]
        )


class FakeMetricCollector:
    def __init__(self):
        self.calls: list[tuple[str, float, dict]] = []

    def record(self, name: str, value: float, **attributes: str) -> None:
        self.calls.append((name, value, dict(attributes)))


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_request(
    generator_name: str,
    *,
    num_candidates: int = 5,
    infill: str | None = None,
    exclude_uris: list[str] | None = None,
    max_age_hours: MaxAgeHours = 168,
) -> CandidateGenerateRequest:
    return CandidateGenerateRequest(
        generators=[GeneratorSpec(name=generator_name, weight=1.0)],
        user_did="did:plc:test",
        num_candidates=num_candidates,
        video_only=False,
        infill=infill,
        exclude_uris=exclude_uris or [],
        max_age_hours=max_age_hours,
    )


def _candidate(uri: str, generator_name: str = "test") -> CandidatePost:
    return CandidatePost(at_uri=uri, generator_name=generator_name)


def _stub_generators(monkeypatch, mapping: dict) -> None:
    monkeypatch.setattr(generate_module, "get_generator", lambda name: mapping.get(name))


@pytest.fixture(autouse=True)
def _reset_metric_collector():
    yield
    set_metric_collector(None)


# ---------------------------------------------------------------------------
# Post hydration
# ---------------------------------------------------------------------------


class TestPostHydration:
    @pytest.mark.asyncio
    async def test_fills_missing_embeddings_and_politics_scores_without_overwriting_values(
        self, monkeypatch
    ):
        existing_embedding = encode_float32_b64([9.0, 8.0])
        candidates = [
            CandidatePost(at_uri="at://post/both-missing"),
            CandidatePost(
                at_uri="at://post/politics-missing",
                minilm_l12_embedding=existing_embedding,
            ),
            CandidatePost(
                at_uri="at://post/embedding-missing",
                politics_score=0.4,
            ),
            CandidatePost(
                at_uri="at://post/complete",
                minilm_l12_embedding=existing_embedding,
                politics_score=0.6,
            ),
        ]
        fetch = AsyncMock(
            return_value=[
                ("at://post/both-missing", [1.0, 2.0], 0.0),
                ("at://post/politics-missing", [3.0, 4.0], 0.25),
                ("at://post/embedding-missing", [5.0, 6.0], 0.9),
            ]
        )
        monkeypatch.setattr(
            generate_module,
            "fetch_post_embeddings_and_politics_scores",
            fetch,
        )
        es = object()

        hydrated = await generate_module.hydrate_posts(es, candidates)

        fetch.assert_awaited_once_with(
            es,
            [
                "at://post/both-missing",
                "at://post/politics-missing",
                "at://post/embedding-missing",
            ],
            index="posts_recent",
        )
        assert hydrated[0].minilm_l12_embedding == encode_float32_b64([1.0, 2.0])
        assert hydrated[0].politics_score == 0.0
        assert hydrated[1].minilm_l12_embedding == existing_embedding
        assert hydrated[1].politics_score == 0.25
        assert hydrated[2].minilm_l12_embedding == encode_float32_b64([5.0, 6.0])
        assert hydrated[2].politics_score == 0.4
        assert hydrated[3] is candidates[3]

    @pytest.mark.asyncio
    async def test_skips_es_when_every_candidate_is_fully_hydrated(self, monkeypatch):
        candidates = [
            CandidatePost(
                at_uri="at://post/complete",
                minilm_l12_embedding=encode_float32_b64([1.0, 2.0]),
                politics_score=0.0,
            )
        ]
        fetch = AsyncMock()
        monkeypatch.setattr(
            generate_module,
            "fetch_post_embeddings_and_politics_scores",
            fetch,
        )

        hydrated = await generate_module.hydrate_posts(object(), candidates)

        assert hydrated is candidates
        fetch.assert_not_awaited()


# ---------------------------------------------------------------------------
# Main generator timeout tests
# (soft-fail now requires a PipelineContext; hard-fail is the no-context default)
# ---------------------------------------------------------------------------


class TestGeneratorTimeout:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("feed_name", ["your-feed", "candidates_api"])
    async def test_timeout_swallow_returns_no_candidates_and_records_metric(
        self, monkeypatch, feed_name
    ):
        monkeypatch.setattr(generate_module, "_GENERATOR_TIMEOUT_SEC", 0.01)
        _stub_generators(monkeypatch, {"slow_generator": _HangingGenerator("slow_generator")})
        mc = FakeMetricCollector()
        set_metric_collector(cast(MetricCollector, mc))

        ctx = PipelineContext(feed_name="test-feed")
        with pipeline_context_scope(ctx):
            result = await run_generate(
                _make_request("slow_generator"), es=None, feed_name=feed_name
            )

        assert result.candidates == []
        failure_calls = [c for c in mc.calls if c[0] == "candidates.generate.failure_count"]
        assert len(failure_calls) == 1
        name, value, attrs = failure_calls[0]
        assert value == 1
        assert attrs == {
            "generator_name": "slow_generator",
            "outcome": "timeout",
            "is_infill": "false",
            "feed_name": feed_name,
        }

    @pytest.mark.asyncio
    async def test_timeout_swallow_logs_warning_not_exception(self, monkeypatch, caplog):
        monkeypatch.setattr(generate_module, "_GENERATOR_TIMEOUT_SEC", 0.01)
        _stub_generators(monkeypatch, {"slow_generator": _HangingGenerator("slow_generator")})

        ctx = PipelineContext(feed_name="test-feed")
        with pipeline_context_scope(ctx):
            with caplog.at_level(logging.WARNING):
                await run_generate(_make_request("slow_generator"), es=None, feed_name="test-feed")

        timeout_warnings = [
            r for r in caplog.records if "timed out" in r.message and r.levelno == logging.WARNING
        ]
        error_logs = [
            r
            for r in caplog.records
            if r.levelno >= logging.ERROR and "slow_generator" in r.message
        ]
        assert len(timeout_warnings) == 1
        assert len(error_logs) == 0

    @pytest.mark.asyncio
    async def test_timeout_no_swallow_raises_generator_error_promptly(self, monkeypatch):
        set_fail_fast_for_request(True)
        # No PipelineContext installed → hard fail (GeneratorError)
        monkeypatch.setattr(generate_module, "_GENERATOR_TIMEOUT_SEC", 0.01)
        _stub_generators(monkeypatch, {"slow_generator": _HangingGenerator("slow_generator")})

        with pytest.raises(GeneratorError) as exc_info:
            await asyncio.wait_for(
                run_generate(_make_request("slow_generator"), es=None, feed_name="test-feed"),
                timeout=1.0,
            )

        assert exc_info.value.name == "slow_generator"

    @pytest.mark.asyncio
    async def test_timeout_no_swallow_records_metric_before_raising(self, monkeypatch):
        set_fail_fast_for_request(True)
        # No PipelineContext installed → hard fail (GeneratorError)
        monkeypatch.setattr(generate_module, "_GENERATOR_TIMEOUT_SEC", 0.01)
        _stub_generators(monkeypatch, {"slow_generator": _HangingGenerator("slow_generator")})
        mc = FakeMetricCollector()
        set_metric_collector(cast(MetricCollector, mc))

        with pytest.raises(GeneratorError):
            await run_generate(_make_request("slow_generator"), es=None, feed_name="test-feed")

        failure_calls = [c for c in mc.calls if c[0] == "candidates.generate.failure_count"]
        assert len(failure_calls) == 1
        _, _, attrs = failure_calls[0]
        assert attrs["outcome"] == "timeout"
        assert attrs["is_infill"] == "false"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("feed_name", ["your-feed", "candidates_api"])
    async def test_exception_records_error_outcome_metric(
        self, monkeypatch, feed_name
    ):
        gen = _FailingGenerator(ValueError("boom"), name="network_likes")
        _stub_generators(monkeypatch, {"network_likes": gen})
        mc = FakeMetricCollector()
        set_metric_collector(cast(MetricCollector, mc))

        ctx = PipelineContext(feed_name="test-feed")
        with pipeline_context_scope(ctx):
            result = await run_generate(
                _make_request("network_likes"), es=None, feed_name=feed_name
            )

        assert result.candidates == []
        failure_calls = [c for c in mc.calls if c[0] == "candidates.generate.failure_count"]
        assert len(failure_calls) == 1
        _, _, attrs = failure_calls[0]
        assert attrs == {
            "generator_name": "network_likes",
            "outcome": "error",
            "is_infill": "false",
            "feed_name": feed_name,
        }

    @pytest.mark.asyncio
    async def test_swallowed_primary_failure_records_infill_debug_output(self, monkeypatch):
        # With PipelineContext: primary failure is degraded (an empty
        # status="error" CandidateResult is recorded, not skipped, so debug/
        # transparency views can show why the generator contributed nothing),
        # and the infill success is recorded separately.
        gen = _FailThenReturnGenerator("popular", [_candidate("at://infill/1", "popular")])
        _stub_generators(monkeypatch, {"popular": gen})
        rec = FeedDebugRecorder(feed_name="f", regenerated=False)

        ctx = PipelineContext(feed_name="test-feed")
        with pipeline_context_scope(ctx):
            with feed_debug_scope(rec):
                result = await run_generate(
                    _make_request("popular", num_candidates=1, infill="popular"),
                    es=None,
                    feed_name="test-feed",
                )

        assert [c.at_uri for c in result.candidates] == ["at://infill/1"]
        assert [
            (output.generator_name, output.status, [c.at_uri for c in output.candidates])
            for output in rec.generator_outputs
        ] == [
            ("popular", "error", []),
            ("popular", "success", ["at://infill/1"]),
        ]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("feed_name", ["your-feed", "candidates_api"])
    async def test_success_records_success_count_metric(
        self, monkeypatch, feed_name
    ):
        _stub_generators(monkeypatch, {"popular": _EmptyGenerator("popular")})
        mc = FakeMetricCollector()
        set_metric_collector(cast(MetricCollector, mc))

        await run_generate(_make_request("popular"), es=None, feed_name=feed_name)

        success_calls = [c for c in mc.calls if c[0] == "candidates.generate.success_count"]
        assert len(success_calls) == 1
        _, _, attrs = success_calls[0]
        assert attrs == {
            "generator_name": "popular",
            "is_infill": "false",
            "feed_name": feed_name,
        }

    @pytest.mark.asyncio
    @pytest.mark.parametrize("feed_name", ["your-feed", "candidates_api"])
    async def test_success_records_fill_share_metric(
        self, monkeypatch, feed_name
    ):
        """A generator that under-fills its allocation is visible per generator."""
        _stub_generators(monkeypatch, {"popular": _EmptyGenerator("popular")})
        mc = FakeMetricCollector()
        set_metric_collector(cast(MetricCollector, mc))

        await run_generate(
            _make_request("popular", num_candidates=4), es=None, feed_name=feed_name
        )

        fill_calls = [c for c in mc.calls if c[0] == "candidates.generate.fill_share"]
        assert len(fill_calls) == 1
        _, value, attrs = fill_calls[0]
        assert value == 0.0
        assert attrs == {
            "generator_name": "popular",
            "is_infill": "false",
            "feed_name": feed_name,
        }

    @pytest.mark.asyncio
    @pytest.mark.parametrize("outcome", ["success", "error", "timeout"])
    async def test_duration_metric_keeps_feed_labels_separate(self, monkeypatch, outcome):
        monkeypatch.setattr(generate_module, "_GENERATOR_TIMEOUT_SEC", 0.01)
        generators = {
            "success": _EmptyGenerator("popular"),
            "error": _FailingGenerator(ValueError("boom"), name="popular"),
            "timeout": _HangingGenerator("popular"),
        }
        _stub_generators(monkeypatch, {"popular": generators[outcome]})
        mc = FakeMetricCollector()
        set_metric_collector(cast(MetricCollector, mc))

        # The same generator can serve public feeds, development feeds, and
        # direct API calls in the same process.
        for feed_name in ["your-feed", "llm-qv-dev", "candidates_api"]:
            with pipeline_context_scope(PipelineContext(feed_name="test-feed")):
                await run_generate(_make_request("popular"), es=None, feed_name=feed_name)

        duration_calls = [c for c in mc.calls if c[0] == "candidates.generate.duration_ms"]
        assert [attrs for _, _, attrs in duration_calls] == [
            {"generator_name": "popular", "feed_name": "your-feed"},
            {"generator_name": "popular", "feed_name": "llm-qv-dev"},
            {"generator_name": "popular", "feed_name": "candidates_api"},
        ]


class TestGeneratorNotRun:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "generator_name, reason",
        [
            ("llm_query_vector", "no_query_vector"),
            ("two_tower", "no_user_like_history"),
            ("custom", None),
        ],
    )
    @pytest.mark.parametrize("is_infill", [False, True])
    @pytest.mark.parametrize("feed_name", ["candidates_api", "llm-qv-dev"])
    async def test_not_run_records_skip_and_preserves_fallback_and_diagnostics(
        self, monkeypatch, generator_name, reason, is_infill, feed_name
    ):
        if generator_name == "llm_query_vector":
            # Exercise the real no-vector result; other names prove that the
            # pipeline relies on the status rather than the generator name.
            monkeypatch.setattr("app.lib.candidates.llm_query_vector._db", object())
            monkeypatch.setattr(
                "app.lib.llm_prompt_state.get_current_llm_query_vector",
                AsyncMock(return_value=None),
            )
            generator = LlmQueryVectorCandidateGenerator()
        else:
            generator = MagicMock(spec=CandidateGenerator)
            generator.generate = AsyncMock(
                return_value=CandidateResult(
                    generator_name=generator_name, status="not_run", reason=reason
                )
            )
        _stub_generators(
            monkeypatch,
            {
                generator_name: generator,
                "empty": _EmptyGenerator("empty"),
                "popular": _StaticGenerator("popular", [_candidate("at://fallback", "popular")]),
            },
        )
        mc = FakeMetricCollector()
        set_metric_collector(cast(MetricCollector, mc))
        recorder = FeedDebugRecorder(feed_name="llm-qv-dev", regenerated=False)
        ctx = PipelineContext(feed_name="llm-qv-dev", fail_fast=True)
        request = (
            _make_request("empty", num_candidates=1, infill=generator_name)
            if is_infill
            else _make_request(generator_name, num_candidates=1, infill="popular")
        )

        with pipeline_context_scope(ctx), feed_debug_scope(recorder):
            result = await run_generate(request, es=None, feed_name=feed_name)

        assert [c.at_uri for c in result.candidates] == ([] if is_infill else ["at://fallback"])
        assert ctx.degradations == []
        outcomes = [
            c for c in mc.calls
            if c[2].get("generator_name") == generator_name
            and c[0] != "candidates.generate.duration_ms"
        ]
        assert outcomes == [
            (
                "candidates.generate.skipped_count",
                1,
                {
                    "generator_name": generator_name,
                    "is_infill": "true" if is_infill else "false",
                    "feed_name": feed_name,
                    "reason": reason or "",
                },
            )
        ]
        assert [
            (r.status, r.reason, r.mode)
            for r in recorder.generator_outputs if r.generator_name == generator_name
        ] == [("not_run", reason, "infill" if is_infill else "primary")]
        if not is_infill:
            assert any(
                name == "candidates.generate.duration_ms"
                and attrs["generator_name"] == generator_name
                for name, _, attrs in mc.calls
            )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "returned_count, status", [(0, "success"), (0, "empty"), (2, "success")]
    )
    async def test_attempted_retrieval_still_records_fill_share(
        self, monkeypatch, returned_count, status
    ):
        generator = MagicMock(spec=CandidateGenerator)
        generator.generate = AsyncMock(
            return_value=CandidateResult(
                generator_name="llm_query_vector",
                candidates=[_candidate(f"at://post/{i}") for i in range(returned_count)],
                status=status,
            )
        )
        _stub_generators(monkeypatch, {"llm_query_vector": generator})
        mc = FakeMetricCollector()
        set_metric_collector(cast(MetricCollector, mc))

        await run_generate(
            _make_request("llm_query_vector", num_candidates=4), es=None,
            feed_name="test-feed",
        )

        assert [v for n, v, _ in mc.calls if n == "candidates.generate.fill_share"] == [
            returned_count / 4
        ]
        assert [v for n, v, _ in mc.calls if n == "candidates.generate.success_count"] == [1]
        assert not [c for c in mc.calls if c[0] == "candidates.generate.skipped_count"]


class TestLlmConfigurationFailures:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("is_infill", [False, True])
    async def test_missing_llm_configuration_records_failure(self, monkeypatch, is_infill):
        monkeypatch.setattr("app.lib.candidates.llm_query_vector._db", None)
        _stub_generators(
            monkeypatch,
            {
                "llm_query_vector": LlmQueryVectorCandidateGenerator(),
                "popular": _EmptyGenerator("popular"),
            },
        )
        mc = FakeMetricCollector()
        set_metric_collector(cast(MetricCollector, mc))
        ctx = PipelineContext(feed_name="your-feed")
        request = (
            _make_request("popular", infill="llm_query_vector")
            if is_infill
            else _make_request("llm_query_vector")
        )

        with pipeline_context_scope(ctx):
            await run_generate(request, es=None, feed_name="your-feed")

        llm_outcomes = [
            c
            for c in mc.calls
            if c[2].get("generator_name") == "llm_query_vector"
            and c[0] != "candidates.generate.duration_ms"
        ]
        assert llm_outcomes == [
            (
                "candidates.generate.failure_count",
                1,
                {
                    "generator_name": "llm_query_vector",
                    "outcome": "error",
                    "is_infill": "true" if is_infill else "false",
                    "feed_name": "your-feed",
                },
            )
        ]
        assert len(ctx.degradations) == 1
        assert isinstance(ctx.degradations[0].cause, RuntimeError)


# ---------------------------------------------------------------------------
# Infill generator timeout/error tests
# ---------------------------------------------------------------------------


class TestGeneratorTimeoutDiagnostics:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("is_infill", [False, True])
    @pytest.mark.parametrize("timeout_source", ["dependency", "generator_budget"])
    @pytest.mark.parametrize("failure_mode", ["soft", "hard", "fail_fast"])
    async def test_timeout_source_elapsed_and_request_id(
        self, monkeypatch, caplog, is_infill, timeout_source, failure_mode
    ):
        budget = 1.0 if timeout_source == "dependency" else 0.01
        monkeypatch.setattr(generate_module, "_GENERATOR_TIMEOUT_SEC", budget)
        cleaned_up = asyncio.Event()

        async def generate(**kwargs):
            try:
                if timeout_source == "dependency":
                    async with asyncio.timeout(0.001):
                        await asyncio.Event().wait()
                else:
                    await asyncio.Event().wait()
            finally:
                cleaned_up.set()

        target = _EmptyGenerator("target")
        monkeypatch.setattr(target, "generate", generate)
        _stub_generators(monkeypatch, {"primary": _EmptyGenerator("primary"), "target": target})
        request = (
            _make_request("primary", infill="target")
            if is_infill else _make_request("target")
        )
        mc = FakeMetricCollector()
        set_metric_collector(cast(MetricCollector, mc))
        ctx = (
            None if failure_mode == "hard"
            else PipelineContext(feed_name="your-feed", fail_fast=failure_mode == "fail_fast")
        )
        token = set_request_id("timeout-test-rid")
        try:
            with caplog.at_level(logging.WARNING, logger=generate_module.logger.name):
                with pipeline_context_scope(ctx) if ctx is not None else nullcontext():
                    if failure_mode == "soft":
                        result = await run_generate(request, es=None, feed_name="your-feed")
                        assert result.candidates == []
                    else:
                        expected_error = GeneratorError if failure_mode == "hard" else TimeoutError
                        with pytest.raises(expected_error):
                            await run_generate(request, es=None, feed_name="your-feed")
        finally:
            reset_request_id(token)

        assert cleaned_up.is_set()
        logs = [r for r in caplog.records if "timed out" in r.getMessage()]
        assert len(logs) == 1
        log = logs[0]
        assert log.levelno == logging.WARNING
        assert log.exc_info is None
        assert log.timeout_source == timeout_source
        assert log.budget_ms == budget * 1000
        assert log.generator_name == "target"
        assert log.is_infill is is_infill
        assert log.rid == "timeout-test-rid"
        assert f"elapsed_ms={log.elapsed_ms:.1f}" in log.getMessage()
        assert f"budget_ms={budget * 1000:.1f}" in log.getMessage()
        assert f"timeout_source={timeout_source}" in log.getMessage()
        assert "rid=timeout-test-rid" in log.getMessage()
        if timeout_source == "dependency":
            assert 0 <= log.elapsed_ms < log.budget_ms
        else:
            assert log.elapsed_ms >= log.budget_ms
        failures = [
            attrs for name, _, attrs in mc.calls if name == "candidates.generate.failure_count"
        ]
        assert len(failures) == 1
        assert failures[0]["outcome"] == "timeout"
        assert failures[0]["is_infill"] == ("true" if is_infill else "false")
        if ctx is not None:
            assert len(ctx.degradations) == 1
            assert isinstance(ctx.degradations[0].cause, TimeoutError)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("is_infill", [False, True])
    async def test_parent_cancellation_propagates_without_timeout_failure(
        self, monkeypatch, caplog, is_infill
    ):
        monkeypatch.setattr(generate_module, "_GENERATOR_TIMEOUT_SEC", 1.0)
        started = asyncio.Event()
        cleaned_up = asyncio.Event()

        async def generate(**kwargs):
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                cleaned_up.set()

        target = _EmptyGenerator("target")
        monkeypatch.setattr(target, "generate", generate)
        _stub_generators(monkeypatch, {"primary": _EmptyGenerator("primary"), "target": target})
        request = (
            _make_request("primary", infill="target")
            if is_infill else _make_request("target")
        )
        mc = FakeMetricCollector()
        set_metric_collector(cast(MetricCollector, mc))
        ctx = PipelineContext(feed_name="your-feed")
        with pipeline_context_scope(ctx):
            task = asyncio.create_task(run_generate(request, es=None, feed_name="your-feed"))
            await asyncio.wait_for(started.wait(), timeout=1.0)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        assert cleaned_up.is_set()
        assert ctx.degradations == []
        assert not [c for c in mc.calls if c[0] == "candidates.generate.failure_count"]
        assert not [r for r in caplog.records if "timed out" in r.getMessage()]


class TestInfillGeneratorTimeout:
    @pytest.mark.asyncio
    async def test_empty_selected_source_does_not_run_fallback_without_infill(self, monkeypatch):
        selected = _EmptyGenerator("network_likes")
        fallback = _StaticGenerator("popular", [_candidate("at://fallback", "popular")])
        get_generator = MagicMock(
            side_effect=lambda name: {
                "network_likes": selected,
                "popular": fallback,
            }.get(name)
        )
        monkeypatch.setattr(generate_module, "get_generator", get_generator)

        result = await run_generate(
            _make_request("network_likes", num_candidates=5, infill=None),
            es=None,
            feed_name="test-feed",
        )

        assert result.candidates == []
        get_generator.assert_called_once_with("network_likes")
        assert fallback.calls == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize("feed_name", ["your-feed", "candidates_api"])
    async def test_infill_timeout_swallow_returns_empty_and_records_metric(
        self, monkeypatch, feed_name
    ):
        monkeypatch.setattr(generate_module, "_GENERATOR_TIMEOUT_SEC", 0.01)
        _stub_generators(
            monkeypatch,
            {
                "random": _EmptyGenerator("random"),
                "popular": _HangingGenerator("popular"),
            },
        )
        mc = FakeMetricCollector()
        set_metric_collector(cast(MetricCollector, mc))

        ctx = PipelineContext(feed_name="test-feed")
        with pipeline_context_scope(ctx):
            result = await run_generate(
                _make_request("random", num_candidates=5, infill="popular"),
                es=None,
                feed_name=feed_name,
            )

        assert result.candidates == []
        failure_calls = [c for c in mc.calls if c[0] == "candidates.generate.failure_count"]
        assert len(failure_calls) == 1
        _, _, attrs = failure_calls[0]
        assert attrs == {
            "generator_name": "popular",
            "outcome": "timeout",
            "is_infill": "true",
            "feed_name": feed_name,
        }

    @pytest.mark.asyncio
    async def test_infill_timeout_no_swallow_raises_generator_error_with_is_infill(
        self, monkeypatch
    ):
        set_fail_fast_for_request(True)
        # No PipelineContext → hard fail
        monkeypatch.setattr(generate_module, "_GENERATOR_TIMEOUT_SEC", 0.01)
        _stub_generators(
            monkeypatch,
            {
                "random": _EmptyGenerator("random"),
                "popular": _HangingGenerator("popular"),
            },
        )

        with pytest.raises(GeneratorError) as exc_info:
            await run_generate(
                _make_request("random", num_candidates=5, infill="popular"),
                es=None,
                feed_name="test-feed",
            )

        assert exc_info.value.name == "popular"
        assert exc_info.value.is_infill is True

    @pytest.mark.asyncio
    async def test_infill_timeout_no_swallow_records_metric(self, monkeypatch):
        set_fail_fast_for_request(True)
        # No PipelineContext → hard fail
        monkeypatch.setattr(generate_module, "_GENERATOR_TIMEOUT_SEC", 0.01)
        _stub_generators(
            monkeypatch,
            {
                "random": _EmptyGenerator("random"),
                "popular": _HangingGenerator("popular"),
            },
        )
        mc = FakeMetricCollector()
        set_metric_collector(cast(MetricCollector, mc))

        with pytest.raises(GeneratorError):
            await run_generate(
                _make_request("random", num_candidates=5, infill="popular"),
                es=None,
                feed_name="test-feed",
            )

        failure_calls = [c for c in mc.calls if c[0] == "candidates.generate.failure_count"]
        assert len(failure_calls) == 1
        _, _, attrs = failure_calls[0]
        assert attrs["is_infill"] == "true"
        assert attrs["outcome"] == "timeout"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("feed_name", ["your-feed", "candidates_api"])
    async def test_infill_exception_records_error_outcome(
        self, monkeypatch, feed_name
    ):
        _stub_generators(
            monkeypatch,
            {
                "random": _EmptyGenerator("random"),
                "popular": _FailingGenerator(RuntimeError("db down"), name="popular"),
            },
        )
        mc = FakeMetricCollector()
        set_metric_collector(cast(MetricCollector, mc))

        ctx = PipelineContext(feed_name="test-feed")
        with pipeline_context_scope(ctx):
            result = await run_generate(
                _make_request("random", num_candidates=5, infill="popular"),
                es=None,
                feed_name=feed_name,
            )

        assert result.candidates == []
        failure_calls = [c for c in mc.calls if c[0] == "candidates.generate.failure_count"]
        assert len(failure_calls) == 1
        _, _, attrs = failure_calls[0]
        assert attrs == {
            "generator_name": "popular",
            "outcome": "error",
            "is_infill": "true",
            "feed_name": feed_name,
        }

    @pytest.mark.asyncio
    @pytest.mark.parametrize("feed_name", ["your-feed", "candidates_api"])
    async def test_infill_success_records_success_count_metric(
        self, monkeypatch, feed_name
    ):
        _stub_generators(
            monkeypatch,
            {
                "random": _EmptyGenerator("random"),
                "popular": _EmptyGenerator("popular"),
            },
        )
        mc = FakeMetricCollector()
        set_metric_collector(cast(MetricCollector, mc))

        await run_generate(
            _make_request("random", num_candidates=5, infill="popular"),
            es=None,
            feed_name=feed_name,
        )

        success_calls = [c for c in mc.calls if c[0] == "candidates.generate.success_count"]
        assert len(success_calls) == 2  # one for "random", one for "popular" infill
        infill_success = [c for c in success_calls if c[2].get("is_infill") == "true"]
        assert len(infill_success) == 1
        assert infill_success[0][2] == {
            "generator_name": "popular",
            "is_infill": "true",
            "feed_name": feed_name,
        }

    @pytest.mark.asyncio
    async def test_infill_excludes_request_and_primary_candidate_uris(self, monkeypatch):
        primary = _StaticGenerator(
            "popular",
            [
                _candidate("at://seen/1", "popular"),
                _candidate("at://primary/1", "popular"),
                _candidate("at://primary/2", "popular"),
            ],
        )
        infill = _StaticGenerator(
            "popular_infill",
            [
                _candidate("at://seen/1", "popular_infill"),
                _candidate("at://primary/1", "popular_infill"),
                _candidate("at://primary/2", "popular_infill"),
                _candidate("at://infill/1", "popular_infill"),
                _candidate("at://infill/2", "popular_infill"),
            ],
        )
        _stub_generators(monkeypatch, {"popular": primary, "popular_infill": infill})

        result = await run_generate(
            _make_request(
                "popular",
                num_candidates=4,
                infill="popular_infill",
                exclude_uris=["at://seen/1"],
            ),
            es=None,
            feed_name="test-feed",
        )

        assert infill.calls[0]["exclude_uris"] == [
            "at://seen/1",
            "at://primary/1",
            "at://primary/2",
        ]
        assert primary.calls[0]["max_age_hours"] == 168
        assert infill.calls[0]["max_age_hours"] == 168
        assert [c.at_uri for c in result.candidates] == [
            "at://primary/1",
            "at://primary/2",
            "at://infill/1",
            "at://infill/2",
        ]


# ---------------------------------------------------------------------------
# New: PipelineContext degradation tests
# ---------------------------------------------------------------------------


def _request(*generator_names: str) -> CandidateGenerateRequest:
    return CandidateGenerateRequest(
        generators=[GeneratorSpec(name=n, weight=1.0) for n in generator_names],
        user_did="did:plc:user",
        num_candidates=10,
        video_only=False,
        infill=None,
        max_age_hours=168,
    )


class _FakeGenerator(CandidateGenerator):
    def __init__(self, name_: str, *, fail: bool = False, cause: Exception | None = None):
        self._name = name_
        self._fail = fail
        self._cause = cause or RuntimeError(f"{name_} failed")

    @property
    def name(self) -> str:
        return self._name

    async def generate(
        self,
        es,
        user_did,
        num_candidates=100,
        video_only=False,
        exclude_uris=None,
        max_age_hours=168,
        require_rankable=False,
    ):
        if self._fail:
            raise self._cause
        return CandidateResult(
            generator_name=self._name,
            candidates=[CandidatePost(at_uri=f"at://{self._name}/1", score=1.0)],
        )


def _make_failing(name: str, *, cause: Exception | None = None) -> _FakeGenerator:
    return _FakeGenerator(name, fail=True, cause=cause)


def _make_success(name: str) -> _FakeGenerator:
    return _FakeGenerator(name, fail=False)


class TestNoPipelineContext:
    @pytest.mark.asyncio
    async def test_generator_failure_raises_without_context(self, monkeypatch):
        monkeypatch.setattr(
            "app.lib.candidates.generate.get_generator",
            lambda name: _make_failing(name),
        )
        with pytest.raises(GeneratorError):
            await run_generate(_request("two_tower"), es=object(), feed_name="test-feed")

    @pytest.mark.asyncio
    async def test_generator_success_returns_candidates(self, monkeypatch):
        monkeypatch.setattr(
            "app.lib.candidates.generate.get_generator",
            lambda name: _make_success(name),
        )
        result = await run_generate(_request("two_tower"), es=object(), feed_name="test-feed")
        assert len(result.candidates) == 1
        assert result.candidates[0].at_uri == "at://two_tower/1"


class TestWithPipelineContext:
    @pytest.mark.asyncio
    async def test_generator_failure_records_degradation_and_returns_empty(self, monkeypatch):
        monkeypatch.setattr(
            "app.lib.candidates.generate.get_generator",
            lambda name: _make_failing(name),
        )
        ctx = PipelineContext(feed_name="your-feed")
        with pipeline_context_scope(ctx):
            result = await run_generate(_request("two_tower"), es=object(), feed_name="test-feed")

        assert result.candidates == []
        assert len(ctx.degradations) == 1
        assert ctx.degradations[0].stage == DegradationStage.CANDIDATE_GEN
        assert ctx.degradations[0].component == "two_tower"

    @pytest.mark.asyncio
    async def test_partial_results_when_one_of_two_generators_fails(self, monkeypatch):
        def _get(name: str):
            return _make_failing(name) if name == "two_tower" else _make_success(name)

        monkeypatch.setattr("app.lib.candidates.generate.get_generator", _get)
        ctx = PipelineContext(feed_name="your-feed")
        with pipeline_context_scope(ctx):
            result = await run_generate(
                _request("two_tower", "followed_users"), es=object(),
                feed_name="test-feed",
            )

        assert len(result.candidates) == 1
        assert result.candidates[0].at_uri == "at://followed_users/1"
        assert len(ctx.degradations) == 1

    @pytest.mark.asyncio
    async def test_generator_failure_reraises_when_fail_fast(self, monkeypatch):
        cause = RuntimeError("es connection refused")
        monkeypatch.setattr(
            "app.lib.candidates.generate.get_generator",
            lambda name: _make_failing(name, cause=cause),
        )
        ctx = PipelineContext(feed_name="your-feed", fail_fast=True)
        with pipeline_context_scope(ctx):
            with pytest.raises(RuntimeError, match="es connection refused"):
                await run_generate(_request("two_tower"), es=object(), feed_name="test-feed")

    @pytest.mark.asyncio
    async def test_infill_failure_records_degradation(self, monkeypatch):
        """Infill generator failure should also be tracked."""

        def _get(name: str):
            if name == "followed_users":
                return _make_success(name)
            return _make_failing(name)

        monkeypatch.setattr("app.lib.candidates.generate.get_generator", _get)
        ctx = PipelineContext(feed_name="your-feed")
        req = CandidateGenerateRequest(
            generators=[GeneratorSpec(name="followed_users", weight=1.0)],
            user_did="did:plc:user",
            num_candidates=10,
            video_only=False,
            infill="popularity",
            max_age_hours=168,
        )
        with pipeline_context_scope(ctx):
            result = await run_generate(req, es=object(), feed_name="test-feed")

        assert len(result.candidates) == 1
        assert any(d.component == "popularity:infill" for d in ctx.degradations)


# ---------------------------------------------------------------------------
# Embedding hydration (request.hydrate_embeddings)
# ---------------------------------------------------------------------------


class _FixedGenerator(CandidateGenerator):
    """Returns a fixed candidate list, ignoring the allocated count.

    Lets a single generator drive dedup/truncation in the tests below.
    """

    def __init__(self, name: str, candidates: list[CandidatePost]):
        self._name = name
        self._candidates = candidates

    @property
    def name(self) -> str:
        return self._name

    async def generate(
        self,
        es,
        user_did,
        num_candidates=100,
        video_only=False,
        exclude_uris=None,
        max_age_hours=168,
        require_rankable=False,
    ):
        return CandidateResult(generator_name=self._name, candidates=list(self._candidates))


class _RecordingFetch:
    """Stands in for ``fetch_post_embeddings``, recording its call args."""

    def __init__(self, pairs: list[tuple[str, object, float]] | None = None):
        self._pairs = pairs or []
        self.calls: list[dict] = []

    async def __call__(self, es, at_uris, index="posts"):
        self.calls.append({"es": es, "at_uris": list(at_uris), "index": index})
        return list(self._pairs)


def _hydrate_request(
    generator_name: str,
    *,
    num_candidates: int = 5,
    hydrate: bool = True,
) -> CandidateGenerateRequest:
    return CandidateGenerateRequest(
        generators=[GeneratorSpec(name=generator_name, weight=1.0)],
        user_did="did:plc:test",
        num_candidates=num_candidates,
        video_only=False,
        infill=None,
        exclude_uris=[],
        max_age_hours=168,
        hydrate_embeddings=hydrate,
    )


class TestHydrateEmbeddingsRequestFlag:
    @pytest.mark.asyncio
    async def test_disabled_by_default_skips_es_fetch(self, monkeypatch):
        fetch = _RecordingFetch([("at://a", [1.0, 0.5], 0.5)])
        _stub_generators(monkeypatch, {"gen": _FixedGenerator("gen", [_candidate("at://a")])})
        monkeypatch.setattr(generate_module, "fetch_post_embeddings_and_politics_scores", fetch)

        result = await run_generate(_make_request("gen"), es=object(), feed_name="test-feed")

        assert fetch.calls == []
        assert result.candidates[0].minilm_l12_embedding is None

    @pytest.mark.asyncio
    async def test_explicitly_disabled_skips_es_fetch(self, monkeypatch):
        fetch = _RecordingFetch([("at://a", [1.0, 0.5], 0.5)])
        _stub_generators(monkeypatch, {"gen": _FixedGenerator("gen", [_candidate("at://a")])})
        monkeypatch.setattr(generate_module, "fetch_post_embeddings_and_politics_scores", fetch)

        result = await run_generate(
            _hydrate_request("gen", hydrate=False), es=object(),
            feed_name="test-feed",
        )

        assert fetch.calls == []
        assert result.candidates[0].minilm_l12_embedding is None

    @pytest.mark.asyncio
    async def test_enabled_hydrates_missing_embeddings_as_base64(self, monkeypatch):
        vec = [1.0, 0.5, -0.25]
        fetch = _RecordingFetch([("at://a", vec, 0.5)])
        _stub_generators(monkeypatch, {"gen": _FixedGenerator("gen", [_candidate("at://a")])})
        monkeypatch.setattr(generate_module, "fetch_post_embeddings_and_politics_scores", fetch)

        result = await run_generate(_hydrate_request("gen"), es=object(), feed_name="test-feed")

        assert len(fetch.calls) == 1
        assert fetch.calls[0]["at_uris"] == ["at://a"]
        assert fetch.calls[0]["index"] == "posts_recent"

        encoded = result.candidates[0].minilm_l12_embedding
        assert isinstance(encoded, str)
        # Base64-encoded little-endian float32, per the CandidatePost contract.
        assert encoded == encode_float32_b64(vec)
        assert decode_float32_b64(encoded) == vec

    @pytest.mark.asyncio
    async def test_candidates_with_existing_embedding_are_not_refetched(self, monkeypatch):
        existing = encode_float32_b64([9.0, 9.0])
        candidates = [
            CandidatePost(at_uri="at://a", minilm_l12_embedding=existing, politics_score=0.5),
            _candidate("at://b"),
        ]
        fetch = _RecordingFetch([("at://b", [1.0, 0.5], 0.5)])
        _stub_generators(monkeypatch, {"gen": _FixedGenerator("gen", candidates)})
        monkeypatch.setattr(generate_module, "fetch_post_embeddings_and_politics_scores", fetch)

        result = await run_generate(_hydrate_request("gen"), es=object(), feed_name="test-feed")

        assert fetch.calls[0]["at_uris"] == ["at://b"]
        assert result.candidates[0].minilm_l12_embedding == existing
        encoded = result.candidates[1].minilm_l12_embedding
        assert isinstance(encoded, str)
        assert decode_float32_b64(encoded) == [1.0, 0.5]

    @pytest.mark.asyncio
    async def test_no_es_call_when_every_candidate_already_hydrated(self, monkeypatch):
        existing = encode_float32_b64([1.0])
        candidates = [CandidatePost(at_uri="at://a", minilm_l12_embedding=existing, politics_score=0.5)]
        fetch = _RecordingFetch()
        _stub_generators(monkeypatch, {"gen": _FixedGenerator("gen", candidates)})
        monkeypatch.setattr(generate_module, "fetch_post_embeddings_and_politics_scores", fetch)

        result = await run_generate(_hydrate_request("gen"), es=object(), feed_name="test-feed")

        assert fetch.calls == []
        assert result.candidates[0].minilm_l12_embedding == existing

    @pytest.mark.asyncio
    async def test_partial_es_result_hydrates_only_matched_candidates(self, monkeypatch):
        candidates = [_candidate("at://a"), _candidate("at://b")]
        # ES silently skips posts without a stored embedding.
        fetch = _RecordingFetch([("at://a", [1.0, 0.5], 0.5)])
        _stub_generators(monkeypatch, {"gen": _FixedGenerator("gen", candidates)})
        monkeypatch.setattr(generate_module, "fetch_post_embeddings_and_politics_scores", fetch)

        result = await run_generate(_hydrate_request("gen"), es=object(), feed_name="test-feed")

        assert fetch.calls[0]["at_uris"] == ["at://a", "at://b"]
        assert [c.at_uri for c in result.candidates] == ["at://a", "at://b"]
        encoded = result.candidates[0].minilm_l12_embedding
        assert isinstance(encoded, str)
        assert decode_float32_b64(encoded) == [1.0, 0.5]
        assert result.candidates[1].minilm_l12_embedding is None

    @pytest.mark.asyncio
    async def test_unencodable_vector_is_skipped_without_dropping_candidates(self, monkeypatch):
        candidates = [_candidate("at://a"), _candidate("at://b")]
        fetch = _RecordingFetch([("at://a", [1.0, 0.5], 0.5), ("at://b", "not-a-vector", 0.0)])
        _stub_generators(monkeypatch, {"gen": _FixedGenerator("gen", candidates)})
        monkeypatch.setattr(generate_module, "fetch_post_embeddings_and_politics_scores", fetch)

        result = await run_generate(_hydrate_request("gen"), es=object(), feed_name="test-feed")

        assert [c.at_uri for c in result.candidates] == ["at://a", "at://b"]
        encoded = result.candidates[0].minilm_l12_embedding
        assert isinstance(encoded, str)
        assert decode_float32_b64(encoded) == [1.0, 0.5]
        assert result.candidates[1].minilm_l12_embedding is None

    @pytest.mark.asyncio
    async def test_empty_es_result_leaves_candidates_unchanged(self, monkeypatch):
        fetch = _RecordingFetch([])
        _stub_generators(monkeypatch, {"gen": _FixedGenerator("gen", [_candidate("at://a")])})
        monkeypatch.setattr(generate_module, "fetch_post_embeddings_and_politics_scores", fetch)

        result = await run_generate(_hydrate_request("gen"), es=object(), feed_name="test-feed")

        assert len(fetch.calls) == 1
        assert result.candidates[0].minilm_l12_embedding is None

    @pytest.mark.asyncio
    async def test_hydration_runs_after_dedup_and_truncation(self, monkeypatch):
        # Duplicate "at://a" plus a third candidate beyond num_candidates: only the
        # deduped, truncated final slate should reach ES.
        candidates = [
            _candidate("at://a"),
            _candidate("at://a"),
            _candidate("at://b"),
            _candidate("at://c"),
        ]
        fetch = _RecordingFetch([("at://a", [1.0], 0.5), ("at://b", [0.5], 0.5)])
        _stub_generators(monkeypatch, {"gen": _FixedGenerator("gen", candidates)})
        monkeypatch.setattr(generate_module, "fetch_post_embeddings_and_politics_scores", fetch)

        result = await run_generate(
            _hydrate_request("gen", num_candidates=2), es=object(),
            feed_name="test-feed",
        )

        assert len(fetch.calls) == 1
        assert fetch.calls[0]["at_uris"] == ["at://a", "at://b"]
        assert [c.at_uri for c in result.candidates] == ["at://a", "at://b"]
        assert all(c.minilm_l12_embedding is not None for c in result.candidates)


class TestHydrateEmbeddingsFailures:
    @pytest.mark.asyncio
    async def test_timeout_returns_unhydrated_candidates_and_records_degradation(
        self, monkeypatch, caplog
    ):
        monkeypatch.setattr(generate_module, "_EMBED_HYDRATION_TIMEOUT_SEC", 0.01)
        _stub_generators(monkeypatch, {"gen": _FixedGenerator("gen", [_candidate("at://a")])})

        async def _hangs(*args, **kwargs):
            await asyncio.sleep(9999)

        monkeypatch.setattr(generate_module, "fetch_post_embeddings_and_politics_scores", _hangs)

        ctx = PipelineContext(feed_name="test-feed")
        with pipeline_context_scope(ctx):
            with caplog.at_level(logging.WARNING, logger=generate_module.logger.name):
                result = await run_generate(
                    _hydrate_request("gen"), es=object(),
                    feed_name="test-feed",
                )

        assert [c.at_uri for c in result.candidates] == ["at://a"]
        assert result.candidates[0].minilm_l12_embedding is None

        hydration_degradations = [
            d for d in ctx.degradations if d.stage == DegradationStage.EMBED_HYDRATION
        ]
        assert len(hydration_degradations) == 1
        assert hydration_degradations[0].component == "fetch_post_embeddings_and_politics_scores"
        assert isinstance(hydration_degradations[0].cause, TimeoutError)

        hydration_logs = [
            r
            for r in caplog.records
            if r.name == generate_module.logger.name and r.message.startswith("Post hydration")
        ]
        assert len(hydration_logs) == 1
        assert hydration_logs[0].levelno == logging.WARNING
        # An expected timeout is a warning without a traceback, and reports the
        # configured budget.
        assert "timed out after 0.0s" in hydration_logs[0].message
        assert hydration_logs[0].exc_info is None

    @pytest.mark.asyncio
    async def test_es_error_returns_unhydrated_candidates_and_records_degradation(
        self, monkeypatch, caplog
    ):
        failure = RuntimeError("Elasticsearch failed")
        _stub_generators(monkeypatch, {"gen": _FixedGenerator("gen", [_candidate("at://a")])})

        async def _raises(*args, **kwargs):
            raise failure

        monkeypatch.setattr(generate_module, "fetch_post_embeddings_and_politics_scores", _raises)

        ctx = PipelineContext(feed_name="test-feed")
        with pipeline_context_scope(ctx):
            with caplog.at_level(logging.ERROR, logger=generate_module.logger.name):
                result = await run_generate(
                    _hydrate_request("gen"), es=object(),
                    feed_name="test-feed",
                )

        assert [c.at_uri for c in result.candidates] == ["at://a"]
        assert result.candidates[0].minilm_l12_embedding is None

        hydration_degradations = [
            d for d in ctx.degradations if d.stage == DegradationStage.EMBED_HYDRATION
        ]
        assert len(hydration_degradations) == 1
        assert hydration_degradations[0].cause is failure

        hydration_logs = [
            r
            for r in caplog.records
            if r.name == generate_module.logger.name and r.message.startswith("Post hydration")
        ]
        assert len(hydration_logs) == 1
        assert hydration_logs[0].levelno == logging.ERROR
        # An unexpected failure keeps its traceback.
        assert hydration_logs[0].message == "Post hydration failed; continuing without"
        assert hydration_logs[0].exc_info is not None

    @pytest.mark.asyncio
    async def test_es_error_without_pipeline_context_still_returns_candidates(self, monkeypatch):
        _stub_generators(monkeypatch, {"gen": _FixedGenerator("gen", [_candidate("at://a")])})

        async def _raises(*args, **kwargs):
            raise RuntimeError("Elasticsearch failed")

        monkeypatch.setattr(generate_module, "fetch_post_embeddings_and_politics_scores", _raises)

        # No PipelineContext: generator failures would hard-fail here, but a
        # hydration failure is never fatal — the slate is served unhydrated.
        result = await run_generate(_hydrate_request("gen"), es=object(), feed_name="test-feed")

        assert [c.at_uri for c in result.candidates] == ["at://a"]
        assert result.candidates[0].minilm_l12_embedding is None

    @pytest.mark.asyncio
    async def test_hydration_failure_propagates_under_fail_fast(self, monkeypatch):
        _stub_generators(monkeypatch, {"gen": _FixedGenerator("gen", [_candidate("at://a")])})

        async def _raises(*args, **kwargs):
            raise RuntimeError("Elasticsearch failed")

        monkeypatch.setattr(generate_module, "fetch_post_embeddings_and_politics_scores", _raises)

        # fail_fast surfaces the cause out of ctx.record, so hydration is not
        # silently degraded in that (diagnostic) mode.
        ctx = PipelineContext(feed_name="test-feed", fail_fast=True)
        with pipeline_context_scope(ctx):
            with pytest.raises(RuntimeError, match="Elasticsearch failed"):
                await run_generate(_hydrate_request("gen"), es=object(), feed_name="test-feed")

        assert len(ctx.degradations) == 1
        assert ctx.degradations[0].stage == DegradationStage.EMBED_HYDRATION


# ---------------------------------------------------------------------------
# extra_generators (request-scoped generators, e.g. the slate API's `external`)
# ---------------------------------------------------------------------------


class _UriGenerator(CandidateGenerator):
    def __init__(self, name: str, uris: list[str]):
        self._name = name
        self._uris = uris
        self.calls: list[dict] = []

    @property
    def name(self) -> str:
        return self._name

    async def generate(
        self,
        es,
        user_did,
        num_candidates=100,
        video_only=False,
        exclude_uris=None,
        max_age_hours=168,
        require_rankable=False,
    ):
        self.calls.append({"num_candidates": num_candidates, "exclude_uris": exclude_uris})
        return CandidateResult(
            generator_name=self._name,
            candidates=[
                CandidatePost(at_uri=uri, generator_name=self._name)
                for uri in self._uris[:num_candidates]
            ],
        )


@pytest.mark.asyncio
async def test_extra_generators_shadow_registry_for_specs_and_infill(monkeypatch):
    registry = {"popularity": _UriGenerator("popularity", ["at://pop/1", "at://pop/2"])}
    monkeypatch.setattr(generate_module, "get_generator", lambda name: registry.get(name))
    external = _UriGenerator("external", ["at://ext/1", "at://pop/1", "at://ext/2"])
    infill = _UriGenerator("backfill", ["at://fill/1", "at://fill/2"])

    request = CandidateGenerateRequest(
        generators=[
            GeneratorSpec(name="external", weight=0.5),
            GeneratorSpec(name="popularity", weight=0.5),
        ],
        user_did="did:plc:user",
        num_candidates=6,
        video_only=False,
        max_age_hours=168,
        infill="backfill",
    )
    result = await run_generate(
        request, es=object(), extra_generators={"external": external, "backfill": infill},
        feed_name="test-feed",
    )

    uris = [c.at_uri for c in result.candidates]
    # external listed first wins the overlap on at://pop/1; infill tops up.
    assert uris == [
        "at://ext/1", "at://pop/1", "at://ext/2", "at://pop/2", "at://fill/1", "at://fill/2"
    ]
    assert external.calls[0]["num_candidates"] == 3
    assert infill.calls[0]["exclude_uris"] == ["at://ext/1", "at://pop/1", "at://ext/2", "at://pop/2"]


@pytest.mark.asyncio
async def test_unknown_name_still_raises_with_extra_generators(monkeypatch):
    monkeypatch.setattr(generate_module, "get_generator", lambda name: None)
    request = CandidateGenerateRequest(
        generators=[GeneratorSpec(name="nope", weight=1.0)],
        user_did="did:plc:user",
        num_candidates=2,
        video_only=False,
        max_age_hours=168,
        infill=None,
    )
    with pytest.raises(generate_module.GeneratorNotFoundError):
        await run_generate(
            request, es=object(), extra_generators={"external": _UriGenerator("external", [])},
            feed_name="test-feed",
        )


# ---------------------------------------------------------------------------
# Complete detail (request.detail == "complete")
# ---------------------------------------------------------------------------


class _RecordingScoresFetch:
    def __init__(
        self,
        scores: dict[str, dict] | None = None,
        exc: Exception | None = None,
    ):
        self._scores = scores or {}
        self._exc = exc
        self.calls: list[list[str]] = []

    async def __call__(self, es, at_uris, index="posts"):
        self.calls.append(list(at_uris))
        if self._exc is not None:
            raise self._exc
        return dict(self._scores)


class TestCompleteDetail:
    @pytest.mark.asyncio
    async def test_essential_by_default_skips_es_fetch(self, monkeypatch):
        fetch = _RecordingScoresFetch({"at://a": {"perspective_scores": {"toxicity": 0.1}}})
        _stub_generators(monkeypatch, {"gen": _FixedGenerator("gen", [_candidate("at://a")])})
        monkeypatch.setattr(generate_module, "fetch_post_attribute_scores", fetch)

        result = await run_generate(_make_request("gen"), es=object(), feed_name="test-feed")

        assert fetch.calls == []
        assert result.candidates[0].perspective_scores is None

    @pytest.mark.asyncio
    async def test_complete_adds_attribute_scores_to_matched_candidates(self, monkeypatch):
        candidates = [_candidate("at://a"), _candidate("at://b"), _candidate("at://c")]
        fetch = _RecordingScoresFetch(
            {
                "at://a": {"perspective_scores": {"toxicity": 0.1, "insult": 0.0}},
                "at://b": {
                    "constructive_scores": {"toxicity": 0.2},
                    "constructive_model_id": "keepmesane-v1",
                },
            }
        )
        _stub_generators(monkeypatch, {"gen": _FixedGenerator("gen", candidates)})
        monkeypatch.setattr(generate_module, "fetch_post_attribute_scores", fetch)

        request = _make_request("gen").model_copy(update={"detail": "complete"})
        result = await run_generate(request, es=object(), feed_name="test-feed")

        assert fetch.calls == [["at://a", "at://b", "at://c"]]
        a, b, c = result.candidates
        assert a.perspective_scores == {"toxicity": 0.1, "insult": 0.0}
        assert a.constructive_scores is None
        assert b.perspective_scores is None
        assert b.constructive_scores == {"toxicity": 0.2}
        assert b.constructive_model_id == "keepmesane-v1"
        assert c.perspective_scores is None and c.constructive_scores is None

    @pytest.mark.asyncio
    async def test_complete_raises_when_fetch_fails(self, monkeypatch):
        """A caller asking for complete data must not get a silently partial answer."""
        fetch = _RecordingScoresFetch(exc=RuntimeError("es down"))
        _stub_generators(monkeypatch, {"gen": _FixedGenerator("gen", [_candidate("at://a")])})
        monkeypatch.setattr(generate_module, "fetch_post_attribute_scores", fetch)

        request = _make_request("gen").model_copy(update={"detail": "complete"})
        with pytest.raises(generate_module.DetailHydrationError):
            await run_generate(request, es=object(), feed_name="test-feed")


class _SlowGenerator(_FixedGenerator):
    """A fixed generator that finishes only once *release* is set."""

    def __init__(self, name: str, candidates: list[CandidatePost], release: asyncio.Event):
        super().__init__(name, candidates)
        self._release = release

    async def generate(self, es, user_did, num_candidates=100, video_only=False,
                       exclude_uris=None, max_age_hours=168, require_rankable=False):
        await asyncio.wait_for(self._release.wait(), timeout=2)
        return await super().generate(es, user_did)


class TestPostFeaturesCacheInHydration:
    @pytest.mark.asyncio
    async def test_second_hydration_of_a_post_is_served_from_cache(self, monkeypatch):
        fetch = _RecordingFetch([("at://a", [1.0, 0.5], 0.25)])
        monkeypatch.setattr(generate_module, "fetch_post_embeddings_and_politics_scores", fetch)

        first = await generate_module.hydrate_posts(object(), [_candidate("at://a")])
        second = await generate_module.hydrate_posts(object(), [_candidate("at://a")])

        assert len(fetch.calls) == 1
        assert second[0].minilm_l12_embedding == first[0].minilm_l12_embedding
        assert second[0].politics_score == 0.25

    @pytest.mark.asyncio
    async def test_a_post_without_an_embedding_is_not_looked_up_again(self, monkeypatch):
        fetch = _RecordingFetch([])
        monkeypatch.setattr(generate_module, "fetch_post_embeddings_and_politics_scores", fetch)

        await generate_module.hydrate_posts(object(), [_candidate("at://empty")])
        result = await generate_module.hydrate_posts(object(), [_candidate("at://empty")])

        assert len(fetch.calls) == 1
        assert result[0].minilm_l12_embedding is None

    @pytest.mark.asyncio
    async def test_failed_hydration_is_not_cached(self, monkeypatch):
        calls = 0

        async def failing(es, at_uris, index="posts"):
            nonlocal calls
            calls += 1
            raise RuntimeError("Elasticsearch failed")

        monkeypatch.setattr(generate_module, "fetch_post_embeddings_and_politics_scores", failing)

        await generate_module.hydrate_posts(object(), [_candidate("at://a")])
        await generate_module.hydrate_posts(object(), [_candidate("at://a")])

        assert calls == 2

    @pytest.mark.asyncio
    async def test_remembered_generator_output_resolves_a_post_without_topic_scores(
        self, monkeypatch
    ):
        # followed_users and network_likes read embeddings and topic scores from
        # posts_recent themselves; a post with no topic scores is then resolved,
        # not refetched only to learn the same thing.
        from ..candidates.post_features_cache import remember_post_features

        embedding = encode_float32_b64([1.0, 0.5])
        candidate = CandidatePost(at_uri="at://a", minilm_l12_embedding=embedding)
        fetch = _RecordingFetch([])
        monkeypatch.setattr(generate_module, "fetch_post_embeddings_and_politics_scores", fetch)

        remember_post_features([candidate])
        result = await generate_module.hydrate_posts(object(), [candidate])

        assert fetch.calls == []
        assert result == [candidate]


@pytest.mark.asyncio
async def test_ranked_primary_and_infill_skip_blank_posts_before_allocation(monkeypatch):
    async def follows(user_did):
        return ["did:plc:followed"]

    monkeypatch.setattr("app.lib.candidates.followed_users.get_followed_dids_cached", follows)
    vector = {MINILM_L12_EMBEDDING_FIELD: [[0.1, 0.2]]}
    blank = {"_source": {"at_uri": "at://blank", "content": " \t"}, "fields": vector}
    followed = {"_source": {"at_uri": "at://followed", "content": "body"}, "fields": vector}
    random = {"_source": {"at_uri": "at://random", "content": "body"}}
    es = AsyncMock()
    es.search.side_effect = [
        {"hits": {"hits": [blank, followed]}},
        {"hits": {"hits": [blank, random]}},
    ]
    fetch = AsyncMock(return_value=[("at://random", [0.1, 0.2], 0.5)])
    monkeypatch.setattr(generate_module, "fetch_post_embeddings_and_politics_scores", fetch)

    result = await run_generate(
        _make_request("followed_users", num_candidates=2, infill="random_posts"),
        es,
        feed_name="your-feed",
        hydrate_per_generator=True,
        require_rankable=True,
    )

    assert [c.at_uri for c in result.candidates] == ["at://followed", "at://random"]
    assert all(c.minilm_l12_embedding for c in result.candidates)
    primary, infill = [call.kwargs["query"] for call in es.search.await_args_list]
    exists = {"exists": {"field": MINILM_L12_EMBEDDING_FIELD}}
    assert exists in primary["bool"]["filter"]
    infill_query = infill["function_score"]["query"]["bool"]
    assert exists in infill_query["filter"]
    assert infill_query["must_not"] == [{"terms": {"at_uri": ["at://followed"]}}]
    fetch.assert_awaited_once_with(es, ["at://random"], index="posts_recent")


class TestPerGeneratorHydration:
    @pytest.mark.asyncio
    async def test_fast_generator_is_hydrated_before_a_slow_one_finishes(self, monkeypatch):
        release = asyncio.Event()
        fetch_calls: list[list[str]] = []

        async def fetch(es, at_uris, index="posts"):
            fetch_calls.append(list(at_uris))
            # The fast generator's hydration runs while the slow one still waits.
            release.set()
            return [(uri, [1.0, 0.5], 0.5) for uri in at_uris]

        _stub_generators(
            monkeypatch,
            {
                "fast": _FixedGenerator("fast", [_candidate("at://fast", "fast")]),
                "slow": _SlowGenerator("slow", [_candidate("at://slow", "slow")], release),
            },
        )
        monkeypatch.setattr(generate_module, "fetch_post_embeddings_and_politics_scores", fetch)
        request = _hydrate_request("fast", hydrate=False).model_copy(
            update={
                "generators": [
                    GeneratorSpec(name="fast", weight=0.5),
                    GeneratorSpec(name="slow", weight=0.5),
                ]
            }
        )

        result = await run_generate(
            request, es=object(), feed_name="test-feed", hydrate_per_generator=True
        )

        assert fetch_calls[0] == ["at://fast"]
        assert all(c.minilm_l12_embedding for c in result.candidates)
        assert {c.at_uri for c in result.candidates} == {"at://fast", "at://slow"}

    @pytest.mark.asyncio
    async def test_candidates_api_does_not_return_embeddings_it_did_not_ask_for(
        self, monkeypatch
    ):
        embedded = CandidatePost(
            at_uri="at://a", minilm_l12_embedding=encode_float32_b64([1.0]), politics_score=0.5
        )
        _stub_generators(monkeypatch, {"gen": _FixedGenerator("gen", [embedded])})

        result = await run_generate(
            _hydrate_request("gen", hydrate=False), es=object(), feed_name="test-feed"
        )

        assert result.candidates[0].minilm_l12_embedding is None
        assert result.candidates[0].politics_score == 0.5
