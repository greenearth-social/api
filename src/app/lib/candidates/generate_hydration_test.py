"""Tests for how run_generate hydrates candidates: embeddings, scores and post features."""

from __future__ import annotations

import asyncio
import logging
from unittest.mock import AsyncMock

import pytest

from ...models import CandidateGenerateRequest, CandidatePost, GeneratorSpec, MaxAgeHours
from ..candidates import generate as generate_module
from ..candidates.base import CandidateGenerator, CandidateResult
from ..candidates.generate import run_generate
from ..embeddings import decode_float32_b64, encode_float32_b64
from ..metrics import set_metric_collector
from ..pipeline_context import DegradationStage, PipelineContext, pipeline_context_scope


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
                       exclude_uris=None, max_age_hours=168):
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
