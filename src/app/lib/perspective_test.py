"""Tests for the combined score and request-time candidate scoring."""

import asyncio
from unittest.mock import AsyncMock, MagicMock

import aiohttp
import pytest

from ..models import CandidatePost
from . import did
from . import perspective as perspective_module
from .perspective import _prc_score, score_candidates
from .pipeline_context import DegradationStage, PipelineContext, pipeline_context_scope

# ---------------------------------------------------------------------------
# _prc_score arithmetic
#
# Mirrors the `perspective_baseline_minus_outrage_toxic` weight groups from
# the PRC reference implementation: 6 positively-weighted "bridging"
# attributes at +1/6 each, and 9 negatively-weighted attributes split into
# three groups — 2 "outrage" attrs at -1/6, 3 "outrage" attrs at -1/18, and
# 4 "toxic" attrs at -1/8 — summing to raw weights of (-1.0, +1.0), then
# rescaled to final scores in [0, 1].
# ---------------------------------------------------------------------------

_BRIDGING_ATTRS = [
    "reasoning_experimental",
    "personal_story_experimental",
    "affinity_experimental",
    "compassion_experimental",
    "respect_experimental",
    "curiosity_experimental",
]
_OUTRAGE_SIXTH_ATTRS = ["fearmongering_experimental", "generalization_experimental"]
_OUTRAGE_EIGHTEENTH_ATTRS = [
    "scapegoating_experimental",
    "moral_outrage_experimental",
    "alienation_experimental",
]
_TOXIC_EIGHTH_ATTRS = ["toxicity", "identity_attack", "insult", "threat"]
_ALL_PRC_ATTRS = (
    _BRIDGING_ATTRS + _OUTRAGE_SIXTH_ATTRS + _OUTRAGE_EIGHTEENTH_ATTRS + _TOXIC_EIGHTH_ATTRS
)


def _zero_attr() -> dict[str, float]:
    return dict.fromkeys(_ALL_PRC_ATTRS, 0.0)


class TestPrcScore:
    def test_all_zeros_returns_midpoint(self):
        assert _prc_score(_zero_attr()) == pytest.approx(0.5)

    def test_pure_bridging_returns_positive(self):
        attr = {**_zero_attr(), **dict.fromkeys(_BRIDGING_ATTRS, 1.0)}
        # 6 attrs at weight 1/6 each, all at 1.0 -> raw score = 1.0 -> final score = 1.0
        assert _prc_score(attr) == pytest.approx(1.0)

    def test_pure_negative_returns_bottom_score(self):
        attr = {
            **_zero_attr(),
            **dict.fromkeys(_OUTRAGE_SIXTH_ATTRS, 1.0),
            **dict.fromkeys(_OUTRAGE_EIGHTEENTH_ATTRS, 1.0),
            **dict.fromkeys(_TOXIC_EIGHTH_ATTRS, 1.0),
        }
        # negative weights sum to -1.0 (2*(-1/6) + 3*(-1/18) + 4*(-1/8)),
        # all at 1.0 -> raw score = -1.0 -> final score = 0.0
        assert _prc_score(attr) == pytest.approx(0.0)

    def test_matches_the_ingest_implementation(self):
        """The Go half of this formula lives in ingex's
        internal/perspective/attributes.go, and the api reads its output
        straight out of Elasticsearch. If the two drift, a post's score starts
        depending on which service happened to compute it — a scored post and
        an unscored one would rank differently for the same text.

        These are the same three anchors asserted in attributes_test.go there.
        """
        assert _prc_score(_zero_attr()) == pytest.approx(0.5)

        all_bridging = {**_zero_attr(), **dict.fromkeys(_BRIDGING_ATTRS, 1.0)}
        assert _prc_score(all_bridging) == pytest.approx(1.0)

        mixed = {
            **dict.fromkeys(_BRIDGING_ATTRS, 0.6),
            **dict.fromkeys(_OUTRAGE_SIXTH_ATTRS, 0.3),
            **dict.fromkeys(_OUTRAGE_EIGHTEENTH_ATTRS, 0.9),
            **dict.fromkeys(_TOXIC_EIGHTH_ATTRS, 0.4),
        }
        assert _prc_score(mixed) == pytest.approx(0.575)

    def test_known_mixed_inputs(self):
        attr = {
            **dict.fromkeys(_BRIDGING_ATTRS, 0.6),
            **dict.fromkeys(_OUTRAGE_SIXTH_ATTRS, 0.3),
            **dict.fromkeys(_OUTRAGE_EIGHTEENTH_ATTRS, 0.9),
            **dict.fromkeys(_TOXIC_EIGHTH_ATTRS, 0.4),
        }
        raw_expected = (
            len(_BRIDGING_ATTRS) * (1 / 6) * 0.6
            + len(_OUTRAGE_SIXTH_ATTRS) * (-1 / 6) * 0.3
            + len(_OUTRAGE_EIGHTEENTH_ATTRS) * (-1 / 18) * 0.9
            + len(_TOXIC_EIGHTH_ATTRS) * (-1 / 8) * 0.4
        )
        expected = (raw_expected + 1.0) / 2.0
        assert _prc_score(attr) == pytest.approx(expected)


# ---------------------------------------------------------------------------
# score_candidates
# ---------------------------------------------------------------------------


def _attributes(toxicity: float) -> dict[str, float]:
    """A full set of attributes whose combined score is 0.5 - toxicity / 16."""
    return {**_zero_attr(), "toxicity": toxicity}


def _expected(toxicity: float):
    return pytest.approx(0.5 - toxicity / 16)


class _FakeClient:
    """Scores each text by its number, e.g. "t 0.4" gets toxicity 0.4."""

    def __init__(self, *errors: BaseException | None):
        # One entry per call, in order; None (or running out) means succeed.
        self._errors = list(errors)
        self.batches: list[list[str]] = []

    async def score(self, texts, attributes):
        assert sorted(attributes) == sorted(_ALL_PRC_ATTRS)
        self.batches.append(list(texts))
        error = self._errors.pop(0) if self._errors else None
        if error is not None:
            raise error
        return [_attributes(float(text.split()[-1])) for text in texts]


class _RecordingCollector:
    def __init__(self):
        self.records = []

    def record(self, name, value, **attrs):
        self.records.append((name, value, attrs))

    def failures(self) -> list[str]:
        return [
            attrs["status_code"]
            for name, _, attrs in self.records
            if name == "did.score.failure_count"
        ]

    def value(self, name) -> float:
        return next(value for n, value, _ in self.records if n == name)


@pytest.fixture(autouse=True)
def _fresh_limits(monkeypatch):
    monkeypatch.setattr(did, "quota", did.MinuteQuota(10_000))
    monkeypatch.setattr(did, "outage_pause", did.OutagePause())


@pytest.fixture
def collector(monkeypatch) -> _RecordingCollector:
    recording = _RecordingCollector()
    monkeypatch.setattr(perspective_module, "get_metric_collector", lambda: recording)
    return recording


@pytest.fixture
def use_client(monkeypatch):
    def _use(*errors: BaseException | None) -> _FakeClient:
        client = _FakeClient(*errors)
        monkeypatch.setattr(did, "_client", client)
        return client

    return _use


def _http_error(status: int) -> aiohttp.ClientResponseError:
    return aiohttp.ClientResponseError(MagicMock(), (), status=status)


def _unscored(uri: str, content: str | None = "text 0.4") -> CandidatePost:
    return CandidatePost(at_uri=uri, content=content, language="en")


def _stored(uri: str, score: float) -> CandidatePost:
    return CandidatePost(at_uri=uri, content="text 0.9", combined_perspective_score=score)


def _unscorable(uri: str) -> CandidatePost:
    """A post Perspective saw and could not fully score."""
    return CandidatePost(
        at_uri=uri, content="texto 0.9", perspective_scored_at="2026-08-28T00:00:00Z"
    )


class TestStoredScores:
    def test_empty_list(self):
        assert asyncio.run(score_candidates([])) == {}

    def test_fully_stored_slate_never_builds_a_client(self, monkeypatch):
        monkeypatch.setattr(did, "get_client", MagicMock(side_effect=AssertionError("called")))
        candidates = [_stored("at://a/1", 0.73), _unscorable("at://a/2")]

        assert asyncio.run(score_candidates(candidates)) == {"at://a/1": 0.73, "at://a/2": None}

    def test_zero_is_a_score_not_a_miss(self, use_client):
        """0.0 is the worst score there is. Treating it as absent would
        re-score exactly the posts the ranker most needs to demote."""
        client = use_client()
        assert asyncio.run(score_candidates([_stored("at://a/1", 0.0)])) == {"at://a/1": 0.0}
        assert client.batches == []

    def test_mixed_slate_sends_only_the_unscored(self, use_client, collector):
        client = use_client()
        candidates = [
            _stored("at://a/1", 0.9),
            _unscored("at://a/2", "needs 0.2"),
            _unscorable("at://a/3"),
            _unscored("at://a/4", "also 0.8"),
            CandidatePost(at_uri=None, content="orphan 0.1"),
        ]

        assert asyncio.run(score_candidates(candidates)) == {
            "at://a/1": 0.9,
            "at://a/2": _expected(0.2),
            "at://a/3": None,
            "at://a/4": _expected(0.8),
        }
        assert client.batches == [["needs 0.2", "also 0.8"]]
        # Unscorable counts as cached: it cost no call, which is what the
        # metric measures.
        assert collector.value("did.score.cached_count") == 2
        assert collector.value("did.score.live_count") == 2


class TestLanguage:
    """DiD is trusted only for English. Perspective made that call itself, by
    never giving other posts a combined score."""

    @pytest.mark.parametrize(
        ("model_id", "language", "expected"),
        [
            ("keepmesane-v1", "en", 0.7),
            ("keepmesane-v1", "tr", None),
            ("keepmesane-v1", "und", None),
            ("keepmesane-v1", None, None),
            # Perspective's own scores do not depend on our detection.
            ("perspective", "tr", 0.7),
            ("perspective", None, 0.7),
            (None, None, 0.7),
        ],
    )
    def test_stored_score(self, model_id, language, expected, use_client):
        client = use_client()
        candidate = CandidatePost(
            at_uri="at://a/1",
            content="text 0.9",
            combined_perspective_score=0.7,
            combined_perspective_model_id=model_id,
            language=language,
        )
        assert asyncio.run(score_candidates([candidate])) == {"at://a/1": expected}
        assert client.batches == []

    def test_only_english_is_scored_live(self, use_client):
        client = use_client()
        candidates = [
            CandidatePost(at_uri=f"at://a/{language}", content="text 0.4", language=language)
            for language in ("en", "tr", "und", None)
        ]
        assert asyncio.run(score_candidates(candidates)) == {
            "at://a/en": _expected(0.4),
            "at://a/tr": None,
            "at://a/und": None,
            "at://a/None": None,
        }
        assert client.batches == [["text 0.4"]]


class TestLiveScoring:
    def test_batches_keep_scores_with_their_posts(self, use_client):
        client = use_client()
        candidates = [_unscored(f"at://a/{i}", f"post {i / 100}") for i in range(70)]

        scores = asyncio.run(score_candidates(candidates))

        assert [len(batch) for batch in client.batches] == [32, 32, 6]
        assert scores == {f"at://a/{i}": _expected(i / 100) for i in range(70)}

    def test_posts_without_text_are_not_sent(self, use_client):
        client = use_client()
        candidates = [_unscored("at://a/1", None), _unscored("at://a/2", "  \n")]
        assert asyncio.run(score_candidates(candidates)) == {"at://a/1": None, "at://a/2": None}
        assert client.batches == []

    def test_one_failed_batch_does_not_cost_the_others(self, use_client, collector):
        use_client(_http_error(500), None)
        candidates = [_unscored(f"at://a/{i}") for i in range(40)]

        scores = asyncio.run(score_candidates(candidates))

        assert [scores[f"at://a/{i}"] for i in range(32)] == [None] * 32
        assert [scores[f"at://a/{i}"] for i in range(32, 40)] == [_expected(0.4)] * 8
        assert collector.failures() == ["500"]

    def test_quota_covers_part_of_a_slate(self, use_client, collector, monkeypatch):
        monkeypatch.setattr(did, "quota", did.MinuteQuota(2))
        client = use_client()

        scores = asyncio.run(score_candidates([_unscored(f"at://a/{i}") for i in range(3)]))

        assert scores == {"at://a/0": _expected(0.4), "at://a/1": _expected(0.4), "at://a/2": None}
        assert len(client.batches) == 1
        assert collector.failures() == ["quota"]


class TestFailures:
    @pytest.mark.parametrize(
        ("error", "label", "degraded"),
        [
            (_http_error(500), "500", True),
            (_http_error(401), "401", True),
            # Our own rate, shared with ingest: expected under load.
            (_http_error(429), "429", False),
            (TimeoutError(), "timeout", True),
            (aiohttp.ClientOSError(9, "Bad file descriptor"), "connection", True),
            (aiohttp.ServerDisconnectedError(), "connection", True),
            (did.DiDResponseError("incomplete"), "bad_response", True),
            (ValueError("surprise"), "other", True),
        ],
    )
    def test_is_soft_counted_and_labelled(self, error, label, degraded, use_client, collector):
        use_client(error)
        ctx = PipelineContext(feed_name="your-feed")

        with pipeline_context_scope(ctx):
            scores = asyncio.run(score_candidates([_unscored("at://a/1"), _unscored("at://a/2")]))

        assert scores == {"at://a/1": None, "at://a/2": None}
        assert collector.failures() == [label]
        # One event however many posts it cost.
        assert [(d.stage, d.component) for d in ctx.degradations] == (
            [(DegradationStage.RANK, "perspective")] if degraded else []
        )

    def test_works_without_a_pipeline_context(self, use_client):
        use_client(TimeoutError())
        assert asyncio.run(score_candidates([_unscored("at://a/1")])) == {"at://a/1": None}

    def test_outage_pauses_calls_but_not_stored_scores(self, use_client, collector):
        client = use_client(*[TimeoutError()] * 3)
        for _ in range(3):
            asyncio.run(score_candidates([_unscored("at://a/1")]))
        assert len(client.batches) == 3

        ctx = PipelineContext(feed_name="your-feed")
        with pipeline_context_scope(ctx):
            scores = asyncio.run(
                score_candidates([_unscored("at://a/1"), _stored("at://a/2", 0.7)])
            )

        assert scores == {"at://a/1": None, "at://a/2": 0.7}
        assert len(client.batches) == 3
        assert collector.failures()[-1] == "paused"
        assert len(ctx.degradations) == 1

    @pytest.mark.parametrize("status", [400, 429])
    def test_quick_refusals_do_not_pause(self, status, use_client):
        client = use_client(*[_http_error(status)] * 5)
        for _ in range(5):
            asyncio.run(score_candidates([_unscored("at://a/1")]))
        scores = asyncio.run(score_candidates([_unscored("at://a/1")]))
        assert len(client.batches) == 6
        assert scores == {"at://a/1": _expected(0.4)}

    def test_cancellation_is_not_swallowed(self, monkeypatch):
        client = MagicMock()
        client.score = AsyncMock(side_effect=asyncio.CancelledError())
        monkeypatch.setattr(did, "_client", client)

        async def _run():
            with pytest.raises(asyncio.CancelledError):
                await score_candidates([_unscored("at://a/1")])

        asyncio.run(_run())
