"""Preview pile: build, generation key, size estimate, store and read (frontend#143)."""

import base64
import logging
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from unittest.mock import AsyncMock

import pytest

from ..documents import (
    FeedSnapshotDocument,
    GeneratorDiagnostic,
    LlmPromptStateDocument,
    PreviewPileDocument,
)
from ..models import CandidatePost, GeneratorSpec
from . import preview_pile
from .candidates.base import CandidateResult
from .embeddings import encode_float32_b64
from .feed_debug import FeedDebugRecorder
from .preview_pile import (
    MAX_PILE_BYTES,
    PILE_TTL_SECONDS,
    build_pile,
    clear_block_statuses,
    estimated_size,
    generation_inputs,
    generation_key,
    read_block_statuses,
    read_pile,
    store_block_statuses,
    store_pile,
)
from .rankers.predict import CollectedScores
from .slate_pipeline import PipelineCapture

USER_DID = "did:plc:pileuser"
FEED = "your-feed"
GENERATED_AT = datetime(2026, 12, 21, 12, 0, tzinfo=UTC)


def _embedding(i: int) -> str:
    return encode_float32_b64([float(i)] + [0.5] * 383)


def make_capture(
    n: int = 3,
    *,
    ranked: bool = True,
    collected: bool = True,
    generators: tuple[str, ...] = ("followed_users", "popularity"),
) -> PipelineCapture:
    """A captured ranked run over *n* candidates scored by models a, b (and a failed c)."""
    candidates = [
        CandidatePost(
            at_uri=f"at://did:plc:author{i}/app.bsky.feed.post/{i:013d}",
            author_did=f"did:plc:author{i}",
            generator_name=generators[i % len(generators)],
            score=float(n - i),
            politics_score=(i % 10) / 10,
            minilm_l12_embedding=_embedding(i),
        )
        for i in range(n)
    ]
    recorder = FeedDebugRecorder(feed_name=FEED, regenerated=False)
    for name in generators:
        recorder.record_generator_output(
            CandidateResult(
                generator_name=name,
                candidates=[c for c in candidates if c.generator_name == name],
            )
        )
    if collected:
        uris = [c.at_uri for c in candidates if c.at_uri]
        recorder.record_collected_scores(
            CollectedScores(
                models=[("a", 1.0), ("b", 0.0), ("a", 2.0), ("c", 1.0)],
                returned_models=[("a", 1.0), ("b", 0.0), ("a", 2.0)],
                # b scored only the first candidate; c timed out.
                raw_scores_by_model={
                    "a": {uri: 1.0 - k / max(n, 1) for k, uri in enumerate(uris)},
                    "b": {uris[0]: 0.25} if uris else {},
                },
                candidates=[(c.at_uri, c.politics_score) for c in candidates if c.at_uri],
            )
        )
    snapshot = FeedSnapshotDocument(
        request_id="req-1",
        items=[c.at_uri for c in candidates if c.at_uri][:2],
        feed_name=FEED,
        generated_at=GENERATED_AT,
        api_release_sha="abc123",
        expires_at=GENERATED_AT + timedelta(days=1),
        generator_diagnostics=[
            GeneratorDiagnostic(
                name=name, weight=0.5, requested_count=n, returned_count=n, contributed_count=1
            )
            for name in generators
        ],
    )
    return PipelineCapture(
        snapshot=snapshot,
        discarded_uris=[],
        recorder=recorder,
        degradations=[],
        scored_candidates=list(candidates),
        n_retrieved=n + 5,
        rank_candidates=candidates,
        ranked=ranked,
    )


def _inputs(**overrides) -> dict:
    fields = {
        "feed_name": FEED,
        "generators": [GeneratorSpec(name="followed_users", weight=0.6)],
        "max_age_hours": 24,
        "prompt_state": LlmPromptStateDocument(active_prompt_key="k1", revision=2),
    }
    fields.update(overrides)
    return generation_inputs(**fields)


# --- in-memory Firestore fake -------------------------------------------------


class _Snap:
    def __init__(self, data):
        self.exists = data is not None
        self._data = data

    def to_dict(self):
        return self._data


class _Doc:
    def __init__(self, db, path):
        self._db = db
        self.path = path

    def collection(self, name):
        return _Collection(self._db, (*self.path, name))

    async def set(self, data):
        if self._db.fail_writes:
            raise RuntimeError("firestore unavailable")
        self._db.store[self.path] = data

    async def delete(self):
        if self._db.fail_writes:
            raise RuntimeError("firestore unavailable")
        self._db.store.pop(self.path, None)

    async def get(self):
        if self._db.fail_reads:
            raise RuntimeError("firestore unavailable")
        return _Snap(self._db.store.get(self.path))


class _Collection:
    def __init__(self, db, path):
        self._db = db
        self.path = path

    def document(self, doc_id):
        return _Doc(self._db, (*self.path, doc_id))


class FakeDb:
    def __init__(self):
        self.store: dict[tuple, dict] = {}
        self.fail_writes = False
        self.fail_reads = False

    def collection(self, name):
        return _Collection(self, (name,))


PILE_PATH = ("users", "pileuser", "preview_piles", FEED)


# --- generation key -------------------------------------------------------------


def test_generation_key_is_stable_for_the_same_inputs():
    assert generation_key(_inputs()) == generation_key(_inputs())
    assert len(generation_key(_inputs())) == 64


@pytest.mark.parametrize(
    "override",
    [
        {"feed_name": "other-feed"},
        {"generators": [GeneratorSpec(name="followed_users", weight=0.7)]},
        {"generators": [GeneratorSpec(name="popularity", weight=0.6)]},
        {"max_age_hours": 48},
        {"prompt_state": LlmPromptStateDocument(active_prompt_key="k2", revision=2)},
        {"prompt_state": LlmPromptStateDocument(active_prompt_key="k1", revision=3)},
        {"prompt_state": None},
    ],
)
def test_generation_key_changes_with_each_input(override):
    assert generation_key(_inputs(**override)) != generation_key(_inputs())


def test_generation_inputs_record_a_legacy_prompt_state_as_null():
    assert _inputs(prompt_state=None)["prompt"] is None


# --- build ------------------------------------------------------------------------


def test_build_pile_stores_the_rank_input_with_raw_scores():
    capture = make_capture(3)
    inputs = _inputs()

    pile = build_pile(capture, user_did=USER_DID, feed_name=FEED, inputs=inputs)

    assert pile is not None
    assert pile.user_did == USER_DID
    assert pile.feed_name == FEED
    assert pile.generation_key == generation_key(inputs)
    assert pile.generation_inputs == inputs
    assert pile.api_release_sha == "abc123"
    assert pile.generated_at == GENERATED_AT
    assert pile.expires_at == GENERATED_AT + timedelta(seconds=PILE_TTL_SECONDS)
    assert pile.n_retrieved == 8
    # Duplicate copies collapse; the timed-out model c is not listed.
    assert pile.returned_models == ["a", "b"]
    assert pile.generator_diagnostics == capture.snapshot.generator_diagnostics

    uris = [c.at_uri for c in capture.rank_candidates]
    assert [c.at_uri for c in pile.candidates] == uris
    first, second = pile.candidates[0], pile.candidates[1]
    assert first.raw_scores == {"a": 1.0, "b": 0.25}
    assert second.raw_scores == {"a": pytest.approx(2 / 3)}
    assert first.author_did == "did:plc:author0"
    assert first.generator_name == "followed_users"
    assert first.politics_score == 0.0
    assert second.politics_score == 0.1
    assert first.embedding == base64.b64decode(_embedding(0))
    assert len(first.embedding) == 384 * 4
    assert [g.name for g in first.generators] == ["followed_users"]


@pytest.mark.parametrize(
    "capture",
    [
        pytest.param(make_capture(3, ranked=False), id="fail-open"),
        pytest.param(make_capture(3, collected=False), id="no-collected-scores"),
        pytest.param(make_capture(0), id="no-rank-input"),
    ],
)
def test_build_pile_returns_none_when_the_slate_was_not_model_ranked(capture):
    assert build_pile(capture, user_did=USER_DID, feed_name=FEED, inputs=_inputs()) is None


def test_build_pile_skips_a_candidate_with_an_undecodable_embedding():
    capture = make_capture(2)
    capture.rank_candidates[1] = capture.rank_candidates[1].model_copy(
        update={"minilm_l12_embedding": "not base64!"}
    )

    pile = build_pile(capture, user_did=USER_DID, feed_name=FEED, inputs=_inputs())

    assert pile is not None
    assert [c.at_uri for c in pile.candidates] == [capture.rank_candidates[0].at_uri]


# --- size -----------------------------------------------------------------------


def test_estimated_size_follows_the_firestore_formula():
    data = {"a": "xy", "b": b"123", "c": 1, "d": None, "e": [1.5, "z"], "f": {"g": True}}
    # name: users(5+1) + u(1+1) + preview_piles(13+1) + f(1+1) + 16 = 40
    # fields: a 2+3, b 2+3, c 2+8, d 2+1, e 2+(8+2), f 2+(2+1)
    fields = 5 + 5 + 10 + 3 + 12 + 5
    assert estimated_size(data, path_segments=["users", "u", "preview_piles", "f"]) == (
        40 + fields + 32
    )


def test_a_200_candidate_pile_is_about_400_kb():
    pile = build_pile(make_capture(200), user_did=USER_DID, feed_name=FEED, inputs=_inputs())
    assert pile is not None

    size = estimated_size(pile.model_dump(), path_segments=list(PILE_PATH))

    assert 300_000 < size < 500_000
    assert size < MAX_PILE_BYTES


# --- store and read --------------------------------------------------------------


def _pile(n: int = 3) -> PreviewPileDocument:
    pile = build_pile(make_capture(n), user_did=USER_DID, feed_name=FEED, inputs=_inputs())
    assert pile is not None
    return pile


@pytest.mark.asyncio
async def test_store_then_read_round_trips_the_pile():
    db = cast(Any, FakeDb())
    pile = _pile()

    assert await store_pile(db, pile) == "stored"
    assert set(db.store) == {PILE_PATH}

    read = await read_pile(db, USER_DID, FEED, now=GENERATED_AT + timedelta(minutes=5))
    assert read is not None
    assert read == pile
    assert read.candidates[0].embedding == pile.candidates[0].embedding


@pytest.mark.asyncio
async def test_a_new_pile_overwrites_the_last_one_for_the_feed():
    db = cast(Any, FakeDb())
    await store_pile(db, _pile(3))
    await store_pile(db, _pile(5))

    read = await read_pile(db, USER_DID, FEED, now=GENERATED_AT)
    assert read is not None and len(read.candidates) == 5


@pytest.mark.asyncio
async def test_an_expired_pile_reads_as_none():
    db = cast(Any, FakeDb())
    await store_pile(db, _pile())

    assert await read_pile(db, USER_DID, FEED, now=GENERATED_AT + timedelta(minutes=10)) is None


@pytest.mark.asyncio
async def test_a_naive_expires_at_is_treated_as_utc():
    db = cast(Any, FakeDb())
    await store_pile(db, _pile())
    db.store[PILE_PATH]["expires_at"] = db.store[PILE_PATH]["expires_at"].replace(tzinfo=None)

    assert await read_pile(db, USER_DID, FEED, now=GENERATED_AT) is not None
    assert await read_pile(db, USER_DID, FEED, now=GENERATED_AT + timedelta(hours=1)) is None


@pytest.mark.asyncio
async def test_missing_other_schema_and_invalid_piles_read_as_none():
    db = cast(Any, FakeDb())
    assert await read_pile(db, USER_DID, FEED, now=GENERATED_AT) is None

    await store_pile(db, _pile())
    db.store[PILE_PATH]["schema_version"] = 2
    assert await read_pile(db, USER_DID, FEED, now=GENERATED_AT) is None

    db.store[PILE_PATH] = {"schema_version": 1, "feed_name": FEED}
    assert await read_pile(db, USER_DID, FEED, now=GENERATED_AT) is None


@pytest.mark.asyncio
async def test_a_read_error_reads_as_none(caplog):
    db = cast(Any, FakeDb())
    db.fail_reads = True

    with caplog.at_level(logging.ERROR, logger="app.lib.preview_pile"):
        assert await read_pile(db, USER_DID, FEED, now=GENERATED_AT) is None
    assert "Preview pile read failed" in caplog.text


@pytest.mark.asyncio
async def test_an_oversized_pile_is_not_written(monkeypatch, caplog):
    db = cast(Any, FakeDb())
    monkeypatch.setattr(preview_pile, "MAX_PILE_BYTES", 1_000)

    with caplog.at_level(logging.WARNING, logger="app.lib.preview_pile"):
        assert await store_pile(db, _pile()) == "oversized"
    assert db.store == {}
    assert "Preview pile not stored: too large" in caplog.text


@pytest.mark.asyncio
async def test_a_write_error_is_logged_and_swallowed(caplog):
    db = cast(Any, FakeDb())
    db.fail_writes = True

    with caplog.at_level(logging.ERROR, logger="app.lib.preview_pile"):
        assert await store_pile(db, _pile()) == "error"
    assert "Preview pile write failed" in caplog.text


# --- block statuses ---------------------------------------------------------------

STATUSES_PATH = ("users", "pileuser", "preview_block_statuses", FEED)


@pytest.fixture
def block_check(monkeypatch) -> AsyncMock:
    """Fake Bluesky lookup: author0 clear, author1 blocked, author2 gone, author3 failed."""
    check = AsyncMock(
        return_value={
            "did:plc:author0": "clear",
            "did:plc:author1": "blocked",
            "did:plc:author2": "unavailable",
        }
    )
    monkeypatch.setattr(preview_pile, "get_author_block_statuses", check)
    return check


@pytest.mark.asyncio
async def test_block_statuses_keep_only_clear_and_blocked_and_expire_with_the_pile(block_check):
    db = cast(Any, FakeDb())
    pile = _pile(4)

    await store_block_statuses(db, pile)

    block_check.assert_awaited_once_with(USER_DID, [f"did:plc:author{i}" for i in range(4)])
    expected = {"did:plc:author0": "clear", "did:plc:author1": "blocked"}
    assert db.store == {
        STATUSES_PATH: {
            "user_did": USER_DID,
            "feed_name": FEED,
            "expires_at": pile.expires_at,
            "statuses": expected,
        }
    }
    last_moment = pile.expires_at - timedelta(seconds=1)
    assert await read_block_statuses(db, USER_DID, FEED, now=last_moment) == expected
    assert await read_block_statuses(db, USER_DID, FEED, now=pile.expires_at) == {}


@pytest.mark.asyncio
async def test_missing_and_invalid_block_statuses_read_as_empty(block_check):
    db = cast(Any, FakeDb())
    assert await read_block_statuses(db, USER_DID, FEED, now=GENERATED_AT) == {}

    await store_block_statuses(db, _pile())
    db.store[STATUSES_PATH]["statuses"]["did:plc:author0"] = "unavailable"
    assert await read_block_statuses(db, USER_DID, FEED, now=GENERATED_AT) == {}


@pytest.mark.asyncio
async def test_a_block_statuses_read_error_reads_as_empty(caplog):
    db = cast(Any, FakeDb())
    db.fail_reads = True

    with caplog.at_level(logging.ERROR, logger="app.lib.preview_pile"):
        assert await read_block_statuses(db, USER_DID, FEED, now=GENERATED_AT) == {}
    assert "Preview block statuses read failed" in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["check", "write"])
async def test_a_failed_block_check_or_write_is_logged_and_swallowed(block_check, caplog, failure):
    db = cast(Any, FakeDb())
    if failure == "check":
        block_check.side_effect = RuntimeError("bluesky down")
    else:
        db.fail_writes = True

    with caplog.at_level(logging.ERROR, logger="app.lib.preview_pile"):
        await store_block_statuses(db, _pile())
    assert db.store == {}
    assert "Preview block statuses not stored" in caplog.text


@pytest.mark.asyncio
async def test_clearing_block_statuses_deletes_them_and_swallows_errors(block_check, caplog):
    db = cast(Any, FakeDb())
    await store_block_statuses(db, _pile())

    db.fail_writes = True
    with caplog.at_level(logging.ERROR, logger="app.lib.preview_pile"):
        await clear_block_statuses(db, USER_DID, FEED)
    assert set(db.store) == {STATUSES_PATH}
    assert "Preview block statuses delete failed" in caplog.text

    db.fail_writes = False
    await clear_block_statuses(db, USER_DID, FEED)
    assert db.store == {}
