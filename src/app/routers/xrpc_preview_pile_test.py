"""generate_feed_preview and the preview pile (frontend#143).

A ranked full run writes the pile; a ranking-only settings change re-ranks it
instead of running the pipeline.
"""

import asyncio
import logging
import random
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import Request
from fastapi.testclient import TestClient

from ..documents import (
    ApiKeyDocument,
    FeedCacheDocument,
    FeedPreferencesDocument,
    FeedSnapshotDocument,
    LlmPromptStateDocument,
    PipelineItemMeta,
    SourceWeightsDocument,
    UserDocument,
)
from ..lib.api_keys import generate_key
from ..lib.candidates.base import CandidateGenerator, CandidateResult
from ..lib.embeddings import encode_float32_b64
from ..lib.feed_cache import FirestoreFeedCache, InMemoryFeedCache
from ..lib.firebase_auth import verify_firebase_auth
from ..lib.preview_pile import generation_inputs, generation_key
from ..lib.preview_pile_test import FakeDb, _Collection, _Doc, make_capture
from ..lib.rankers.base import Ranker, RankerResult
from ..main import app
from ..models import CandidatePost, MaxAgeHours, RankedCandidate, RankPredictResult

USER_DID = "did:plc:testuser"
FEED = "your-feed"


def _all_clear(_viewer: str, authors: list[str]) -> dict[str, str]:
    return dict.fromkeys(authors, "clear")


class _BlockChecks:
    """Fake Bluesky block checks: after a full run (background) and in the GET (live)."""

    def __init__(self):
        self.background = AsyncMock(side_effect=_all_clear)
        self.live = AsyncMock(side_effect=_all_clear)


@pytest.fixture(autouse=True)
def block_checks(monkeypatch) -> _BlockChecks:
    """Keeps every test here off Bluesky: no block check and no post hydration."""
    checks = _BlockChecks()
    monkeypatch.setattr("app.lib.preview_pile.get_author_block_statuses", checks.background)
    monkeypatch.setattr("app.routers.feed_transparency.get_author_block_statuses", checks.live)
    monkeypatch.setattr(
        "app.routers.feed_transparency.hydrate_posts", AsyncMock(return_value={})
    )
    return checks


async def _preview(capture, *, store_pile=None, build_pile=None, user=None):
    """Run generate_feed_preview with a pipeline that hands *capture* to on_capture.

    Returns the preview, the pipeline mock, and the background coroutines,
    which the caller awaits.
    """
    from ..lib.feed_preview import generate_feed_preview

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
        extra.append(patch("app.lib.feed_preview.store_pile", store_pile))
    if build_pile is not None:
        extra.append(patch("app.lib.feed_preview.build_pile", build_pile))
    with (
        patch("app.lib.feed_preview.get_user", new_callable=AsyncMock, return_value=user),
        patch("app.lib.feed_preview.get_posthog_client", return_value=None),
        patch("app.lib.feed_preview._generation_exclusions", AsyncMock(return_value=[])),
        patch("app.lib.feed_preview._run_pipeline_capturing_with_timeout", pipeline),
        patch("app.lib.feed_preview._spawn_background", side_effect=spawned.append),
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
    assert store.await_args is not None
    db, pile = store.await_args.args
    assert db is app.state.firestore
    assert pile.user_did == USER_DID
    assert pile.feed_name == FEED
    assert len(pile.candidates) == 3
    assert pipeline.await_args is not None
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

    assert store.await_args is not None
    pile = store.await_args.args[1]
    assert pile.generation_inputs["prompt"] is None


@pytest.mark.asyncio
async def test_no_pile_after_a_ranking_fail_open(caplog):
    store = AsyncMock(return_value="stored")

    with caplog.at_level(logging.INFO, logger="app.lib.feed_preview"):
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

    with caplog.at_level(logging.ERROR, logger="app.lib.feed_preview"):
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
        from ..lib.feed_preview import _store_preview_pile

        await _store_preview_pile(
            db, make_capture(3), user_did=USER_DID, feed_name=FEED, inputs={}
        )

    assert db.store == {}
    assert "Preview pile write failed" in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["oversized", "error"])
async def test_no_block_check_when_the_pile_was_not_stored(block_checks, outcome):
    await _preview(make_capture(3), store_pile=AsyncMock(return_value=outcome))

    block_checks.background.assert_not_awaited()


# --- re-rank: the real pipeline over fake generators and rankers -------------

GENERATORS = ("followed_users", "two_tower", "popularity", "network_likes", "llm_query_vector")
POSTS_PER_GENERATOR = 12
USER_PATH = ("users", "testuser")
PILE_PATH = (*USER_PATH, "preview_piles", FEED)
STATUSES_PATH = (*USER_PATH, "preview_block_statuses", FEED)
ACCEPTED_PATH = (*USER_PATH, "accepted_feed_slates", FEED)
PROMPT_STATE = LlmPromptStateDocument(active_prompt_key="k1", revision=4)
LLM_WEIGHTS = SourceWeightsDocument(
    following=0.5, network_likes=0.0, authors_topics=0.0, popular=0.0, llm=0.5
)
# Returned by followed_users and two_tower, so it has two generators.
SHARED_URI = "at://did:plc:author0/app.bsky.feed.post/shared"


def _posts(generator: str) -> list[CandidatePost]:
    """Deterministic posts: few authors, distinct embeddings, varied politics."""
    rng = random.Random(generator)
    posts = []
    for i in range(POSTS_PER_GENERATOR):
        author = f"did:plc:author{i % 4}"
        uri = f"at://{author}/app.bsky.feed.post/{generator}{i}"
        if i == 0 and generator in ("followed_users", "two_tower"):
            uri = SHARED_URI
        posts.append(
            CandidatePost(
                at_uri=uri,
                author_did=author,
                generator_name=generator,
                score=rng.random(),
                politics_score=rng.random(),
                minilm_l12_embedding=encode_float32_b64([rng.gauss(0, 1) for _ in range(384)]),
            )
        )
    return posts


class _FakeGenerator(CandidateGenerator):
    def __init__(self, name: str, calls: list[str]):
        self._name = name
        self._calls = calls
        self.error: Exception | None = None
        self.result: CandidateResult | None = None  # returned instead of the posts

    @property
    def name(self) -> str:
        return self._name

    async def generate(
        self,
        es,
        user_did: str,
        num_candidates: int = 100,
        video_only: bool = False,
        exclude_uris: list[str] | None = None,
        max_age_hours: MaxAgeHours = 168,
    ) -> CandidateResult:
        self._calls.append(self._name)
        if self.error is not None:
            raise self.error
        if self.result is not None:
            return self.result
        return CandidateResult(
            generator_name=self._name, candidates=_posts(self._name)[:num_candidates]
        )


class _FakeRanker(Ranker):
    """Scores by post and model, and leaves some posts unscored."""

    def __init__(self, name: str, calls: list[str]):
        self._name = name
        self._calls = calls
        self.fails = False
        self.scores_nothing = False

    @property
    def name(self) -> str:
        return self._name

    async def predict(self, es, user_did, candidates) -> RankerResult:
        self._calls.append(self._name)
        if self.fails:
            raise RuntimeError("model down")
        scores = {}
        for candidate in candidates:
            rng = random.Random(f"{self._name}:{candidate.at_uri}")
            if candidate.at_uri == SHARED_URI:
                scores[candidate.at_uri] = 0.99
            elif rng.random() > 0.15 and not self.scores_nothing:
                scores[candidate.at_uri] = rng.random()
        return RankerResult(
            model=self._name,
            result=RankPredictResult(
                rankings=[
                    RankedCandidate(at_uri=uri, rank=i, rank_score=score)
                    for i, (uri, score) in enumerate(scores.items(), start=1)
                ]
            ),
        )


class _TxDoc(_Doc):
    def collection(self, name):
        return _TxCollection(self._db, (*self.path, name))

    async def get(self, *, transaction=None):
        return await super().get()


class _TxCollection(_Collection):
    def document(self, doc_id):
        return _TxDoc(self._db, (*self.path, doc_id))


class _TxDb(FakeDb):
    """FakeDb plus the transaction calls accept_feed_preview makes."""

    def collection(self, name):
        return _TxCollection(self, (name,))

    def transaction(self):
        return self

    def set(self, ref, data):
        self.store[ref.path] = data


class _Env:
    """One user's previews against the fake Firestore, generators and rankers."""

    def __init__(self, db: _TxDb):
        self.db = db
        self.cache = FirestoreFeedCache(db)  # type: ignore[arg-type]
        self.generator_calls: list[str] = []
        self.ranker_calls: list[str] = []
        self.generators = {n: _FakeGenerator(n, self.generator_calls) for n in GENERATORS}
        self.rankers = {
            n: _FakeRanker(n, self.ranker_calls) for n in ("heavy_ranker", "perspective")
        }
        self.exclusions = AsyncMock(return_value=[])
        self.spawned: list = []

    def set_user(self, **fields) -> None:
        user = UserDocument(user_did=USER_DID, **{"llm_prompt_state": PROMPT_STATE, **fields})
        self.db.store[USER_PATH] = user.model_dump()

    async def drain(self) -> int:
        """Finish background work; returns how many tasks there were."""
        coros, self.spawned[:] = list(self.spawned), []
        for coro in coros:
            await coro
        return len(coros)

    def reset_calls(self) -> None:
        self.generator_calls.clear()
        self.ranker_calls.clear()
        self.exclusions.reset_mock()

    async def preview(self, **settings) -> tuple[str, FeedCacheDocument]:
        """Run one preview; returns its path and stored cache document."""
        from ..lib.feed_preview import generate_feed_preview

        self.reset_calls()
        request = Request({"type": "http", "app": app})
        result = await generate_feed_preview(
            request, USER_DID, FEED, FeedPreferencesDocument(**settings)
        )
        await self.drain()
        document = await self.cache.retrieve_document(result.request_id)
        assert document is not None
        assert document.items == result.items
        return request.state.preview_path, document

    def ran_nothing(self) -> bool:
        return not self.generator_calls and not self.ranker_calls


@pytest.fixture
def env(monkeypatch) -> _Env:
    env = _Env(_TxDb())
    env.set_user()
    monkeypatch.setitem(app.state._state, "firestore", env.db)
    monkeypatch.setitem(app.state._state, "feed_cache", env.cache)
    monkeypatch.setitem(app.state._state, "es", MagicMock())
    monkeypatch.setattr("app.lib.candidates.generate.get_generator", env.generators.get)
    monkeypatch.setattr("app.lib.rankers.predict.get_ranker", env.rankers.get)
    monkeypatch.setattr("app.lib.feed_preview.get_posthog_client", lambda: None)
    monkeypatch.setattr("app.lib.feed_preview._generation_exclusions", env.exclusions)
    monkeypatch.setattr("app.lib.feed_preview._spawn_background", env.spawned.append)
    monkeypatch.setattr("app.lib.firestore_feed_settings.async_transactional", lambda fn: fn)
    return env


def _slate(document: FeedCacheDocument) -> tuple:
    return document.items, document.items_meta, document.generator_diagnostics


@pytest.mark.asyncio
async def test_a_rerank_at_the_same_settings_equals_the_full_run(env):
    full_path, full = await env.preview()
    assert full_path == "full"
    # The slate exercises what a re-rank has to carry over from the pile.
    assert any(len(meta.generators) == 2 for meta in full.items_meta)
    assert any(s.raw_score is None for meta in full.items_meta for s in meta.model_scores)
    assert all(meta.author_did for meta in full.items_meta)
    assert len(full.items) < len(env.db.store[PILE_PATH]["candidates"])

    path, reranked = await env.preview()

    assert path == "rerank"
    assert reranked.items == full.items
    assert reranked.items_meta == full.items_meta
    assert reranked.generator_diagnostics == full.generator_diagnostics
    # Its own cache entry, of the same kind.
    assert reranked.mode == "preview"
    assert reranked.generated_at > full.generated_at
    assert reranked.expires_at > full.expires_at
    assert reranked.preference_fingerprint == full.preference_fingerprint
    assert len([path for path in env.db.store if path[0] == "feed_cache"]) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "settings",
    [
        {"purpose": 0.0},
        {"purpose": 0.8},
        {"purpose": 1.0},
        {"politics": 0.0},
        {"politics": 2.0},
        {"author_penalty": 0.0},
        {"topic_penalty": 0.0},
        {"purpose": 0.2, "politics": 1.5, "author_penalty": 1.0, "topic_penalty": 0.3},
    ],
    ids=str,
)
async def test_a_rerank_at_changed_settings_equals_a_full_run(env, settings):
    _path, base = await env.preview()

    rerank_path, reranked = await env.preview(**settings)
    del env.db.store[PILE_PATH]
    full_path, full = await env.preview(**settings)

    assert (rerank_path, full_path) == ("rerank", "full")
    assert _slate(reranked) == _slate(full)
    assert _slate(reranked) != _slate(base)
    assert reranked.preference_patch == FeedPreferencesDocument(**settings)
    assert reranked.preference_fingerprint == full.preference_fingerprint
    assert reranked.preference_fingerprint != base.preference_fingerprint


@pytest.mark.asyncio
async def test_a_rerank_runs_no_generation_or_inference_and_leaves_the_pile_alone(env):
    await env.preview()
    pile = env.db.store[PILE_PATH]
    expires_at = pile["expires_at"]

    with patch("app.lib.feed_preview._store_preview_pile", new_callable=AsyncMock) as store:
        path, _document = await env.preview(purpose=0.9)

    assert path == "rerank"
    assert env.ran_nothing()
    env.exclusions.assert_not_awaited()
    store.assert_not_called()
    assert env.db.store[PILE_PATH] is pile
    assert pile["expires_at"] == expires_at


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "settings",
    [
        {"freshness": 2},
        {
            "source_weights": SourceWeightsDocument(
                following=0.4, network_likes=0.2, authors_topics=0.2, popular=0.2
            )
        },
    ],
    ids=["freshness", "source-weights"],
)
async def test_a_generation_change_runs_in_full_and_replaces_the_pile(env, settings):
    await env.preview()
    old_key = env.db.store[PILE_PATH]["generation_key"]

    path, _document = await env.preview(**settings)

    assert path == "full"
    assert env.generator_calls and env.ranker_calls
    env.exclusions.assert_awaited_once()
    assert env.db.store[PILE_PATH]["generation_key"] != old_key


@pytest.mark.asyncio
async def test_a_new_prompt_revision_runs_in_full(env):
    await env.preview(source_weights=LLM_WEIGHTS)
    path, _document = await env.preview(source_weights=LLM_WEIGHTS, purpose=0.9)
    assert path == "rerank"

    env.set_user(llm_prompt_state=LlmPromptStateDocument(active_prompt_key="k1", revision=5))
    path, _document = await env.preview(source_weights=LLM_WEIGHTS, purpose=0.9)

    assert path == "full"
    assert "llm_query_vector" in env.generator_calls


@pytest.mark.asyncio
@pytest.mark.parametrize("has_user", [True, False])
async def test_the_llm_source_on_a_legacy_prompt_state_always_runs_in_full(env, has_user):
    env.set_user(llm_prompt_state=None)
    if not has_user:
        del env.db.store[USER_PATH]

    for _ in range(2):
        path, _document = await env.preview(source_weights=LLM_WEIGHTS)
        assert path == "full"
        assert "llm_query_vector" in env.generator_calls

    # Without the LLM source, a null prompt state doesn't matter.
    await env.preview()
    path, _document = await env.preview(purpose=0.9)
    assert path == "rerank"


def _drop_pile(env, monkeypatch):
    del env.db.store[PILE_PATH]


def _expire_pile(env, monkeypatch):
    env.db.store[PILE_PATH]["expires_at"] = datetime.now(UTC) - timedelta(seconds=1)


def _deploy_another_release(env, monkeypatch):
    monkeypatch.setenv("GE_GIT_SHA", "another-release")


def _add_an_infill_stage(env, monkeypatch):
    env.db.store[PILE_PATH]["generator_diagnostics"][0]["mode"] = "infill"


def _pile_from_an_empty_slate(env, monkeypatch):
    env.db.store[PILE_PATH]["generator_diagnostics"][0].update(
        status="empty", reason="ranking_removed_all", contributed_count=0
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "spoil",
    [
        _drop_pile,
        _expire_pile,
        _deploy_another_release,
        _add_an_infill_stage,
        _pile_from_an_empty_slate,
    ],
)
async def test_an_unusable_pile_runs_in_full(env, monkeypatch, spoil):
    monkeypatch.setenv("GE_GIT_SHA", "this-release")
    await env.preview()
    spoil(env, monkeypatch)

    path, document = await env.preview(purpose=0.9)

    assert path == "full"
    assert env.generator_calls and env.ranker_calls
    assert document.items


@pytest.mark.asyncio
async def test_a_pile_without_a_needed_models_scores_runs_in_full(env):
    # At purpose 1 the heavy ranker has no weight, so its failure is skipped.
    env.rankers["heavy_ranker"].fails = True
    await env.preview(purpose=1.0)
    assert env.db.store[PILE_PATH]["returned_models"] == ["perspective"]
    env.rankers["heavy_ranker"].fails = False

    path, _document = await env.preview(purpose=1.0, politics=2.0)
    assert path == "rerank"
    path, _document = await env.preview(purpose=0.9)
    assert path == "full"


def _pile_status(env, generator: str) -> str:
    """The generator's status in the stored pile."""
    [status] = [
        diagnostic["status"]
        for diagnostic in env.db.store[PILE_PATH]["generator_diagnostics"]
        if diagnostic["name"] == generator
    ]
    return status


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("error", "status"),
    [(RuntimeError("source down"), "error"), (TimeoutError(), "timeout")],
    ids=["error", "timeout"],
)
async def test_a_pile_missing_a_failed_generator_runs_in_full_until_it_succeeds(
    env, error, status
):
    env.generators["popularity"].error = error
    path, document = await env.preview()
    assert path == "full"
    assert document.items  # the other generators' posts
    assert _pile_status(env, "popularity") == status

    env.generators["popularity"].error = None
    path, _document = await env.preview(purpose=0.9)
    assert path == "full"
    assert "popularity" in env.generator_calls
    assert _pile_status(env, "popularity") == "success"

    path, _document = await env.preview(purpose=0.2)
    assert path == "rerank"
    assert env.ran_nothing()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("returned", "status"),
    [({"status": "not_run", "reason": "no_history"}, "not_run"), ({}, "empty")],
    ids=["not-run", "empty"],
)
async def test_a_generator_with_nothing_to_return_still_allows_a_rerank(env, returned, status):
    env.generators["popularity"].result = CandidateResult(generator_name="popularity", **returned)
    path, full = await env.preview()
    assert path == "full"
    assert _pile_status(env, "popularity") == status

    path, reranked = await env.preview()

    assert path == "rerank"
    assert env.ran_nothing()
    assert _slate(reranked) == _slate(full)


@pytest.mark.asyncio
async def test_a_rerank_that_drops_every_candidate_runs_in_full(env):
    env.rankers["perspective"].scores_nothing = True
    del env.generators["followed_users"], env.generators["two_tower"]  # no SHARED_URI
    weights = SourceWeightsDocument(
        following=0.0, network_likes=0.5, authors_topics=0.0, popular=0.5
    )
    await env.preview(source_weights=weights)
    # The pile allows a re-rank at purpose 1; it just has no scores for it.
    assert "perspective" in env.db.store[PILE_PATH]["returned_models"]
    env.rankers["perspective"].scores_nothing = False

    path, document = await env.preview(source_weights=weights, purpose=1.0)

    assert path == "full"
    assert document.items


@pytest.mark.asyncio
async def test_a_failing_rerank_is_logged_and_runs_in_full(env, caplog):
    await env.preview()

    with (
        patch("app.lib.feed_preview.rerank_pile", side_effect=ValueError("bad pile")),
        caplog.at_level(logging.ERROR, logger="app.lib.feed_preview"),
    ):
        path, document = await env.preview(purpose=0.9)

    assert path == "full"
    assert env.generator_calls and env.ranker_calls
    assert document.items
    assert "Preview re-rank failed; running the full pipeline" in caplog.text


# --- block statuses of the pile's authors --------------------------------------


@pytest.mark.asyncio
async def test_a_full_run_checks_every_pile_author_and_a_rerank_leaves_them_alone(
    env, block_checks
):
    _path, full = await env.preview()

    pile = env.db.store[PILE_PATH]
    statuses = env.db.store[STATUSES_PATH]
    block_checks.background.assert_awaited_once()
    viewer, authors = block_checks.background.await_args.args
    assert viewer == USER_DID
    assert set(authors) == {c["author_did"] for c in pile["candidates"]}
    assert statuses["statuses"] == dict.fromkeys(authors, "clear")
    assert statuses["expires_at"] == pile["expires_at"]
    assert full.preview_path == "full"

    path, reranked = await env.preview(purpose=0.9)

    assert path == reranked.preview_path == "rerank"
    block_checks.background.assert_awaited_once()
    assert env.db.store[STATUSES_PATH] is statuses
    assert statuses["expires_at"] == pile["expires_at"]


@pytest.mark.asyncio
async def test_a_failed_block_check_keeps_the_pile_and_drops_the_old_statuses(
    env, block_checks, caplog
):
    await env.preview()
    old_pile = env.db.store[PILE_PATH]
    block_checks.background.side_effect = RuntimeError("bluesky down")

    with caplog.at_level(logging.ERROR, logger="app.lib.preview_pile"):
        path, document = await env.preview(freshness=2)

    assert path == "full"
    assert document.items
    assert env.db.store[PILE_PATH] is not old_pile
    assert STATUSES_PATH not in env.db.store
    assert "Preview block statuses not stored" in caplog.text


# --- re-rank over HTTP -------------------------------------------------------


@pytest.fixture(params=["firebase", "scoped"])
def preview_api(request, env, monkeypatch):
    """(client, feeds URL prefix, headers) for each route family."""
    previous = app.dependency_overrides.pop(verify_firebase_auth, None)
    if request.param == "firebase":
        app.dependency_overrides[verify_firebase_auth] = lambda: "testuser"
        yield TestClient(app), "/api/feeds", {}
    else:
        key_id, key, key_hash = generate_key()
        key_doc = ApiKeyDocument(
            key_id=key_id, key_hash=key_hash, email="service@example.com", scopes=["user-config"]
        )
        monkeypatch.setattr("app.lib.api_keys.get_api_key_doc", AsyncMock(return_value=key_doc))
        yield TestClient(app), f"/users/{USER_DID}/feeds", {"X-API-Key": key}
    app.dependency_overrides.pop(verify_firebase_auth, None)
    if previous is not None:
        app.dependency_overrides[verify_firebase_auth] = previous


def _create(env, preview_api, body: dict) -> str:
    client, prefix, headers = preview_api
    env.reset_calls()
    response = client.post(f"{prefix}/{FEED}/preview", headers=headers, json=body)
    asyncio.run(env.drain())
    assert response.status_code == 200
    return response.json()["request_id"]


def test_both_routes_rerank_and_label_the_metric_and_log(env, preview_api, monkeypatch, caplog):
    records: list[tuple[str, dict]] = []

    class _Collector:
        def record(self, name, value, **attrs):
            records.append((name, attrs))

    monkeypatch.setattr("app.lib.metrics.get_metric_collector", _Collector)

    with caplog.at_level(logging.INFO, logger="app.lib.feed_preview"):
        _create(env, preview_api, {})
        assert env.generator_calls and env.ranker_calls
        _create(env, preview_api, {"purpose": 0.9})
        assert env.ran_nothing()

    assert [attrs for name, attrs in records if name == "feed.preview.duration_ms"] == [
        {"phase": "create", "path": path, "feed_name": FEED, "outcome": "success"}
        for path in ("full", "rerank")
    ]
    assert [
        record.__dict__["path"]
        for record in caplog.records
        if record.getMessage() == "Generated settings preview"
    ] == ["full", "rerank"]


def _get(preview_api, request_id: str) -> dict:
    client, prefix, headers = preview_api
    response = client.get(f"{prefix}/previews/{request_id}", headers=headers)
    assert response.status_code == 200
    return response.json()


def _authors(env, request_id: str) -> set[str]:
    """The authors of a cached preview's posts."""
    document = env.db.store[("feed_cache", request_id)]
    shown = set(document["items"])
    return {m["author_did"] for m in document["items_meta"] if m["at_uri"] in shown}


def test_a_reranked_get_reuses_the_statuses_and_reports_its_path(
    env, preview_api, block_checks, monkeypatch, caplog
):
    records: list[tuple[str, dict]] = []

    class _Collector:
        def record(self, name, value, **attrs):
            records.append((name, attrs))

    monkeypatch.setattr("app.lib.metrics.get_metric_collector", _Collector)

    with caplog.at_level(logging.INFO, logger="app.routers.feed_transparency"):
        full_id = _create(env, preview_api, {})
        _get(preview_api, full_id)
        # A full preview is checked live, although its statuses are stored.
        block_checks.live.assert_awaited_once()
        assert set(block_checks.live.await_args.args[1]) == _authors(env, full_id)
        block_checks.live.reset_mock()

        reranked_id = _create(env, preview_api, {"purpose": 0.9})
        detail = _get(preview_api, reranked_id)

    # Every author has a stored status: nothing is asked of Bluesky.
    block_checks.live.assert_not_awaited()
    assert detail["displayed_item_count"] == detail["stored_item_count"] > 0
    assert [
        attrs["path"]
        for name, attrs in records
        if name == "feed.preview.duration_ms" and attrs["phase"] == "detail"
    ] == ["full", "rerank"]
    assert [
        (record.__dict__["path"], record.__dict__["reused_block_status_count"])
        for record in caplog.records
        if record.getMessage() == "Hydrated settings preview"
    ] == [("full", 0), ("rerank", len(_authors(env, reranked_id)))]


def test_a_reranked_get_hides_stored_blocks_and_checks_only_unknown_authors(
    env, preview_api, block_checks
):
    # author1's check failed and author2's account wasn't found.
    block_checks.background.side_effect = None
    block_checks.background.return_value = {
        "did:plc:author0": "blocked",
        "did:plc:author2": "unavailable",
        "did:plc:author3": "clear",
    }
    _create(env, preview_api, {})
    request_id = _create(env, preview_api, {"purpose": 0.9})
    assert _authors(env, request_id) == {f"did:plc:author{i}" for i in range(4)}

    detail = _get(preview_api, request_id)

    block_checks.live.assert_awaited_once()
    assert set(block_checks.live.await_args.args[1]) == {"did:plc:author1", "did:plc:author2"}
    assert detail["blocked_item_count"] > 0
    assert detail["block_check_unavailable_count"] == 0
    shown = {item["at_uri"].split("/")[2] for item in detail["items"]}
    assert shown == {"did:plc:author1", "did:plc:author2", "did:plc:author3"}


def _drop_statuses(env):
    del env.db.store[STATUSES_PATH]


def _expire_statuses(env):
    env.db.store[STATUSES_PATH]["expires_at"] = datetime.now(UTC) - timedelta(seconds=1)


def _corrupt_statuses(env):
    env.db.store[STATUSES_PATH]["statuses"] = "not a map"


@pytest.mark.parametrize("spoil", [_drop_statuses, _expire_statuses, _corrupt_statuses])
def test_a_reranked_get_without_usable_statuses_checks_everyone_live(
    env, preview_api, block_checks, spoil
):
    _create(env, preview_api, {})
    request_id = _create(env, preview_api, {"purpose": 0.9})
    spoil(env)

    _get(preview_api, request_id)

    block_checks.live.assert_awaited_once()
    assert set(block_checks.live.await_args.args[1]) == _authors(env, request_id)


def test_a_reranked_get_before_the_statuses_are_written_checks_everyone_live(
    env, preview_api, block_checks, monkeypatch
):
    # The first full run's statuses must not stand in for the second one's.
    _create(env, preview_api, {})
    assert STATUSES_PATH in env.db.store
    monkeypatch.setattr("app.lib.feed_preview.store_block_statuses", AsyncMock())  # still running
    _create(env, preview_api, {"freshness": 2})
    assert env.generator_calls
    request_id = _create(env, preview_api, {"freshness": 2, "purpose": 0.9})
    assert env.ran_nothing()

    _get(preview_api, request_id)

    block_checks.live.assert_awaited_once()
    assert set(block_checks.live.await_args.args[1]) == _authors(env, request_id)


def test_a_post_uri_with_a_handle_gets_the_same_author_key_in_both_checks(
    env, preview_api, block_checks
):
    posts = [
        post.model_copy(update={"at_uri": f"at://user{i % 4}.test/app.bsky.feed.post/{i}"})
        for i, post in enumerate(_posts("followed_users"))
    ]
    env.generators["followed_users"].result = CandidateResult(
        generator_name="followed_users", candidates=posts
    )
    only_following = {
        "source_weights": {
            "following": 1.0,
            "network_likes": 0.0,
            "authors_topics": 0.0,
            "popular": 0.0,
        }
    }
    _create(env, preview_api, only_following)
    request_id = _create(env, preview_api, {**only_following, "purpose": 0.9})
    assert env.ran_nothing()
    items = env.db.store[("feed_cache", request_id)]["items"]
    assert items and all(".test/" in uri for uri in items)

    detail = _get(preview_api, request_id)

    assert set(env.db.store[STATUSES_PATH]["statuses"]) == {p.author_did for p in posts}
    block_checks.live.assert_not_awaited()
    assert [item["at_uri"] for item in detail["items"]] == items


def test_accept_after_a_rerank_stages_the_shown_uris_and_rejects_changed_settings(
    env, preview_api
):
    client, prefix, headers = preview_api
    settings = {"purpose": 0.9}
    _create(env, preview_api, {})
    request_id = _create(env, preview_api, settings)
    assert env.ran_nothing()
    shown = env.db.store[("feed_cache", request_id)]["items"]
    assert shown

    def accept(preferences: dict):
        return client.post(
            f"{prefix}/{FEED}/previews/{request_id}/accept",
            headers=headers,
            json={"preferences": preferences, "displayed_item_uris": shown},
        )

    # Other settings than the preview's, then settings saved since it was made.
    assert accept({"purpose": 0.1}).status_code == 409
    env.set_user(feed_preferences={FEED: FeedPreferencesDocument(purpose=0.1)})
    assert accept(settings).status_code == 409
    assert ACCEPTED_PATH not in env.db.store

    env.set_user(feed_preferences={FEED: FeedPreferencesDocument.model_validate(settings)})
    assert accept(settings).status_code == 200
    accepted = env.db.store[ACCEPTED_PATH]
    assert accepted["request_id"] == request_id
    assert accepted["slate"]["items"] == shown
    assert accepted["slate"]["mode"] == "accepted"
    # The path survives accepting, in the handoff and in the cache entry.
    assert accepted["slate"]["preview_path"] == "rerank"
    assert env.db.store[("feed_cache", request_id)]["preview_path"] == "rerank"
