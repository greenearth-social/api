"""Tests for POST /slate/generate — the whole pipeline in one call."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi.testclient import TestClient

from ..documents import ApiKeyDocument, FeedCacheDocument, StoredSlateDocument, UserDocument
from ..lib.api_keys import generate_key
from ..lib.candidates.base import CandidateResult
from ..lib.embeddings import encode_float32_b64
from ..lib.feed_cache import InMemoryFeedCache
from ..lib.feed_context import decode_feed_context
from ..lib.metrics import MetricCollector, set_metric_collector
from ..lib.rankers.base import RankerResult
from ..main import app
from ..models import CandidatePost, FeedCursor, RankedCandidate, RankPredictResult
from .slate import require_user_config_scope

USER_DID = "did:plc:slateuser"
FEED_NAME = "partner-feed"
TEST_EMBEDDING = encode_float32_b64([1.0, 0.0, 0.0])


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def _user_config_key_override():
    """Most tests are about the pipeline, not auth: act as a key with user-config.

    TestAuth below removes this override to exercise the real scope check.
    """
    app.dependency_overrides[require_user_config_scope] = lambda: "test-key-id"
    yield
    app.dependency_overrides.pop(require_user_config_scope, None)


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    monkeypatch.setenv("GE_FEED_CONTEXT_SECRET", "test-feed-context-secret")


@pytest.fixture(autouse=True)
def fake_app_state():
    app.state.es = AsyncMock()
    app.state.firestore = AsyncMock()
    app.state.feed_cache = InMemoryFeedCache()
    yield
    for attr in ("es", "firestore", "feed_cache"):
        try:
            delattr(app.state, attr)
        except Exception:
            pass


@pytest.fixture(autouse=True)
def no_user_history():
    """No seen/discarded history for the user, and capture discard writes."""
    with (
        patch("app.routers.xrpc.get_recent_seen_uris", new_callable=AsyncMock, return_value=[]),
        patch(
            "app.routers.xrpc.get_recent_discarded_uris", new_callable=AsyncMock, return_value=[]
        ),
        # Nothing on this path needs a real ES round-trip for embeddings.
        patch(
            "app.lib.candidates.generate.hydrate_posts",
            new=AsyncMock(side_effect=lambda es, c: c),
        ),
    ):
        yield


@pytest.fixture(autouse=True)
def debug_user():
    """Users are not opted into full debug capture unless a test enables it."""
    with patch("app.routers.slate.get_user", new_callable=AsyncMock, return_value=None) as lookup:
        yield lookup


@pytest.fixture(autouse=True)
def stored_slates():
    """In-memory stand-in for the Firestore last-load and preview documents.

    The real helpers are transactional Firestore code tested in
    lib/firestore_test.py. Here they only need to round-trip, and a served
    preview claim materializes into the in-memory feed cache as the real one
    does into the feed_cache collection.
    """
    store: dict[tuple[str, str, str, str], StoredSlateDocument] = {}

    async def get(db, user_did, *, api_key_id, feed_name, kind):
        return store.get((user_did, api_key_id, feed_name, kind))

    async def save(db, user_did, *, api_key_id, feed_name, kind, stored):
        store[(user_did, api_key_id, feed_name, kind)] = stored

    async def delete(db, user_did, *, api_key_id, feed_name, kind):
        store.pop((user_did, api_key_id, feed_name, kind), None)

    async def claim(db, user_did, *, api_key_id, feed_name, settings_fingerprint, **_):
        key = (user_did, api_key_id, feed_name, "preview")
        preview = store.get(key)
        if preview is None:
            return None, "none"
        if preview.settings_fingerprint != settings_fingerprint:
            del store[key]
            return None, "settings_changed"
        if preview.claimed_at is not None:  # no grace window in the fake
            del store[key]
            return None, "consumed"
        store[key] = preview.model_copy(update={"claimed_at": datetime.now(UTC)})
        await app.state.feed_cache.store_document(
            preview.request_id,
            preview.slate.model_copy(update={"mode": "api", "served_from": "preview"}),
        )
        return preview.request_id, "served"

    with (
        patch("app.routers.slate.get_api_slate", side_effect=get),
        patch("app.routers.slate.save_api_slate", side_effect=save),
        patch("app.routers.slate.delete_api_slate", side_effect=delete),
        patch("app.routers.slate.claim_api_preview", side_effect=claim) as claim_mock,
    ):
        yield SimpleNamespace(store=store, claim=claim_mock)


@pytest.fixture
def discarded():
    """Capture _record_discarded without running it in the background."""
    recorded = AsyncMock()
    with (
        patch("app.routers.slate._record_discarded", new=recorded),
        patch("app.routers.slate._spawn_background", new=lambda coro: coro.close()),
    ):
        yield recorded


client = TestClient(app)


def _candidates(prefix: str, scores: list[float | None], *, embedded: bool = True):
    return [
        CandidatePost(
            at_uri=f"at://{prefix}/{i}",
            content=f"post {i}",
            minilm_l12_embedding=TEST_EMBEDDING if embedded else None,
            score=score,
            author_did=f"did:plc:author{i}",
        )
        for i, score in enumerate(scores)
    ]


def _fake_generators(**by_name: list[CandidatePost]):
    """Patch generator lookup (for validation and execution) with canned results."""
    gens = {}
    for name, candidates in by_name.items():
        gen = AsyncMock()
        gen.name = name
        gen.generate.return_value = CandidateResult(generator_name=name, candidates=candidates)
        gens[name] = gen
    lookup = lambda name: gens.get(name)  # noqa: E731
    return (
        patch("app.lib.candidates.generate.get_generator", side_effect=lookup),
        patch("app.routers.slate.get_generator", side_effect=lookup),
        gens,
    )


def _body(**overrides):
    body = {
        "feed_name": FEED_NAME,
        "user_did": USER_DID,
        "limit": 10,
        "num_candidates": 20,
        "generators": [{"name": "popularity", "weight": 1.0}],
        "diversify": False,
    }
    body.update(overrides)
    return body


def _post(body: dict):
    return client.post("/slate/generate", json=body, headers={"X-API-Key": "testkey"})


# ---------------------------------------------------------------------------
# Fresh generation
# ---------------------------------------------------------------------------


class TestGenerate:
    def test_unranked_slate_orders_by_generator_score_with_metadata_and_context(self):
        gen_patch, lookup_patch, _ = _fake_generators(
            popularity=_candidates("pop", [0.2, 0.9, 0.5])
        )
        with gen_patch, lookup_patch:
            resp = _post(_body())

        assert resp.status_code == 200, resp.text
        data = resp.json()
        assert [item["at_uri"] for item in data["items"]] == [
            "at://pop/1", "at://pop/2", "at://pop/0"
        ]
        assert data["cursor"] is None
        assert data["feed_name"] == FEED_NAME
        assert data["degraded"] == []

        first = data["items"][0]
        assert first["rank"] == 1  # final position, even when unranked
        assert first["rank_score"] is None
        assert first["model_scores"] == []
        assert [g["name"] for g in first["generators"]] == ["popularity"]
        assert first["diversification"] is None

        payload = decode_feed_context(first["feed_context"])
        assert payload is not None
        assert (payload.did, payload.feed, payload.rid) == (USER_DID, FEED_NAME, data["request_id"])
        for item in data["items"]:
            payload = decode_feed_context(item["feed_context"])
            assert payload is not None
            assert payload.adid == item["author_did"]
            assert payload.hrs is None

        (diag,) = data["generator_diagnostics"]
        assert diag["name"] == "popularity"
        assert diag["returned_count"] == 3
        assert diag["contributed_count"] == 3

    def test_external_candidates_take_their_weighted_share_from_our_index(self):
        gen_patch, lookup_patch, gens = _fake_generators(
            popularity=_candidates("pop", [0.4, 0.3, 0.2, 0.1])
        )
        # The external lookup finds two of the three supplied URIs.
        app.state.es.search = AsyncMock(
            return_value={
                "hits": {
                    "hits": [
                        {
                            "_score": 1.0,
                            "_source": {"at_uri": "at://ext/b", "author_did": "did:plc:b"},
                        },
                        {
                            "_score": 1.0,
                            "_source": {"at_uri": "at://ext/a", "author_did": "did:plc:a"},
                        },
                    ]
                }
            }
        )
        with gen_patch, lookup_patch:
            resp = _post(
                _body(
                    num_candidates=4,
                    generators=[
                        {"name": "external", "weight": 0.5},
                        {"name": "popularity", "weight": 0.5},
                    ],
                    external_candidates=[
                        {"at_uri": "at://ext/a", "score": 0.95},
                        {"at_uri": "at://ext/missing", "score": 0.9},
                        {"at_uri": "at://ext/b"},
                    ],
                )
            )

        assert resp.status_code == 200, resp.text
        data = resp.json()
        uris = [item["at_uri"] for item in data["items"]]
        # Caller's score wins the unranked ordering; a missing-score post sorts last.
        assert uris == ["at://ext/a", "at://pop/0", "at://pop/1", "at://ext/b"]
        # popularity got its half of the allocation.
        assert gens["popularity"].generate.await_args.kwargs["num_candidates"] == 2
        # ES was asked for every non-excluded supplied URI, in caller order.
        search_call = app.state.es.search.await_args
        assert search_call is not None
        assert search_call.kwargs["query"] == {
            "terms": {"at_uri": ["at://ext/a", "at://ext/missing", "at://ext/b"]}
        }
        by_name = {d["name"]: d for d in data["generator_diagnostics"]}
        assert by_name["external"]["requested_count"] == 2
        assert by_name["external"]["returned_count"] == 2

    def test_caller_exclusions_merge_with_user_history(self):
        gen_patch, lookup_patch, gens = _fake_generators(popularity=_candidates("pop", [0.5]))
        with (
            gen_patch,
            lookup_patch,
            patch(
                "app.routers.xrpc.get_recent_seen_uris",
                new_callable=AsyncMock,
                return_value=["at://seen/1"],
            ),
            patch(
                "app.routers.xrpc.get_recent_discarded_uris",
                new_callable=AsyncMock,
                return_value=["at://discarded/1", "at://caller/1"],
            ),
        ):
            resp = _post(_body(exclude_uris=["at://caller/1", "at://caller/2"]))

        assert resp.status_code == 200, resp.text
        assert gens["popularity"].generate.await_args.kwargs["exclude_uris"] == [
            "at://caller/1", "at://caller/2", "at://seen/1", "at://discarded/1"
        ]

    def test_ranked_slate_applies_cutoffs_and_records_discards(self, discarded):
        gen_patch, lookup_patch, _ = _fake_generators(
            popularity=_candidates("pop", [0.9, 0.8, 0.7, 0.2, 0.1, 0.05])
        )
        with gen_patch, lookup_patch:
            resp = _post(
                _body(
                    rankers=[{"name": "candidate_score", "weight": 1.0}],
                    min_rank_score=0.5,
                    max_render_share=0.5,
                )
            )

        assert resp.status_code == 200, resp.text
        data = resp.json()
        uris = [item["at_uri"] for item in data["items"]]
        # min_rank_score cuts three; max_render_share caps at floor(0.5 * 6) = 3.
        assert uris == ["at://pop/0", "at://pop/1", "at://pop/2"]
        assert [item["rank"] for item in data["items"]] == [1, 2, 3]
        assert data["items"][0]["rank_score"] == pytest.approx(1.0)
        assert [m["name"] for m in data["items"][0]["model_scores"]] == ["candidate_score"]
        discarded.assert_called_once()
        assert discarded.call_args.args[1:] == (USER_DID, ["at://pop/3", "at://pop/4", "at://pop/5"])

    def test_ranking_drops_candidates_without_embeddings(self):
        gen_patch, lookup_patch, _ = _fake_generators(
            popularity=[
                *_candidates("emb", [0.5]),
                *_candidates("noemb", [0.9], embedded=False),
            ]
        )
        with gen_patch, lookup_patch:
            resp = _post(_body(rankers=[{"name": "candidate_score", "weight": 1.0}]))

        assert resp.status_code == 200, resp.text
        assert [item["at_uri"] for item in resp.json()["items"]] == ["at://emb/0"]

    def test_diversify_records_mmr_metadata(self):
        gen_patch, lookup_patch, _ = _fake_generators(popularity=_candidates("pop", [0.9, 0.8]))
        with gen_patch, lookup_patch:
            resp = _post(_body(diversify=True))

        assert resp.status_code == 200, resp.text
        assert all(item["diversification"] is not None for item in resp.json()["items"])

    def test_mmr_penalties_reach_the_reranker(self):
        from ..lib.diversify import mmr_rerank

        gen_patch, lookup_patch, _ = _fake_generators(popularity=_candidates("pop", [0.9, 0.8]))
        rerank = MagicMock(side_effect=mmr_rerank)
        with gen_patch, lookup_patch, patch("app.lib.slate_pipeline.mmr_rerank", new=rerank):
            resp = _post(_body(diversify=True, author_penalty=0.2, topic_penalty=1.0))

        assert resp.status_code == 200, resp.text
        assert rerank.call_args.kwargs == {"author_penalty": 0.2, "topic_penalty": 1.0}

    def test_failed_generator_is_reported_as_degraded(self):
        gen_patch, lookup_patch, gens = _fake_generators(
            popularity=_candidates("pop", [0.5]), random_posts=[]
        )
        gens["random_posts"].generate.side_effect = RuntimeError("es down")
        with gen_patch, lookup_patch:
            resp = _post(
                _body(
                    generators=[
                        {"name": "popularity", "weight": 0.5},
                        {"name": "random_posts", "weight": 0.5},
                    ]
                )
            )

        assert resp.status_code == 200, resp.text
        data = resp.json()
        assert [item["at_uri"] for item in data["items"]] == ["at://pop/0"]
        assert data["degraded"] == [{"stage": "candidate_gen", "component": "random_posts"}]

    def test_empty_slate_has_no_cursor_and_no_session(self):
        gen_patch, lookup_patch, _ = _fake_generators(popularity=[])
        with gen_patch, lookup_patch:
            resp = _post(_body())

        assert resp.status_code == 200, resp.text
        assert resp.json()["items"] == []
        assert resp.json()["cursor"] is None
        assert app.state.feed_cache._docs == {}

    def test_unknown_generator_and_ranker_are_404(self):
        gen_patch, lookup_patch, _ = _fake_generators(popularity=[])
        with gen_patch, lookup_patch:
            assert _post(_body(generators=[{"name": "nope"}])).status_code == 404
            assert _post(_body(infill="nope")).status_code == 404
            assert _post(_body(rankers=[{"name": "nope"}])).status_code == 404

    def test_pipeline_deadline_is_504(self, monkeypatch):
        monkeypatch.setenv("GE_FEED_REQUEST_TIMEOUT_SEC", "0.05")
        gen_patch, lookup_patch, gens = _fake_generators(popularity=[])

        async def hang(**kwargs):
            await asyncio.sleep(5)

        gens["popularity"].generate.side_effect = hang
        with gen_patch, lookup_patch:
            resp = _post(_body())
        assert resp.status_code == 504


# ---------------------------------------------------------------------------
# Request validation
# ---------------------------------------------------------------------------


class TestValidation:
    @pytest.mark.parametrize(
        "overrides",
        [
            {"cursor": "abc", "generators": [{"name": "popularity"}]},  # config with cursor
            {"generators": []},
            {"generators": [{"name": "external"}]},  # external without candidates
            {"external_candidates": [{"at_uri": "at://x/1"}]},  # candidates without external
            {"feed_name": "Not A Slug!"},
            {"rankers": []},
            {"author_penalty": 1.5},
            {"rankers": [{"name": "candidate_score", "weight": 0}]},
            {"min_rank_score": 0.5},  # needs rankers
            {"limit": 0},
            {"num_candidates": 201},
            {"unknown_field": 1},
        ],
    )
    def test_rejected_bodies(self, overrides):
        body = _body(**overrides)
        if "cursor" in overrides:
            keep = {"feed_name", "user_did", "limit", "cursor", "generators"}
            body = {k: v for k, v in body.items() if k in keep}
        assert _post(body).status_code == 422, overrides



# ---------------------------------------------------------------------------
# Cursor sessions
# ---------------------------------------------------------------------------


def _cursor_body(cursor: str, **overrides):
    body = {"feed_name": FEED_NAME, "user_did": USER_DID, "limit": 2, "cursor": cursor}
    body.update(overrides)
    return body


def _start_session(n: int = 5, limit: int = 2):
    gen_patch, lookup_patch, _ = _fake_generators(
        popularity=_candidates("pop", [1.0 - i / 10 for i in range(n)])
    )
    with gen_patch, lookup_patch:
        resp = _post(_body(limit=limit))
    assert resp.status_code == 200, resp.text
    return resp.json()


class TestCursor:
    def test_post_metadata_survives_fresh_and_cached_pages(self):
        candidates = _candidates("pop", [0.9, 0.8, 0.7, 0.6])
        candidates[0].contains_images, candidates[0].contains_video = True, False
        candidates[1].contains_images, candidates[1].contains_video = False, True
        candidates[2].contains_images, candidates[2].contains_video = False, False
        raw_scores = {"at://pop/0": 0.0, "at://pop/1": 0.25, "at://pop/2": 0.5}
        gen_patch, lookup_patch, _ = _fake_generators(popularity=candidates)
        ranker = AsyncMock()
        ranker.predict.return_value = RankerResult(
            model="heavy_ranker",
            result=RankPredictResult(
                rankings=[
                    RankedCandidate(at_uri=uri, rank=i + 1, rank_score=score)
                    for i, (uri, score) in enumerate(raw_scores.items())
                ]
            ),
        )
        secondary_ranker = AsyncMock()
        secondary_ranker.predict.return_value = RankerResult(
            model="perspective",
            result=RankPredictResult(
                rankings=[
                    RankedCandidate(at_uri=candidate.at_uri, rank=i + 1, rank_score=0.2)
                    for i, candidate in enumerate(candidates)
                    if candidate.at_uri is not None
                ]
            ),
        )
        rankers = {"heavy_ranker": ranker, "perspective": secondary_ranker}
        with (
            gen_patch,
            lookup_patch,
            patch("app.routers.slate.get_ranker", side_effect=rankers.get),
            patch("app.lib.rankers.predict.get_ranker", side_effect=rankers.get),
        ):
            first = _post(
                _body(limit=2, rankers=[{"name": "heavy_ranker"}, {"name": "perspective"}])
            )

        assert first.status_code == 200, first.text
        data = first.json()
        second = _post(_cursor_body(data["cursor"]))
        assert second.status_code == 200, second.text
        items = [*data["items"], *second.json()["items"]]
        # The imputed and actual zero scores are both on the cached page.
        assert [item["at_uri"] for item in items] == [
            "at://pop/2", "at://pop/1", "at://pop/3", "at://pop/0"
        ]
        candidates_by_uri = {candidate.at_uri: candidate for candidate in candidates}
        for item in items:
            candidate = candidates_by_uri[item["at_uri"]]
            payload = decode_feed_context(item["feed_context"])
            assert payload is not None
            assert (payload.did, payload.feed, payload.rid) == (USER_DID, FEED_NAME, data["request_id"])
            assert payload.uri == item["at_uri"]
            assert payload.hrs == raw_scores.get(item["at_uri"])
            assert payload.adid == candidate.author_did
            assert payload.ci is candidate.contains_images
            assert payload.cv is candidate.contains_video
            heavy_score = next(
                model for model in item["model_scores"] if model["name"] == "heavy_ranker"
            )
            assert heavy_score["raw_score"] == payload.hrs
            assert heavy_score["score"] == raw_scores.get(item["at_uri"], 0.25)
            assert item["author_did"] == payload.adid
            assert item["contains_images"] is payload.ci
            assert item["contains_video"] is payload.cv
        assert len({item["feed_context"] for item in items}) == len(items)
        assert second.json()["cursor"] is None
        ranker.predict.assert_awaited_once()

    def test_pages_through_the_cached_slate_then_ends(self):
        first = _start_session(n=5, limit=2)
        assert [i["at_uri"] for i in first["items"]] == ["at://pop/0", "at://pop/1"]
        assert first["cursor"] is not None

        second = _post(_cursor_body(first["cursor"]))
        assert second.status_code == 200, second.text
        assert [i["at_uri"] for i in second.json()["items"]] == ["at://pop/2", "at://pop/3"]
        assert second.json()["request_id"] == first["request_id"]
        assert second.json()["cursor"] is not None
        # Later pages carry the same metadata and a token for the same request.
        assert second.json()["items"][0]["generators"][0]["name"] == "popularity"
        payload = decode_feed_context(second.json()["items"][0]["feed_context"])
        assert payload is not None and payload.rid == first["request_id"]
        (diag,) = second.json()["generator_diagnostics"]
        assert diag["contributed_count"] == 2

        last = _post(_cursor_body(second.json()["cursor"]))
        assert last.status_code == 200, last.text
        assert [i["at_uri"] for i in last.json()["items"]] == ["at://pop/4"]
        assert last.json()["cursor"] is None

    def test_cursor_past_the_end_is_410_exhausted(self):
        first = _start_session(n=3, limit=2)
        parsed = FeedCursor.decode(first["cursor"])
        stale = FeedCursor(id=parsed.id, offset=3).encode()

        resp = _post(_cursor_body(stale))
        assert resp.status_code == 410
        assert resp.json()["detail"]["code"] == "cursor_exhausted"

    def test_unknown_session_is_410_expired(self):
        resp = _post(_cursor_body(FeedCursor(id="gone", offset=0).encode()))
        assert resp.status_code == 410
        assert resp.json()["detail"]["code"] == "cursor_expired"

    def test_malformed_cursor_is_400(self):
        assert _post(_cursor_body("not-a-cursor")).status_code == 400

    def test_cursor_is_bound_to_key_user_and_feed(self):
        first = _start_session()
        cursor = first["cursor"]

        assert _post(_cursor_body(cursor, user_did="did:plc:other")).status_code == 400
        assert _post(_cursor_body(cursor, feed_name="other-feed")).status_code == 400

        app.dependency_overrides[require_user_config_scope] = lambda: "other-key"
        assert _post(_cursor_body(cursor)).status_code == 400

    def test_feed_skeleton_cursors_are_not_honoured_here(self):
        """A getFeedSkeleton session (mode=served) must not be readable via the API."""
        from datetime import timedelta

        asyncio.run(
            app.state.feed_cache.store_document(
                "served1",
                FeedCacheDocument(
                    items=["at://a/1"],
                    expires_at=datetime.now(UTC) + timedelta(minutes=5),
                    user_did=USER_DID,
                    feed_name=FEED_NAME,
                    mode="served",
                ),
            )
        )
        resp = _post(_cursor_body(FeedCursor(id="served1", offset=0).encode()))
        assert resp.status_code == 400


# ---------------------------------------------------------------------------
# Observability
# ---------------------------------------------------------------------------


class TestFeedDebugCapture:
    @staticmethod
    async def _drain(spawned):
        for coro in spawned:
            await coro
        spawned.clear()

    def test_external_feed_captures_raw_scores_once_before_cursor_pages(self, debug_user):
        debug_user.return_value = UserDocument(user_did=USER_DID, debug_feeds=True)
        app.state.es.search = AsyncMock(
            return_value={
                "hits": {
                    "hits": [
                        {
                            "_source": {
                                "at_uri": "at://ext/b",
                                "author_did": "did:plc:b",
                                "content": "second post",
                            }
                        },
                        {
                            "_source": {
                                "at_uri": "at://ext/a",
                                "author_did": "did:plc:a",
                                "content": "a" * 350,
                            }
                        },
                    ]
                }
            }
        )
        spawned = []
        with (
            patch("app.routers.slate._spawn_background", side_effect=spawned.append),
            patch(
                "app.routers.xrpc._resolve_handles",
                new_callable=AsyncMock,
                return_value={USER_DID: "viewer.test", "did:plc:a": "author.test"},
            ),
            patch("app.routers.xrpc.write_feed_debug", new_callable=AsyncMock) as write,
        ):
            response = _post(
                _body(
                    feed_name="beu-diverse-approval",
                    limit=1,
                    generators=[{"name": "external", "weight": 1.0}],
                    external_candidates=[
                        {"at_uri": "at://ext/missing", "score": 0.9},
                        {"at_uri": "at://ext/a", "score": 0.42},
                        {"at_uri": "at://ext/b", "score": 0.11},
                    ],
                )
            )
            assert response.status_code == 200, response.text
            data = response.json()
            write.assert_not_awaited()  # Persistence stays off the response path.
            asyncio.run(self._drain(spawned))

            debug_user.assert_awaited_once_with(app.state.firestore, USER_DID)
            write.assert_awaited_once()
            assert write.await_args is not None
            doc = write.await_args.args[1]
            assert doc.request_id == data["request_id"]
            assert doc.user_did == USER_DID
            assert doc.username == "viewer.test"
            assert doc.feed_name == "beu-diverse-approval"
            assert doc.final_order == ["at://ext/a", "at://ext/b"]
            assert doc.ranker_model is None
            assert doc.diversify is False
            assert doc.expires_at - doc.generated_at == timedelta(days=7)
            (external,) = doc.generator_outputs
            assert external.generator_name == "external"
            assert {candidate.at_uri: candidate.score for candidate in external.candidates} == {
                "at://ext/a": 0.42,
                "at://ext/b": 0.11,
            }
            first = next(
                candidate for candidate in external.candidates if candidate.at_uri == "at://ext/a"
            )
            assert first.content == "a" * 300
            assert first.author_username == "author.test"
            # Response metadata normalizes generator scores; debug keeps the raw inputs.
            assert data["items"][0]["generators"][0]["score"] == 1.0

            debug_user.reset_mock()
            page = _post(_cursor_body(data["cursor"], feed_name="beu-diverse-approval"))
            assert page.status_code == 200, page.text
            assert [item["at_uri"] for item in page.json()["items"]] == ["at://ext/b"]
            assert page.json()["request_id"] == doc.request_id
            asyncio.run(self._drain(spawned))
            debug_user.assert_not_awaited()
            write.assert_awaited_once()

    @pytest.mark.parametrize("user_exists", [False, True])
    def test_missing_or_disabled_debug_flag_does_not_write(self, debug_user, user_exists):
        debug_user.return_value = (
            UserDocument(user_did=USER_DID, debug_feeds=False) if user_exists else None
        )
        gen_patch, lookup_patch, _ = _fake_generators(popularity=_candidates("pop", [0.5]))
        with (
            gen_patch,
            lookup_patch,
            patch("app.routers.slate._write_feed_debug", new_callable=AsyncMock) as write,
        ):
            response = _post(_body())

        assert response.status_code == 200, response.text
        assert [item["at_uri"] for item in response.json()["items"]] == ["at://pop/0"]
        debug_user.assert_awaited_once_with(app.state.firestore, USER_DID)
        write.assert_not_called()

    def test_debug_flag_read_failure_does_not_break_generation(self, debug_user):
        debug_user.side_effect = RuntimeError("user lookup unavailable")
        gen_patch, lookup_patch, _ = _fake_generators(popularity=_candidates("pop", [0.5]))
        with (
            gen_patch,
            lookup_patch,
            patch("app.routers.slate._write_feed_debug", new_callable=AsyncMock) as write,
        ):
            response = _post(_body())

        assert response.status_code == 200, response.text
        assert [item["at_uri"] for item in response.json()["items"]] == ["at://pop/0"]
        debug_user.assert_awaited_once()
        write.assert_not_called()

    def test_debug_persistence_failure_does_not_break_the_served_slate(self, debug_user, caplog):
        debug_user.return_value = UserDocument(user_did=USER_DID, debug_feeds=True)
        gen_patch, lookup_patch, _ = _fake_generators(popularity=_candidates("pop", [0.5]))
        spawned = []
        with (
            gen_patch,
            lookup_patch,
            patch("app.routers.slate._spawn_background", side_effect=spawned.append),
            patch("app.routers.xrpc._resolve_handles", new_callable=AsyncMock, return_value={}),
            patch(
                "app.routers.xrpc.write_feed_debug",
                new_callable=AsyncMock,
                side_effect=RuntimeError("debug storage unavailable"),
            ) as write,
        ):
            response = _post(_body())
            assert response.status_code == 200, response.text
            asyncio.run(self._drain(spawned))

        write.assert_awaited_once()
        assert [item["at_uri"] for item in response.json()["items"]] == ["at://pop/0"]
        assert "Failed to write feed debug record" in caplog.text

    def test_previews_and_reused_preview_slates_do_not_capture_debug(self, debug_user):
        debug_user.return_value = UserDocument(user_did=USER_DID, debug_feeds=True)
        gen_patch, lookup_patch, gens = _fake_generators(
            popularity=_candidates("pop", [0.9, 0.5])
        )
        with (
            gen_patch,
            lookup_patch,
            patch("app.routers.slate._write_feed_debug", new_callable=AsyncMock) as write,
        ):
            preview = _post(_body(preview=True))
            assert preview.status_code == 200, preview.text
            assert preview.json()["served_from"] == "generated"
            load = _post(_body(limit=1))
            assert load.status_code == 200, load.text
            assert load.json()["served_from"] == "preview"
            assert load.json()["request_id"] == preview.json()["request_id"]
            page = _post(_cursor_body(load.json()["cursor"]))
            assert page.status_code == 200, page.text
            again = _post(_body(preview=True))
            assert again.status_code == 200, again.text
            assert again.json()["served_from"] == "last_load"

        gens["popularity"].generate.assert_awaited_once()
        debug_user.assert_not_awaited()
        write.assert_not_called()


class TestObservability:
    def test_metrics_carry_endpoint_and_caller_feed_name(self):
        from opentelemetry.sdk.metrics.export import InMemoryMetricReader

        reader = InMemoryMetricReader()
        set_metric_collector(MetricCollector._from_reader(reader, service_name="t", env="test"))
        try:
            _start_session(n=3, limit=2)
            metrics = {}
            metrics_data = reader.get_metrics_data()
            assert metrics_data is not None
            for rm in metrics_data.resource_metrics:
                for sm in rm.scope_metrics:
                    for metric in sm.metrics:
                        metrics[metric.name] = metric

            for name in (
                "feed.render.success_count",
                "feed.render.duration_ms",
                "feed.slate.kept_share",
            ):
                (point,) = metrics[name].data.data_points
                assert point.attributes["endpoint"] == "slate_generate", name
                assert point.attributes["feed_name"] == FEED_NAME, name
                assert point.attributes["traffic"] == "real", name
                assert point.attributes["page"] == "first", name
                assert point.attributes["surface"] == "slate", name

            (point,) = metrics["feed.request.duration_ms"].data.data_points
            assert dict(point.attributes) == {
                "endpoint": "slate_generate",
                "traffic": "real",
                "page": "first",
                "surface": "slate",
                "status": "2xx",
            }

            # The session write and the debug-flag read are timed per op.
            firestore_ops = {
                point.attributes["op"]
                for point in metrics["firestore.op.duration_ms"].data.data_points
            }
            assert {"feed_cache_set", "get_user", "slate_preview_claim"} <= firestore_ops
        finally:
            set_metric_collector(None)

    def test_failures_count_with_status(self):
        from opentelemetry.sdk.metrics.export import InMemoryMetricReader

        reader = InMemoryMetricReader()
        set_metric_collector(MetricCollector._from_reader(reader, service_name="t", env="test"))
        try:
            assert _post(_cursor_body("not-a-cursor")).status_code == 400
            metrics_data = reader.get_metrics_data()
            assert metrics_data is not None
            points = [
                point
                for rm in metrics_data.resource_metrics
                for sm in rm.scope_metrics
                for metric in sm.metrics
                if metric.name == "feed.render.failure_count"
                for point in metric.data.data_points
            ]
            (point,) = points
            assert point.attributes is not None
            assert point.attributes["status_code"] == "400"
            assert point.attributes["endpoint"] == "slate_generate"
            assert point.attributes["feed_name"] == FEED_NAME
        finally:
            set_metric_collector(None)

    def test_posthog_event_identifies_endpoint_key_and_feed(self):
        posthog = MagicMock()
        with patch("app.routers.slate.get_posthog_client", return_value=posthog):
            first = _start_session(n=3, limit=2)
            _post(_cursor_body(first["cursor"]))

        assert posthog.capture.call_count == 2
        fresh, paged = (c.kwargs for c in posthog.capture.call_args_list)
        assert fresh["distinct_id"] == USER_DID
        assert fresh["event"] == "slateGenerated"
        props = fresh["properties"]
        assert props["endpoint"] == "slate_generate"
        assert props["feed_name"] == FEED_NAME
        assert props["api_key_id"] == "test-key-id"
        assert props["generators"] == ["popularity"]
        assert props["rankers"] is None
        assert props["has_cursor"] is False
        assert props["item_count"] == 2
        assert paged["properties"]["has_cursor"] is True
        assert paged["properties"]["generators"] == []



# ---------------------------------------------------------------------------
# Settings previews
# ---------------------------------------------------------------------------


def _load(**overrides):
    """A fresh feed load (no cursor, not a preview)."""
    return _post(_body(**overrides))


def _preview(**overrides):
    return _post(_body(preview=True, **overrides))


def _with_generators(**by_name):
    """Context manager: canned generators; yields the generator mocks."""
    gen_patch, lookup_patch, gens = _fake_generators(**by_name)

    class _Ctx:
        def __enter__(self):
            gen_patch.__enter__()
            lookup_patch.__enter__()
            return gens

        def __exit__(self, *exc):
            lookup_patch.__exit__(*exc)
            gen_patch.__exit__(*exc)

    return _Ctx()


def _uris(response) -> list[str]:
    return [item["at_uri"] for item in response.json()["items"]]


class TestPreview:
    def test_settings_fingerprint_ignores_candidates_paging_and_preview(self):
        from ..models import SlateGenerateRequest

        base = SlateGenerateRequest.model_validate(_body())
        same_settings = SlateGenerateRequest.model_validate(
            _body(limit=3, exclude_uris=["at://x/1"], preview=True)
        )
        changed = SlateGenerateRequest.model_validate(_body(author_penalty=0.1))
        assert base.settings_fingerprint() == same_settings.settings_fingerprint()
        assert base.settings_fingerprint() != changed.settings_fingerprint()

    def test_preview_with_unchanged_settings_shows_the_last_feed_load(self):
        with _with_generators(popularity=_candidates("load", [0.9, 0.8, 0.7])):
            load = _load()
        assert load.json()["served_from"] == "generated"

        with _with_generators(popularity=_candidates("other", [0.9])) as gens:
            preview = _preview(limit=2)

        assert preview.status_code == 200, preview.text
        data = preview.json()
        assert data["served_from"] == "last_load"
        assert _uris(preview) == _uris(load)[:2]
        assert data["request_id"] != load.json()["request_id"]
        assert data["items"][0]["generators"] == load.json()["items"][0]["generators"]
        gens["popularity"].generate.assert_not_awaited()
        # Pageable like any session.
        page2 = _post(_cursor_body(data["cursor"], limit=5))
        assert page2.status_code == 200, page2.text
        assert page2.json()["served_from"] == "last_load"
        assert _uris(page2) == _uris(load)[2:]

    def test_saved_preview_is_served_to_the_next_load_with_its_settings(self):
        with _with_generators(popularity=_candidates("load", [0.9])):
            _load()
        with _with_generators(popularity=_candidates("pv", [0.9, 0.8, 0.7])):
            preview = _preview(author_penalty=0.2, limit=3)
        assert preview.json()["served_from"] == "generated"

        with _with_generators(popularity=_candidates("fresh", [0.9])) as gens:
            load = _load(author_penalty=0.2, limit=2)

        assert load.status_code == 200, load.text
        assert load.json()["served_from"] == "preview"
        assert load.json()["request_id"] == preview.json()["request_id"]
        assert _uris(load) == _uris(preview)[:2]
        gens["popularity"].generate.assert_not_awaited()
        page2 = _post(_cursor_body(load.json()["cursor"], limit=5))
        assert page2.json()["served_from"] == "preview"
        assert _uris(page2) == _uris(preview)[2:]

        # Served once; the load after that generates.
        with _with_generators(popularity=_candidates("fresh", [0.9])):
            again = _load(author_penalty=0.2)
        assert again.json()["served_from"] == "generated"

    def test_only_the_most_recent_preview_is_kept(self):
        with _with_generators(popularity=_candidates("a", [0.9])):
            _preview(author_penalty=0.2)
        with _with_generators(popularity=_candidates("b", [0.9])):
            _preview(author_penalty=0.9)
        with _with_generators(popularity=_candidates("fresh", [0.9])):
            load = _load(author_penalty=0.2)
        assert load.json()["served_from"] == "generated"
        assert _uris(load) == ["at://fresh/0"]

    def test_saving_different_settings_drops_the_preview(self, stored_slates):
        with _with_generators(popularity=_candidates("pv", [0.9])):
            _preview(author_penalty=0.2)
        with _with_generators(popularity=_candidates("fresh", [0.9])):
            load = _load(author_penalty=0.5)
        assert load.json()["served_from"] == "generated"
        assert not any(k[3] == "preview" for k in stored_slates.store)

    def test_returning_to_unchanged_settings_stages_nothing(self):
        with _with_generators(popularity=_candidates("load", [0.9])):
            _load()
        with _with_generators(popularity=_candidates("pv", [0.9])):
            _preview(author_penalty=0.2)  # try something
            back = _preview()  # back to the original settings
        assert back.json()["served_from"] == "last_load"

        # Leaving settings unchanged: the next load generates as usual.
        with _with_generators(popularity=_candidates("fresh", [0.9])):
            load = _load()
        assert load.json()["served_from"] == "generated"
        assert _uris(load) == ["at://fresh/0"]

    def test_an_empty_feed_load_replaces_the_last_load(self):
        """Review on #562: a nonempty load, then an empty one, then a preview of the
        same settings must show the empty feed, not the older nonempty slate."""
        with _with_generators(popularity=_candidates("load", [0.9, 0.8])):
            assert _uris(_load()) == ["at://load/0", "at://load/1"]
        with _with_generators(popularity=[]):
            assert _uris(_load()) == []

        with _with_generators(popularity=_candidates("pv", [0.9])) as gens:
            preview = _preview()

        assert preview.status_code == 200, preview.text
        assert preview.json()["served_from"] == "last_load"
        assert _uris(preview) == []
        assert preview.json()["cursor"] is None
        gens["popularity"].generate.assert_not_awaited()

    def test_feed_loads_become_the_last_load(self, stored_slates):
        with _with_generators(popularity=_candidates("pv", [0.9])):
            preview = _preview(author_penalty=0.2)
        with _with_generators(popularity=[]):
            _load(author_penalty=0.2)  # served the preview
        last = stored_slates.store[(USER_DID, "test-key-id", FEED_NAME, "last_load")]
        assert last.request_id == preview.json()["request_id"]
        assert last.slate.items == _uris(preview)

    def test_preview_has_no_side_effects_on_history(self, discarded):
        with (
            _with_generators(popularity=_candidates("pv", [0.9, 0.1])) as gens,
            patch(
                "app.routers.xrpc.get_recent_seen_uris",
                new_callable=AsyncMock,
                return_value=["at://seen/1"],
            ),
            patch(
                "app.routers.xrpc.get_recent_discarded_uris",
                new_callable=AsyncMock,
                return_value=["at://discarded/1"],
            ),
        ):
            resp = _preview(
                rankers=[{"name": "candidate_score", "weight": 1.0}], min_rank_score=0.5
            )

        assert resp.status_code == 200, resp.text
        assert _uris(resp) == ["at://pv/0"]
        # Seen posts stay eligible; earlier low-score discards stay excluded.
        assert gens["popularity"].generate.await_args.kwargs["exclude_uris"] == [
            "at://discarded/1"
        ]
        discarded.assert_not_called()

    def test_empty_preview_is_not_handed_to_the_feed(self, stored_slates):
        with _with_generators(popularity=_candidates("pv", [0.9])):
            _preview(author_penalty=0.2)
        with _with_generators(popularity=[]):
            empty = _preview(author_penalty=0.2)
        assert empty.json()["items"] == []
        assert not any(k[3] == "preview" for k in stored_slates.store)

    def test_claim_failure_falls_back_to_generating(self, stored_slates):
        stored_slates.claim.side_effect = RuntimeError("firestore down")
        with _with_generators(popularity=_candidates("fresh", [0.5])):
            resp = _load()
        assert resp.status_code == 200, resp.text
        assert resp.json()["served_from"] == "generated"

    def test_preview_traffic_metrics_and_analytics(self):
        from opentelemetry.sdk.metrics.export import InMemoryMetricReader

        with _with_generators(popularity=_candidates("pv", [0.9])):
            _preview(author_penalty=0.2)
        reader = InMemoryMetricReader()
        set_metric_collector(MetricCollector._from_reader(reader, service_name="t", env="test"))
        posthog = MagicMock()
        try:
            with (
                _with_generators(popularity=_candidates("pv", [0.9])),
                patch("app.routers.slate.get_posthog_client", return_value=posthog),
            ):
                _preview(author_penalty=0.9)
                _load(author_penalty=0.9)
            metrics_data = reader.get_metrics_data()
            assert metrics_data is not None
            points = {
                (metric.name, point.attributes.get("traffic")): point
                for rm in metrics_data.resource_metrics
                for sm in rm.scope_metrics
                for metric in sm.metrics
                for point in metric.data.data_points
                if point.attributes is not None
            }
        finally:
            set_metric_collector(None)

        assert ("feed.render.success_count", "preview") in points
        assert ("feed.render.success_count", "real") in points
        claim = points[("feed.slate_preview.claim_count", "real")]
        assert claim.attributes is not None
        assert claim.attributes["outcome"] == "served"
        events = [c.kwargs["properties"] for c in posthog.capture.call_args_list]
        assert [(e["preview"], e["served_from"]) for e in events] == [
            (True, "generated"),
            (False, "preview"),
        ]


# ---------------------------------------------------------------------------
# Authentication: the real key lookup and scope check
# ---------------------------------------------------------------------------


class TestAuth:
    """Through the real _authenticate and scope check, with only the key store faked."""

    @pytest.fixture(autouse=True)
    def real_auth(self, monkeypatch):
        from ..documents import ApiKeyDocument
        from ..lib.api_keys import generate_key

        app.dependency_overrides.pop(require_user_config_scope, None)
        key_id, raw_key, key_hash = generate_key()
        doc = ApiKeyDocument(key_id=key_id, key_hash=key_hash, email="partner@example.com")
        monkeypatch.setattr("app.lib.api_keys.get_api_key_doc", AsyncMock(return_value=doc))
        # authenticate_api_key also records usage on the key document.
        app.state.firestore = MagicMock()
        app.state.firestore.collection.return_value.document.return_value = AsyncMock()
        return SimpleNamespace(doc=doc, raw_key=raw_key)

    def _post_with(self, raw_key: str | None):
        headers = {"X-API-Key": raw_key} if raw_key is not None else {}
        return client.post("/slate/generate", json=_body(), headers=headers)

    def test_missing_key_is_401(self):
        assert self._post_with(None).status_code == 401

    @pytest.mark.parametrize("with_key, status", [(False, 401), (True, 403)])
    def test_da_load_test_still_requires_user_config_key(
        self, monkeypatch, real_auth, with_key, status
    ):
        monkeypatch.setenv("GE_LOAD_TEST_SECRET", "test-secret")
        headers = {"X-Load-Test-Secret": "test-secret", "X-Load-Test-DID": USER_DID}
        if with_key:
            headers["X-API-Key"] = real_auth.raw_key
        response = client.post(
            "/slate/generate", json=_body(feed_name="beu-diverse-approval"), headers=headers
        )
        assert response.status_code == status

    @pytest.mark.parametrize("is_admin", [False, True])
    @pytest.mark.parametrize("extra_scopes", [[], ["other-scope"]])
    def test_default_scope_is_not_enough(self, real_auth, is_admin, extra_scopes):
        real_auth.doc.is_admin = is_admin
        real_auth.doc.scopes.extend(extra_scopes)

        resp = self._post_with(real_auth.raw_key)

        assert resp.status_code == 403
        assert resp.json() == {"detail": "API key missing required scope: user-config"}

    def test_user_config_scope_is_accepted(self, real_auth):
        real_auth.doc.scopes.append("user-config")
        gen_patch, lookup_patch, _ = _fake_generators(popularity=_candidates("pop", [0.5]))
        with gen_patch, lookup_patch:
            resp = self._post_with(real_auth.raw_key)

        assert resp.status_code == 200, resp.text
        assert _uris(resp) == ["at://pop/0"]


# ---------------------------------------------------------------------------
# Interactions
# ---------------------------------------------------------------------------


SEEN = "app.bsky.feed.defs#interactionSeen"


class TestInteractions:
    @pytest.fixture(autouse=True)
    def api_key(self, monkeypatch):
        """A real key checked by the real scope dependency, granted user-config."""
        app.dependency_overrides.pop(require_user_config_scope, None)
        key_id, full_key, key_hash = generate_key()
        doc = ApiKeyDocument(
            key_id=key_id, key_hash=key_hash, email="partner@example.com", scopes=["user-config"]
        )
        monkeypatch.setattr("app.lib.api_keys.get_api_key_doc", AsyncMock(return_value=doc))
        # authenticate_api_key bumps usage counters through a sync collection chain.
        db = MagicMock()
        db.collection.return_value.document.return_value = AsyncMock()
        app.state.firestore = db
        self.key_doc = doc
        self.headers = {"X-API-Key": full_key}

    def _post(self, interactions: list[dict], headers: dict | None = None):
        return client.post(
            "/slate/interactions",
            json={"interactions": interactions},
            headers=self.headers if headers is None else headers,
        )

    def test_counts_accepted_and_dropped_and_records_in_background(self):
        with patch("app.routers.slate.decode_feed_context") as decode:
            decode.side_effect = lambda token: SimpleNamespace(lt=False) if token == "good" else None
            with patch("app.routers.slate._record_interactions", new_callable=AsyncMock) as rec:
                resp = self._post([
                    {"item": "at://p/1", "event": SEEN, "feedContext": "good"},
                    {"item": "at://p/2", "event": SEEN, "feedContext": "forged"},
                    {"item": "at://p/3", "event": SEEN},
                ])

        assert resp.status_code == 200
        assert resp.json() == {"accepted": 1, "dropped": 2}
        rec.assert_called_once()
        assert [ix.item for ix in rec.call_args[0][1]] == ["at://p/1", "at://p/2", "at://p/3"]

    def test_request_less_uses_shared_history_recorder(self):
        from ..lib.feed_context import FeedContextPayload, encode_feed_context

        token = encode_feed_context(FeedContextPayload(
            did=USER_DID, feed=FEED_NAME, rid="feedback-request", iat=1730000000,
        ))
        service = MagicMock(record=AsyncMock())
        with (
            patch("app.routers.xrpc.get_request_less_history_service", return_value=service),
            patch("app.routers.xrpc.record_interactions", new_callable=AsyncMock) as raw,
            patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=None),
        ):
            resp = self._post([{
                "item": "at://post/less", "event": "requestLess", "feedContext": token,
            }])

        assert resp.json() == {"accepted": 1, "dropped": 0}
        raw.assert_awaited_once()
        assert raw.await_args is not None
        service.record.assert_awaited_once_with(
            USER_DID, {"at://post/less": raw.await_args.args[1][0].created_at}
        )

    def test_load_test_interactions_finish_before_response(self):
        with (
            patch("app.routers.slate.decode_feed_context", return_value=SimpleNamespace(lt=True)),
            patch("app.routers.slate._record_interactions", new_callable=AsyncMock) as record,
            patch("app.routers.slate._spawn_background") as spawn,
        ):
            response = self._post([{"item": "at://p/1", "event": SEEN, "feedContext": "test"}])
        assert response.json() == {"accepted": 1, "dropped": 0}
        record.assert_awaited_once()
        spawn.assert_not_called()

    def test_seen_slate_items_are_excluded_from_later_slates(self):
        gen_patch, lookup_patch, _ = _fake_generators(popularity=_candidates("pop", [0.9, 0.5]))
        with gen_patch, lookup_patch:
            items = client.post("/slate/generate", json=_body(), headers=self.headers)
        assert items.status_code == 200, items.text
        feed_context = items.json()["items"][0]["feed_context"]

        with (
            patch("app.routers.xrpc.record_interactions", new_callable=AsyncMock),
            patch("app.routers.xrpc.record_user_post_seen", new_callable=AsyncMock),
            patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=None),
            patch("app.routers.xrpc.get_posthog_client", return_value=MagicMock()),
            patch("app.routers.xrpc.record_seen_posts", new_callable=AsyncMock) as seen,
        ):
            resp = self._post([{"item": "at://pop/0", "event": SEEN, "feedContext": feed_context}])

        assert resp.json() == {"accepted": 1, "dropped": 0}
        seen.assert_awaited_once_with(
            app.state.firestore, USER_DID, ["at://pop/0"], load_test=False
        )

    def test_da_load_test_external_candidates_and_interactions_stay_tagged(self, monkeypatch):
        monkeypatch.setenv("GE_LOAD_TEST_SECRET", "test-secret")
        headers = {
            **self.headers,
            "X-Load-Test-Secret": "test-secret",
            "X-Load-Test-DID": USER_DID,
        }
        app.state.es.search.return_value = {
            "hits": {
                "hits": [
                    {"_source": {"at_uri": uri, "author_did": "did:plc:author"}}
                    for uri in ("at://ext/b", "at://ext/a")
                ]
            }
        }
        response = client.post(
            "/slate/generate",
            json=_body(
                feed_name="beu-diverse-approval",
                limit=1,
                generators=[{"name": "external", "weight": 1.0}],
                external_candidates=[
                    {"at_uri": "at://ext/a", "score": 0.9},
                    {"at_uri": "at://ext/b", "score": 0.8},
                ],
            ),
            headers=headers,
        )
        assert response.status_code == 200, response.text
        assert _uris(response) == ["at://ext/a"]
        item = response.json()["items"][0]
        assert [generator["name"] for generator in item["generators"]] == ["external"]
        assert item["rank_score"] is None
        assert item["diversification"] is None

        with (
            patch("app.routers.xrpc.record_interactions", new_callable=AsyncMock),
            patch("app.routers.xrpc.record_user_post_seen", new_callable=AsyncMock),
            patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=None),
            patch("app.routers.xrpc.get_posthog_client", return_value=MagicMock()) as posthog,
            patch("app.routers.xrpc.record_seen_posts", new_callable=AsyncMock) as seen,
        ):
            interaction = self._post([
                {"item": item["at_uri"], "event": SEEN, "feedContext": item["feed_context"]}
            ])

        assert interaction.json() == {"accepted": 1, "dropped": 0}
        seen.assert_awaited_once_with(
            app.state.firestore, USER_DID, ["at://ext/a"], load_test=True
        )
        posthog.return_value.capture.assert_not_called()

        next_page = client.post(
            "/slate/generate",
            json=_cursor_body(response.json()["cursor"], feed_name="beu-diverse-approval"),
            headers=headers,
        )
        assert next_page.status_code == 200, next_page.text
        assert _uris(next_page) == ["at://ext/b"]
        app.state.es.search.assert_awaited_once()

    def test_requires_api_key(self):
        assert self._post([], headers={}).status_code == 401

    def test_requires_user_config_scope(self):
        self.key_doc.scopes.remove("user-config")
        resp = self._post([])
        assert resp.status_code == 403
        assert resp.json() == {"detail": "API key missing required scope: user-config"}


class TestReadsOverlapThePreviewClaim:
    """A feed load reads exclusions and the debug flag while the preview claim runs."""

    def test_exclusions_are_requested_before_the_claim_returns(self, stored_slates):
        started_before_claim_returned = []

        async def claim(*args, **kwargs):
            # Give the load's other reads a chance to start, as a Firestore
            # transaction's round trips would.
            for _ in range(3):
                await asyncio.sleep(0)
            started_before_claim_returned.append(seen.await_count > 0)
            return None, "none"

        gen_patch, lookup_patch, _ = _fake_generators(popularity=_candidates("pop", [0.9, 0.5]))
        with (
            gen_patch,
            lookup_patch,
            patch("app.routers.slate.claim_api_preview", side_effect=claim),
            patch(
                "app.routers.xrpc.get_recent_seen_uris", new_callable=AsyncMock, return_value=[]
            ) as seen,
        ):
            response = _post(_body(limit=2))

        assert response.status_code == 200, response.text
        assert started_before_claim_returned == [True]

    def test_a_load_served_from_a_preview_does_not_wait_for_them(self, stored_slates):
        blocked = asyncio.Event()

        async def never_answers(*args, **kwargs):
            await blocked.wait()
            return []

        gen_patch, lookup_patch, _ = _fake_generators(popularity=_candidates("pop", [0.9, 0.5]))
        with gen_patch, lookup_patch:
            preview = _post(_body(preview=True))
            assert preview.status_code == 200, preview.text
            with patch("app.routers.xrpc.get_recent_seen_uris", side_effect=never_answers):
                load = _post(_body(limit=1))

        assert load.status_code == 200, load.text
        assert load.json()["served_from"] == "preview"


@pytest.mark.parametrize("feed_name", ["beu-main-feed", "beu-passthrough", "beu-diverse-approval"])
def test_load_test_slate_tags_tokens_and_rejects_real_cursor_access(
    monkeypatch, stored_slates, feed_name
):
    monkeypatch.setenv("GE_LOAD_TEST_SECRET", "test-secret")
    headers = {"X-Load-Test-Secret": "test-secret", "X-Load-Test-DID": USER_DID}
    for other_feed in (FEED_NAME, "beu-unknown"):
        denied = client.post("/slate/generate", json=_body(feed_name=other_feed), headers=headers)
        assert denied.status_code == 403
    assert client.post(
        "/slate/generate",
        json=_body(feed_name=feed_name),
        headers={**headers, "X-Load-Test-Secret": "wrong"},
    ).status_code == 403
    assert client.post(
        "/slate/generate", json=_body(feed_name=feed_name, preview=True), headers=headers
    ).status_code == 403

    gen_patch, lookup_patch, _ = _fake_generators(
        popularity=_candidates("pop", [1.0, 0.9, 0.8])
    )
    with gen_patch, lookup_patch:
        result = client.post("/slate/generate", json=_body(limit=1, feed_name=feed_name), headers=headers)
    assert result.status_code == 200, result.text
    initial = result.json()
    context = decode_feed_context(initial["items"][0]["feed_context"])
    assert context is not None and context.lt
    assert not stored_slates.store

    cursor = _cursor_body(initial["cursor"], feed_name=feed_name)
    assert _post(cursor).status_code == 400
    next_page = client.post("/slate/generate", json=cursor, headers=headers)
    assert next_page.status_code == 200, next_page.text
    context = decode_feed_context(next_page.json()["items"][0]["feed_context"])
    assert context is not None and context.lt
    assert client.post(
        "/slate/generate", json=_body(feed_name=feed_name), headers={**headers, "X-Load-Test-DID": "did:plc:other"}
    ).status_code == 403
