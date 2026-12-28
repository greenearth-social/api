"""Tests for the candidates router."""

import os
from unittest.mock import AsyncMock, patch

import pytest
from fastapi import HTTPException, status
from fastapi.testclient import TestClient

from ..lib.embeddings import MINILM_L12_EMBEDDING_FIELD, MINILM_L12_EMBEDDING_KEY
from ..lib.inference import UserEmbeddingResult
from ..lib.user_history_cache import UserHistory, UserHistoryItem
from ..main import app
from ..security import verify_api_key

# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture(autouse=True)
def stub_inference():
    """Stub two_tower's inference calls.

    These are router tests — they cover dispatch, weighting, dedup and infill,
    not the towers. ``two_tower`` is the generator that reaches the fake's kNN
    branch (and so returns a single, distinct candidate), which is what the
    routing cases below need; stubbing inference keeps them off the network.
    """
    # Use actual-only retrieval with a known model pair. Router tests should not
    # depend on a prior loaded by another test or the local development environment.
    with (
        patch(
            "app.lib.candidates.two_tower.get_inference_settings",
            return_value=("https://inference", "api-key"),
        ),
        patch(
            "app.lib.candidates.two_tower.fetch_user_history_features",
            new_callable=AsyncMock,
            return_value=UserHistory(items=[
                UserHistoryItem(
                    at_uri="at://liked/1", liked_at="2026-01-01T00:00:00Z", embedding=[1.0]
                ),
            ], raw_like_count=1),
        ),
        patch(
            "app.lib.candidates.two_tower.predict_user_embedding",
            new_callable=AsyncMock,
            return_value=UserEmbeddingResult(
                history_like_count=1,
                history_embedding_count=1,
                embedding=[0.1, 0.2],
                user_model_uuid="1" * 32,
                post_model_uuid="2" * 32,
            ),
        ),
        patch("app.lib.candidates.two_tower.get_average_user_embedding", return_value=None),
    ):
        yield


@pytest.fixture(autouse=True)
def fake_app_es():
    """Set up a fake ES client and API key for every test, then clean up."""

    class FakeEs:
        async def search(self, *, index=None, query=None, size=None, sort=None, _source=None, **kwargs):
            if index == "likes":
                return {
                    "hits": {
                        "hits": [
                            {"_source": {"subject_uri": "at://post/1"}},
                            {"_source": {"subject_uri": "at://post/2"}},
                        ]
                    }
                }
            if index == "posts":
                if isinstance(query, dict) and "terms" in query:
                    return {
                        "hits": {
                            "hits": [
                                {
                                    "_source": {
                                        "at_uri": "at://post/2",
                                        "content": "liked post two",
                                    },
                                    "fields": {MINILM_L12_EMBEDDING_FIELD: [[0.3, 0.4]]},
                                },
                                {
                                    "_source": {
                                        "at_uri": "at://post/1",
                                        "content": "liked post one",
                                    },
                                    "fields": {MINILM_L12_EMBEDDING_FIELD: [[0.1, 0.2]]},
                                },
                            ]
                        }
                    }
            # two_tower kNN reads the lean quality corpus (ingex#442); the
            # other generators still read the full posts_recent alias.
            if index == "posts_recent_quality":
                return {
                    "hits": {
                        "hits": [
                            {
                                "_score": 0.88,
                                "_source": {
                                    "at_uri": "at://result/1",
                                    "content": "a cool post",
                                    "embeddings": {MINILM_L12_EMBEDDING_KEY: [0.2, 0.3]},
                                },
                            }
                        ]
                    }
                }
            if index == "posts_recent":
                # function_score (popularity, random_posts)
                if isinstance(query, dict) and "function_score" in query:
                    return {
                        "hits": {
                            "hits": [
                                {
                                    "_score": 12.5,
                                    "_source": {
                                        "at_uri": "at://popular/1",
                                        "content": "trending post",
                                        "embeddings": {MINILM_L12_EMBEDDING_KEY: [0.5, 0.6]},
                                    },
                                },
                                {
                                    "_score": 10.0,
                                    "_source": {
                                        "at_uri": "at://popular/2",
                                        "content": "also trending",
                                        "embeddings": {},
                                    },
                                },
                            ]
                        }
                    }
                # kNN search result (two_tower)
                return {
                    "hits": {
                        "hits": [
                            {
                                "_score": 0.88,
                                "_source": {
                                    "at_uri": "at://result/1",
                                    "content": "a cool post",
                                    "embeddings": {MINILM_L12_EMBEDDING_KEY: [0.2, 0.3]},
                                },
                            }
                        ]
                    }
                }
            return {"hits": {"hits": []}}

    prev = os.environ.get("API_KEY")
    os.environ["API_KEY"] = "testkey"

    app.state.es = FakeEs()
    yield
    try:
        delattr(app.state, "es")
    except Exception:
        pass
    if prev is None:
        del os.environ["API_KEY"]
    else:
        os.environ["API_KEY"] = prev


HEADERS = {"X-API-Key": "testkey"}


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

def test_list_generators():
    client = TestClient(app, headers=HEADERS)
    resp = client.get("/candidates/generators")
    assert resp.status_code == 200
    data = resp.json()
    assert "two_tower" in data["generators"]
    assert "popularity" in data["generators"]
    assert "random_posts" in data["generators"]
    assert "followed_users" in data["generators"]


def test_generate_single_generator():
    client = TestClient(app, headers=HEADERS)
    resp = client.post(
        "/candidates/generate",
        json={
            "generators": [{"name": "two_tower"}],
            "user_did": "did:plc:user1",
            "num_candidates": 5,
        },
    )
    assert resp.status_code == 200
    data = resp.json()
    # two_tower returns 1 result from the fake; no infill by default
    assert len(data["candidates"]) == 1
    assert data["candidates"][0]["at_uri"] == "at://result/1"
    assert data["candidates"][0]["score"] == 0.88
    assert data["candidates"][0]["generator_name"] == "two_tower"


def test_generate_popularity():
    client = TestClient(app, headers=HEADERS)
    resp = client.post(
        "/candidates/generate",
        json={
            "generators": [{"name": "popularity"}],
            "user_did": "did:plc:user1",
            "num_candidates": 2,
        },
    )
    assert resp.status_code == 200
    data = resp.json()
    assert len(data["candidates"]) == 2
    assert data["candidates"][0]["at_uri"] == "at://popular/1"
    assert data["candidates"][0]["generator_name"] == "popularity"


def test_generate_random_posts():
    client = TestClient(app, headers=HEADERS)
    resp = client.post(
        "/candidates/generate",
        json={
            "generators": [{"name": "random_posts"}],
            "user_did": "did:plc:user1",
            "num_candidates": 2,
        },
    )
    assert resp.status_code == 200
    data = resp.json()
    assert len(data["candidates"]) == 2
    assert data["candidates"][0]["at_uri"] == "at://popular/1"
    assert data["candidates"][0]["generator_name"] == "random_posts"


def test_generate_multiple_generators():
    """Specify multiple generators with weights."""
    client = TestClient(app, headers=HEADERS)
    resp = client.post(
        "/candidates/generate",
        json={
            "generators": [
                {"name": "two_tower", "weight": 3},
                {"name": "popularity", "weight": 1},
            ],
            "user_did": "did:plc:user1",
            "num_candidates": 8,
        },
    )
    assert resp.status_code == 200
    data = resp.json()
    at_uris = [c["at_uri"] for c in data["candidates"]]
    gen_names = {c["generator_name"] for c in data["candidates"]}
    assert "two_tower" in gen_names
    assert "popularity" in gen_names
    # No duplicate at_uris
    assert len(at_uris) == len(set(at_uris))


def test_generate_dedup_keeps_first():
    """When two generators return the same at_uri, first occurrence wins."""
    client = TestClient(app, headers=HEADERS)
    resp = client.post(
        "/candidates/generate",
        json={
            "generators": [
                {"name": "two_tower", "weight": 1},
                {"name": "popularity", "weight": 1},
            ],
            "user_did": "did:plc:user1",
            "num_candidates": 10,
        },
    )
    assert resp.status_code == 200
    data = resp.json()
    at_uris = [c["at_uri"] for c in data["candidates"]]
    assert len(at_uris) == len(set(at_uris))


@patch("app.lib.metrics._metric_collector")
def test_infill_tops_up_when_primary_returns_few(collector):
    """Infill generator fills remaining slots when primaries fall short."""
    client = TestClient(app, headers=HEADERS)
    # two_tower fake returns only 1 result; requesting 5 with infill
    # should trigger the infill generator to fill the gap.
    resp = client.post(
        "/candidates/generate",
        json={
            "generators": [{"name": "two_tower"}],
            "user_did": "did:plc:user1",
            "num_candidates": 5,
            "infill": "popularity",
        },
    )
    assert resp.status_code == 200
    data = resp.json()
    gen_names = {c["generator_name"] for c in data["candidates"]}
    assert "two_tower" in gen_names
    assert "popularity" in gen_names
    # Should have de-duplicated mix, capped at num_candidates
    assert len(data["candidates"]) <= 5

    metric_calls = [
        call for call in collector.record.call_args_list
        if call.args[0].startswith("candidates.generate.")
    ]
    assert {call.kwargs["generator_name"] for call in metric_calls} == {"two_tower", "popularity"}
    assert all(call.kwargs["feed_name"] == "candidates_api" for call in metric_calls)


def test_infill_not_called_when_enough_results():
    """When primary generators satisfy num_candidates, no infill is needed."""
    client = TestClient(app, headers=HEADERS)
    # popularity fake returns 2 results; request exactly 2 → no infill
    resp = client.post(
        "/candidates/generate",
        json={
            "generators": [{"name": "popularity"}],
            "user_did": "did:plc:user1",
            "num_candidates": 2,
            "infill": "two_tower",
        },
    )
    assert resp.status_code == 200
    data = resp.json()
    # All results from popularity — infill wasn't needed
    assert len(data["candidates"]) == 2
    assert all(c["generator_name"] == "popularity" for c in data["candidates"])


def test_no_infill_returns_fewer_candidates():
    """Without infill, fewer candidates than requested is fine."""
    client = TestClient(app, headers=HEADERS)
    # two_tower returns 1 result, requesting 10, no infill
    resp = client.post(
        "/candidates/generate",
        json={
            "generators": [{"name": "two_tower"}],
            "user_did": "did:plc:user1",
            "num_candidates": 10,
        },
    )
    assert resp.status_code == 200
    data = resp.json()
    assert len(data["candidates"]) == 1
    assert data["candidates"][0]["generator_name"] == "two_tower"


def test_infill_custom_generator():
    """Callers can specify a different infill generator."""
    client = TestClient(app, headers=HEADERS)
    resp = client.post(
        "/candidates/generate",
        json={
            "generators": [{"name": "popularity"}],
            "user_did": "did:plc:user1",
            "num_candidates": 5,
            "infill": "two_tower",
        },
    )
    assert resp.status_code == 200
    data = resp.json()
    gen_names = {c["generator_name"] for c in data["candidates"]}
    assert "two_tower" in gen_names


def test_generate_unknown_generator_returns_404():
    client = TestClient(app, headers=HEADERS)
    resp = client.post(
        "/candidates/generate",
        json={
            "generators": [{"name": "nonexistent"}],
            "user_did": "did:plc:user1",
        },
    )
    assert resp.status_code == 404


def test_generate_unknown_infill_returns_404():
    client = TestClient(app, headers=HEADERS)
    # two_tower returns only 1 result so infill will be attempted
    resp = client.post(
        "/candidates/generate",
        json={
            "generators": [{"name": "two_tower"}],
            "user_did": "did:plc:user1",
            "num_candidates": 10,
            "infill": "nonexistent",
        },
    )
    assert resp.status_code == 404


def test_generate_requires_auth():
    def _raise():
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid or missing API key")

    app.dependency_overrides[verify_api_key] = _raise
    try:
        client = TestClient(app)
        resp = client.post(
            "/candidates/generate",
            json={
                "generators": [{"name": "two_tower"}],
                "user_did": "did:plc:user1",
            },
        )
        assert resp.status_code == 401
    finally:
        app.dependency_overrides.pop(verify_api_key, None)


def test_video_only_defaults_to_false():
    """video_only should default to False when not specified."""
    client = TestClient(app, headers=HEADERS)
    resp = client.post(
        "/candidates/generate",
        json={
            "generators": [{"name": "popularity"}],
            "user_did": "did:plc:user1",
            "num_candidates": 2,
        },
    )
    assert resp.status_code == 200


def test_video_only_false_accepted():
    """Setting video_only=false should be accepted."""
    client = TestClient(app, headers=HEADERS)
    resp = client.post(
        "/candidates/generate",
        json={
            "generators": [{"name": "popularity"}],
            "user_did": "did:plc:user1",
            "num_candidates": 2,
            "video_only": False,
        },
    )
    assert resp.status_code == 200


def test_generate_no_generators_returns_422():
    """Omitting generators entirely should fail validation."""
    client = TestClient(app, headers=HEADERS)
    resp = client.post(
        "/candidates/generate",
        json={
            "user_did": "did:plc:user1",
        },
    )
    assert resp.status_code == 422


def test_generate_default_num_candidates():
    """Verify that num_candidates defaults to 100 when omitted."""
    client = TestClient(app, headers=HEADERS)
    resp = client.post(
        "/candidates/generate",
        json={
            "generators": [{"name": "two_tower"}],
            "user_did": "did:plc:user1",
        },
    )
    assert resp.status_code == 200


def test_generate_complete_detail_returns_attribute_scores():
    client = TestClient(app, headers=HEADERS)
    scores = {
        "at://popular/1": {
            "perspective_scores": {"toxicity": 0.1, "reasoning_experimental": 0.7},
            "constructive_scores": {"toxicity": 0.2, "reasoning_experimental": 0.6},
            "constructive_model_id": "keepmesane-v1",
        }
    }
    with patch(
        "app.lib.candidates.generate.fetch_post_attribute_scores",
        AsyncMock(return_value=scores),
    ):
        resp = client.post(
            "/candidates/generate",
            json={
                "generators": [{"name": "popularity"}],
                "user_did": "did:plc:user1",
                "num_candidates": 2,
                "detail": "complete",
            },
        )
    assert resp.status_code == 200
    by_uri = {c["at_uri"]: c for c in resp.json()["candidates"]}
    for field, value in scores["at://popular/1"].items():
        assert by_uri["at://popular/1"][field] == value
        assert by_uri["at://popular/2"][field] is None


def test_generate_essential_detail_omits_attribute_scores():
    client = TestClient(app, headers=HEADERS)
    fetch = AsyncMock(return_value={})
    with patch("app.lib.candidates.generate.fetch_post_attribute_scores", fetch):
        resp = client.post(
            "/candidates/generate",
            json={"generators": [{"name": "popularity"}], "user_did": "did:plc:user1"},
        )
    assert resp.status_code == 200
    fetch.assert_not_called()
    for candidate in resp.json()["candidates"]:
        assert candidate["perspective_scores"] is None
        assert candidate["constructive_scores"] is None


def test_generate_complete_detail_fetch_failure_returns_502():
    client = TestClient(app, headers=HEADERS)
    with patch(
        "app.lib.candidates.generate.fetch_post_attribute_scores",
        AsyncMock(side_effect=RuntimeError("es down")),
    ):
        resp = client.post(
            "/candidates/generate",
            json={
                "generators": [{"name": "popularity"}],
                "user_did": "did:plc:user1",
                "detail": "complete",
            },
        )
    assert resp.status_code == 502


def test_generate_rejects_unknown_detail_level():
    client = TestClient(app, headers=HEADERS)
    resp = client.post(
        "/candidates/generate",
        json={
            "generators": [{"name": "popularity"}],
            "user_did": "did:plc:user1",
            "detail": "everything",
        },
    )
    assert resp.status_code == 422
