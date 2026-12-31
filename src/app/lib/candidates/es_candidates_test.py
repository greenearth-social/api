"""Tests for shared Elasticsearch candidate helpers."""

from unittest.mock import AsyncMock

import pytest

from ..embeddings import MINILM_L12_EMBEDDING_FIELD, MINILM_L12_EMBEDDING_KEY
from .es_candidates import knn_search_posts


class FakeEs:
    """Configurable fake Elasticsearch client for unit tests."""

    def __init__(self, responses: dict | None = None):
        # Map of (index, context_key) -> response dict
        self._responses = responses or {}
        self._default = {"hits": {"hits": []}}
        self.calls: list[dict] = []

    async def search(
        self, *, index=None, query=None, knn=None, size=None, sort=None, _source=None, **kwargs
    ):
        self.calls.append({
            "index": index,
            "query": query,
            "knn": knn,
            "size": size,
            "sort": sort,
            "_source": _source,
            "docvalue_fields": kwargs.get("docvalue_fields"),
        })
        return self._responses.get(index, self._default)


class TestKnnSearchPosts:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("has_more", [True, False])
    async def test_ranked_search_widens_once_if_blank_posts_fill_top_k(self, has_more):
        def hit(uri, content):
            return {
                "_source": {"at_uri": uri, "content": content},
                "fields": {MINILM_L12_EMBEDDING_FIELD: [[0.1, 0.2]]},
            }

        # The first search fills k, but only one hit is usable. A larger k
        # must preserve that hit without counting it twice.
        hits = [hit("at://first", "body")]
        hits.extend(hit(f"at://image/{i}", " \n") for i in range(8))
        if has_more:
            hits.append(hit("at://second", "body"))
        hits.extend(hit(f"at://video/{i}", "") for i in range(50))

        async def search(*, knn, size, **kwargs):
            assert size == knn["k"] <= knn["num_candidates"]
            filters = knn["filter"]["bool"]["filter"]
            assert {"exists": {"field": MINILM_L12_EMBEDDING_FIELD}} in filters
            return {"hits": {"hits": hits[:size], "total": {"value": size}}}

        es = AsyncMock()
        es.search.side_effect = search
        posts = await knn_search_posts(
            es, [0.1, 0.2], num_candidates=2, search_field=MINILM_L12_EMBEDDING_FIELD,
            require_rankable=True,
        )

        assert es.search.await_count == 2
        assert [p.at_uri for p in posts] == (
            ["at://first", "at://second"] if has_more else ["at://first"]
        )

    @pytest.mark.asyncio
    async def test_ranked_search_skips_missing_vectors_without_retrying_exhausted_index(self):
        es = FakeEs(responses={"posts_recent": {"hits": {"hits": [
            {"_source": {"at_uri": "at://bad", "content": "missing vector"}},
            {
                "_source": {"at_uri": "at://good", "content": "text"},
                "fields": {MINILM_L12_EMBEDDING_FIELD: [[0.1, 0.2]]},
            },
        ]}}})
        posts = await knn_search_posts(
            es, [0.1, 0.2], num_candidates=2, search_field=MINILM_L12_EMBEDDING_FIELD,
            require_rankable=True,
        )
        assert [p.at_uri for p in posts] == ["at://good"]
        assert len(es.calls) == 1

    @pytest.mark.asyncio
    async def test_returns_candidates_with_scores(self):
        es = FakeEs(responses={
            "posts_recent": {
                "hits": {
                    "hits": [
                        {
                            "_score": 0.95,
                            "_source": {
                                "at_uri": "at://post/1",
                                "content": "hello",
                                "embeddings": {MINILM_L12_EMBEDDING_KEY: [0.1, 0.2]},
                            },
                        },
                    ]
                }
            }
        })
        candidates = await knn_search_posts(
            es, [0.1, 0.2], num_candidates=10, search_field=MINILM_L12_EMBEDDING_FIELD
        )
        assert len(candidates) == 1
        assert candidates[0].at_uri == "at://post/1"
        assert candidates[0].content == "hello"
        assert candidates[0].score == 0.95
        assert candidates[0].minilm_l12_embedding is not None
        assert candidates[0].generator_name is None

    @pytest.mark.asyncio
    async def test_keeps_candidates_without_embeddings_for_later_hydration(self):
        es = FakeEs(responses={
            "posts_recent": {
                "hits": {
                    "hits": [
                        {
                            "_score": 0.95,
                            "_source": {
                                "at_uri": "at://post/1",
                                "content": "hello",
                                "embeddings": {MINILM_L12_EMBEDDING_KEY: [0.1, 0.2]},
                            },
                        },
                        {
                            "_score": 0.8,
                            "_source": {
                                "at_uri": "at://post/2",
                                "content": "missing embedding",
                            },
                        },
                    ]
                }
            }
        })
        candidates = await knn_search_posts(
            es, [0.1, 0.2], num_candidates=10, search_field=MINILM_L12_EMBEDDING_FIELD
        )
        assert len(candidates) == 2
        assert candidates[0].at_uri == "at://post/1"
        assert candidates[1].at_uri == "at://post/2"
        assert candidates[1].minilm_l12_embedding is None

    @pytest.mark.asyncio
    async def test_passes_generator_name(self):
        es = FakeEs(responses={
            "posts_recent": {
                "hits": {
                    "hits": [
                        {
                            "_score": 0.8,
                            "_source": {
                                "at_uri": "at://post/1",
                                "content": "hi",
                                "embeddings": {MINILM_L12_EMBEDDING_KEY: [0.1, 0.2]},
                            },
                        },
                    ]
                }
            }
        })
        candidates = await knn_search_posts(
            es, [0.1, 0.2], num_candidates=5, search_field=MINILM_L12_EMBEDDING_FIELD,
            generator_name="two_tower"
        )
        assert candidates[0].generator_name == "two_tower"

    @pytest.mark.asyncio
    async def test_default_freshness_filter_is_inside_knn(self):
        es = FakeEs(responses={"posts_recent": {"hits": {"hits": []}}})
        await knn_search_posts(
            es, [0.1, 0.2], num_candidates=5, search_field=MINILM_L12_EMBEDDING_FIELD
        )
        knn = es.calls[0]["knn"]
        assert es.calls[0]["query"] is None
        assert {"range": {"created_at": {"gte": "now-168h"}}} in (
            knn["filter"]["bool"]["filter"]
        )

    @pytest.mark.asyncio
    async def test_video_only_true_sends_es_filter(self):
        """video_only is applied on the ES side inside knn.filter."""
        es = FakeEs(responses={"posts_recent": {"hits": {"hits": []}}})
        await knn_search_posts(
            es, [0.1, 0.2], num_candidates=5, search_field=MINILM_L12_EMBEDDING_FIELD,
            video_only=True
        )
        knn = es.calls[0]["knn"]
        assert {"term": {"contains_video": True}} in knn["filter"]["bool"]["filter"]

    @pytest.mark.asyncio
    async def test_video_only_false_keeps_only_freshness_filter(self):
        es = FakeEs(responses={"posts_recent": {"hits": {"hits": []}}})
        await knn_search_posts(
            es, [0.1, 0.2], num_candidates=5, search_field=MINILM_L12_EMBEDDING_FIELD,
            video_only=False
        )
        knn = es.calls[0]["knn"]
        assert knn["filter"]["bool"]["filter"] == [
            {"range": {"created_at": {"gte": "now-168h"}}}
        ]

    @pytest.mark.asyncio
    async def test_exclude_uris_is_an_es_filter(self):
        """exclude_uris is bitmap-friendly and stays in ES knn.filter."""
        es = FakeEs(responses={"posts_recent": {"hits": {"hits": []}}})
        await knn_search_posts(
            es, [0.1, 0.2], num_candidates=5, search_field=MINILM_L12_EMBEDDING_FIELD,
            exclude_uris=["at://a", "at://b"]
        )
        knn = es.calls[0]["knn"]
        assert {"terms": {"at_uri": ["at://a", "at://b"]}} in knn["filter"]["bool"]["must_not"]

    @pytest.mark.asyncio
    async def test_ge_post_embedding_model_uuid_is_an_es_filter(self):
        es = FakeEs(responses={"posts_recent": {"hits": {"hits": []}}})
        await knn_search_posts(
            es, [0.1, 0.2], num_candidates=5, search_field=MINILM_L12_EMBEDDING_FIELD,
            ge_post_embedding_model_uuid="model-uuid-123"
        )
        knn = es.calls[0]["knn"]
        assert (
            {"term": {"ge_post_embedding_model_uuid": "model-uuid-123"}}
            in knn["filter"]["bool"]["filter"]
        )

    @pytest.mark.asyncio
    async def test_min_like_count_is_an_es_filter(self):
        es = FakeEs(responses={"posts_recent": {"hits": {"hits": []}}})
        await knn_search_posts(
            es, [0.1, 0.2], num_candidates=5, search_field=MINILM_L12_EMBEDDING_FIELD,
            min_like_count=20
        )
        knn = es.calls[0]["knn"]
        assert {"range": {"like_count": {"gte": 20}}} in knn["filter"]["bool"]["filter"]

    @pytest.mark.asyncio
    async def test_ge_post_embedding_model_uuid_filter_combines_with_exclude_uris(self):
        es = FakeEs(responses={"posts_recent": {"hits": {"hits": []}}})
        await knn_search_posts(
            es, [0.1, 0.2], num_candidates=5, search_field=MINILM_L12_EMBEDDING_FIELD,
            exclude_uris=["at://a", "at://b"],
            ge_post_embedding_model_uuid="model-uuid-123",
        )
        knn = es.calls[0]["knn"]
        assert (
            {"term": {"ge_post_embedding_model_uuid": "model-uuid-123"}}
            in knn["filter"]["bool"]["filter"]
        )
        assert {"terms": {"at_uri": ["at://a", "at://b"]}} in knn["filter"]["bool"]["must_not"]

    @pytest.mark.asyncio
    async def test_uses_num_candidates_directly_for_k(self):
        """No overfetch: k == num_candidates since replies are gone from the index."""
        es = FakeEs(responses={"posts_recent": {"hits": {"hits": []}}})
        await knn_search_posts(
            es, [0.1, 0.2], num_candidates=10,
            search_field=MINILM_L12_EMBEDDING_FIELD
        )
        call = es.calls[0]
        assert call["size"] == 10
        assert call["knn"]["k"] == 10


@pytest.mark.asyncio
async def test_knn_requests_candidate_embeddings_as_docvalues():
    es = FakeEs()

    await knn_search_posts(
        es, [0.1, 0.2], num_candidates=10, search_field=MINILM_L12_EMBEDDING_FIELD
    )

    assert es.calls[0]["docvalue_fields"] == ["embeddings.all_MiniLM_L12_v2"]
