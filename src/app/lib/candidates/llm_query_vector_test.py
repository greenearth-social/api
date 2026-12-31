"""Tests for the LLM query vector candidate generator."""

from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from ...models import CandidatePost
from ..elasticsearch import POSTS_QUALITY_KNN_INDEX
from ..embeddings import MINILM_L12_EMBEDDING_FIELD
from .llm_query_vector import LlmQueryVectorCandidateGenerator, set_llm_query_vector_db

GENERATOR_NAME = "llm_query_vector"
KNN_SEARCH_POSTS = "app.lib.candidates.llm_query_vector.knn_search_posts"
GET_LATEST = "app.lib.llm_prompt_state.get_current_llm_query_vector"
DB = MagicMock()  # stands in for the Firestore AsyncClient


def _make_vector_doc(prompt_key: str, vector: list[float], updated_at: datetime):
    from ...documents import LlmQueryVectorDocument

    return LlmQueryVectorDocument(
        prompt_key=prompt_key,
        user_did="did:plc:user1",
        query_vector=vector,
        prompt="test prompt",
        updated_at=updated_at,
    )


def _latest(return_value=None):
    """Patch the Firestore read so tests never touch a real client."""
    return patch(GET_LATEST, new_callable=AsyncMock, return_value=return_value)


@pytest.fixture(autouse=True)
def reset_db():
    set_llm_query_vector_db(None)
    yield
    set_llm_query_vector_db(None)


@pytest.fixture
def generator():
    return LlmQueryVectorCandidateGenerator()


class TestLlmQueryVectorCandidateGenerator:
    def test_name(self, generator):
        assert generator.name == GENERATOR_NAME

    @pytest.mark.asyncio
    async def test_missing_db_is_a_configuration_error(self, generator):
        with patch(KNN_SEARCH_POSTS, new_callable=AsyncMock) as knn:
            with pytest.raises(RuntimeError, match="Firestore client is not configured"):
                await generator.generate(object(), "did:plc:user1")

        knn.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_returns_empty_when_no_vectors_in_firestore(self, generator):
        set_llm_query_vector_db(DB)

        with _latest(None):
            result = await generator.generate(object(), "did:plc:user1")

        assert result.generator_name == GENERATOR_NAME
        assert result.candidates == []
        assert result.status == "not_run"
        assert result.reason == "no_query_vector"

    @pytest.mark.asyncio
    async def test_firestore_read_errors_propagate(self, generator):
        set_llm_query_vector_db(DB)
        error = RuntimeError("Firestore unavailable")

        with (
            patch(GET_LATEST, new_callable=AsyncMock, side_effect=error),
            patch(KNN_SEARCH_POSTS, new_callable=AsyncMock) as knn,
        ):
            with pytest.raises(RuntimeError) as exc:
                await generator.generate(object(), "did:plc:user1")

        assert exc.value is error
        knn.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_queries_es_with_vector_using_minilm_field(self, generator):
        vector = [0.1, 0.2, 0.3]
        doc = _make_vector_doc("key1", vector, updated_at=datetime.now(UTC))
        candidates = [
            CandidatePost(
                at_uri="at://post/1",
                content="green post",
                score=0.9,
                generator_name=GENERATOR_NAME,
            )
        ]
        set_llm_query_vector_db(DB)
        es = object()

        with (
            _latest(doc),
            patch(KNN_SEARCH_POSTS, new_callable=AsyncMock, return_value=candidates) as knn,
        ):
            result = await generator.generate(
                es,
                "did:plc:user1",
                num_candidates=50,
                video_only=True,
                exclude_uris=["at://old/1"],
                max_age_hours=48,
                require_rankable=True,
            )

        knn.assert_awaited_once_with(
            es,
            vector,
            50,
            search_field=MINILM_L12_EMBEDDING_FIELD,
            generator_name=GENERATOR_NAME,
            video_only=True,
            exclude_uris=["at://old/1"],
            max_age_hours=48,
            index=POSTS_QUALITY_KNN_INDEX,
            require_rankable=True,
        )
        assert result.generator_name == GENERATOR_NAME
        assert result.candidates == candidates
        assert result.status == "success"
        assert result.reason is None

    @pytest.mark.asyncio
    async def test_reports_reason_when_no_posts_match(self, generator):
        doc = _make_vector_doc("key1", [0.1, 0.2], updated_at=datetime.now(UTC))
        set_llm_query_vector_db(DB)

        with _latest(doc), patch(KNN_SEARCH_POSTS, new_callable=AsyncMock, return_value=[]):
            result = await generator.generate(object(), "did:plc:user1")

        assert result.candidates == []
        assert result.status == "success"
        assert result.reason == "no_posts_match_query_vector"

    @pytest.mark.asyncio
    async def test_uses_vector_returned_by_firestore(self, generator):
        vector = [0.9, 0.8]
        doc = _make_vector_doc("key1", vector, updated_at=datetime(2026, 8, 1, tzinfo=UTC))
        set_llm_query_vector_db(DB)

        with _latest(doc), patch(KNN_SEARCH_POSTS, new_callable=AsyncMock, return_value=[]) as knn:
            await generator.generate(object(), "did:plc:user1")

        assert knn.await_args is not None
        assert knn.await_args.args[1] == vector

    @pytest.mark.asyncio
    async def test_passes_db_and_user_did_to_firestore(self, generator):
        set_llm_query_vector_db(DB)

        with _latest(None) as get_latest:
            await generator.generate(object(), "did:plc:specificuser")

        get_latest.assert_awaited_once_with(
            DB, "did:plc:specificuser", raise_on_missing_active=True
        )

    @pytest.mark.asyncio
    async def test_uses_default_options(self, generator):
        vector = [0.5, 0.6]
        doc = _make_vector_doc("key1", vector, updated_at=datetime.now(UTC))
        set_llm_query_vector_db(DB)

        with _latest(doc), patch(KNN_SEARCH_POSTS, new_callable=AsyncMock, return_value=[]) as knn:
            await generator.generate(object(), "did:plc:user1")

        knn.assert_awaited_once()
        call_args = knn.await_args
        assert call_args is not None
        assert call_args.args[1] == vector
        assert call_args.args[2] == 100
        assert call_args.kwargs["search_field"] == MINILM_L12_EMBEDDING_FIELD
        assert call_args.kwargs["generator_name"] == GENERATOR_NAME
        assert call_args.kwargs["video_only"] is False
        assert call_args.kwargs["exclude_uris"] is None
        assert call_args.kwargs["max_age_hours"] == 168
        assert call_args.kwargs["index"] == POSTS_QUALITY_KNN_INDEX
