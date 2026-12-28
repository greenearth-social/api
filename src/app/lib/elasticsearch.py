"""Shared Elasticsearch utilities.

Helpers for working with Elasticsearch responses that are used across
routers and candidate generators.
"""

import logging
import os
from typing import TypedDict

from elastic_transport import ObjectApiResponse
from fastapi import HTTPException

from .embeddings import MINILM_L12_EMBEDDING_FIELD
from .request_cache import get_request_cache
from .telemetry import timed
from .topic_scores import politics_score_from_source

logger = logging.getLogger(__name__)

# The number of raw likes to fetch, before hydration. This larger than USER_HISTORY_MODEL_LIMIT
# because we may lose some posts (e.g. without embeddings) during hydration. After hydration, we
# apply the (lower) USER_HISTORY_MODEL_LIMIT to the final list of posts and save those.
DEFAULT_LIKED_POSTS_LIMIT = 80

# Index alias for KNN searches — targets only the last ~1 week of posts for speed.
POSTS_KNN_INDEX = "posts_recent"

# Lean two-week corpus holding only posts at or above the two-tower like
# threshold (greenearth-social/ingex#442). Because membership *is* the
# ``like_count>=20`` predicate, that filter matches ~100% of this index instead
# of ~4.6% of posts_recent — which is the difference between Lucene searching
# the HNSW graph and abandoning it to exact-scan every matching vector.
POSTS_QUALITY_KNN_INDEX = "posts_recent_quality"


def two_tower_knn_index() -> str:
    """Return the index two-tower kNN should search.

    ``GE_TWO_TOWER_KNN_INDEX`` pins this back to ``posts_recent`` for
    environments where the quality corpus has not been backfilled yet
    (``ingest/cmd/backfill_quality_index`` in the ingex repo).
    """
    configured = os.environ.get("GE_TWO_TOWER_KNN_INDEX", "").strip()
    return configured or POSTS_QUALITY_KNN_INDEX


POST_EMBEDDING_SOURCE_FIELDS = [ "content" ]


def _has_nonblank_string(value) -> bool:
    return isinstance(value, str) and bool(value.strip())


def post_has_embedding_source(src: dict) -> bool:
    """Return whether a post has source text that can justify an embedding."""
    if _has_nonblank_string(src.get("content")):
        return True
    return False


def embedding_from_fields(hit: dict) -> list[float] | None:
    """Extract the MiniLM L12 vector from a hit's ``docvalue_fields`` result.

    We request the vector via ``docvalue_fields`` rather than ``fields``:
    on ES 9.0 (prod), ``fields`` retrieval of a ``dense_vector`` measured
    ~20% slower end-to-end and had visibly higher ES-side p50/p95, which
    matches ``dense_vector`` not getting a source-free value fetcher for
    ``fields`` until ES 9.2 — i.e. ``fields`` falls back to decompressing
    ``_source`` on this cluster, defeating the point of excluding
    embeddings from ``_source`` in the first place. ``docvalue_fields``
    always reads from doc values, never ``_source``, by definition —
    version-independent. Both populate the same ``hit["fields"]`` response
    key; ``docvalue_fields`` wraps the value in an outer list, so a single
    dense_vector value comes back as ``[[...]]``.
    """
    values = (hit.get("fields") or {}).get(MINILM_L12_EMBEDDING_FIELD)
    if not values:
        return None
    vec = values[0]
    return vec if vec else None


def unwrap_es_response(resp) -> dict:
    """Unwrap an Elasticsearch response, handling both ObjectApiResponse and dict.

    Raises ``HTTPException`` with 502 if the response type is unexpected.
    """
    if isinstance(resp, ObjectApiResponse):
        return resp.body
    elif isinstance(resp, dict):
        return resp
    else:
        logger.error("Unexpected Elasticsearch response type: %s", type(resp))
        raise HTTPException(status_code=502, detail="Invalid Elasticsearch response")


async def fetch_recent_liked_post_uris(
    es,
    user_dids: str | list[str],
    limit: int = DEFAULT_LIKED_POSTS_LIMIT,
) -> list[str]:
    """Return the AT URIs of posts the user most recently liked.

    Queries the ``likes`` index for documents where ``author_did`` matches
    *user_did*, sorted by ``created_at`` descending, and extracts the
    ``subject_uri`` field from each hit.

    When a request cache is active the result is memoized so repeat
    calls within the same request (e.g. the two-tower generator and the
    heavy ranker) share a single ES round-trip.
    """
    if isinstance(user_dids, str):
        user_dids = [user_dids]

    if not user_dids:
        return []

    async def _fetch() -> list[str]:
        async with timed(
            logger, "es_recent_likes", n_users=len(user_dids), limit=limit
        ):
            query = {
                "bool": {
                    "filter": [{"terms": {"author_did": user_dids}}],
                }
            }

            resp = await es.search(
                index="likes",
                op="likes",
                query=query,
                size=limit,
                sort=[{"created_at": "desc"}],
                _source=["subject_uri"],
                # Likes are indexed with routing=author_did (see ingex), so
                # routing on the same DIDs searches one shard per weekly index
                # instead of fanning out to every shard of every index.
                routing=",".join(user_dids),
            )

            data = unwrap_es_response(resp)
            uris: list[str] = []
            for hit in data.get("hits", {}).get("hits", []):
                uri = (hit.get("_source") or {}).get("subject_uri")
                if uri:
                    uris.append(uri)
            return uris

    cache = get_request_cache()
    if cache is None:
        return await _fetch()
    key = ("fetch_recent_liked_post_uris", tuple(sorted(user_dids)), limit)
    return await cache.get_or_compute(key, _fetch)


async def fetch_recent_liked_post_uris_and_times(
    es,
    user_dids: str | list[str],
    limit: int = DEFAULT_LIKED_POSTS_LIMIT,
) -> tuple[list[str], list[str]]:
    """Return the AT URIs of posts the user most recently liked,
    along with the timestamp of that like.

    Queries the ``likes`` index for documents where ``author_did`` matches
    *user_did*, sorted by ``created_at`` descending, and extracts the
    ``subject_uri`` and ``created_at`` field from each hit.

    Excludes posts without ``created_at`` time.

    When a request cache is active the result is memorized so repeat
    calls within the same request (e.g. the two-tower generator and the
    heavy ranker) share a single ES round-trip.
    """
    if isinstance(user_dids, str):
        user_dids = [user_dids]

    if not user_dids:
        return [], []

    async def _fetch() -> tuple[list[str], list[str]]:
        async with timed(
            logger, "es_recent_likes_and_times", n_users=len(user_dids), limit=limit
        ):
            query = {
                "bool": {
                    "filter": [
                        {"terms": {"author_did": user_dids}},
                        {"exists": {"field": "created_at"}},
                    ],
                }
            }

            resp = await es.search(
                index="likes",
                op="likes",
                query=query,
                size=limit,
                sort=[{"created_at": "desc"}],
                _source=["subject_uri", "created_at"],
                # Same routing rationale as fetch_recent_liked_post_uris.
                routing=",".join(user_dids),
            )

            data = unwrap_es_response(resp)
            uris: list[str] = []
            times: list[str] = []
            for hit in data.get("hits", {}).get("hits", []):
                uri = (hit.get("_source") or {}).get("subject_uri")
                time = (hit.get("_source") or {}).get("created_at")
                if uri and time:
                    uris.append(uri)
                    times.append(time)
            return uris, times

    cache = get_request_cache()
    if cache is None:
        return await _fetch()
    key = ("fetch_recent_liked_post_uris_and_times", tuple(sorted(user_dids)), limit)
    return await cache.get_or_compute(key, _fetch)


async def fetch_post_embeddings_and_politics_scores(
    es,
    at_uris: list[str],
    index: str = "posts",
) -> list[tuple[str, list[float], float | None]]:
    """Fetch MiniLM L12 embeddings and politics scores for a list of post AT URIs.

    Returns ``(at_uri, embedding, politics_score)`` tuples in the same order as ``at_uris``.
    Posts without embeddings or embedding source text are silently skipped.

    When a request cache is active the result is memoized so repeat
    calls within the same request share a single ES round-trip.
    """
    if not at_uris:
        return []

    async def _fetch() -> list[tuple[str, list[float], float | None]]:
        async with timed(logger, "es_post_embeddings_and_politics_scores", n_uris=len(at_uris)):
            query = {"terms": {"at_uri": at_uris}}

            resp = await es.search(
                index=index,
                op="hydrate",
                query=query,
                size=len(at_uris),
                _source=[
                    "at_uri",
                    *POST_EMBEDDING_SOURCE_FIELDS,
                    "topic_scores",
                ],
                docvalue_fields=[MINILM_L12_EMBEDDING_FIELD],
            )

            data = unwrap_es_response(resp)
            results_by_uri: dict[str, tuple[list[float], float | None]] = {}
            for hit in data.get("hits", {}).get("hits", []):
                src = hit.get("_source") or {}
                at_uri = src.get("at_uri")
                if not at_uri:
                    continue
                if not post_has_embedding_source(src):
                    continue
                vec = embedding_from_fields(hit)
                politics_score = politics_score_from_source(src)
                if vec:
                    results_by_uri[at_uri] = (vec, politics_score)

            ordered_results: list[tuple[str, list[float], float | None]] = []
            for at_uri in at_uris:
                post_data = results_by_uri.get(at_uri)
                if post_data:
                    ordered_results.append((at_uri, post_data[0], post_data[1]))
            return ordered_results

    cache = get_request_cache()
    if cache is None:
        return await _fetch()
    key = ("fetch_post_embeddings_and_politics_scores", index, tuple(at_uris))
    return await cache.get_or_compute(key, _fetch)


class AttributeScores(TypedDict, total=False):
    """The per-attribute scores of one post, under their stored field names."""

    perspective_scores: dict[str, float]
    constructive_scores: dict[str, float]
    constructive_model_id: str


async def fetch_post_attribute_scores(
    es,
    at_uris: list[str],
    index: str = "posts",
) -> dict[str, AttributeScores]:
    """Fetch the per-attribute scores stored at ingest, keyed by AT URI.

    Reads ``posts`` rather than wherever a candidate came from: the quality
    corpus does not carry the per-attribute maps, but the same post in
    ``posts`` does. Posts that are missing or have no scores are omitted.
    """
    if not at_uris:
        return {}

    async with timed(logger, "es_post_attribute_scores", n_uris=len(at_uris)):
        resp = await es.search(
            index=index,
            op="hydrate",
            query={"terms": {"at_uri": at_uris}},
            size=len(at_uris),
            _source=[
                "at_uri",
                "perspective_scores",
                "constructive_scores",
                "constructive_model_id",
            ],
        )

    scores_by_uri: dict[str, AttributeScores] = {}
    for hit in unwrap_es_response(resp).get("hits", {}).get("hits", []):
        src = hit.get("_source") or {}
        at_uri = src.get("at_uri")
        found: AttributeScores = {}
        perspective = src.get("perspective_scores")
        if isinstance(perspective, dict) and perspective:
            found["perspective_scores"] = perspective
        constructive = src.get("constructive_scores")
        if isinstance(constructive, dict) and constructive:
            found["constructive_scores"] = constructive
            if model_id := src.get("constructive_model_id"):
                found["constructive_model_id"] = model_id
        if at_uri and found:
            scores_by_uri[at_uri] = found
    return scores_by_uri


async def fetch_post_embeddings_and_metadata(
    es,
    at_uris: list[str],
    index: str = "posts",
) -> list[tuple[str, list[float], str, int]]:
    """Fetch MiniLM L12 embeddings for a list of post AT URIs, as well as their author DIDs
    and the number of likes each post has received.

    Returns ``(at_uri, embedding, author_did, like_count)`` tuples in the same order as
    ``at_uris``. Posts without embeddings or embedding source text are silently skipped.
    Posts without author DIDs are kept, with an empty string ("") author_did.
    Posts without like counts are kept, with a like_count of 0.

    When a request cache is active the result is memoized so repeat
    calls within the same request share a single ES round-trip.
    """
    if not at_uris:
        return []

    async def _fetch() -> list[tuple[str, list[float], str, int]]:
        async with timed(logger, "es_post_embeddings_and_metadata", n_uris=len(at_uris)):
            query = {"terms": {"at_uri": at_uris}}

            resp = await es.search(
                index=index,
                op="hydrate",
                query=query,
                size=len(at_uris),
                _source=[
                    "at_uri",
                    "author_did",
                    "like_count",
                    *POST_EMBEDDING_SOURCE_FIELDS,
                ],
                docvalue_fields=[MINILM_L12_EMBEDDING_FIELD],
            )

            data = unwrap_es_response(resp)
            embeddings_by_uri: dict[str, list[float]] = {}
            author_dids_by_uri: dict[str, str] = {}
            like_counts_by_uri: dict[str, int] = {}
            for hit in data.get("hits", {}).get("hits", []):
                src = hit.get("_source") or {}
                at_uri = src.get("at_uri")
                if not at_uri:
                    continue
                if not post_has_embedding_source(src):
                    continue
                vec = embedding_from_fields(hit)
                if vec:
                    embeddings_by_uri[at_uri] = vec
                author_did = src.get("author_did")
                if isinstance(author_did, str):
                    author_dids_by_uri[at_uri] = author_did
                like_count = src.get("like_count")
                if isinstance(like_count, int):
                    like_counts_by_uri[at_uri] = like_count

            ordered_embeddings: list[tuple[str, list[float], str, int]] = []
            for at_uri in at_uris:
                vec = embeddings_by_uri.get(at_uri)
                author_did = author_dids_by_uri.get(at_uri, "")
                like_count = like_counts_by_uri.get(at_uri, 0)
                if vec:
                    ordered_embeddings.append((at_uri, vec, author_did, like_count))
            return ordered_embeddings

    cache = get_request_cache()
    if cache is None:
        return await _fetch()
    key = ("fetch_post_embeddings_and_metadata", index, tuple(at_uris))
    return await cache.get_or_compute(key, _fetch)
