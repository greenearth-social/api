from ...models import CandidatePost
from ..elasticsearch import (
    embedding_from_fields,
    post_has_embedding_source,
    unwrap_es_response,
)
from ..embeddings import MINILM_L12_EMBEDDING_FIELD, MINILM_L12_EMBEDDING_KEY, encode_float32_b64
from ..topic_scores import politics_score_from_source

# Fields every candidate generator should pull from ES via `_source`.
# Critically, this does NOT include the 384-dim embedding array, even
# though MMR and the heavy ranker need it downstream. A kNN search
# at k=250 with embeddings in _source returns ~1.8 MB; without them it
# returns ~50 KB. Generators that fetch the vectors directly add
# CANDIDATE_EMBEDDING_DOCVALUE_FIELDS instead (doc values, not _source);
# the rest are filled by hydrate_posts, per generator and from the
# post-features cache where possible.
CANDIDATE_SOURCE_FIELDS = [
    "at_uri",
    "author_did",
    "content",
    "contains_video",       # used for video_only filtering
    "contains_images",      # media metadata (feed debugging)
    "image_count",          # media metadata (feed debugging)
    "video_count",          # media metadata (feed debugging)
    "external_embed",       # link embed metadata (feed debugging)
    "like_count",           # used for popularity scoring
    "topic_scores",         # used for politics multiplier
    # Combined score computed at ingest (ingex), so the perspective ranker does
    # not have to call DiD on the serving path. The others say whether to trust
    # the score, or to ask for one if it is missing: see
    # lib/perspective._stored_score.
    "combined_perspective_score",
    "combined_perspective_score_metadata.model_id",
    "perspective_scored_at",
    "language",
]


# Fetch vectors with the hits when that saves a later hydration lookup.
# Keep them out of large shared pools: at ~4.5 KB per hit they dominate the payload.
CANDIDATE_EMBEDDING_DOCVALUE_FIELDS = [MINILM_L12_EMBEDDING_FIELD]


def post_filters(max_age_hours: int, video_only: bool, require_rankable: bool) -> list[dict]:
    filters: list[dict] = [{"range": {"created_at": {"gte": f"now-{max_age_hours}h"}}}]
    if video_only:
        filters.append({"term": {"contains_video": True}})
    if require_rankable:
        filters.append({"exists": {"field": MINILM_L12_EMBEDDING_FIELD}})
    return filters


async def search_candidate_posts(
    es, *, generator_name: str | None, require_rankable: bool, size: int, **kwargs
) -> tuple[list[CandidatePost], int | None]:
    """Return up to ``size`` posts in search order and the ES match count when available.

    Ranked searches use the MiniLM existence filter in ``post_filters``. A vector
    can still belong to a blank post. Check the actual body before taking the
    allocation, since the quality index stores content only in _source.
    """
    # Leave room for occasional blank bodies. If they dominate the first hits,
    # widen the search once without rerunning the generator's upstream work.
    sizes = (size + max(2, size // 10), size + max(32, size)) if require_rankable else (size,)
    fetches_vectors = MINILM_L12_EMBEDDING_FIELD in kwargs.get("docvalue_fields", [])
    posts: dict[str, CandidatePost] = {}
    total = None
    for fetch_size in sizes:
        if require_rankable and "knn" in kwargs:
            # k bounds the returned hits independently of the search size.
            knn = kwargs["knn"]
            kwargs["knn"] = {
                **knn,
                "k": fetch_size,
                "num_candidates": max(knn["num_candidates"], fetch_size),
            }
        resp = await es.search(size=fetch_size, **kwargs)
        hits = unwrap_es_response(resp).get("hits", {})
        total = (hits.get("total") or {}).get("value")
        if not require_rankable:
            return candidate_posts_from_es_response(resp, generator_name), total

        matches = hits.get("hits", [])
        for hit in matches:
            src = hit.get("_source") or {}
            uri = src.get("at_uri")
            if not uri or uri in posts or not post_has_embedding_source(src):
                continue
            post = candidate_post_from_hit(hit, generator_name)
            # Popularity and random posts hydrate the selected hits separately.
            if fetches_vectors and not post.minilm_l12_embedding:
                continue
            posts[uri] = post
            if len(posts) == size:
                return list(posts.values()), total
        # A kNN total can stop at k even if a wider search would find more.
        if len(matches) < fetch_size or ("knn" not in kwargs and total == fetch_size):
            break
    return list(posts.values()), total


def candidate_posts_from_es_response(
    resp,
    generator_name: str | None = None,
) -> list[CandidatePost]:
    data = unwrap_es_response(resp)
    return [
        candidate_post_from_hit(hit, generator_name=generator_name)
        for hit in data.get("hits", {}).get("hits", [])
    ]


def candidate_post_from_hit(
    hit: dict,
    generator_name: str | None = None,
) -> CandidatePost:
    src = hit.get("_source") or {}
    embeddings_obj = src.get("embeddings") or {}

    l12 = (
        embeddings_obj.get(MINILM_L12_EMBEDDING_KEY)
        if isinstance(embeddings_obj, dict)
        else None
    )
    if l12 is None:
        # Generators that request CANDIDATE_EMBEDDING_DOCVALUE_FIELDS get the
        # vector from doc values rather than _source (see embedding_from_fields).
        l12 = embedding_from_fields(hit)

    encoded = None
    if l12 is not None and post_has_embedding_source(src):
        try:
            encoded = encode_float32_b64(l12)
        except Exception:
            encoded = None

    external_embed = src.get("external_embed")
    external_uri = (
        external_embed.get("uri") if isinstance(external_embed, dict) else None
    )

    score_metadata = src.get("combined_perspective_score_metadata") or {}

    return CandidatePost(
        author_did=src.get("author_did"),
        at_uri=src.get("at_uri"),
        content=src.get("content"),
        minilm_l12_embedding=encoded,
        score=hit.get("_score"),
        generator_name=generator_name,
        contains_images=src.get("contains_images"),
        contains_video=src.get("contains_video"),
        image_count=src.get("image_count"),
        video_count=src.get("video_count"),
        external_uri=external_uri,
        like_count=src.get("like_count"),
        politics_score=politics_score_from_source(src),
        combined_perspective_score=src.get("combined_perspective_score"),
        combined_perspective_model_id=score_metadata.get("model_id"),
        perspective_scored_at=src.get("perspective_scored_at"),
        language=src.get("language"),
    )
