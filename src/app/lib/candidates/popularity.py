"""Popularity candidate generator.

Returns recent, popular posts using an Elasticsearch ``function_score``
query that combines:

* A **recency decay** (Gaussian on ``created_at``) so newer posts are
  boosted relative to older ones.
* A **like-count boost** (scripted ``log1p`` on ``like_count``) so posts
  with more likes rank higher, but the
  effect is sub-linear to avoid mega-viral posts dominating everything.

This produces a single performant query that naturally balances freshness
and engagement without needing multiple time-bucket queries.

Tuning knobs live as module-level constants and can be overridden later
via configuration.
"""

import logging

from ...models import CandidatePost, MaxAgeHours
from .base import CandidateGenerator, CandidateResult
from .popularity_cache import get_popularity_cache, pool_size
from .utils import CANDIDATE_SOURCE_FIELDS, post_filters, search_candidate_posts
from ..metrics import get_metric_collector
from ..telemetry import timed

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Tunables
# ---------------------------------------------------------------------------

# ``offset`` — posts within this window of "now" are treated as equally new.
DECAY_OFFSET = "1h"
# ``decay`` — the score at ``scale`` distance from the origin (0–1).
DECAY_FACTOR = 0.5

# Script-score parameters for like_count.
LIKE_FACTOR = 1.5
# log(1 + like_count), clamping bad negative values to avoid NaN.
LIKE_MISSING = 0


def recency_decay_scale(max_age_hours: MaxAgeHours) -> str:
    """Return a decay scale equal to one quarter of the freshness window."""
    scale_minutes = max_age_hours * 15
    if scale_minutes % 60 == 0:
        return f"{scale_minutes // 60}h"
    return f"{scale_minutes}m"


# ---------------------------------------------------------------------------
# Query helper
# ---------------------------------------------------------------------------

async def popularity_search(
    es,
    num_candidates: int,
    generator_name: str | None = None,
    video_only: bool = False,
    exclude_uris: list[str] | None = None,
    max_age_hours: MaxAgeHours = 168,
    require_rankable: bool = False,
) -> list[CandidatePost]:
    """Run a function_score query combining recency and like_count."""

    # Freshness applies to candidate post created_at. Scaling the Gaussian with
    # the hard window keeps wider presets meaningful rather than scoring their
    # oldest eligible posts effectively at zero.
    filters = post_filters(max_age_hours, video_only, require_rankable)

    # Exclusions go into the query as must_not so the size of the exclusion
    # list doesn't affect the fetch size. The previous approach — overfetching
    # num_candidates + len(exclude_uris) and filtering client-side — made
    # fetch sizes balloon to ~2000 as a user's seen-post list grew, which
    # dominated query cost (fetch phase + response payload).
    bool_query: dict = {"filter": filters}
    if exclude_uris:
        bool_query["must_not"] = [{"terms": {"at_uri": exclude_uris}}]

    query = {
        "function_score": {
            "query": {"bool": bool_query},
            "functions": [
                {
                    "gauss": {
                        "created_at": {
                            "origin": "now",
                            "scale": recency_decay_scale(max_age_hours),
                            "offset": DECAY_OFFSET,
                            "decay": DECAY_FACTOR,
                        }
                    },
                },
                {
                    "script_score": {
                        "script": {
                            "source": (
                                "double likes = params.missing; "
                                "if (!doc['like_count'].empty) { likes = doc['like_count'].value; } "
                                "likes = Math.max(likes, 0.0); "
                                "return params.factor * Math.log1p(likes);"
                            ),
                            "params": {
                                "factor": LIKE_FACTOR,
                                "missing": LIKE_MISSING,
                            },
                        },
                    },
                },
            ],
            "score_mode": "multiply",
            "boost_mode": "replace",
        }
    }

    async with timed(logger, "es_popularity", num_candidates=num_candidates):
        candidates, _ = await search_candidate_posts(
            es,
            generator_name=generator_name,
            require_rankable=require_rankable,
            index="posts_recent",
            op="popularity",
            query=query,
            size=num_candidates,
            _source=CANDIDATE_SOURCE_FIELDS,
        )

    if exclude_uris:
        # ES already excluded these; kept as a cheap safety net.
        exclude_set = set(exclude_uris)
        candidates = [c for c in candidates if c.at_uri not in exclude_set]
    return candidates[:num_candidates]


# ---------------------------------------------------------------------------
# Generator class
# ---------------------------------------------------------------------------

def take_from_pool(
    pool: list[CandidatePost], exclude_uris: list[str] | None, num_candidates: int
) -> list[CandidatePost]:
    """Take the top *num_candidates* of *pool* that aren't excluded.

    The pool is already in descending popularity order, so this is the same
    selection the Elasticsearch query would have made with the exclusions
    pushed into its ``must_not``.

    The taken candidates are copied: the pool is shared by every request in
    the process, and pipeline stages downstream of here are only safe to hand
    request-owned objects.
    """
    exclude_set = set(exclude_uris or ())
    taken: list[CandidatePost] = []
    for candidate in pool:
        if candidate.at_uri in exclude_set:
            continue
        taken.append(candidate.model_copy())
        if len(taken) == num_candidates:
            break
    return taken


def _record_direct_query(reason: str) -> None:
    """Count a render that ran the popularity query itself instead of using the pool.

    ES ``op=popularity`` queries also include the pool's background refreshes,
    which inherit the triggering request's labels, so they cannot tell the two
    apart. This counts only the inline queries a request waits for.
    """
    if mc := get_metric_collector():
        mc.record("candidates.popularity.direct_query_count", 1, reason=reason)


class PopularityCandidateGenerator(CandidateGenerator):
    """Returns recent popular posts.

    ``user_did`` is accepted for interface consistency but is not used –
    popularity candidates are the same for every user.  That is what makes the
    result cacheable: when a shared pool is available (see
    ``popularity_cache``) this generator filters it in memory instead of
    running its Elasticsearch query, which is the most expensive one on the
    feed path.  Without a cache — or when a user's exclusions have eaten
    through the whole pool — it falls back to querying directly.
    """

    @property
    def name(self) -> str:
        return "popularity"

    async def generate(
        self,
        es,
        user_did: str,
        num_candidates: int = 100,
        video_only: bool = False,
        exclude_uris: list[str] | None = None,
        max_age_hours: MaxAgeHours = 168,
        require_rankable: bool = False,
    ) -> CandidateResult:
        cache = get_popularity_cache()
        if cache is not None:
            async def fetch_pool(size: int) -> list[CandidatePost]:
                # No exclusions: the pool is shared by every user.
                return await popularity_search(
                    es, size, generator_name=self.name, video_only=video_only,
                    max_age_hours=max_age_hours, require_rankable=require_rankable,
                )

            pool = await cache.get_pool(
                video_only=video_only, max_age_hours=max_age_hours, fetch=fetch_pool,
                require_rankable=require_rankable,
            )
            if pool is not None:
                candidates = take_from_pool(pool.candidates, exclude_uris, num_candidates)
                # Filtering blank bodies can leave a ranked pool short even
                # when more eligible posts exist beyond the fetched hits.
                if len(candidates) >= num_candidates or (
                    len(pool.candidates) < pool_size() and not (require_rankable and exclude_uris)
                ):
                    return CandidateResult(generator_name=self.name, candidates=candidates)
                logger.info(
                    "Popularity pool yielded %d/%d after exclusions; querying directly",
                    len(candidates),
                    num_candidates,
                )
                _record_direct_query("exclusions")
            else:
                _record_direct_query("no_pool")
        else:
            _record_direct_query("no_cache")

        candidates = await popularity_search(
            es, num_candidates, generator_name=self.name, video_only=video_only,
            exclude_uris=exclude_uris, max_age_hours=max_age_hours,
            require_rankable=require_rankable,
        )
        return CandidateResult(generator_name=self.name, candidates=candidates)
