"""Random-posts candidate generator.

Returns random recent posts from Elasticsearch using ``random_score``.
Useful as a simple baseline generator and as a low-correlation fallback.
"""

from ...models import CandidatePost, MaxAgeHours
from .base import CandidateGenerator, CandidateResult
from .utils import CANDIDATE_SOURCE_FIELDS, post_filters, search_candidate_posts


async def random_posts_search(
    es,
    num_candidates: int,
    generator_name: str | None = None,
    video_only: bool = False,
    exclude_uris: list[str] | None = None,
    max_age_hours: MaxAgeHours = 168,
    require_rankable: bool = False,
) -> list[CandidatePost]:
    """Fetch random posts from the ``posts_recent`` index."""
    # Freshness is a strict candidate-post created_at bound. Random infill uses
    # the same bound as primary generation and cannot widen the search.
    filters = post_filters(max_age_hours, video_only, require_rankable)

    # Apply exclusions in ES so the fetch size doesn't grow with the user's history.
    bool_query: dict = {"filter": filters}
    if exclude_uris:
        bool_query["must_not"] = [{"terms": {"at_uri": exclude_uris}}]

    query = {
        "function_score": {
            "query": {"bool": bool_query},
            "random_score": {},
            "boost_mode": "replace",
        }
    }

    candidates, _ = await search_candidate_posts(
        es,
        generator_name=generator_name,
        require_rankable=require_rankable,
        index="posts_recent",
        op="random",
        query=query,
        size=num_candidates,
        _source=CANDIDATE_SOURCE_FIELDS,
    )

    if exclude_uris:
        # ES already excluded these; kept as a cheap safety net.
        exclude_set = set(exclude_uris)
        candidates = [c for c in candidates if c.at_uri not in exclude_set]
    return candidates[:num_candidates]


class RandomPostsCandidateGenerator(CandidateGenerator):
    """Returns random posts independent of the requesting user."""

    @property
    def name(self) -> str:
        return "random_posts"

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
        candidates = await random_posts_search(
            es,
            num_candidates,
            generator_name=self.name,
            video_only=video_only,
            exclude_uris=exclude_uris,
            max_age_hours=max_age_hours,
            require_rankable=require_rankable,
        )
        return CandidateResult(generator_name=self.name, candidates=candidates)
