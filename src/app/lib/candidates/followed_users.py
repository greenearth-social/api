"""Candidate generator for posts from followed users.

Returns the newest posts, within the requested freshness window, from users
that the requesting user follows.
"""

import logging

from ...models import CandidatePost, MaxAgeHours
from ..bsky import FollowedUsersLookupError
from ..config import fail_fast
from ..followed_users_cache import MAX_FOLLOWED_USERS, get_followed_dids_cached
from ..telemetry import timed
from .base import CandidateGenerator, CandidateResult
from .post_features_cache import remember_post_features
from .utils import (
    CANDIDATE_EMBEDDING_DOCVALUE_FIELDS,
    CANDIDATE_SOURCE_FIELDS,
    post_filters,
    search_candidate_posts,
)

logger = logging.getLogger(__name__)

__all__ = ["MAX_FOLLOWED_USERS", "FollowedUsersCandidateGenerator", "followed_users_search"]


async def followed_users_search(
    es,
    user_did: str,
    num_candidates: int,
    generator_name: str | None = None,
    video_only: bool = False,
    exclude_uris: list[str] | None = None,
    max_age_hours: MaxAgeHours = 168,
    require_rankable: bool = False,
) -> list[CandidatePost]:
    """Fetch followed-user posts from ``posts_recent`` within one strict window."""
    candidates, _ = await _followed_users_search_with_reason(
        es,
        user_did,
        num_candidates,
        generator_name=generator_name,
        video_only=video_only,
        exclude_uris=exclude_uris,
        max_age_hours=max_age_hours,
        require_rankable=require_rankable,
    )
    return candidates


async def _followed_users_search_with_reason(
    es,
    user_did: str,
    num_candidates: int,
    generator_name: str | None = None,
    video_only: bool = False,
    exclude_uris: list[str] | None = None,
    max_age_hours: MaxAgeHours = 168,
    require_rankable: bool = False,
) -> tuple[list[CandidatePost], str | None]:
    """Fetch followed posts and retain a bounded empty-result explanation."""

    try:
        async with timed(logger, "follows_lookup", user_did=user_did):
            followed_dids = await get_followed_dids_cached(user_did)
    except FollowedUsersLookupError as exc:
        logger.warning(
            "Skipping followed_users candidate generation for %s after follow lookup failed: %s",
            user_did,
            exc,
        )
        if fail_fast():
            raise
        return [], "follow_lookup_failed"

    if not followed_dids:
        return [], "no_followed_users"

    # Freshness applies to the candidate post's creation time. The query does
    # not expand beyond this bound when the requested allocation cannot be filled.
    filters = post_filters(max_age_hours, video_only, require_rankable)
    query = {
        "bool": {
            "filter": [
                *filters,
                {"terms": {"author_did": followed_dids}},
            ],
        }
    }
    # Apply exclusions in ES so the fetch size doesn't grow with the user's history.
    if exclude_uris:
        query["bool"]["must_not"] = [{"terms": {"at_uri": exclude_uris}}]

    async with timed(
        logger,
        "es_followed_users",
        n_followed=len(followed_dids),
        num_candidates=num_candidates,
    ):
        candidates, _ = await search_candidate_posts(
            es,
            generator_name=generator_name,
            require_rankable=require_rankable,
            index="posts_recent",
            op="author_scan",
            query=query,
            size=num_candidates,
            sort=[{"created_at": "desc"}],
            _source=CANDIDATE_SOURCE_FIELDS,
            # Fetching embeddings here saves the ranker's hydration lookup.
            docvalue_fields=CANDIDATE_EMBEDDING_DOCVALUE_FIELDS,
        )

    remember_post_features(candidates)
    if exclude_uris:
        # ES already excluded these; kept as a cheap safety net.
        exclude_set = set(exclude_uris)
        candidates = [candidate for candidate in candidates if candidate.at_uri not in exclude_set]
    candidates = candidates[:num_candidates]
    if candidates:
        return candidates, None
    return [], "no_recent_followed_posts"


class FollowedUsersCandidateGenerator(CandidateGenerator):
    """Returns recent posts from users that the requesting user follows."""

    @property
    def name(self) -> str:
        return "followed_users"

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
        candidates, reason = await _followed_users_search_with_reason(
            es,
            user_did,
            num_candidates,
            generator_name=self.name,
            video_only=video_only,
            exclude_uris=exclude_uris,
            max_age_hours=max_age_hours,
            require_rankable=require_rankable,
        )
        return CandidateResult(generator_name=self.name, candidates=candidates, reason=reason)
