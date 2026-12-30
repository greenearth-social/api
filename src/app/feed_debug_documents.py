"""Schema of the full debug record kept for users with ``debug_feeds`` on.

Separate from ``documents`` because it stores the pipeline's own types.
Importing them pulls in the candidate generators, which ``documents`` must not
depend on: the generators' caches import it.
"""

from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, Field

from .documents import _utcnow
from .lib.candidates.base import CandidateResult
from .models import CandidateGenerateRequest, CandidatePost, RankPredictResult


class FeedDebugUserFeatures(BaseModel):
    """Inputs used to assemble a user-side representation during a feed load.

    Captured per pipeline stage that builds user features (e.g. the
    two-tower user embedding) so we can see which liked posts drove the
    result.
    """

    source: str = Field(
        ..., description="Pipeline stage that built these features, e.g. 'two_tower'"
    )
    liked_post_uris: list[str] = Field(
        default_factory=list, description="Liked-post AT URIs used as user history"
    )
    num_embeddings: int = Field(
        default=0, description="How many of the liked posts had usable embeddings"
    )


class FeedDebugScoreEntry(BaseModel):
    """A single candidate's score, keyed by AT URI."""

    at_uri: str = Field(..., description="AT URI of the post")
    score: float = Field(..., description="Score for this post")


class FeedDebugModelScoreEntry(BaseModel):
    """One rank model's contribution to the combined ranking.

    Captures the model's per-candidate blend contributions and configured
    relative weight so the pre-politics combined score can be explained.
    Contributions may be negative or exceed one; missing scores use the
    model's median. The final politics-adjusted score is captured in ``ranking``.
    """

    model_name: str = Field(..., description="Name of the rank model, e.g. 'heavy_ranker'")
    weight: float = Field(..., description="Configured relative weight for this model")
    scores: list[FeedDebugScoreEntry] = Field(
        default_factory=list,
        description="Per-candidate blend contributions, with missing scores filled "
        "from the model's median",
    )


class FeedDebugPoliticsAdjustment(BaseModel):
    """How the politics preference changed one candidate's combined score."""

    at_uri: str = Field(..., description="AT URI of the post")
    topic_score: float | None = Field(
        default=None,
        ge=0.0,
        le=1.0,
        description="News & Social Concern topic score; None when no inference was available",
    )
    score_multiplier: float = Field(
        ge=0.0,
        le=2.0,
        description="Per-post multiplier derived from the user setting and topic score",
    )
    score_before: float = Field(description="Combined score before politics adjustment")
    score_after: float = Field(description="Combined score after politics adjustment")


class FeedDebugDiversificationEntry(BaseModel):
    """Per-item diversification breakdown, in final selection order.

    Explains why an item's final position differs from its ranked order: the
    diversification penalty is split into the portion driven by same-author
    similarity vs. embedding (content) similarity to already-selected items.
    Fields are algorithm-agnostic (currently produced by MMR reranking).
    """

    at_uri: str = Field(..., description="AT URI of the post")
    relevance: float = Field(
        ..., description="Normalized relevance entering diversification (0..1)"
    )
    score: float = Field(
        ..., description="Score the item was selected on (relevance minus diversity penalties)"
    )
    author_penalty: float = Field(
        default=0.0, description="Penalty from same-author similarity to selected items"
    )
    content_penalty: float = Field(
        default=0.0, description="Penalty from embedding (content) similarity to selected items"
    )
    similarity_score: float = Field(
        default=0.0,
        description="Combined author+content similarity to already-selected items "
        "(0=no similarity; higher=less diverse; not capped at 1)",
    )
    author_penalty_setting: float = Field(default=0.7, ge=0.0, le=1.0)
    topic_penalty_setting: float = Field(default=0.7, ge=0.0, le=1.0)
    relevance_weight: float = Field(default=0.3, ge=0.0, le=1.0)
    author_penalty_weight: float = Field(default=0.35, ge=0.0, le=0.5)
    topic_penalty_weight: float = Field(default=0.35, ge=0.0, le=0.5)


class FeedDebugRankNormalization(BaseModel):
    """A candidate's rank score before and after per-generator rescaling (#572)."""

    at_uri: str
    generator_name: str
    score_before: float
    score_after: float


class FeedDebugDocument(BaseModel):
    """Captured debugging information for a single feed load.

    Stored at ``users/{user_did}/feed_debug/{request_id}``.  This is a thin
    container around the real pipeline objects (``CandidateGenerateRequest``,
    ``CandidateResult``, ``RankPredictResult``, ``CandidatePost``) so it keeps
    capturing new fields as the ranking pipeline evolves.  Embeddings are
    stripped and post content is truncated before storage.

    The per-item "why this item?" view is assembled at display time by joining
    ``generator_outputs``, ``ranking``, and ``final_order`` on ``at_uri``.
    """

    request_id: str = Field(
        ..., description="Feed-cache key / feedContext id (also the document ID)"
    )
    user_did: str = Field(..., description="AT Protocol DID of the user the feed was served to")
    username: str | None = Field(default=None, description="Resolved handle of the user")
    feed_name: str = Field(..., description="Feed rkey that was loaded")
    regenerated: bool = Field(
        default=False,
        description=(
            "True when this capture came from the cursor-regeneration path rather than a fresh load"
        ),
    )

    # Inputs
    generate_request: CandidateGenerateRequest = Field(
        ..., description="The candidate-generation request used"
    )
    ranker_model: str | None = Field(default=None, description="Ranking model applied, if any")
    diversify: bool = Field(default=False, description="Whether diversification was applied")
    user_features: list[FeedDebugUserFeatures] = Field(
        default_factory=list, description="User-side feature inputs captured per stage"
    )

    # Stage outputs (reused pipeline types)
    generator_outputs: list[CandidateResult] = Field(
        default_factory=list,
        description="Raw per-generator output (embeddings stripped, content truncated)",
    )
    final_candidates: list[CandidatePost] = Field(
        default_factory=list,
        description="Deduped candidate set that entered ranking (embeddings stripped)",
    )
    ranking: RankPredictResult | None = Field(
        default=None, description="Ranker output, when a ranker ran"
    )
    model_scores: list[FeedDebugModelScoreEntry] = Field(
        default_factory=list,
        description="Per-model blend contributions and configured weight, "
        "in the order rank models ran (empty when no ranking ran)",
    )
    politics_setting: float | None = Field(
        default=None,
        ge=0.0,
        le=2.0,
        description="User politics preference applied during ranking; None for older records",
    )
    politics_adjustments: list[FeedDebugPoliticsAdjustment] = Field(
        default_factory=list,
        description="Per-candidate politics score adjustment captured during ranking",
    )
    rank_normalization: list[FeedDebugRankNormalization] = Field(
        default_factory=list,
        description="Per-generator rank-score rescaling; empty when the slate flag was off",
    )
    order_after_rank: list[str] = Field(
        default_factory=list, description="AT URIs in order after ranking, before diversification"
    )
    final_order: list[str] = Field(
        default_factory=list, description="AT URIs in final served order, after diversification"
    )
    diversification: list[FeedDebugDiversificationEntry] = Field(
        default_factory=list,
        description=(
            "Per-item diversification breakdown in final order (empty when diversify was off)"
        ),
    )
    n_retrieved: int = Field(
        default=0,
        description="Candidates retrieved by generation (post-dedup) — the denominator "
        "for the slate-cutoff share",
    )
    cutoff_uris: dict[str, list[str]] = Field(
        default_factory=dict,
        description="AT URIs removed by each slate cutoff, keyed by reason "
        "(rank_score / mmr_score / share); empty when no cutoff fired",
    )

    created_at: datetime = Field(
        default_factory=_utcnow, description="When this debug record was written"
    )
    generated_at: datetime = Field(default_factory=_utcnow, description="When the feed was served")
    expires_at: datetime = Field(..., description="UTC expiration timestamp; drives native TTL")
