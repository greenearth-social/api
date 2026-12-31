"""Pydantic models for Firestore documents.

Each model represents a document type in a Firestore collection.  Models
provide validation on read/write and a consistent schema across the codebase.

Convention:
    - Model names end with ``Document`` (e.g. ``UserDocument``).
    - The Firestore collection name is derived by lower-casing the prefix
      and pluralising (e.g. ``UserDocument`` → ``users``).
    - ``created_at`` / ``updated_at`` are present on every document.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Literal

from pydantic import BaseModel, Field, model_validator

from .api_key_documents import ApiKeyDocument as ApiKeyDocument
from .lib.candidates.base import CandidateResult
from .models import CandidateGenerateRequest, CandidatePost, RankPredictResult


def _utcnow() -> datetime:
    return datetime.now(UTC)


class SourceWeightsDocument(BaseModel):
    """Atomic relative weights for the configurable GreenEarth sources."""

    model_config = {"extra": "forbid"}

    following: float = Field(ge=0.0, le=1.0)
    # Defaults to zero so three-source documents written before Network Likes
    # remain readable without a bulk Firestore migration.
    network_likes: float = Field(default=0.0, ge=0.0, le=1.0)
    authors_topics: float = Field(ge=0.0, le=1.0)
    popular: float = Field(ge=0.0, le=1.0)
    # Same reason: documents written before the prompt feature have no llm key.
    llm: float = Field(default=0.0, ge=0.0, le=1.0)

    @model_validator(mode="after")
    def weights_sum_to_one(self) -> SourceWeightsDocument:
        total = self.following + self.network_likes + self.authors_topics + self.popular + self.llm
        if abs(total - 1.0) > 1e-6:
            raise ValueError("source weights must sum to 1.0")
        return self


class FeedPreferencesDocument(BaseModel):
    """Sparse preference values for one configured feed."""

    model_config = {"extra": "forbid"}

    source_weights: SourceWeightsDocument | None = None
    # Read-only migration fallback. New preference responses and patches expose
    # source_weights instead, but existing Firestore documents may still carry
    # a social-radius preset.
    social_radius: int | None = Field(default=None, ge=0, le=4)
    freshness: int | None = Field(default=None, ge=0, le=5)
    politics: float | None = Field(default=None, ge=0.0, le=2.0)
    purpose: float | None = Field(default=None, ge=0.0, le=1.0)
    author_penalty: float | None = Field(default=None, ge=0.0, le=1.0)
    topic_penalty: float | None = Field(default=None, ge=0.0, le=1.0)
    # No longer a control (always on for the feed, see feeds.NORMALIZE_RANK_BY_GENERATOR).
    # Kept so documents saved while it was a team-only toggle still load.
    normalize_rank_by_generator: bool | None = None
    # Preset key last picked in Settings, stored as sent. Not a control: it never
    # affects generation, and responses report it only while the saved controls
    # still match that preset's current definition (see feed_presets).
    preset: str | None = None


class LlmPromptStateDocument(BaseModel):
    """Explicit activation state; an absent state keeps legacy newest-vector behavior."""

    active_prompt_key: str | None = None
    revision: int = Field(default=0, ge=0)


class UserDocument(BaseModel):
    """A registered feed user.

    The document ID in Firestore is the user's DID (``user_did``).
    """

    user_did: str = Field(..., description="AT Protocol DID of the user (also the document ID)")
    llm_prompt_state: LlmPromptStateDocument | None = None
    username: str | None = Field(
        default=None,
        description="AT Protocol handle (e.g. foobar.bsky.app)",
    )
    created_at: datetime = Field(
        default_factory=_utcnow, description="When the user was first seen"
    )
    updated_at: datetime = Field(
        default_factory=_utcnow, description="Last time the document was modified"
    )
    last_seen_at: datetime = Field(
        default_factory=_utcnow, description="Most recent feed request from this user"
    )
    debug_feeds: bool = Field(
        default=False,
        description="When True, feed loads for this user capture pipeline debugging "
        "information into the feed_debug subcollection (has a perf cost).",
    )
    social_radius: int = Field(
        default=3,
        ge=0,
        le=4,
        description="Social radius preference: 0=friends only, 3=balanced, 4=everyone.  "
        "Used to override the generator weights in your-feed.",
    )
    freshness: int = Field(
        default=5,
        ge=0,
        le=5,
        description="Freshness preference: 0=6h, 1=12h, 2=24h, 3=48h, 4=72h, 5=7d.  "
        "Used to filter posts by age.",
    )
    # Default only for absent values; explicitly saved preferences remain intact.
    # Keep aligned with feed_preferences.CONTROL_DEFAULTS for requests without a user.
    politics: float = Field(
        default=0.5,
        ge=0.0,
        le=2.0,
        description="Politics multiplier: 0.0-2.0.  Applied to political content scores.",
    )
    purpose: float = Field(
        default=0.5,
        ge=0.0,
        le=1.0,
        description="Purpose preference: 0=engaging, 0.5=balanced, 1=constructive.  "
        "Used to weight engaging vs constructive content.",
    )
    feed_preferences: dict[str, FeedPreferencesDocument] = Field(
        default_factory=dict,
        description="Per-feed control values keyed by canonical feed name.",
    )
    survey_post_last_seen_at: datetime | None = Field(
        default=None,
        description="When the user last received an interactionSeen event for the survey post. "
        "Used to enforce the once-per-week throttle.",
    )
    precompute_artifacts: bool = Field(
        default=False,
        description="Whether expensive per-user artifacts should be precomputed. Set after "
        "the first real interactionSeen event; cleared when the account is gone (see "
        "account_gone_at) and set again by its next live PostSeen.",
    )
    account_gone_at: datetime | None = Field(
        default=None,
        description="When the followed-users refresh job found the Bluesky account deleted, "
        "deactivated or taken down.  A tombstone: precompute_artifacts is cleared so no "
        "work is done for the account, while its settings are kept.  Cleared by a live "
        "PostSeen after this time, which marks the account as reactivated.",
    )
    presumed_pinned: bool = Field(
        default=False,
        description="Whether repeat PostSeen activity indicates the user has probably pinned "
        "the feed. This flag is monotonic until an explicit churn policy is introduced.",
    )
    post_seen_days_utc: list[str] = Field(
        default_factory=list,
        description="Distinct UTC calendar dates with PostSeen activity in the trailing "
        "seven-day window, formatted as YYYY-MM-DD.",
    )
    last_post_seen_at: datetime | None = Field(
        default=None,
        description="Most recent UTC server receipt time recorded for PostSeen classification.",
    )
    settings_visited_at: datetime | None = Field(
        default=None,
        description="First time the authenticated user opened the Settings experience.",
    )
    created_by_load_test: bool = Field(
        default=False,
        description="True when this document was created by a load-test session and no real "
        "request has been seen since. Such users are synthetic and are deletable by "
        "scripts/load_test/cleanup.py; a later real request clears this flag "
        "(the user 'becomes ours' and their data is preserved).",
    )


class FeedCacheDocument(BaseModel):
    """Cached feed result set used by cursor pagination.

    The document ID is an opaque cache key generated per feed request.
    """

    items: list[str] = Field(default_factory=list, description="Cached AT URI list")
    expires_at: datetime = Field(..., description="UTC expiration timestamp for this cache entry")
    items_meta: list[PipelineItemMeta] = Field(default_factory=list)
    generator_diagnostics: list[GeneratorDiagnostic] = Field(default_factory=list)
    user_did: str | None = None
    feed_name: str | None = None
    generated_at: datetime | None = None
    api_release_sha: str | None = None
    mode: Literal["served", "preview", "accepted", "api"] = Field(
        default="served",
        description="Whether this cache entry is served, hypothetical, accepted for serving, "
        "or a slate API session (POST /slate/generate).",
    )
    api_key_id: str | None = Field(
        default=None,
        description="key_id of the API key that created a slate API session. A cursor is "
        "only honoured for the key that created it.",
    )
    served_from: Literal["generated", "last_load", "preview"] | None = Field(
        default=None,
        description="Slate API sessions: whether the slate was generated for this request, "
        "is the user's last feed load re-shown as a preview, or is a preview handed to the "
        "feed load after the user saved their settings.",
    )
    preference_patch: FeedPreferencesDocument | None = Field(
        default=None,
        description="Sparse draft used to generate a settings preview.",
    )
    effective_preferences: FeedPreferencesDocument | None = Field(
        default=None,
        description="Fully resolved settings used to generate a settings preview.",
    )
    preference_fingerprint: str | None = Field(
        default=None,
        description="Deterministic fingerprint of the effective generation preferences.",
    )
    preview_path: Literal["full", "rerank"] = Field(
        default="full",
        description="Settings previews: whether the whole pipeline made the slate or the last "
        "full preview's stored candidates were re-ranked.",
    )
    prefetch_started_at: datetime | None = Field(
        default=None,
        description="Lease on generating this session's next batch ahead of the reader; "
        "cleared when the batch is appended or the attempt ends.",
    )
    pending_discards: list[str] = Field(
        default_factory=list,
        description="Low-score URIs from a prefetched batch, recorded as discarded only once "
        "that batch is served (from item pending_discards_from on).",
    )
    pending_discards_from: int | None = Field(
        default=None,
        description="Offset of the first item of the prefetched batch pending_discards came from.",
    )
    load_test: bool = Field(
        default=False,
        description="True when this cache entry was created by a load-test session. The cache "
        "collection is keyed by request_id (not user), so this tag is how "
        "scripts/load_test/cleanup.py finds and removes test-created entries.",
    )


class StoredSlateDocument(BaseModel):
    """A slate API slate kept beyond its paging session.

    Stored at ``users/{doc}/slate_api_slates/{key_id}:{feed_name}:{kind}``, where
    ``kind`` is ``last_load`` (the user's last feed load, re-shown when a preview
    has the same settings) or ``preview`` (the most recent preview, handed to the
    next feed load with the same settings).
    """

    request_id: str
    settings_fingerprint: str
    slate: FeedCacheDocument
    stored_at: datetime
    claimed_at: datetime | None = Field(
        default=None,
        description="Preview only: when a feed load claimed it. Parallel requests within a "
        "short grace period share the claim; a later load consumes the preview.",
    )


class AcceptedFeedSlateDocument(BaseModel):
    """Durable Settings slate waiting for one Bluesky feed load."""

    request_id: str
    slate: FeedCacheDocument | None = Field(
        default=None,
        description="Complete accepted slate, retained until its first feed load.",
    )
    expires_at: datetime | None = Field(
        default=None,
        description="Legacy pending-pointer expiration; new handoffs do not expire.",
    )
    claimed_at: datetime | None = Field(
        default=None,
        description="When the first request in the accepted feed load claimed this slate.",
    )


class FollowedUsersCacheDocument(BaseModel):
    """Cached Bluesky follow list for one user.

    The document ID is the user's ``user_doc_id``.  Replaces a live
    ``app.bsky.graph.getFollows`` walk on every feed request (see issue #83).

    Two writers touch this document.  The API owns ``follows`` and
    ``follow_rkeys`` and rewrites them on refresh, from the feed request path
    or the hourly refresh job; the jetstream ingester only ever appends to
    ``pending_add_records`` and ``pending_removes`` (via ``ArrayUnion``, so it
    never reads first).  That split is what keeps the two writers from
    clobbering each other.
    """

    follows: list[str] = Field(
        default_factory=list,
        description="Followed DIDs.  Stored uncompressed: ~1000 DIDs is ~40 KB against a "
        "1 MiB document limit, and array fields index per element so the 7.5 KiB "
        "index-entry limit is never in play.",
    )
    complete: bool = Field(
        default=False,
        description="True when the walk that produced 'follows' exhausted the cursor or hit "
        "the follow cap.  False means it was truncated by an error or an expired "
        "budget, and the entry is refreshed on the next read however young it is "
        "— otherwise one Bluesky blip pins a user to a partial follow set for a "
        "whole TTL.  Defaults False so a legacy or unreadable document is "
        "refreshed rather than trusted.",
    )
    generated_at: datetime | None = Field(
        default=None, description="When 'follows' was fetched from Bluesky"
    )
    capped: bool = Field(
        default=False,
        description="True when the walk that produced 'follows' stopped at the follow cap "
        "with follows left unread.  An unfollow whose rkey is unknown to a capped "
        "entry was of a follow beyond the cap, so there is nothing to drop.",
    )
    follow_rkeys: list[str] = Field(
        default_factory=list,
        description="Follow-record keys, parallel to 'follows'.  Empty when 'follows' came "
        "from getFollows, which does not expose them (the request-path cold walk).",
    )
    pending_add_records: list[str] = Field(
        default_factory=list,
        description="Follows since the last refresh as 'rkey:did', appended by jetstream "
        "ingest.  Merged into 'follows' on read and folded in on refresh.",
    )
    pending_removes: list[str] = Field(
        default_factory=list,
        description="Record keys of follows deleted since the last refresh, appended by "
        "jetstream ingest.  A jetstream delete carries only the rkey, which "
        "'follow_rkeys' maps back to the unfollowed DID; the DID is dropped on read.",
    )
    refresh_started_at: datetime | None = Field(
        default=None, description="Refresh lease; held across instances, expires on its own"
    )
    refresh_failed_at: datetime | None = Field(
        default=None,
        description="Last failed refresh.  Imposes a short cooldown so a user whose follows "
        "cannot be fetched does not spawn a refresh task on every request.",
    )
    expires_at: datetime | None = Field(
        default=None, description="UTC expiration timestamp; drives native Firestore TTL"
    )
    api_release_sha: str | None = None


class SeenPostsDocument(BaseModel):
    """Post URIs a user has seen on a given UTC day.

    One document per user per day under the ``seen_posts`` subcollection; the
    document ID is the ``YYYY-MM-DD`` date.  ``expires_at`` anchors the native
    Firestore TTL policy so buckets self-delete ~14 days after the day they cover.
    """

    post_uris: list[str] = Field(default_factory=list, description="Seen post AT URIs for this day")
    expires_at: datetime = Field(..., description="UTC expiration timestamp; drives native TTL")


class DiscardedPostsDocument(BaseModel):
    """Post URIs cut from a user's slates for low ranker score on a given UTC day.

    One document per user per day under the ``discarded_posts`` subcollection;
    the document ID is the ``YYYY-MM-DD`` date.  These posts are excluded from
    future candidate generation (no point re-fetching and re-ranking posts we
    will never display).  ``expires_at`` anchors the native Firestore TTL policy.
    """

    post_uris: list[str] = Field(
        default_factory=list, description="Discarded post AT URIs for this day"
    )
    expires_at: datetime = Field(..., description="UTC expiration timestamp; drives native TTL")


class FeedActivityDocument(BaseModel):
    feed_name: str = Field(..., description="AT Protocol rkey of the feed (also the document ID)")
    first_seen_at: datetime = Field(
        default_factory=_utcnow, description="When the user first loaded this feed"
    )
    last_seen_at: datetime = Field(
        default_factory=_utcnow, description="Most recent time the user loaded this feed"
    )
    load_count: int = Field(
        default=0,
        description="Number of initial (no-cursor) feed loads recorded for this feed.",
    )
    last_render_at: datetime | None = Field(
        default=None,
        description=(
            "Most recent time the pipeline rendered this feed for the user outside "
            "Explore: a first page or a cursor session regenerating past its batch."
        ),
    )
    last_check_at: datetime | None = Field(
        default=None,
        description="Most recent AppView one-item check (limit=1) of this feed for the user.",
    )


class InteractionDocument(BaseModel):
    """A single user interaction reported via ``app.bsky.feed.sendInteractions``.

    Stored as an auto-ID document in the top-level ``interactions`` collection —
    one document per interaction event.  ``created_at`` is the server receive
    time and is the anchor for any future TTL/expiry policy.
    """

    user_did: str = Field(
        ..., description="AT Protocol DID of the user (from the signed feedContext)"
    )
    item_uri: str | None = Field(
        default=None, description="AT URI of the post the interaction relates to"
    )
    event: str = Field(
        ..., description="Interaction event name, e.g. 'interactionLike' (defs# prefix stripped)"
    )
    feed_name: str = Field(..., description="Feed rkey the interaction originated from")
    request_id: str = Field(
        ..., description="Request id of the feed response (also the feed-cache key)"
    )
    feed_generated_at: datetime | None = Field(
        default=None, description="When the feed response was served (from the feedContext iat)"
    )
    created_at: datetime = Field(
        default_factory=_utcnow, description="When the interaction was received"
    )
    load_test: bool = Field(
        default=False,
        description="True when the interaction came from a load-test session (carried on the "
        "signed feedContext 'lt' claim). Excluded from analytics and deletable by "
        "scripts/load_test/cleanup.py.",
    )
    heavy_ranker_score: float | None = Field(
        default=None,
        description="Raw heavy-ranker score from the feedContext 'hrs' claim, before "
        "median imputation. Missing when no actual score is known.",
    )
    author_did: str | None = Field(
        default=None,
        description="ATProto DID of the user who authored the item, if known; None when unavailable",
    )
    contains_images: bool | None = Field(
        default=None,
        description="Whether the post contains images."
    )
    contains_video: bool | None = Field(
        default=None,
        description="Whether the post contains a video."
    )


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


# ---------------------------------------------------------------------------
# Feed snapshot — lightweight pipeline metadata stored for every feed load
# ---------------------------------------------------------------------------


class DiversificationMeta(BaseModel):
    """Per-item diversification breakdown (lightweight, no content)."""

    relevance: float
    score: float
    author_penalty: float = 0.0
    content_penalty: float = 0.0
    similarity_score: float = 0.0
    author_penalty_setting: float = Field(default=0.7, ge=0.0, le=1.0)
    topic_penalty_setting: float = Field(default=0.7, ge=0.0, le=1.0)
    relevance_weight: float = Field(default=0.3, ge=0.0, le=1.0)
    author_penalty_weight: float = Field(default=0.35, ge=0.0, le=0.5)
    topic_penalty_weight: float = Field(default=0.35, ge=0.0, le=0.5)


class GeneratorMeta(BaseModel):
    """Generator contribution for a single item or the feed legend."""

    name: str
    weight: float = 1.0
    score: float | None = None


class GeneratorDiagnostic(BaseModel):
    """Snapshot-level outcome for one configured candidate generator."""

    name: str
    weight: float
    requested_count: int
    returned_count: int
    contributed_count: int = 0
    status: str = "success"
    reason: str | None = None
    mode: str = "primary"


class ModelScoreMeta(BaseModel):
    """One rank model's blend contribution for an item; may be negative or exceed one."""

    name: str
    weight: float
    score: float = Field(
        ...,
        description="Model's contribution to the item's combined score, which could include "
        "post-processing like median imputation.",
    )
    raw_score: float | None = Field(
        default=None,
        description="Actual model prediction before median imputation. None for imputed "
        "scores or older metadata without prediction provenance; score remains the "
        "effective contribution used for ranking.",
    )


class PoliticsAdjustmentMeta(BaseModel):
    """Politics setting and score adjustment recorded when an item was ranked."""

    setting: float = Field(ge=0.0, le=2.0)
    topic_score: float | None = Field(default=None, ge=0.0, le=1.0)
    score_multiplier: float = Field(ge=0.0, le=2.0)
    score_before: float
    score_after: float


class PipelineItemMeta(BaseModel):
    """Per-URI pipeline metadata — already joined so readers don't need to."""

    at_uri: str
    rank: int | None = None
    rank_score: float | None = None
    normalized_rank_score: float | None = Field(
        default=None,
        description="rank_score rescaled within its generator; set only when the slate flag was on",
    )
    after_rank_position: int | None = None
    generators: list[GeneratorMeta] = Field(default_factory=list)
    model_scores: list[ModelScoreMeta] = Field(default_factory=list)
    politics_adjustment: PoliticsAdjustmentMeta | None = Field(
        default=None,
        description="Recorded politics adjustment; absent for older or unranked items",
    )
    diversification: DiversificationMeta | None = None
    author_did: str | None = Field(default=None, description="Author DID of the post, if available")
    contains_images: bool | None = Field(default=None)
    contains_video: bool | None = Field(default=None)


class FeedSnapshotDocument(BaseModel):
    """Lightweight pipeline metadata stored for every feed load.

    Written to ``users/{user_did}/feed_snapshots/{request_id}`` in a background
    task so the transparency API can re-render any served feed
    regardless of whether ``debug_feeds`` is enabled.

    Separate from :class:`FeedDebugDocument` — that captures full
    pipeline objects (content, author info, user features) for the CLI
    debug tool and is only written for debug-flagged users.
    """

    request_id: str = Field(
        ..., description="Feed-cache key / feedContext id (also the document ID)"
    )
    items: list[str] = Field(default_factory=list, description="AT URIs in final served order")
    feed_name: str
    generated_at: datetime
    api_release_sha: str | None = None
    expires_at: datetime = Field(..., description="UTC expiration; drives native TTL")
    ranker_model: str | None = None
    diversify: bool = False
    generator_legend: list[GeneratorMeta] = Field(default_factory=list)
    generator_diagnostics: list[GeneratorDiagnostic] = Field(default_factory=list)
    items_meta: list[PipelineItemMeta] = Field(default_factory=list)
    page_offset: int = Field(
        default=0,
        description=(
            "Position in its generated batch of the first item. Pages of one batch "
            "share generated_at, and their snapshot writes run in the background, so "
            "this orders pages whose writes land out of order."
        ),
    )


class PopularityCacheDocument(BaseModel):
    """A shared pool of popularity candidates, cached for every user.

    One document per (freshness window, video_only, require_rankable) combination
    in the ``popularity_cache`` collection. The document ID encodes that combination
    (see ``lib.candidates.popularity_cache.pool_key``).

    ``payload`` holds the whole candidate pool as one opaque blob rather than
    a structured array — the candidates are only ever read as a unit, and a
    single compressed field is both smaller than the equivalent Firestore map
    array and far cheaper to write.  It is excluded from indexing via a
    ``fieldOverrides`` entry in the frontend repo's ``firestore.indexes.json``
    (Firestore rejects writes whose index entries exceed 7.5 KiB).

    ``refresh_started_at`` is the cross-instance refresh lease: an instance
    that wants to regenerate the pool stamps it inside a transaction, so only
    one of the many API instances serving a stale entry pays for the
    Elasticsearch query.  It is cleared when the refresh completes.
    """

    generated_at: datetime | None = Field(
        default=None,
        description="When the cached pool was generated; None while only a lease is held",
    )
    payload: bytes | None = Field(
        default=None, description="Serialized candidate pool (see ``payload_format``)"
    )
    payload_format: str | None = Field(
        default=None,
        description="Encoding of ``payload``. Entries in an unrecognized format are "
        "treated as a cache miss, so the format string doubles as a schema version.",
    )
    count: int = Field(default=0, description="Number of candidates in ``payload``")
    refresh_started_at: datetime | None = Field(
        default=None, description="Refresh lease timestamp; None when no refresh is in flight"
    )
    api_release_sha: str | None = Field(
        default=None, description="Git SHA of the API instance that wrote this entry"
    )


class LlmQueryVectorDocument(BaseModel):
    """Precomputed LLM query vector for a user prompt.

    Stored at ``users/{user_did}/llm_query_vectors/{prompt_key}``.
    One document per (user, prompt) pair, so a user can hold vectors for
    multiple prompts simultaneously.
    """

    prompt_key: str = Field(..., description="Prompt identifier (also the document ID)")
    user_did: str = Field(..., description="AT Protocol DID of the user")
    query_vector: list[float] = Field(..., description="Embedding vector for candidate retrieval")
    prompt: str = Field(..., description="Prompt text used to generate the vector")
    created_at: datetime = Field(
        default_factory=_utcnow, description="When the document was first written"
    )
    updated_at: datetime = Field(
        default_factory=_utcnow, description="Last time the vector was refreshed"
    )


class RedirectDocument(BaseModel):
    """A slug → URL mapping stored in the ``redirects`` collection.

    The document ID in Firestore is the slug itself (e.g. ``bsky-profile``).
    """

    slug: str = Field(..., description="Short identifier (also the document ID)")
    url: str = Field(..., description="Destination https:// URL")
    description: str | None = Field(
        default=None, description="Human-readable label for this redirect"
    )
    created_at: datetime = Field(
        default_factory=_utcnow, description="When this mapping was created"
    )


# ---------------------------------------------------------------------------
# Preview pile — the ranked candidates of a settings preview's last full run
# ---------------------------------------------------------------------------


class PreviewPileCandidate(BaseModel):
    """One candidate as the rank models saw it, with their raw scores."""

    at_uri: str
    author_did: str | None = None
    generator_name: str | None = None
    generators: list[GeneratorMeta] = Field(default_factory=list)
    politics_score: float | None = None
    raw_scores: dict[str, float] = Field(
        default_factory=dict,
        description="Raw prediction per rank model that returned a score for this post",
    )
    embedding: bytes = Field(..., description="Raw float32 MiniLM L12 embedding (384-d)")


class PreviewPileDocument(BaseModel):
    """The rank input of a settings preview's last full run, for re-ranking.

    Stored at ``users/{user_doc_id(did)}/preview_piles/{feed_name}``, one
    document per user and feed, overwritten by each ranked full preview.
    Written only after a run whose rank models ordered the slate.
    ``expires_at`` is checked in code, because Firestore's TTL policy (set in
    the frontend repo) deletes expired documents later, not at once.
    """

    schema_version: int = 1
    user_did: str
    feed_name: str = Field(..., description="Feed name (also the document ID)")
    generation_key: str = Field(
        ..., description="sha256 of the generation inputs a re-rank must share"
    )
    generation_inputs: dict = Field(
        default_factory=dict, description="The inputs hashed into generation_key, for debugging"
    )
    api_release_sha: str | None = None
    generated_at: datetime
    expires_at: datetime
    n_retrieved: int = 0
    returned_models: list[str] = Field(
        default_factory=list,
        description="Rank models whose call returned, in request order; a model "
        "absent here has no raw scores in the pile",
    )
    generator_diagnostics: list[GeneratorDiagnostic] = Field(default_factory=list)
    candidates: list[PreviewPileCandidate] = Field(
        default_factory=list, description="Rank input, in generation order"
    )


class PreviewBlockStatusesDocument(BaseModel):
    """Block statuses of a preview pile's authors, reused by re-ranked previews.

    Stored at ``users/{user_doc_id(did)}/preview_block_statuses/{feed_name}``,
    apart from the pile so that reading a preview doesn't load the pile.
    Written once after a full run's pile is stored; a re-rank never writes it.
    ``expires_at`` is the pile's and is checked in code, because Firestore's TTL
    policy (set in the frontend repo) deletes expired documents later, not at
    once.
    """

    user_did: str
    feed_name: str = Field(..., description="Feed name (also the document ID)")
    expires_at: datetime
    statuses: dict[str, Literal["clear", "blocked"]] = Field(
        default_factory=dict,
        description="Status per author DID. An author whose check failed, or whose account "
        "wasn't found, is absent and must be checked live",
    )
