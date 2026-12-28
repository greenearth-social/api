import base64
import hashlib
import json
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

FeedControlName = Literal[
    "source_weights",
    "social_radius",
    "freshness",
    "politics",
    "purpose",
    "author_penalty",
    "topic_penalty",
]

# Settings presets: named bundles of controls, defined in feed_presets.py.
PresetKey = Literal["calmer", "people", "ideas", "balanced"]

# What a feed does when the AppView calls getFeedSkeleton with no (or an
# unverifiable) AT Protocol JWT — i.e. someone viewing the feed logged out.
#
#   "explain" — the default: serve a single post explaining that the feed
#               needs a login. Right for any personalized feed, which has
#               nothing to show without a user (see issue #384).
#   "serve"   — run the normal pipeline anonymously. For feeds whose
#               candidates don't depend on who is asking.
#   "deny"    — 401. For the private development feeds, which nobody is meant
#               to be looking at in the first place.
LoggedOutBehavior = Literal["deny", "explain", "serve"]


class FeedCursor(BaseModel):
    """Opaque pagination cursor for scrolling through feed results.

    Serialised as base64-encoded JSON in the ``cursor`` field of XRPC
    feed-skeleton responses.  The ``v`` field enables forward-compatible
    format evolution.
    """

    id: str = Field(..., description="Cache key for the stored result set")
    offset: int = Field(..., ge=0, description="Next position in the cached result list")
    v: int = Field(default=1, description="Cursor format version")

    def encode(self) -> str:
        """Serialise to a URL-safe, opaque string."""
        return base64.urlsafe_b64encode(self.model_dump_json().encode()).decode()

    @classmethod
    def decode(cls, raw: str) -> "FeedCursor":
        """Deserialise from the opaque string produced by :meth:`encode`.

        Raises ``ValueError`` on any decoding or validation failure.
        """
        try:
            payload = base64.urlsafe_b64decode(raw.encode())
            return cls.model_validate_json(payload)
        except Exception as exc:
            raise ValueError(f"Invalid cursor: {exc}") from exc


class CandidatePost(BaseModel):
    """A post returned by search or candidate generation."""

    at_uri: str | None = Field(default=None, description="The AT URI of the post (e.g. at://...)")
    content: str | None = Field(default=None, description="The post text content")
    minilm_l12_embedding: str | None = Field(
        default=None, description="Base64-encoded float32 MiniLM L12 embedding (384-d)"
    )
    score: float | None = Field(
        default=None, description="Relevance score (e.g. from ES or a model)"
    )
    generator_name: str | None = Field(
        default=None, description="Name of the candidate generator that produced this post"
    )
    author_did: str | None = Field(default=None, description="AT Protocol DID of the post author")
    author_username: str | None = Field(
        default=None,
        description="AT Protocol handle of the post author (resolved from author_did; "
        "not stored in Elasticsearch, populated lazily where needed)",
    )
    contains_images: bool | None = Field(
        default=None, description="Whether the post embeds one or more images"
    )
    contains_video: bool | None = Field(default=None, description="Whether the post embeds video")
    image_count: int | None = Field(
        default=None, description="Number of images embedded in the post"
    )
    video_count: int | None = Field(
        default=None, description="Number of videos embedded in the post"
    )
    external_uri: str | None = Field(
        default=None, description="URI of an external link embed, when present"
    )
    like_count: int | None = Field(
        default=None, description="Number of likes the post has received"
    )
    politics_score: float | None = Field(
        default=None,
        ge=0.0,
        le=1.0,
        strict=True,
        allow_inf_nan=False,
        description="News & Social Concern topic score (0-1), when present",
    )
    combined_perspective_score: float | None = Field(
        default=None,
        description="Conversational-quality score in [0, 1], precomputed at ingest from "
        "`perspective_scores` if they are complete, otherwise from `constructive_scores`. "
        "None when the post has not been scored, or was found to be unscorable. The "
        "`perspective` ranker ignores a score that is not Perspective's own unless "
        "`language` is `en`.",
    )
    combined_perspective_model_id: str | None = Field(
        default=None,
        description="Model whose attributes `combined_perspective_score` was computed from: "
        "`perspective`, or another scorer's version such as `keepmesane-v1`. None on older "
        "posts, whose scores are all Perspective's.",
    )
    language: str | None = Field(
        default=None,
        description="Language of the post text as detected at ingest (ISO 639-1), or `und` if "
        "it could not be told. Reliable for telling English from other languages, less so "
        "between similar ones. None on posts ingested before it was recorded.",
    )
    perspective_scored_at: str | None = Field(
        default=None,
        description="When ingest last submitted this post to the Perspective API. Set "
        "with no combined_perspective_score means Perspective could not fully score the "
        "post (no text, or a non-English language) and no other scorer has. Absent on "
        "posts ingested after Perspective shut down on 2026-12-31.",
    )
    perspective_scores: dict[str, float] | None = Field(
        default=None,
        description="Raw attribute scores in [0, 1] from Google's Perspective API, "
        "keyed by lower-cased attribute name (e.g. toxicity, reasoning_experimental). "
        "For non-English posts, holds only the attributes Perspective scores in other "
        "languages (toxicity, identity_attack, insult, threat); a missing key means not "
        "scored, never 0. Only returned with `detail: complete`; None otherwise, when the "
        "post has not been scored or was unscorable, and on posts ingested after "
        "Perspective shut down on 2026-12-31.",
    )
    constructive_scores: dict[str, float] | None = Field(
        default=None,
        description="Raw attribute scores in [0, 1] from the model named in "
        "`constructive_model_id`, under the same attribute names as `perspective_scores`. "
        "Covers posts in any language, but is much less reliable outside English. The two "
        "models' scores are not interchangeable. "
        "Only returned with `detail: complete`; None otherwise, and when the post has not "
        "been scored or was unscorable.",
    )
    constructive_model_id: str | None = Field(
        default=None,
        description="Model version that produced `constructive_scores`, "
        "e.g. keepmesane-v1. Returned with them.",
    )


class GeneratorSpec(BaseModel):
    """Specifies a generator and the proportion of candidates it should supply."""

    name: str = Field(..., description="Name of the candidate generator")
    weight: float = Field(
        1.0, gt=0, description="Relative weight — proportional share of total candidates"
    )


MaxAgeHours = Literal[6, 12, 24, 48, 72, 168]

# How much per-post data an endpoint returns. `essential` is what ranking
# needs; `complete` adds data that is useful to callers but costs extra
# retrieval, so it is fetched only on request.
ResponseDetail = Literal["essential", "complete"]


class CandidateGenerateRequest(BaseModel):
    """Describes a candidate-generation job.

    Used as the POST body for ``/candidates/generate`` and constructed
    internally by other endpoints (e.g. XRPC feed skeleton).
    """

    generators: list[GeneratorSpec] = Field(
        ...,
        min_length=1,
        description="List of generators with relative weights",
    )
    user_did: str = Field(..., description="AT Protocol DID of the user")
    num_candidates: int = Field(100, ge=1, le=1000, description="Total candidates to return")
    video_only: bool = Field(False, description="When true, only return posts containing video")
    # Freshness always means the candidate post's created_at timestamp. Actual
    # availability may be shorter than this upper bound when an environment's
    # backing index retention is shorter (notably stage).
    max_age_hours: MaxAgeHours = Field(
        168,
        description="Maximum candidate-post age in hours (6h through 7d).",
    )
    exclude_uris: list[str] = Field(
        default_factory=list,
        description=(
            "AT URIs to exclude from results (e.g. posts already shown to "
            "the user in previous pages)."
        ),
    )
    hydrate_embeddings: bool = Field(
        default=False,
        description="When true, refetches the 384-dim embedding arrays for the final candidates.",
    )
    detail: ResponseDetail = Field(
        default="essential",
        description=(
            "`essential` returns the fields ranking uses. `complete` also returns "
            "`perspective_scores` and `constructive_scores` (per-attribute scores "
            "from each of the two scoring models), at the cost of an extra lookup."
        ),
    )

    infill: str | None = Field(
        None,
        description=(
            "Generator used to fill remaining slots when the primary "
            "generators return fewer candidates than requested. "
            "If omitted, no infill is performed."
        ),
    )


class CandidateGenerateResult(BaseModel):
    """The output of a generation pipeline run."""

    candidates: list[CandidatePost] = Field(
        default_factory=list,
        description="De-duplicated candidate posts in interleaved generator order.",
    )


class RankModelSpec(BaseModel):
    """Specifies a rank model and its relative weight in score combination."""

    name: str = Field(..., description="Name of the registered ranker")
    weight: float = Field(
        1.0, ge=0, description="Relative weight — proportional influence on the combined score"
    )


class RankPredictRequest(BaseModel):
    """Describes a ranking job over a set of candidate posts."""

    candidates: list[CandidatePost] = Field(
        ...,
        description="Candidates to rank in the same shape returned by /candidates/generate",
    )
    models: list[RankModelSpec] = Field(
        ...,
        min_length=1,
        description=(
            "Rank models to run and combine. Each model supplies blend contributions, "
            "which are combined directly using weights normalized to sum to one. "
            "Contributions may be negative or exceed one."
        ),
    )
    user_did: str = Field(
        ...,
        description="AT Protocol DID of the user being ranked for",
    )
    politics: float = Field(
        default=1.0,
        ge=0.0,
        le=2.0,
        description="Multiplier applied to the final rank score based on the post's politics score",
    )

    @model_validator(mode="after")
    def require_positive_total_model_weight(self) -> "RankPredictRequest":
        if not any(model.weight > 0 for model in self.models):
            raise ValueError("at least one rank model must have a positive weight")
        return self


class RankedCandidate(BaseModel):
    """A single ranked candidate and any metadata produced during ranking."""

    at_uri: str = Field(..., description="AT URI of the ranked post")
    rank: int = Field(..., ge=1, description="1-based rank of the post")
    rank_score: float | None = Field(None, description="Ranking score when available")


class RankPredictResult(BaseModel):
    """The ordered output of a ranking pipeline run."""

    rankings: list[RankedCandidate] = Field(
        default_factory=list,
        description="Per-candidate ranking data in ranked order",
    )


class UserEmbeddingRequest(BaseModel):
    # Body for POST /embeddings/user. The offline averaging script sends one
    # user's DID; the endpoint loads their history and runs the user tower.
    model_config = ConfigDict(extra="forbid")

    user_did: str = Field(
        min_length=7,
        max_length=2048,
        pattern=r"^did:[a-z0-9]+:[A-Za-z0-9._:%-]+$",
        json_schema_extra={"example": "string"},
    )


class UserEmbeddingResponse(BaseModel):
    # An "ok" response exports the actual user embedding and its model pair for
    # the averaging script. A "skipped" response reports missing usable history
    # through reason and omits the vector and model metadata.
    user_did: str
    status: Literal["ok", "skipped"]
    # Loaded likes are capped by the history window; usable embeddings may be fewer
    # when liked posts/replies are missing or lack content embeddings.
    history_like_count: int = Field(ge=0)
    history_embedding_count: int = Field(ge=0)
    embedding: list[float] | None = None
    user_model_uuid: str | None = None
    post_model_uuid: str | None = None
    dimension: int | None = None
    reason: Literal["no_likes", "no_embedded_history"] | None = None


# MMR's author/topic penalty settings default to 0.7, preserving the former
# fixed penalty split (see lib/diversify.py DEFAULT_*_PENALTY).
DEFAULT_MMR_PENALTY = 0.7


class SlateCutoffs(BaseModel):
    """Post-ranking slate policy shared by published feeds and the slate API.

    These are the knobs applied *after* candidates are scored: whether MMR
    diversification runs, and the quality gates that trim the slate before it
    is paginated.  ``FeedConfig`` inherits them for the feeds in ``feeds.py``;
    ``SlateGenerateRequest`` inherits them so an API caller sets the same
    policy per request.
    """

    diversify: bool = Field(True, description="When False, MMR reranking is skipped.")
    max_render_share: float | None = Field(
        None,
        gt=0.0,
        le=1.0,
        description="Cap on the share of retrieved candidates that may be rendered "
        "(e.g. 0.5 → at most 50% of the retrieved candidates are returned per slate). "
        "None disables the cap.",
    )
    min_rank_score: float | None = Field(
        None,
        ge=0.0,
        le=1.0,
        description="Optional rank-score cutoff, configurable from 0 to 1. "
        "Candidates scoring below it "
        "are cut from the slate and recorded as discarded so future generation "
        "excludes them. Only applies when rank_request_template is set. None disables.",
    )
    min_mmr_score: float | None = Field(
        None,
        description="MMR per-pick penalized-score floor. The slate is cut at the first "
        "pick scoring below it. MMR relevance is normalized per slate, so this "
        "threshold is slate-relative rather than an absolute quality bar. Only "
        "applies when diversify is True. None disables.",
    )
    normalize_rank_by_generator: bool = Field(
        default=False,
        description="After the min_rank_score cut, rescale each generator's rank scores to "
        "0..1 before MMR so no generator is crowded out (issue #572). Only applies when "
        "rank_request_template is set.",
    )


class SlateConfig(SlateCutoffs):
    """Everything the ranking pipeline needs beyond the generation request.

    ``rank_request_template`` optionally holds a ranking spec.  When set,
    the configured ``models`` supply contributions that are combined via
    weighted average before the slate cutoffs apply.  Whether
    Perspective API scoring participates is controlled by including a
    ``perspective`` entry in ``models`` — there is no separate toggle.
    Runtime fields (``candidates``, ``user_did``) are filled via ``model_copy``.
    """

    rank_request_template: RankPredictRequest | None = Field(
        None,
        description="When set, candidates are ranked by this model before being returned.",
    )
    author_penalty_setting: float = Field(
        DEFAULT_MMR_PENALTY,
        ge=0.0,
        le=1.0,
        description="Request-local author-diversity setting exposed to users as 0..1.",
    )
    topic_penalty_setting: float = Field(
        DEFAULT_MMR_PENALTY,
        ge=0.0,
        le=1.0,
        description="Request-local topic-diversity setting exposed to users as 0..1.",
    )

    @property
    def needs_post_features(self) -> bool:
        """Whether a stage reads candidates' embeddings and topic scores.

        Only ranking and MMR do; a slate with neither is ordered by generator
        score and served as retrieved.
        """
        return self.rank_request_template is not None or self.diversify


class FeedConfig(SlateConfig):
    """Configuration for a single published feed.

    ``gen_request_template`` holds the generator pipeline spec using the same
    shape as ``CandidateGenerateRequest``.  Session-specific fields
    (``user_did``, ``num_candidates``) are filled in at request time.

    Ranking (``rank_request_template``) and the slate policy (``diversify``,
    ``min_rank_score``, ``min_mmr_score``, ``max_render_share``) come from
    :class:`SlateConfig`.
    """

    display_name: str = Field(..., max_length=19)
    description: str = ""
    public: bool = Field(False)
    internal_rkey: str
    internal_display_name: str
    controls: tuple[FeedControlName, ...] = Field(
        default_factory=tuple,
        description="User-configurable controls exposed for this feed, in display order.",
    )
    preference_source: str | None = Field(
        default=None,
        description="Feed whose stored preferences this pipeline inherits, when different.",
    )
    gen_request_template: CandidateGenerateRequest
    accepts_interactions: bool = Field(
        True,
        description="When True, the published record declares acceptsInteractions so the "
        "AppView forwards interaction signals to sendInteractions.",
    )
    exclude_seen_posts: bool = Field(
        True,
        description="When True, posts the user has already seen (reported via "
        "interactionSeen) are excluded from generation, and seen post URIs are "
        "denormalized onto the user record. When False, neither happens (the raw "
        "interactions are still stored).",
    )
    pinned_post_uri: str | None = Field(
        None,
        description="AT URI of a post to pin at the top of the first page of this feed.",
    )
    explore_pinned_post_uri: str | None = Field(
        default=None,
        description="AT URI of the top post used when this feed is embedded in Explore.",
    )
    returning_pinned_post_uri: str | None = Field(
        default=None,
        description="AT URI of the top post used after the user has visited Settings.",
    )
    survey_post_uri: str | None = Field(
        None,
        description="AT URI of a post to inject at position 6 of the first page for users "
        "who have loaded the feed at least 3 times and have not seen it in the past 7 days. "
        "Resolved by app.ux_posts.ux_post_uri() from the deploy-generated manifest.",
    )
    favorite_video_post_uri: str | None = Field(
        default=None,
        description="AT URI of a \"how to favorite this feed\" video post injected at a random "
        "first-page position below the top 5 on a share of loads by users who have not "
        "visited Settings. Never shown alongside the survey post, which takes precedence.",
    )
    logged_out: LoggedOutBehavior = Field(
        "explain",
        description="How this feed responds to an unauthenticated request: a single "
        "explanatory post ('explain', the default), the normal pipeline run anonymously "
        "('serve'), or 401 ('deny').",
    )
    logged_out_post_uri: str | None = Field(
        None,
        description="AT URI of the post served on its own to logged-out callers. Only "
        "read when logged_out is 'explain'; falls back to the shared logged-out UX post.",
    )
    avatar: str | None = Field(
        None,
        description="Path to avatar image relative to repo root "
        "(e.g. 'assets/icons/your-feed.png'). "
        "Used by publish_feed.py at publish time; not read at runtime.",
    )


# ---------------------------------------------------------------------------
# Slate API — the whole pipeline in one call (issue #542)
# ---------------------------------------------------------------------------

EXTERNAL_GENERATOR_NAME = "external"

FeedName = Annotated[
    str,
    Field(
        min_length=1,
        max_length=64,
        pattern=r"^[a-z0-9][a-z0-9_-]*$",
        description="Caller-chosen feed name. Identifies this feed in metrics, analytics, "
        "the cursor session and every item's feed_context token.",
    ),
]


class ExternalCandidate(BaseModel):
    """A post the caller retrieved themselves, to be mixed into the slate.

    Only the URI and an optional relevance score are taken from the caller;
    every other post attribute (text, author, embedding, scores) is loaded
    from our own index. A URI we don't have is dropped.
    """

    model_config = ConfigDict(extra="forbid")

    at_uri: str = Field(..., min_length=1, description="AT URI of the post")
    score: float | None = Field(
        default=None,
        allow_inf_nan=False,
        description="Caller's relevance score. Used as the post's score when the "
        "slate is unranked, and as the `external` generator score in diagnostics.",
    )


# Fields that configure a fresh pipeline run. A cursor request carries none of
# them: pages are served from the session that the first request created.
SLATE_CONFIG_FIELDS = frozenset(
    {
        "generators",
        "external_candidates",
        "num_candidates",
        "infill",
        "video_only",
        "max_age_hours",
        "exclude_uris",
        "rankers",
        "politics",
        "author_penalty",
        "topic_penalty",
        "diversify",
        "min_rank_score",
        "min_mmr_score",
        "max_render_share",
    }
)

# The subset of the configuration that defines the user's *settings*: what a
# partner's settings UI changes. A preview is matched to the last feed load, and
# a feed load to the last preview, by these alone. The caller's own candidates
# and exclusions change from load to load and are left out.
SLATE_SETTINGS_FIELDS = SLATE_CONFIG_FIELDS - {"external_candidates", "exclude_uris"}


class SlateGenerateRequest(SlateCutoffs):
    """Body for ``POST /slate/generate``.

    A fresh request describes the whole pipeline: which generators to run
    (including the caller's own ``external`` candidates), how to rank, whether
    to diversify, and the slate cutoffs. A cursor request sends only
    ``feed_name``, ``user_did``, ``limit`` and ``cursor`` (and may repeat
    ``preview``, which a cursor request ignores: the session knows).
    """

    model_config = ConfigDict(extra="forbid")

    feed_name: FeedName
    user_did: str = Field(..., description="AT Protocol DID of the user the slate is for")
    limit: int = Field(30, ge=1, le=100, description="Items per page")
    cursor: str | None = Field(
        default=None,
        description="Cursor from a previous response. When set, no pipeline configuration "
        "may be sent: the page comes from the existing session.",
    )
    preview: bool = Field(
        default=False,
        description="True when the slate is for a settings preview rather than the user's "
        "feed. A preview has no side effects on the user's history. If its settings match "
        "the user's last feed load it shows that load; otherwise it generates, and the "
        "user's next feed load with the same settings is served this preview.",
    )

    generators: list[GeneratorSpec] = Field(
        default_factory=list,
        description="Generators to run, with relative weights. Use the name `external` "
        "for the candidates supplied in `external_candidates`.",
    )
    external_candidates: list[ExternalCandidate] = Field(
        default_factory=list,
        description="Caller-retrieved posts, mixed in through the `external` generator.",
    )
    num_candidates: int = Field(
        150, ge=1, le=200, description="Total candidates to retrieve and rank for the session"
    )
    infill: str | None = Field(
        None,
        description="Generator used to fill remaining slots when the primary generators "
        "return fewer candidates than requested.",
    )
    video_only: bool = Field(False, description="When true, only return posts containing video")
    max_age_hours: MaxAgeHours = Field(168, description="Maximum candidate-post age in hours")
    exclude_uris: list[str] = Field(
        default_factory=list,
        description="AT URIs to exclude (e.g. posts the caller has already shown).",
    )
    rankers: list[RankModelSpec] | None = Field(
        default=None,
        description="Rank models to run and combine. Omit to leave candidates ordered by "
        "their generator scores.",
    )
    politics: float = Field(
        default=1.0,
        ge=0.0,
        le=2.0,
        description="Multiplier applied to the combined rank score based on the post's "
        "politics score",
    )
    author_penalty: float = Field(
        default=DEFAULT_MMR_PENALTY,
        ge=0.0,
        le=1.0,
        description="Repeated-author penalty strength from 0 to 1 (as on /diversify). "
        "Only applies when diversify is true.",
    )
    topic_penalty: float = Field(
        default=DEFAULT_MMR_PENALTY,
        ge=0.0,
        le=1.0,
        description="Similar-topic penalty strength from 0 to 1 (as on /diversify). "
        "Only applies when diversify is true.",
    )

    @model_validator(mode="after")
    def validate_shape(self) -> "SlateGenerateRequest":
        if self.cursor is not None:
            sent = sorted(self.model_fields_set & SLATE_CONFIG_FIELDS)
            if sent:
                raise ValueError(
                    "a cursor request carries no pipeline configuration; remove: "
                    + ", ".join(sent)
                )
            return self

        if not self.generators:
            raise ValueError("generators must list at least one generator")
        uses_external = any(
            spec.name == EXTERNAL_GENERATOR_NAME for spec in self.generators
        ) or self.infill == EXTERNAL_GENERATOR_NAME
        if uses_external and not self.external_candidates:
            raise ValueError(
                f"the '{EXTERNAL_GENERATOR_NAME}' generator needs external_candidates"
            )
        if self.external_candidates and not uses_external:
            raise ValueError(
                f"external_candidates were supplied but no generator is named "
                f"'{EXTERNAL_GENERATOR_NAME}'"
            )
        if self.rankers is not None:
            if not self.rankers:
                raise ValueError("rankers must not be empty; omit it for an unranked slate")
            if not any(model.weight > 0 for model in self.rankers):
                raise ValueError("at least one ranker must have a positive weight")
        if self.min_rank_score is not None and self.rankers is None:
            raise ValueError("min_rank_score only applies when rankers are configured")
        return self

    def settings_fingerprint(self) -> str:
        """Deterministic hash of this request's settings (``SLATE_SETTINGS_FIELDS``).

        Defaults are included, so leaving a field out and sending its default
        value fingerprint the same.
        """
        payload = self.model_dump(mode="json", include=set(SLATE_SETTINGS_FIELDS))
        return hashlib.sha256(
            json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()

