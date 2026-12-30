"""Request and response models of the AT Protocol feed generator endpoints (``routers/xrpc.py``)."""

from __future__ import annotations

from pydantic import BaseModel, Field


class FeedLink(BaseModel):
    uri: str = Field(..., description="AT URI of the feed")


class DescribeFeedGeneratorResponse(BaseModel):
    did: str = Field(..., description="DID of the feed generator service")
    feeds: list[FeedLink] = Field(default_factory=list)


class SkeletonItem(BaseModel):
    post: str = Field(..., description="AT URI of a post")
    feed_context: str | None = Field(
        default=None,
        serialization_alias="feedContext",
        description="Signed token echoed back by sendInteractions (max 2000 chars)",
    )


class FeedSkeletonResponse(BaseModel):
    """Response for getFeedSkeleton.

    When ``cursor`` is ``None`` it is omitted from the JSON output — the
    AT Protocol spec requires the field to be absent rather than ``null``.
    """

    model_config = {"populate_by_name": True}

    feed: list[SkeletonItem] = Field(default_factory=list)
    cursor: str | None = Field(default=None, description="Pagination cursor")


class Interaction(BaseModel):
    """A single interaction entry in a sendInteractions request."""

    model_config = {"populate_by_name": True}

    item: str | None = Field(default=None, description="AT URI of the post interacted with")
    event: str | None = Field(
        default=None, description="Interaction event type (app.bsky.feed.defs#...)"
    )
    feed_context: str | None = Field(
        default=None,
        validation_alias="feedContext",
        description="The signed token we attached to the feed item",
    )


class SendInteractionsRequest(BaseModel):
    interactions: list[Interaction] = Field(default_factory=list)


class SendInteractionsResponse(BaseModel):
    """Empty response body, per the app.bsky.feed.sendInteractions lexicon."""
