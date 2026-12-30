"""Builds the items of a feed response, each with its signed feedContext token."""

from __future__ import annotations

import time

from ..documents import PipelineItemMeta
from ..models_xrpc import SkeletonItem
from .feed_context import FeedContextPayload, encode_feed_context
from .metrics import get_metric_collector


def _similarity_scores_from_items_meta(items_meta: list[PipelineItemMeta]) -> dict[str, float]:
    """Build an ``{at_uri: similarity_score}`` lookup from pipeline metadata.

    Items without diversification info (diversify disabled, or not yet
    joined) are simply absent from the result.
    """
    return {
        meta.at_uri: meta.diversification.similarity_score
        for meta in items_meta
        if meta.diversification is not None
    }


def _heavy_ranker_scores_from_items_meta(
    items_meta: list[PipelineItemMeta]
) -> dict[str, float]:
    """Build an ``{at_uri: heavy_ranker_score}`` lookup from pipeline metadata.

    Only actual predictions belong in interaction analytics. Never fall back to
    ``score``: imputed scores and older metadata lack prediction provenance.
    """
    uri_score_map: dict[str, float] = {}
    for meta in items_meta:
        for model_score in meta.model_scores:
            if model_score.name == 'heavy_ranker' and model_score.raw_score is not None:
                uri_score_map[meta.at_uri] = model_score.raw_score
    return uri_score_map


def _author_dids_from_items_meta(items_meta: list[PipelineItemMeta]) -> dict[str, str | None]:
    """Build an ``{at_uri: author_did}`` lookup from pipeline metadata.

    Items without an author DID are absent from the result.
    """
    return {meta.at_uri: meta.author_did for meta in items_meta if meta.author_did is not None}


def _record_similarity_metric(
    page_uris: list[str],
    scores_by_uri: dict[str, float],
    feed_name: str,
    batch: int,
    exclude_uri: str | None = None,
) -> None:
    """Emit the mean similarity score for one served page.

    Lower is better: the score is each item's combined author+content
    similarity to the items selected before it, so a rising mean means the
    feed is getting more homogenous.

    Silently emits nothing when no URI in the page has a known score (e.g.
    diversify is disabled for this feed). ``exclude_uri`` (the pinned post,
    when present) is always excluded from the mean even if it happens to
    carry a score, since it wasn't organically selected by MMR.
    """
    scores = [
        scores_by_uri[uri] for uri in page_uris if uri in scores_by_uri and uri != exclude_uri
    ]
    if not scores:
        return
    mc = get_metric_collector()
    if mc is None:
        return
    mc.record(
        "feed.mean_similarity_score",
        sum(scores) / len(scores),
        feed_name=feed_name,
        batch=str(batch),
    )


def _make_feed_context(
    user_did: str,
    feed_name: str,
    request_id: str,
    *,
    post_uri: str,
    load_test: bool = False,
    heavy_ranker_score: float | None = None,
    author_did: str | None = None,
) -> str:
    """Build a signed feedContext token for one feed item.

    ``request_id`` doubles as the feed-cache key, so the served item order can be
    recovered from the cache during its TTL window.

    ``load_test`` stamps the ``lt`` claim so that interactions later reported
    against this feed (via the public sendInteractions endpoint, which carries
    no other provenance) are recognised as test data.
    """
    return encode_feed_context(
        FeedContextPayload(
            did=user_did,
            feed=feed_name,
            rid=request_id,
            iat=int(time.time()),
            uri=post_uri,
            lt=load_test,
            hrs=heavy_ranker_score,
            adid=author_did,
        )
    )


def _skeleton_items(
    uris: list[str],
    items_meta: list[PipelineItemMeta],
    *,
    user_did: str | None,
    feed_name: str,
    request_id: str,
    load_test: bool = False,
) -> list[SkeletonItem]:
    """Attach each post's metadata to its signed interaction token.

    Metadata is joined by URI because pages can reorder or omit cached items.
    Injected posts and older cache entries may have no metadata. Anonymous
    responses omit tokens because there is no user to attribute interactions to.
    """
    if user_did is None:
        return [SkeletonItem(post=uri) for uri in uris]

    heavy_ranker_score_by_uri = _heavy_ranker_scores_from_items_meta(items_meta)
    author_did_by_uri = _author_dids_from_items_meta(items_meta)
    return [
        SkeletonItem(
            post=uri,
            feed_context=_make_feed_context(
                user_did,
                feed_name,
                request_id,
                post_uri=uri,
                load_test=load_test,
                heavy_ranker_score=heavy_ranker_score_by_uri.get(uri),
                author_did=author_did_by_uri.get(uri),
            ),
        )
        for uri in uris
    ]
