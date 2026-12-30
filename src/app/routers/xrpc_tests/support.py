"""Constants and helpers shared by the XRPC endpoint tests."""

from unittest.mock import AsyncMock, MagicMock, patch

from fastapi.testclient import TestClient
from posthog.feature_flag_evaluations import FeatureFlagEvaluations

from ...documents import ModelScoreMeta, PipelineItemMeta
from ...lib.candidates.base import CandidateResult
from ...lib.embeddings import encode_float32_b64
from ...main import app
from ...models import CandidatePost

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _feature_flags(value: bool | str | None) -> MagicMock:
    flags = MagicMock(spec=FeatureFlagEvaluations)
    flags.get_flag.return_value = value
    return flags


def _scored_items_meta(uris: list[str]) -> list[PipelineItemMeta]:
    return [
        PipelineItemMeta(
            at_uri=uri,
            author_did=f"did:plc:author{index}",
            model_scores=[
                ModelScoreMeta(name="perspective", weight=1.0, score=0.9),
                ModelScoreMeta(
                    name="heavy_ranker", weight=1.0, score=0.5 + index / 100, raw_score=index / 100
                ),
            ],
        )
        for index, uri in enumerate(uris)
    ]


SERVICE_DID = "did:web:test.example.com"
PUBLISHER_DID = "did:plc:publisherabc123"
FEED_RKEY = "unranked-your-feed"
FEED_URI = f"at://{SERVICE_DID}/app.bsky.feed.generator/{FEED_RKEY}"
RANDOM_FEED_RKEY = "random"
RANDOM_FEED_URI = f"at://{SERVICE_DID}/app.bsky.feed.generator/{RANDOM_FEED_RKEY}"
RANKED_FEED_RKEY = "your-feed"
RANKED_FEED_URI = f"at://{SERVICE_DID}/app.bsky.feed.generator/{RANKED_FEED_RKEY}"
CUTOFF_PREVIEW_FEED_URI = f"at://{SERVICE_DID}/app.bsky.feed.generator/cutoff-preview"
COLD_START_FEED_RKEY = "cold-start"
COLD_START_FEED_URI = f"at://{SERVICE_DID}/app.bsky.feed.generator/{COLD_START_FEED_RKEY}"
BEST_OF_FRIENDS_FEED_RKEY = "best-of-friends"
BEST_OF_FRIENDS_FEED_URI = f"at://{SERVICE_DID}/app.bsky.feed.generator/{BEST_OF_FRIENDS_FEED_RKEY}"
# The AppView sends the publisher DID in the feed URI, not the service DID.
FEED_URI_FROM_APPVIEW = f"at://{PUBLISHER_DID}/app.bsky.feed.generator/{FEED_RKEY}"
TEST_USERNAME = "testuser.bsky.app"
CANDIDATE_ONLY_FEEDS = (
    ("followed-users", "followed_users"),
    ("network-likes", "network_likes"),
    ("popularity", "popularity"),
    ("two-tower", "two_tower"),
    ("two-tower-empty-history", "two_tower_empty_history"),
)
TEST_EMBEDDING = encode_float32_b64([1.0, 0.0, 0.0])


def _make_candidates(
    prefix: str, n: int, generator_name: str = "test", with_embedding: bool = False
) -> list[CandidatePost]:
    embedding = TEST_EMBEDDING if with_embedding else None
    return [
        CandidatePost(
            at_uri=f"at://{prefix}/{i}",
            content=f"post {i}",
            minilm_l12_embedding=embedding,
            score=None,
            generator_name=generator_name,
        )
        for i in range(n)
    ]


def _patch_unranked_your_feed_generators(
    two_tower_candidates,
    followed_users_candidates=None,
    infill_candidates=None,
):
    """Patch generators used by the unranked-your-feed feed.

    Most tests care about feed endpoint behavior rather than the exact mix of
    candidate sources, so followed_users defaults to the same candidates as
    two_tower. The pipeline then deduplicates them back to the expected
    output shape.
    """
    two_tower_gen = AsyncMock()
    two_tower_gen.generate.return_value = CandidateResult(
        generator_name="two_tower",
        candidates=two_tower_candidates,
    )
    followed_users_gen = AsyncMock()
    followed_users_gen.generate.return_value = CandidateResult(
        generator_name="followed_users",
        candidates=(
            two_tower_candidates if followed_users_candidates is None else followed_users_candidates
        ),
    )
    network_likes_gen = AsyncMock()
    network_likes_gen.generate.return_value = CandidateResult(
        generator_name="network_likes",
        candidates=two_tower_candidates,
    )
    infill_gen = AsyncMock()
    infill_gen.generate.return_value = CandidateResult(
        generator_name="popularity",
        candidates=infill_candidates or [],
    )

    def fake_get_generator(name):
        if name == "two_tower":
            return two_tower_gen
        if name == "followed_users":
            return followed_users_gen
        if name == "network_likes":
            return network_likes_gen
        if name == "popularity":
            return infill_gen
        return None

    return patch("app.lib.candidates.generate.get_generator", side_effect=fake_get_generator)


class FakeMetricCollector:
    def __init__(self):
        self.calls: list[tuple[str, float, dict[str, str]]] = []

    def record(self, name: str, value: float, **attributes: str) -> None:
        self.calls.append((name, value, dict(attributes)))


FEED_CONTEXT_SECRET = "test-feed-context-secret"

client = TestClient(app)
