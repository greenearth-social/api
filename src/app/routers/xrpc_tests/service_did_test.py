"""Tests for did.json, describeFeedGenerator and the service DID."""

import pytest

from ...feeds import FEEDS
from .support import (
    BEST_OF_FRIENDS_FEED_URI,
    CANDIDATE_ONLY_FEEDS,
    FEED_URI,
    RANDOM_FEED_URI,
    RANKED_FEED_URI,
    SERVICE_DID,
    client,
)

# ---------------------------------------------------------------------------
# /.well-known/did.json
# ---------------------------------------------------------------------------


class TestWellKnownDid:
    def test_returns_200(self):
        resp = client.get("/.well-known/did.json")
        assert resp.status_code == 200

    def test_content_type_is_json(self):
        resp = client.get("/.well-known/did.json")
        assert "application/json" in resp.headers["content-type"]

    def test_did_document_id(self):
        data = client.get("/.well-known/did.json").json()
        assert data["id"] == SERVICE_DID

    def test_did_document_context(self):
        data = client.get("/.well-known/did.json").json()
        assert "https://www.w3.org/ns/did/v1" in data["@context"]

    def test_did_document_service_entry(self):
        data = client.get("/.well-known/did.json").json()
        services = data["service"]
        assert len(services) == 1
        svc = services[0]
        assert svc["id"] == "#bsky_fg"
        assert svc["type"] == "BskyFeedGenerator"
        assert svc["serviceEndpoint"] == "https://test.example.com"

    def test_hostname_derived_from_did(self):
        """The service endpoint hostname comes from the did:web DID."""
        data = client.get("/.well-known/did.json").json()
        assert data["service"][0]["serviceEndpoint"] == "https://test.example.com"


# ---------------------------------------------------------------------------
# /xrpc/app.bsky.feed.describeFeedGenerator
# ---------------------------------------------------------------------------


class TestDescribeFeedGenerator:
    def test_returns_200(self):
        resp = client.get("/xrpc/app.bsky.feed.describeFeedGenerator")
        assert resp.status_code == 200

    def test_response_did(self):
        data = client.get("/xrpc/app.bsky.feed.describeFeedGenerator").json()
        assert data["did"] == SERVICE_DID

    def test_feeds_list_contains_unranked_your_feed(self):
        data = client.get("/xrpc/app.bsky.feed.describeFeedGenerator").json()
        uris = [f["uri"] for f in data["feeds"]]
        assert FEED_URI in uris

    def test_feeds_list_contains_random(self):
        data = client.get("/xrpc/app.bsky.feed.describeFeedGenerator").json()
        uris = [f["uri"] for f in data["feeds"]]
        assert RANDOM_FEED_URI in uris

    def test_feeds_list_contains_your_feed(self):
        data = client.get("/xrpc/app.bsky.feed.describeFeedGenerator").json()
        uris = [f["uri"] for f in data["feeds"]]
        assert RANKED_FEED_URI in uris

    def test_feeds_list_contains_best_of_friends(self):
        data = client.get("/xrpc/app.bsky.feed.describeFeedGenerator").json()
        uris = [f["uri"] for f in data["feeds"]]
        assert BEST_OF_FRIENDS_FEED_URI in uris

    @pytest.mark.parametrize("feed_name", [feed_name for feed_name, _ in CANDIDATE_ONLY_FEEDS])
    def test_feeds_list_contains_candidate_only_feed(self, feed_name):
        data = client.get("/xrpc/app.bsky.feed.describeFeedGenerator").json()
        uris = [f["uri"] for f in data["feeds"]]
        assert f"at://{SERVICE_DID}/app.bsky.feed.generator/{feed_name}" in uris

    def test_feeds_list_length(self):
        data = client.get("/xrpc/app.bsky.feed.describeFeedGenerator").json()
        assert len(data["feeds"]) == len(FEEDS)


# ---------------------------------------------------------------------------
# _get_service_did / _get_hostname helpers
# ---------------------------------------------------------------------------


class TestConfigHelpers:
    def test_get_service_did_from_env(self):
        from ...routers.xrpc import _get_service_did

        assert _get_service_did() == SERVICE_DID

    def test_get_service_did_default(self, monkeypatch):
        from ...routers.xrpc import _get_service_did

        monkeypatch.delenv("GE_FEED_GENERATOR_DID", raising=False)
        assert _get_service_did() == "did:web:localhost"

    def test_get_hostname_from_did_web(self):
        from ...routers.xrpc import _get_hostname

        assert _get_hostname() == "test.example.com"

    def test_get_hostname_non_web_did(self, monkeypatch):
        from ...routers.xrpc import _get_hostname

        monkeypatch.setenv("GE_FEED_GENERATOR_DID", "did:plc:abc123")
        assert _get_hostname() == "localhost"
