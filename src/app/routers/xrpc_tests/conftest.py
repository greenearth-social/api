"""Fixtures applied to every test in this package."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from ...lib.feed_cache import InMemoryFeedCache
from ...main import app
from .support import FEED_CONTEXT_SECRET, SERVICE_DID, TEST_USERNAME


@pytest.fixture(autouse=True)
def _isolate_initial_request_reuse():
    from ...lib.initial_requests import _clear_initial_request_cache

    _clear_initial_request_cache()
    yield
    _clear_initial_request_cache()


@pytest.fixture(autouse=True)
def set_feed_generator_did(monkeypatch):
    """Ensure a deterministic service DID for all tests."""
    monkeypatch.setenv("GE_FEED_GENERATOR_DID", SERVICE_DID)


@pytest.fixture(autouse=True)
def set_feed_context_secret(monkeypatch):
    """getFeedSkeleton now signs a feedContext on every item, so the signing
    secret must be present for the endpoint to serve a response."""
    monkeypatch.setenv("GE_FEED_CONTEXT_SECRET", FEED_CONTEXT_SECRET)


@pytest.fixture(autouse=True)
def fake_app_es():
    """Attach a fake ES client so the app doesn't need a real connection."""
    app.state.es = AsyncMock()
    app.state.id_resolver = AsyncMock()
    did_doc = MagicMock()
    did_doc.get_handle.return_value = TEST_USERNAME
    app.state.id_resolver.did.resolve = AsyncMock(return_value=did_doc)
    app.state.firestore = AsyncMock()
    app.state.feed_cache = InMemoryFeedCache()
    with patch(
        "app.routers.xrpc.claim_accepted_feed_slate",
        new_callable=AsyncMock,
        return_value=None,
    ):
        yield
    try:
        delattr(app.state, "es")
    except Exception:
        pass
    try:
        delattr(app.state, "id_resolver")
    except Exception:
        pass
    try:
        delattr(app.state, "firestore")
    except Exception:
        pass
    try:
        delattr(app.state, "feed_cache")
    except Exception:
        pass
