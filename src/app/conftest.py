import pytest
from posthog import Posthog

from .main import app
from .security import verify_admin_api_key, verify_api_key


@pytest.fixture(autouse=True)
def _default_api_key_override():
    """Bypass Firestore-backed API key auth in all tests by default.

    Tests that need to test auth behaviour (security_test.py) override
    verify_api_key themselves via their own fixtures, which run after this
    one and win because they also call app.dependency_overrides[verify_api_key].
    """
    app.dependency_overrides.setdefault(verify_api_key, lambda: "test-key-id")
    app.dependency_overrides.setdefault(verify_admin_api_key, lambda: "test-key-id")
    yield
    app.dependency_overrides.pop(verify_api_key, None)
    app.dependency_overrides.pop(verify_admin_api_key, None)


@pytest.fixture(autouse=True)
def _default_firebase_auth_override():
    """Bypass Firebase auth in all tests by default.

    Tests that need to test auth behaviour override verify_firebase_auth via
    their own fixtures (same pattern as ``_default_api_key_override`` above).
    """
    from .lib.firebase_auth import verify_firebase_auth

    app.dependency_overrides.setdefault(verify_firebase_auth, lambda: "test-user")
    yield
    app.dependency_overrides.pop(verify_firebase_auth, None)


@pytest.fixture(autouse=True)
def _set_perspective_api_key(monkeypatch):
    monkeypatch.setenv("GE_PERSPECTIVE_API_KEY", "test-dummy-key")


@pytest.fixture(autouse=True)
def _disable_posthog(monkeypatch):
    """Force every real Posthog client constructed during tests to be disabled.

    Tests should mock PostHog explicitly, but this is defense-in-depth so a
    stray GE_POSTHOG_API_KEY in a developer's environment can't cause a test
    run to send live analytics events.
    """
    real_init = Posthog.__init__

    def _disabled_init(self, *args, **kwargs):
        kwargs["disabled"] = True
        real_init(self, *args, **kwargs)

    monkeypatch.setattr(Posthog, "__init__", _disabled_init)


@pytest.fixture(autouse=True)
def _empty_post_features_cache():
    """Start every test with an empty process-wide post-features cache.

    ``hydrate_posts`` serves embeddings it fetched earlier in the process, so
    without this one test's hydration would satisfy another's.
    """
    from .lib.candidates.post_features_cache import get_post_features_cache

    get_post_features_cache().clear()
    yield
    get_post_features_cache().clear()


@pytest.fixture(autouse=True)
def _reset_api_key_state():
    """Start every test with no cached API-key documents or pending usage.

    Both live for the process, so one test's key lookups would otherwise
    satisfy, or be counted against, another's.
    """
    from .lib.api_keys import reset_api_key_state

    reset_api_key_state()
    yield
    reset_api_key_state()


@pytest.fixture(autouse=True)
def account_states(monkeypatch):
    """Unit tests use synthetic users. Give their mock databases a deletion-state store."""
    from .lib import account_deletion
    from google.cloud.firestore import AsyncClient

    states = {}
    read = account_deletion.read_state

    async def lookup(db, did):
        if isinstance(db, AsyncClient):
            return await read(db, did)
        return states.get(did, {})

    monkeypatch.setattr(account_deletion, "read_state", lookup)
    return states
