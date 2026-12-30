"""Tests for the identities that stand in for an AT Protocol JWT."""

import pytest


class TestDevSession:
    """The development stand-in for a signed-in user (dev_session_did).

    Distinct from the probe bypass on purpose: a probe is monitoring traffic
    excluded from user data, while this has to be indistinguishable from a real
    session downstream so the snapshot/user-record path can be exercised
    locally.
    """

    def _request(self, headers: dict[str, str]):
        from unittest.mock import MagicMock

        request = MagicMock()
        request.headers = headers
        return request

    def test_disabled_when_no_secret_is_configured(self, monkeypatch):
        from ..lib.request_identity import dev_session_did

        monkeypatch.delenv("GE_DEV_SESSION_SECRET", raising=False)
        request = self._request({"X-Dev-Session": "anything", "X-Dev-Session-DID": "did:plc:abc"})
        assert dev_session_did(request) is None

    def test_ignores_a_wrong_secret(self, monkeypatch):
        from ..lib.request_identity import dev_session_did

        monkeypatch.setenv("GE_DEV_SESSION_SECRET", "correct")
        request = self._request({"X-Dev-Session": "wrong", "X-Dev-Session-DID": "did:plc:abc"})
        assert dev_session_did(request) is None

    def test_ignores_a_request_with_no_headers(self, monkeypatch):
        from ..lib.request_identity import dev_session_did

        monkeypatch.setenv("GE_DEV_SESSION_SECRET", "correct")
        assert dev_session_did(self._request({})) is None

    def test_returns_the_did_when_the_secret_matches(self, monkeypatch):
        from ..lib.request_identity import dev_session_did

        monkeypatch.setenv("GE_DEV_SESSION_SECRET", "correct")
        request = self._request({"X-Dev-Session": "correct", "X-Dev-Session-DID": "did:plc:abc"})
        assert dev_session_did(request) == "did:plc:abc"

    def test_rejects_a_did_that_is_not_did_plc(self, monkeypatch):
        # The secret matched, so this is a developer mistake worth reporting
        # rather than stray traffic to ignore.
        from fastapi import HTTPException

        from ..lib.request_identity import dev_session_did

        monkeypatch.setenv("GE_DEV_SESSION_SECRET", "correct")
        request = self._request(
            {"X-Dev-Session": "correct", "X-Dev-Session-DID": "alice.bsky.social"}
        )
        with pytest.raises(HTTPException) as excinfo:
            dev_session_did(request)
        assert excinfo.value.status_code == 400
