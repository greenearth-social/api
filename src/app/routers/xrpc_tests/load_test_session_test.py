"""Tests for simulated load-test sessions."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from ...lib.feed_context import decode_feed_context
from ...lib.initial_requests import _initial_requests
from .support import FEED_URI, _make_candidates, _patch_unranked_your_feed_generators, client


class TestLoadTestSession:
    """Simulated load-test traffic (load_test_did).

    Unlike the probe, a load-test request is treated as a real session
    downstream (writes snapshots and user records) so the cold-start path is
    exercised — but every record is tagged as test data and analytics are
    skipped. Enabled by GE_LOAD_TEST_SECRET, which — unlike the dev session — is
    allowed in deployed environments.
    """

    LT_SECRET = "test-load-test-secret-abc"
    LT_DID = "did:plc:loadtestuser"

    def _headers(self, secret: str | None = None, did: str | None = None) -> dict[str, str]:
        return {
            "X-Load-Test-Secret": secret if secret is not None else self.LT_SECRET,
            "X-Load-Test-DID": did if did is not None else self.LT_DID,
        }

    @pytest.fixture(autouse=True)
    def _set_secret(self, monkeypatch):
        monkeypatch.setenv("GE_LOAD_TEST_SECRET", self.LT_SECRET)

    @pytest.fixture(autouse=True)
    def _no_at_proto_auth(self):
        with patch(
            "app.routers.xrpc.verify_auth_header", new_callable=AsyncMock, return_value=None
        ):
            yield

    @pytest.fixture(autouse=True)
    def _mock_firestore(self):
        with (
            patch("app.lib.feed_load_records.upsert_user", new_callable=AsyncMock),
            patch("app.lib.feed_load_records.upsert_feed_activity", new_callable=AsyncMock),
        ):
            yield

    # --- load_test_did header parsing (unit) ------------------------------

    def _request(self, headers: dict[str, str]):
        request = MagicMock()
        request.headers = headers
        return request

    def test_helper_disabled_without_secret(self, monkeypatch):
        from ...lib.request_identity import load_test_did

        monkeypatch.delenv("GE_LOAD_TEST_SECRET", raising=False)
        assert load_test_did(self._request(self._headers())) is None

    def test_helper_returns_did_on_match(self):
        from ...lib.request_identity import load_test_did

        assert load_test_did(self._request(self._headers())) == self.LT_DID

    def test_helper_rejects_non_plc_did(self):
        from fastapi import HTTPException

        from ...lib.request_identity import load_test_did

        with pytest.raises(HTTPException) as excinfo:
            load_test_did(self._request(self._headers(did="alice.bsky.social")))
        assert excinfo.value.status_code == 400

    # --- endpoint behavior ------------------------------------------------

    def test_correct_secret_returns_200(self):
        with _patch_unranked_your_feed_generators(_make_candidates("p", 3)):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
                headers=self._headers(),
            )
        assert resp.status_code == 200

    def test_wrong_secret_returns_401(self):
        resp = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": FEED_URI},
            headers=self._headers(secret="nope"),
        )
        assert resp.status_code == 401

    def test_env_unset_ignores_header(self, monkeypatch):
        monkeypatch.delenv("GE_LOAD_TEST_SECRET", raising=False)
        resp = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": FEED_URI},
            headers=self._headers(),
        )
        assert resp.status_code == 401

    def test_writes_then_deletes_observability_snapshot(self):
        """Load test performs the snapshot write (contrast with the probe, which
        skips it) but deletes it immediately so it never reaches the user-facing
        transparency feed."""
        with (
            _patch_unranked_your_feed_generators(_make_candidates("p", 3)),
            patch(
                "app.lib.feed_load_records.merge_feed_snapshot", new_callable=AsyncMock
            ) as snapshot_write,
            patch(
                "app.lib.feed_load_records.delete_feed_snapshot", new_callable=AsyncMock
            ) as snapshot_del,
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
                headers=self._headers(),
            )
        assert resp.status_code == 200
        snapshot_write.assert_awaited()
        assert snapshot_write.await_args is not None
        assert snapshot_write.await_args.kwargs["enforce_document_cap"] is False
        snapshot_del.assert_awaited()

    def test_real_request_snapshot_not_deleted(self):
        """A real session's snapshot is written and kept (no delete-after)."""
        with (
            _patch_unranked_your_feed_generators(_make_candidates("p", 3)),
            patch(
                "app.routers.xrpc.verify_auth_header",
                new_callable=AsyncMock,
                return_value="did:plc:realuser",
            ),
            patch(
                "app.lib.feed_load_records.merge_feed_snapshot", new_callable=AsyncMock
            ) as snapshot_write,
            patch(
                "app.lib.feed_load_records.delete_feed_snapshot", new_callable=AsyncMock
            ) as snapshot_del,
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
            )
        assert resp.status_code == 200
        snapshot_write.assert_awaited()
        assert snapshot_write.await_args is not None
        assert snapshot_write.await_args.kwargs["enforce_document_cap"] is True
        snapshot_del.assert_not_awaited()

    def test_dedup_key_isolates_real_from_load_test(self):
        """A real and a load-test initial request for the same (did, feed, limit)
        must not share a response — otherwise the follower inherits the leader's
        lt provenance."""

        # Point both traffic classes at the same DID so only the traffic flag
        # differs in the reuse key.
        with (
            _patch_unranked_your_feed_generators(_make_candidates("p", 3)),
            patch(
                "app.routers.xrpc.verify_auth_header",
                new_callable=AsyncMock,
                return_value=self.LT_DID,
            ),
        ):
            real = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 3},
            ).json()
            lt = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 3},
                headers=self._headers(),
            ).json()

        # Completed requests release both in-flight keys immediately.
        assert _initial_requests == {}
        real_ctx = decode_feed_context(real["feed"][0]["feedContext"])
        lt_ctx = decode_feed_context(lt["feed"][0]["feedContext"])
        assert real_ctx is not None and lt_ctx is not None
        assert real_ctx.lt is False
        assert lt_ctx.lt is True

    def test_feed_context_carries_lt_flag(self):
        with _patch_unranked_your_feed_generators(_make_candidates("p", 3)):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
                headers=self._headers(),
            )
        assert resp.status_code == 200
        token = resp.json()["feed"][0]["feedContext"]
        payload = decode_feed_context(token)
        assert payload is not None
        assert payload.lt is True

    def test_real_request_feed_context_lt_false(self):
        """Same feed with a real (JWT) session yields lt=False tokens."""
        with (
            _patch_unranked_your_feed_generators(_make_candidates("p", 3)),
            patch(
                "app.routers.xrpc.verify_auth_header",
                new_callable=AsyncMock,
                return_value="did:plc:realuser",
            ),
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
            )
        assert resp.status_code == 200
        payload = decode_feed_context(resp.json()["feed"][0]["feedContext"])
        assert payload is not None
        assert payload.lt is False

    def test_dev_session_outranks_load_test(self, monkeypatch):
        """Both header sets present → dev session wins, is_load_test off."""
        monkeypatch.setenv("GE_DEV_SESSION_SECRET", "dev-secret")
        with _patch_unranked_your_feed_generators(_make_candidates("p", 3)):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
                headers={
                    **self._headers(),
                    "X-Dev-Session": "dev-secret",
                    "X-Dev-Session-DID": "did:plc:devuser",
                },
            )
        assert resp.status_code == 200
        payload = decode_feed_context(resp.json()["feed"][0]["feedContext"])
        assert payload is not None
        assert payload.did == "did:plc:devuser"
        assert payload.lt is False

    @pytest.mark.asyncio
    async def test_record_session_tags_user_and_skips_analytics(self):
        """upsert_user gets is_load_test=True; feed-activity and PostHog skipped."""
        from ...lib.feed_load_records import _record_session

        db = AsyncMock()
        request = MagicMock()
        request.app.state.id_resolver = AsyncMock()
        did_doc = MagicMock()
        did_doc.get_handle.return_value = "lt.bsky.app"
        request.app.state.id_resolver.did.resolve = AsyncMock(return_value=did_doc)

        with (
            patch("app.lib.feed_load_records.upsert_user", new_callable=AsyncMock) as upsert,
            patch(
                "app.lib.feed_load_records.upsert_feed_activity", new_callable=AsyncMock
            ) as activity,
            patch("app.lib.feed_load_records.get_posthog_client", return_value=MagicMock()),
            patch("app.lib.feed_load_records.track_session") as track,
        ):
            await _record_session(
                request, self.LT_DID, "your-feed", db, requested_limit=30, is_load_test=True
            )

        upsert.assert_awaited_once()
        assert upsert.await_args is not None
        assert upsert.await_args.kwargs.get("is_load_test") is True
        activity.assert_not_awaited()
        track.assert_not_called()

    def test_traffic_label_set_per_mode(self):
        """set_traffic is stamped with the right class for a load-test request."""
        with (
            _patch_unranked_your_feed_generators(_make_candidates("p", 3)),
            patch("app.routers.xrpc.set_traffic") as set_traffic,
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
                headers=self._headers(),
            )
        assert resp.status_code == 200
        set_traffic.assert_called_with("load_test")
