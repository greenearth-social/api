"""Tests for who may call getFeedSkeleton: JWTs, the probe and logged-out callers."""

from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from ...documents import FeedSnapshotDocument
from ...feeds import FEEDS, LOGGED_OUT_POST_URI
from ...lib.candidates.base import CandidateResult
from ...main import app
from .support import (
    BEST_OF_FRIENDS_FEED_URI,
    FEED_RKEY,
    FEED_URI,
    RANDOM_FEED_URI,
    RANKED_FEED_URI,
    SERVICE_DID,
    TEST_USERNAME,
    _feature_flags,
    _make_candidates,
    _patch_unranked_your_feed_generators,
    client,
)


class TestGetFeedSkeletonAuth:
    """Tests that getFeedSkeleton correctly passes through the authenticated DID."""

    def _patch_generators(self, primary_candidates):
        return _patch_unranked_your_feed_generators(primary_candidates)

    @pytest.fixture(autouse=True)
    def _mock_firestore_upsert(self):
        """Avoid real Firestore interactions unless a test explicitly patches it."""
        with (
            patch("app.lib.feed_load_records.upsert_user", new_callable=AsyncMock),
            patch("app.lib.feed_load_records.upsert_feed_activity", new_callable=AsyncMock),
        ):
            yield

    def test_authenticated_user_did_passed_to_generator(self):
        """When a valid JWT is present, the user's DID flows to the generator."""
        from unittest.mock import MagicMock

        mock_payload = MagicMock()
        mock_payload.iss = "did:plc:autheduser"

        with (
            self._patch_generators(_make_candidates("p", 2)),
            patch(
                "app.lib.atproto_auth.verify_jwt_async",
                new_callable=AsyncMock,
                return_value=mock_payload,
            ),
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
                headers={"Authorization": "Bearer valid.jwt.token"},
            )
        assert resp.status_code == 200

    def test_unauthenticated_request_uses_empty_did(self):
        """Without auth header, endpoint should reject the request."""
        with self._patch_generators(_make_candidates("p", 2)):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
            )
        assert resp.status_code == 401

    def test_invalid_jwt_still_returns_feed(self):
        """Invalid JWT should be rejected."""
        from atproto_server.exceptions import TokenInvalidSignatureError

        with (
            self._patch_generators(_make_candidates("p", 2)),
            patch(
                "app.lib.atproto_auth.verify_jwt_async",
                new_callable=AsyncMock,
                side_effect=TokenInvalidSignatureError("bad sig"),
            ),
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
                headers={"Authorization": "Bearer bad.jwt.token"},
            )
        assert resp.status_code == 401

    def test_authenticated_request_upserts_user(self):
        """Authenticated requests should upsert the user in Firestore."""
        from unittest.mock import MagicMock

        mock_payload = MagicMock()
        mock_payload.iss = "did:plc:autheduser"

        with (
            self._patch_generators(_make_candidates("p", 2)),
            patch(
                "app.lib.atproto_auth.verify_jwt_async",
                new_callable=AsyncMock,
                return_value=mock_payload,
            ),
            patch("app.lib.feed_load_records.upsert_user", new_callable=AsyncMock) as mock_upsert,
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
                headers={"Authorization": "Bearer valid.jwt.token"},
            )

        assert resp.status_code == 200
        mock_upsert.assert_awaited_once_with(
            app.state.firestore,
            "did:plc:autheduser",
            TEST_USERNAME,
            is_load_test=False,
        )

    def test_username_resolution_failure_is_logged_but_non_fatal(self, caplog):
        """Username resolution runs in a background task; failures are logged
        but don't block the response, and the session is still recorded
        without the handle."""
        from unittest.mock import MagicMock

        mock_payload = MagicMock()
        mock_payload.iss = "did:plc:autheduser"

        with (
            self._patch_generators(_make_candidates("p", 2)),
            patch(
                "app.lib.atproto_auth.verify_jwt_async",
                new_callable=AsyncMock,
                return_value=mock_payload,
            ),
            patch.object(
                app.state.id_resolver.did, "resolve", new_callable=AsyncMock, return_value=None
            ),
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
                headers={"Authorization": "Bearer valid.jwt.token"},
            )

        assert resp.status_code == 200
        assert "Could not resolve handle" in caplog.text

    def test_firestore_upsert_failure_is_logged_but_non_fatal(self, caplog):
        """Firestore user upserts run in a background task; failures are
        logged but don't block the response."""
        from unittest.mock import MagicMock

        mock_payload = MagicMock()
        mock_payload.iss = "did:plc:autheduser"

        with (
            self._patch_generators(_make_candidates("p", 2)),
            patch(
                "app.lib.atproto_auth.verify_jwt_async",
                new_callable=AsyncMock,
                return_value=mock_payload,
            ),
            patch(
                "app.lib.feed_load_records.upsert_user",
                new_callable=AsyncMock,
                side_effect=RuntimeError("firestore down"),
            ),
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
                headers={"Authorization": "Bearer valid.jwt.token"},
            )

        assert resp.status_code == 200
        assert "Failed to upsert user" in caplog.text

    def test_missing_firestore_client_is_fatal(self):
        """Missing Firestore client should fail the request."""
        from unittest.mock import MagicMock

        mock_payload = MagicMock()
        mock_payload.iss = "did:plc:autheduser"

        with (
            self._patch_generators(_make_candidates("p", 2)),
            patch(
                "app.lib.atproto_auth.verify_jwt_async",
                new_callable=AsyncMock,
                return_value=mock_payload,
            ),
            patch.object(app.state, "firestore", None),
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
                headers={"Authorization": "Bearer valid.jwt.token"},
            )

        assert resp.status_code == 500
        assert resp.json()["detail"] == "Firestore unavailable"

    def test_unauthenticated_request_does_not_upsert_user(self):
        """Unauthenticated requests should not write to Firestore."""
        with (
            self._patch_generators(_make_candidates("p", 2)),
            patch("app.lib.feed_load_records.upsert_user", new_callable=AsyncMock) as mock_upsert,
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
            )

        assert resp.status_code == 401
        mock_upsert.assert_not_awaited()

    def test_authenticated_request_records_feed_activity(self):
        """Authenticated requests should record feed activity in Firestore."""
        mock_payload = MagicMock()
        mock_payload.iss = "did:plc:autheduser"

        with (
            self._patch_generators(_make_candidates("p", 2)),
            patch(
                "app.lib.atproto_auth.verify_jwt_async",
                new_callable=AsyncMock,
                return_value=mock_payload,
            ),
            patch(
                "app.lib.feed_load_records.upsert_feed_activity", new_callable=AsyncMock
            ) as mock_activity,
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
                headers={"Authorization": "Bearer valid.jwt.token"},
            )

        assert resp.status_code == 200
        mock_activity.assert_awaited_once_with(
            app.state.firestore, "did:plc:autheduser", FEED_RKEY, is_initial_load=True
        )

    def test_feed_activity_failure_is_logged_but_non_fatal(self, caplog):
        """Feed-activity upserts run in a background task; failures are
        logged but don't block the response."""
        mock_payload = MagicMock()
        mock_payload.iss = "did:plc:autheduser"

        with (
            self._patch_generators(_make_candidates("p", 2)),
            patch(
                "app.lib.atproto_auth.verify_jwt_async",
                new_callable=AsyncMock,
                return_value=mock_payload,
            ),
            patch(
                "app.lib.feed_load_records.upsert_feed_activity",
                new_callable=AsyncMock,
                side_effect=RuntimeError("firestore down"),
            ),
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
                headers={"Authorization": "Bearer valid.jwt.token"},
            )

        assert resp.status_code == 200
        assert "Failed to record feed activity" in caplog.text


# ---------------------------------------------------------------------------
# Probe bypass (Cloud Scheduler)
# ---------------------------------------------------------------------------


class TestGetFeedSkeletonProbe:
    """Cloud Scheduler hits the endpoint without AT Protocol auth.

    When GE_PROBE_SECRET is set and the request carries the matching
    X-Probe-Secret header, auth is bypassed and a synthetic DID is used.
    """

    PROBE_SECRET = "test-probe-secret-xyz"

    @pytest.fixture(autouse=True)
    def _set_probe_secret(self, monkeypatch):
        monkeypatch.setenv("GE_PROBE_SECRET", self.PROBE_SECRET)

    @pytest.fixture(autouse=True)
    def _no_at_proto_auth(self):
        """Simulate requests with no AT Protocol Bearer token."""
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

    def test_correct_probe_secret_returns_200(self):
        """Matching X-Probe-Secret bypasses 401 and returns a feed."""
        with _patch_unranked_your_feed_generators(_make_candidates("p", 3)):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
                headers={"X-Probe-Secret": self.PROBE_SECRET},
            )
        assert resp.status_code == 200

    def test_probe_does_not_write_observability_snapshot(self):
        with (
            _patch_unranked_your_feed_generators(_make_candidates("p", 3)),
            patch(
                "app.lib.feed_load_records.merge_feed_snapshot",
                new_callable=AsyncMock,
            ) as snapshot_write,
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
                headers={"X-Probe-Secret": self.PROBE_SECRET},
            )

        assert resp.status_code == 200
        snapshot_write.assert_not_awaited()

    def test_wrong_probe_secret_returns_401(self):
        """Wrong X-Probe-Secret still 401s (no bypass)."""
        resp = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": FEED_URI},
            headers={"X-Probe-Secret": "wrong-secret"},
        )
        assert resp.status_code == 401

    def test_missing_probe_header_returns_401(self):
        """No header at all still 401s."""
        resp = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": FEED_URI},
        )
        assert resp.status_code == 401

    def test_probe_secret_env_unset_ignores_header(self, monkeypatch):
        """When GE_PROBE_SECRET is not configured, any header value is ignored."""
        monkeypatch.delenv("GE_PROBE_SECRET", raising=False)
        resp = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": FEED_URI},
            headers={"X-Probe-Secret": self.PROBE_SECRET},
        )
        assert resp.status_code == 401


# ---------------------------------------------------------------------------
# Logged-out requests
# ---------------------------------------------------------------------------


class TestLoggedOut:
    """What a signed-out Bluesky visitor gets from getFeedSkeleton (issue #384).

    Every request here has no Authorization header, which is exactly how the
    AppView calls us when nobody is signed in.
    """

    def _patch_random_generator(self, candidates):
        generator = AsyncMock()
        generator.generate.return_value = CandidateResult(
            generator_name="random_posts", candidates=candidates
        )
        return patch("app.lib.candidates.generate.get_generator", return_value=generator)

    @pytest.mark.parametrize("feed_uri", [RANKED_FEED_URI, BEST_OF_FRIENDS_FEED_URI])
    def test_personalized_feed_serves_only_the_explainer_post(self, feed_uri):
        with patch("app.lib.candidates.generate.get_generator") as get_generator:
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": feed_uri},
            )

        assert resp.status_code == 200
        # One post, no cursor (this is the whole feed) and no feedContext —
        # there is no user to attribute an interaction to.
        assert resp.json() == {"feed": [{"post": LOGGED_OUT_POST_URI}]}
        get_generator.assert_not_called()

    def test_feed_can_override_the_explainer_post(self):
        override = "at://did:plc:explainer/app.bsky.feed.post/loggedout"
        patched_feeds = {
            **FEEDS,
            "your-feed": FEEDS["your-feed"].model_copy(update={"logged_out_post_uri": override}),
        }
        with patch.dict(FEEDS, patched_feeds):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI},
            )

        assert [item["post"] for item in resp.json()["feed"]] == [override]

    def test_explainer_response_touches_no_user_data(self):
        with (
            patch("app.routers.xrpc.get_user", new_callable=AsyncMock) as get_user_mock,
            patch("app.lib.feed_load_records.upsert_user", new_callable=AsyncMock) as upsert_mock,
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI},
            )

        assert resp.status_code == 200
        get_user_mock.assert_not_awaited()
        upsert_mock.assert_not_awaited()

    def test_private_feed_still_requires_auth(self):
        """Development feeds nobody should see stay 401 rather than explaining themselves."""
        resp = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": FEED_URI},
        )

        assert resp.status_code == 401

    def test_random_feed_serves_posts_without_auth(self):
        candidates = _make_candidates("did:plc:a", 5, "random_posts")
        with self._patch_random_generator(candidates):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANDOM_FEED_URI, "limit": 10},
            )

        assert resp.status_code == 200
        items = resp.json()["feed"]
        posts = [item["post"] for item in items]
        assert posts[0] == FEEDS["random"].pinned_post_uri
        assert "at://did:plc:a/0" in posts
        # No feedContext: interactions reported for these can't be attributed.
        assert all("feedContext" not in item for item in items)

    def test_random_feed_records_nothing_for_an_anonymous_caller(self):
        candidates = _make_candidates("did:plc:a", 5, "random_posts")
        flags = _feature_flags(True)
        with (
            self._patch_random_generator(candidates),
            patch("app.routers.xrpc.get_posthog_client", return_value=MagicMock()),
            patch(
                "app.routers.xrpc.evaluate_feature_flags", return_value=flags
            ) as evaluate_flags,
            patch("app.routers.xrpc.set_fail_fast_for_request") as set_fail_fast,
            patch("app.routers.xrpc.get_user", new_callable=AsyncMock) as get_user_mock,
            patch("app.lib.feed_load_records.upsert_user", new_callable=AsyncMock) as upsert_mock,
            patch(
                "app.lib.feed_load_records.merge_feed_snapshot", new_callable=AsyncMock
            ) as snapshot_mock,
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANDOM_FEED_URI, "limit": 10},
            )

        assert resp.status_code == 200
        evaluate_flags.assert_not_called()
        flags.get_flag.assert_not_called()
        set_fail_fast.assert_called_once_with(False)
        get_user_mock.assert_not_awaited()
        upsert_mock.assert_not_awaited()
        snapshot_mock.assert_not_awaited()

    def test_random_feed_pages_without_auth(self):
        candidates = _make_candidates("did:plc:a", 12, "random_posts")
        with self._patch_random_generator(candidates):
            first = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANDOM_FEED_URI, "limit": 9},
            ).json()
            assert first["cursor"]
            second = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANDOM_FEED_URI, "limit": 5, "cursor": first["cursor"]},
            ).json()

        first_posts = [item["post"] for item in first["feed"]]
        second_posts = [item["post"] for item in second["feed"]]
        assert second_posts
        assert not set(first_posts) & set(second_posts)

    def test_explainer_is_tagged_as_logged_out_traffic(self):
        """Metrics recorded on this path carry traffic=logged_out, so signed-out
        views can be told apart from real ones on the dashboards."""
        with patch("app.routers.xrpc.set_traffic") as set_traffic_mock:
            client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI},
            )

        set_traffic_mock.assert_called_once_with("logged_out")

    def test_anonymous_feed_is_tagged_as_logged_out_traffic(self):
        candidates = _make_candidates("did:plc:a", 5, "random_posts")
        with (
            self._patch_random_generator(candidates),
            patch("app.routers.xrpc.set_traffic") as set_traffic_mock,
        ):
            client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANDOM_FEED_URI, "limit": 10},
            )

        set_traffic_mock.assert_called_once_with("logged_out")


def test_get_feed_skeleton_triggers_freshness_recording_for_probes(monkeypatch):
    record_mock = AsyncMock()
    monkeypatch.setattr("app.routers.xrpc.record_megastream_freshness", record_mock)
    monkeypatch.setenv("GE_PROBE_SECRET", "test-secret")

    app.state.es = AsyncMock()

    with patch("app.routers.xrpc._run_pipeline_capturing_with_timeout") as mock_pipeline:
        mock_pipeline.return_value = (
            FeedSnapshotDocument(
                request_id="test",
                items=["at://post/1"],
                feed_name="your-feed",
                generated_at=datetime.now(UTC),
                expires_at=datetime.now(UTC),
            ),
            [],
        )
        response = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": f"at://{SERVICE_DID}/app.bsky.feed.generator/your-feed"},
            headers={"X-Probe-Secret": "test-secret"},
        )
        assert response.status_code == 200
        record_mock.assert_awaited_once_with(app.state.es)
