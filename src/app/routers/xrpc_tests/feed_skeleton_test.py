"""Tests for getFeedSkeleton first pages and response items."""

import asyncio
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from ...documents import FeedCacheDocument, FeedSnapshotDocument, ModelScoreMeta, PipelineItemMeta
from ...feeds import FEEDS
from ...lib.candidates.base import CandidateResult
from ...lib.feed_context import decode_feed_context
from ...lib.initial_requests import _claim_initial_request, _complete_initial_request
from ...lib.skeleton_items import _skeleton_items
from ...main import app
from ...models import CandidatePost, FeedCursor
from .support import (
    CANDIDATE_ONLY_FEEDS,
    FEED_RKEY,
    FEED_URI,
    FEED_URI_FROM_APPVIEW,
    RANKED_FEED_URI,
    SERVICE_DID,
    _make_candidates,
    _patch_unranked_your_feed_generators,
    _scored_items_meta,
    client,
)

# ---------------------------------------------------------------------------
# /xrpc/app.bsky.feed.getFeedSkeleton
# ---------------------------------------------------------------------------


def test_skeleton_items_support_missing_metadata_and_preserve_load_test_attribution():
    uris = ["at://post/missing", "at://post/legacy", "at://post/imputed", "at://post/scored"]
    items = _skeleton_items(
        uris,
        [
            PipelineItemMeta(at_uri=uris[1]),
            PipelineItemMeta(
                at_uri=uris[2],
                author_did="did:plc:imputed-author",
                model_scores=[ModelScoreMeta(name="heavy_ranker", weight=1.0, score=0.5)],
            ),
            *_scored_items_meta([uris[3]]),
        ],
        user_did="did:plc:testuser",
        feed_name="your-feed",
        request_id="request-with-injected-post",
        load_test=True,
    )

    assert [item.post for item in items] == uris
    for item, expected in zip(
        items,
        [(None, None), (None, None), (None, "did:plc:imputed-author"), (0.0, "did:plc:author0")],
    ):
        assert item.feed_context is not None
        context = decode_feed_context(item.feed_context)
        assert context is not None
        assert context.did == "did:plc:testuser"
        assert context.rid == "request-with-injected-post"
        assert context.lt is True
        assert context.uri == item.post
        assert (context.hrs, context.adid) == expected


def test_skeleton_items_omit_anonymous_tokens_even_with_metadata(monkeypatch):
    monkeypatch.delenv("GE_FEED_CONTEXT_SECRET")
    uris = ["at://post/anonymous"]
    items = _skeleton_items(
        uris,
        _scored_items_meta(uris),
        user_did=None,
        feed_name="random",
        request_id="anonymous-request",
    )

    assert [item.model_dump(by_alias=True, exclude_none=True) for item in items] == [
        {"post": uris[0]}
    ]


class TestGetFeedSkeleton:
    """Tests for the getFeedSkeleton endpoint."""

    @pytest.fixture(autouse=True)
    def _mock_authenticated_user(self):
        """Default to an authenticated caller for non-auth-focused tests."""
        with patch(
            "app.routers.xrpc.verify_auth_header",
            new_callable=AsyncMock,
            return_value="did:plc:testuser",
        ):
            yield

    @pytest.fixture(autouse=True)
    def _mock_firestore_upsert(self):
        """Keep Firestore I/O out of generic feed skeleton tests."""
        with (
            patch("app.lib.feed_load_records.upsert_user", new_callable=AsyncMock),
            patch("app.lib.feed_load_records.upsert_feed_activity", new_callable=AsyncMock),
        ):
            yield

    def _patch_generators(self, primary_candidates, infill_candidates=None):
        """Return a context-manager that patches get_generator.

        ``primary_candidates`` and ``infill_candidates`` are lists of
        ``CandidatePost`` (or ``None`` to simulate an unregistered generator).
        """
        return _patch_unranked_your_feed_generators(
            primary_candidates,
            infill_candidates=infill_candidates,
        )

    # --- basic happy path ---

    def test_returns_200(self):
        with self._patch_generators(_make_candidates("p", 3)):
            resp = client.get("/xrpc/app.bsky.feed.getFeedSkeleton", params={"feed": FEED_URI})
        assert resp.status_code == 200

    def test_returns_feed_items(self):
        with self._patch_generators(_make_candidates("p", 3)):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton", params={"feed": FEED_URI}
            ).json()
        assert len(data["feed"]) == 3
        assert data["feed"][0]["post"] == "at://p/0"

    def test_appview_one_item_check_does_not_create_history_or_consume_accepted_slate(self):
        now = datetime.now(UTC)
        snapshot = FeedSnapshotDocument(
            request_id="appview-check",
            items=["at://p/0"],
            items_meta=[PipelineItemMeta(at_uri="at://p/0")],
            feed_name=FEED_RKEY,
            generated_at=now,
            expires_at=now + timedelta(minutes=10),
        )
        with (
            patch(
                "app.routers.xrpc._run_pipeline_capturing_with_timeout",
                new_callable=AsyncMock,
                return_value=(snapshot, ["at://discarded"]),
            ),
            patch(
                "app.routers.xrpc.claim_accepted_feed_slate",
                new_callable=AsyncMock,
            ) as claim,
            patch(
                "app.routers.xrpc._write_feed_snapshot_background",
                new_callable=AsyncMock,
            ) as write_snapshot,
            patch("app.routers.xrpc._record_session", new_callable=AsyncMock) as record_session,
            patch("app.routers.xrpc._record_discarded", new_callable=AsyncMock) as record_discarded,
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI_FROM_APPVIEW, "limit": 1},
                headers={"User-Agent": "BskyAppView"},
            )

        assert response.status_code == 200
        claim.assert_not_awaited()
        write_snapshot.assert_not_awaited()
        record_session.assert_not_awaited()
        record_discarded.assert_not_awaited()

    def test_appview_one_item_check_stamps_last_check_at(self):
        # The ready-slate shadow metric (issue #633) needs to know when the
        # AppView last polled, since a poll would refresh a stale slate.
        with (
            self._patch_generators(_make_candidates("p", 3)),
            patch("app.routers.xrpc._stamp_feed_activity", new_callable=AsyncMock) as stamp,
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 1},
            )

        assert response.status_code == 200
        stamp.assert_awaited_once()
        assert stamp.await_args is not None
        assert stamp.await_args.args[1:] == ("did:plc:testuser", FEED_RKEY, "last_check_at")

    def test_first_page_reads_exclusions_while_reading_the_user(self):
        # Which exclusions apply depends only on the feed's static config, so the
        # seen/discarded reads start before the user document arrives.
        exclusions_started = asyncio.Event()
        overlapped: list[bool] = []

        async def slow_get_user(*_args, **_kwargs):
            try:
                await asyncio.wait_for(exclusions_started.wait(), timeout=1)
                overlapped.append(True)
            except TimeoutError:
                overlapped.append(False)
            return None

        async def exclusions(*_args, **_kwargs):
            exclusions_started.set()
            return []

        with (
            self._patch_generators(_make_candidates("p", 3)),
            patch("app.routers.xrpc.get_user", side_effect=slow_get_user),
            patch("app.routers.xrpc._generation_exclusions", side_effect=exclusions) as excl,
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
            )

        assert response.status_code == 200
        excl.assert_called_once()
        assert overlapped == [True]

    def test_request_page_size_and_cursor_reach_the_session_record(self):
        # The Bluesky app's surfaces are distinguishable only by the page size
        # they ask for, so the handler must forward the request's own limit and
        # cursor state rather than a pipeline-internal value.
        with (
            self._patch_generators(_make_candidates("p", 3)),
            patch("app.routers.xrpc._record_session", new_callable=AsyncMock) as record_session,
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 12},
            )

        assert response.status_code == 200
        assert record_session.await_args is not None
        assert record_session.await_args.kwargs["requested_limit"] == 12
        assert record_session.await_args.kwargs["is_initial_load"] is True

    def test_all_one_item_requests_skip_feed_history(self):
        with (
            self._patch_generators(_make_candidates("p", 3)),
            patch(
                "app.routers.xrpc.claim_accepted_feed_slate",
                new_callable=AsyncMock,
                return_value=None,
            ),
            patch(
                "app.routers.xrpc._write_feed_snapshot_background",
                new_callable=AsyncMock,
            ) as write_snapshot,
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 1},
            )

        assert response.status_code == 200
        write_snapshot.assert_not_awaited()

    def test_accepted_slate_is_served_in_order_across_cursor_pages(self):
        from ...lib.feed_generation_config import _configured_generation

        request_id = "accepted-settings-slate"
        uris = [f"at://accepted/{index}" for index in range(15)]
        app.state.feed_cache._docs[request_id] = FeedCacheDocument(
            items=uris,
            items_meta=[PipelineItemMeta(at_uri=uri) for uri in uris],
            user_did="did:plc:testuser",
            feed_name=FEED_RKEY,
            generated_at=datetime.now(UTC),
            expires_at=datetime.now(UTC) + timedelta(minutes=10),
            mode="accepted",
            preference_fingerprint=_configured_generation(FEED_RKEY, None).preference_fingerprint,
        )

        with (
            patch(
                "app.routers.xrpc.claim_accepted_feed_slate",
                new_callable=AsyncMock,
                return_value=request_id,
            ) as claim,
            patch(
                "app.routers.xrpc._write_feed_snapshot_background",
                new_callable=AsyncMock,
            ) as write_snapshot,
            patch(
                "app.routers.xrpc._run_pipeline_capturing_with_timeout",
                new_callable=AsyncMock,
            ) as pipeline,
        ):
            first = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 9},
            ).json()
            refreshed = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                # The first request is complete, so this identical shape is a
                # real refresh. Accepted-slate grace remains independent.
                params={"feed": FEED_URI, "limit": 9},
            ).json()

        second = client.get(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            params={"feed": FEED_URI, "limit": 2, "cursor": first["cursor"]},
        ).json()

        assert [item["post"] for item in first["feed"]] == uris[:9]
        assert [item["post"] for item in refreshed["feed"]] == uris[:9]
        assert [item["post"] for item in second["feed"]] == uris[9:11]
        assert claim.await_count == 2
        claim_call = claim.await_args
        assert claim_call is not None
        assert claim_call.args[1:] == ("did:plc:testuser", FEED_RKEY)
        assert claim_call.kwargs == {
            "claim_grace_seconds": 5,
            "cache_ttl_seconds": 600,
        }
        assert write_snapshot.await_count == 2
        pipeline.assert_not_awaited()

    def test_accepted_ranked_slate_keeps_the_pinned_post_outside_its_order(self):
        request_id = "accepted-ranked-slate"
        uris = [f"at://accepted/{index}" for index in range(10)]
        app.state.feed_cache._docs[request_id] = FeedCacheDocument(
            items=uris,
            items_meta=[PipelineItemMeta(at_uri=uri) for uri in uris],
            user_did="did:plc:testuser",
            feed_name="your-feed",
            generated_at=datetime.now(UTC),
            expires_at=datetime.now(UTC) + timedelta(minutes=10),
            mode="accepted",
        )

        with (
            patch(
                "app.routers.xrpc.claim_accepted_feed_slate",
                new_callable=AsyncMock,
                return_value=request_id,
            ),
            patch(
                "app.routers.xrpc._write_feed_snapshot_background",
                new_callable=AsyncMock,
            ),
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI, "limit": 9},
            ).json()

        assert [item["post"] for item in response["feed"]] == [
            FEEDS["your-feed"].pinned_post_uri,
            *uris[:8],
        ]
        assert FeedCursor.decode(response["cursor"]).offset == 8

    def test_seen_uris_excluded_on_fresh_request(self):
        """A fresh feed load excludes the user's recently-seen posts."""
        primary_gen = AsyncMock()
        primary_gen.generate.return_value = CandidateResult(
            generator_name="two_tower",
            candidates=_make_candidates("p", 2),
        )
        followed_gen = AsyncMock()
        followed_gen.generate.return_value = CandidateResult(
            generator_name="followed_users",
            candidates=[],
        )
        network_likes_gen = AsyncMock()
        network_likes_gen.generate.return_value = CandidateResult(
            generator_name="network_likes",
            candidates=[],
        )
        infill_gen = AsyncMock()
        infill_gen.generate.return_value = CandidateResult(
            generator_name="popularity",
            candidates=[],
        )

        def fake_get(name):
            return {
                "two_tower": primary_gen,
                "followed_users": followed_gen,
                "network_likes": network_likes_gen,
                "popularity": infill_gen,
            }.get(name)

        with (
            patch("app.lib.candidates.generate.get_generator", side_effect=fake_get),
            patch(
                "app.lib.exclusions.get_recent_seen_uris",
                new_callable=AsyncMock,
                return_value=["at://seen/1", "at://seen/2"],
            ),
        ):
            resp = client.get("/xrpc/app.bsky.feed.getFeedSkeleton", params={"feed": FEED_URI})

        assert resp.status_code == 200
        assert primary_gen.generate.call_args.kwargs.get("exclude_uris") == [
            "at://seen/1",
            "at://seen/2",
        ]

    def test_seen_not_excluded_when_feed_disables_it(self, monkeypatch):
        """A feed with exclude_seen_posts off neither fetches nor excludes seen posts."""
        monkeypatch.setattr(FEEDS[FEED_RKEY], "exclude_seen_posts", False)

        primary_gen = AsyncMock()
        primary_gen.generate.return_value = CandidateResult(
            generator_name="two_tower",
            candidates=_make_candidates("p", 2),
        )
        followed_gen = AsyncMock()
        followed_gen.generate.return_value = CandidateResult(
            generator_name="followed_users",
            candidates=[],
        )
        network_likes_gen = AsyncMock()
        network_likes_gen.generate.return_value = CandidateResult(
            generator_name="network_likes",
            candidates=[],
        )
        infill_gen = AsyncMock()
        infill_gen.generate.return_value = CandidateResult(
            generator_name="popularity",
            candidates=[],
        )

        def fake_get(name):
            return {
                "two_tower": primary_gen,
                "followed_users": followed_gen,
                "network_likes": network_likes_gen,
                "popularity": infill_gen,
            }.get(name)

        with (
            patch("app.lib.candidates.generate.get_generator", side_effect=fake_get),
            patch("app.lib.exclusions.get_recent_seen_uris", new_callable=AsyncMock) as seen_fetch,
        ):
            resp = client.get("/xrpc/app.bsky.feed.getFeedSkeleton", params={"feed": FEED_URI})

        assert resp.status_code == 200
        seen_fetch.assert_not_called()
        assert not primary_gen.generate.call_args.kwargs.get("exclude_uris")

    # --- feedContext ---

    def test_items_carry_signed_feed_context(self):
        from app.lib.feed_context import decode_feed_context

        with self._patch_generators(_make_candidates("p", 3)):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton", params={"feed": FEED_URI}
            ).json()

        for item in data["feed"]:
            payload = decode_feed_context(item["feedContext"])
            assert payload is not None
            assert payload.did == "did:plc:testuser"
            assert payload.feed == FEED_RKEY

    def test_all_items_share_one_request_id(self):
        from app.lib.feed_context import decode_feed_context

        with self._patch_generators(_make_candidates("p", 3)):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton", params={"feed": FEED_URI}
            ).json()

        payloads = [decode_feed_context(i["feedContext"]) for i in data["feed"]]
        assert all(p is not None for p in payloads)
        rids = {p.rid for p in payloads if p is not None}
        assert len(rids) == 1

    def test_sequential_initial_requests_start_new_sessions_immediately(self):
        candidates = _make_candidates("p", 8)
        with (
            self._patch_generators(candidates) as mock_get,
            patch(
                "app.lib.feed_load_records.merge_feed_snapshot",
                new_callable=AsyncMock,
                return_value=False,
            ) as snapshot_write,
        ):
            first = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 9},
            )
            second = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 9},
            )

        first_context = decode_feed_context(first.json()["feed"][0]["feedContext"])
        second_context = decode_feed_context(second.json()["feed"][0]["feedContext"])
        assert first_context is not None
        assert second_context is not None
        assert first_context.rid != second_context.rid
        assert mock_get.side_effect("two_tower").generate.await_count == 2
        assert snapshot_write.await_count == 2

    def test_overlapping_initial_requests_share_only_until_completion(self):

        args = ("did:plc:testuser", FEED_RKEY, 3)
        is_leader, leader_future = _claim_initial_request(*args, False)
        is_follower, follower_future = _claim_initial_request(*args, False)
        is_load_test_leader, load_test_future = _claim_initial_request(*args, True)

        assert is_leader is True
        assert is_follower is False
        assert follower_future is leader_future
        assert is_load_test_leader is True
        assert load_test_future is not leader_future

        response = MagicMock()
        _complete_initial_request(*args, False, leader_future, response=response)
        assert leader_future.result() is response

        is_next_leader, next_future = _claim_initial_request(*args, False)
        assert is_next_leader is True
        assert next_future is not leader_future

        _complete_initial_request(*args, False, next_future, response=MagicMock())
        _complete_initial_request(*args, True, load_test_future, response=MagicMock())

    # --- rkey matching ---

    def test_matches_feed_by_rkey_regardless_of_did(self):
        """The AppView sends the publisher DID, not the service DID."""
        with self._patch_generators(_make_candidates("p", 2)):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI_FROM_APPVIEW},
            )
        assert resp.status_code == 200
        assert len(resp.json()["feed"]) == 2

    def test_matches_feed_by_internal_rkey(self):
        """Feeds published under their Caterpie internal_rkey are still served."""
        feed_cfg = FEEDS["unranked-your-feed"]
        internal_uri = f"at://{SERVICE_DID}/app.bsky.feed.generator/{feed_cfg.internal_rkey}"
        with self._patch_generators(_make_candidates("p", 2)):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": internal_uri},
            )
        assert resp.status_code == 200
        assert len(resp.json()["feed"]) == 2

    # --- unknown feed ---

    def test_unknown_feed_returns_400(self):
        with self._patch_generators([]):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": f"at://{SERVICE_DID}/app.bsky.feed.generator/nonexistent"},
            )
        assert resp.status_code == 400

    def test_malformed_feed_uri_returns_400(self):
        with self._patch_generators([]):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": "not-a-valid-uri"},
            )
        assert resp.status_code == 400

    def test_wrong_collection_returns_400(self):
        with self._patch_generators([]):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": f"at://{SERVICE_DID}/app.bsky.feed.post/{FEED_RKEY}"},
            )
        assert resp.status_code == 400

    # --- cursor is excluded when None ---

    def test_cursor_omitted_when_none(self):
        """AT Protocol requires cursor to be absent, not null.

        A fresh request that generates nothing is the no-cursor case (any
        non-empty slate now issues a cursor so paging can restart the session).
        """
        with self._patch_generators([]):
            resp = client.get("/xrpc/app.bsky.feed.getFeedSkeleton", params={"feed": FEED_URI})
        assert "cursor" not in resp.json()

    # --- limit ---

    def test_respects_limit_parameter(self):
        with self._patch_generators(_make_candidates("p", 10)):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 3},
            ).json()
        assert len(data["feed"]) == 3

    def test_default_limit_is_30(self):
        with self._patch_generators(_make_candidates("p", 50)):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI},
            ).json()
        assert len(data["feed"]) == 30

    @pytest.mark.parametrize(
        ("limit", "expected"),
        (
            (10, 50),
            (20, 100),
            (30, 150),
            (50, 200),
        ),
    )
    def test_candidate_batch_size(self, limit, expected):
        from ...lib.cursor_session import _batch_size

        assert _batch_size(limit) == expected

    # --- de-duplication ---

    def test_deduplicates_by_at_uri(self):
        duped = [
            CandidatePost(
                at_uri="at://dup/1",
                content="a",
                minilm_l12_embedding=None,
                score=None,
                generator_name="g",
            ),
            CandidatePost(
                at_uri="at://dup/1",
                content="a",
                minilm_l12_embedding=None,
                score=None,
                generator_name="g",
            ),
            CandidatePost(
                at_uri="at://dup/2",
                content="b",
                minilm_l12_embedding=None,
                score=None,
                generator_name="g",
            ),
        ]
        with self._patch_generators(duped):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton", params={"feed": FEED_URI}
            ).json()
        uris = [item["post"] for item in data["feed"]]
        assert uris == ["at://dup/1", "at://dup/2"]

    # --- infill ---

    def test_infill_called_when_primary_short(self):
        primary = _make_candidates("prim", 2, "two_tower")
        infill = _make_candidates("infill", 5, "popularity")
        with self._patch_generators(primary, infill):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 5},
            ).json()
        posts = [item["post"] for item in data["feed"]]
        assert "at://prim/0" in posts
        assert "at://infill/0" in posts
        assert len(posts) == 5

    def test_infill_not_called_when_primary_sufficient(self):
        # The pipeline pre-generates a batch larger than limit (limit * 5),
        # so we supply enough candidates to cover the full batch.
        primary = _make_candidates("prim", 25, "two_tower")
        with self._patch_generators(primary) as mock_get:
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 5},
            ).json()
        assert len(data["feed"]) == 5
        # popularity is a primary generator for this feed; no extra infill call should happen.
        popularity_gen = mock_get.side_effect("popularity")
        popularity_gen.generate.assert_awaited_once()

    def test_unranked_your_feed_uses_followed_users_generator(self):
        two_tower = _make_candidates("tower", 3, "two_tower")
        followed = _make_candidates("followed", 3, "followed_users")

        with _patch_unranked_your_feed_generators(
            two_tower,
            followed_users_candidates=followed,
        ) as mock_get:
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 6},
            ).json()

        posts = [item["post"] for item in data["feed"]]
        assert "at://tower/0" in posts
        assert "at://followed/0" in posts
        mock_get.side_effect("followed_users").generate.assert_awaited_once()

    # --- primary generator failure ---

    def test_primary_failure_falls_back_to_infill(self):
        """If primary raises, we still get infill results.

        The XRPC handler installs a PipelineContext for every render, so a failing
        primary generator is recorded as a degradation event rather than raising,
        and the feed is served with partial results from infill/other generators.
        """
        infill = _make_candidates("infill", 3, "popularity")

        primary_gen = AsyncMock()
        primary_gen.generate.side_effect = RuntimeError("ES down")

        infill_gen = AsyncMock()
        infill_gen.generate.return_value = CandidateResult(
            generator_name="popularity",
            candidates=infill,
        )

        followed_users_gen = AsyncMock()
        followed_users_gen.generate.return_value = CandidateResult(
            generator_name="followed_users",
            candidates=[],
        )
        network_likes_gen = AsyncMock()
        network_likes_gen.generate.return_value = CandidateResult(
            generator_name="network_likes",
            candidates=[],
        )

        def fake_get(name):
            return {
                "two_tower": primary_gen,
                "followed_users": followed_users_gen,
                "network_likes": network_likes_gen,
                "popularity": infill_gen,
            }.get(name)

        with patch("app.lib.candidates.generate.get_generator", side_effect=fake_get):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": FEED_URI, "limit": 5},
            ).json()

        assert len(data["feed"]) == 3
        assert data["feed"][0]["post"] == "at://infill/0"

    # --- empty feed ---

    def test_empty_feed_returns_empty_list(self):
        with self._patch_generators([]):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton", params={"feed": FEED_URI}
            ).json()
        assert data["feed"] == []

    # --- MMR diversification ---

    def test_same_author_candidates_are_spread_in_feed(self):
        """MMR should interleave candidates from the same author with others."""
        candidates = [
            CandidatePost(
                at_uri="at://alice/1",
                score=1.0,
                author_did="did:plc:alice",
                content=None,
                minilm_l12_embedding=None,
                generator_name="g",
            ),
            CandidatePost(
                at_uri="at://alice/2",
                score=0.9,
                author_did="did:plc:alice",
                content=None,
                minilm_l12_embedding=None,
                generator_name="g",
            ),
            CandidatePost(
                at_uri="at://alice/3",
                score=0.8,
                author_did="did:plc:alice",
                content=None,
                minilm_l12_embedding=None,
                generator_name="g",
            ),
            CandidatePost(
                at_uri="at://bob/1",
                score=0.5,
                author_did="did:plc:bob",
                content=None,
                minilm_l12_embedding=None,
                generator_name="g",
            ),
        ]
        with self._patch_generators(candidates):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton", params={"feed": FEED_URI}
            ).json()
        uris = [item["post"] for item in data["feed"]]
        assert uris[0] == "at://alice/1"
        assert uris.index("at://bob/1") < uris.index("at://alice/2")

    # --- posts with no at_uri are skipped ---

    def test_posts_without_at_uri_are_skipped(self):
        candidates = [
            CandidatePost(
                at_uri=None,
                content="no uri",
                minilm_l12_embedding=None,
                score=None,
                generator_name="g",
            ),
            CandidatePost(
                at_uri="at://good/1",
                content="has uri",
                minilm_l12_embedding=None,
                score=None,
                generator_name="g",
            ),
        ]
        with self._patch_generators(candidates):
            data = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton", params={"feed": FEED_URI}
            ).json()
        assert len(data["feed"]) == 1
        assert data["feed"][0]["post"] == "at://good/1"


# ---------------------------------------------------------------------------
# Candidate-generator-only feeds
# ---------------------------------------------------------------------------


class TestCandidateGeneratorOnlyFeeds:
    """Tests for private feeds that expose one candidate generator directly."""

    @pytest.fixture(autouse=True)
    def _mock_authenticated_user(self):
        with patch(
            "app.routers.xrpc.verify_auth_header",
            new_callable=AsyncMock,
            return_value="did:plc:testuser",
        ):
            yield

    @pytest.fixture(autouse=True)
    def _mock_firestore_upsert(self):
        with (
            patch("app.lib.feed_load_records.upsert_user", new_callable=AsyncMock),
            patch("app.lib.feed_load_records.upsert_feed_activity", new_callable=AsyncMock),
        ):
            yield

    @pytest.mark.parametrize("feed_name,expected_generator", CANDIDATE_ONLY_FEEDS)
    def test_routes_to_expected_generator(self, feed_name, expected_generator):
        generator_mocks = {}
        for _, generator_name in CANDIDATE_ONLY_FEEDS:
            gen = AsyncMock()
            gen.generate.return_value = CandidateResult(
                generator_name=generator_name,
                candidates=[
                    CandidatePost(
                        at_uri=f"at://{generator_name}/{i}",
                        content=f"post {i}",
                        minilm_l12_embedding="fake-embedding",
                        score=None,
                        generator_name=generator_name,
                    )
                    for i in range(2)
                ],
            )
            generator_mocks[generator_name] = gen

        with patch(
            "app.lib.candidates.generate.get_generator",
            side_effect=lambda name: generator_mocks.get(name),
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={
                    "feed": f"at://{SERVICE_DID}/app.bsky.feed.generator/{feed_name}",
                    "limit": 3,
                },
            )

        assert resp.status_code == 200
        posts = [item["post"] for item in resp.json()["feed"]]
        assert posts == [f"at://{expected_generator}/0", f"at://{expected_generator}/1"]
        generator_mocks[expected_generator].generate.assert_awaited_once()
        for generator_name, gen in generator_mocks.items():
            if generator_name != expected_generator:
                gen.generate.assert_not_awaited()
