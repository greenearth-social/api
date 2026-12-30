"""Tests for the pinned, survey and favorite video posts through getFeedSkeleton."""

from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, patch

from ...documents import FeedCacheDocument, UserDocument
from ...feeds import FEEDS
from ...lib.candidates.base import CandidateResult
from ...lib.feed_cache import InMemoryFeedCache
from ...main import app
from ...models import CandidatePost, FeedCursor
from .support import RANDOM_FEED_RKEY, RANDOM_FEED_URI, RANKED_FEED_URI, _make_candidates, client

# ---------------------------------------------------------------------------
# Pinned post
# ---------------------------------------------------------------------------


class TestPinnedPost:
    PINNED_URI = "at://did:plc:pinauthor/app.bsky.feed.post/pinnedpost"

    def _make_random_feed_with_pin(self):
        cfg = FEEDS["random"].model_copy(update={"pinned_post_uri": self.PINNED_URI})
        return {"random": cfg, **{k: v for k, v in FEEDS.items() if k != "random"}}

    @patch(
        "app.routers.xrpc.verify_auth_header",
        new_callable=AsyncMock,
        return_value="did:plc:testuser",
    )
    @patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=None)
    @patch("app.lib.feed_load_records.upsert_user", new_callable=AsyncMock)
    @patch("app.lib.feed_load_records.upsert_feed_activity", new_callable=AsyncMock)
    def test_pinned_post_is_first_on_first_page(self, *mocks):
        """Pinned post appears as the first item when no cursor is sent."""

        candidates = _make_candidates("did:plc:a", 5, "random_posts")
        random_gen = AsyncMock()
        random_gen.generate.return_value = CandidateResult(
            generator_name="random_posts", candidates=candidates
        )

        def fake_get_generator(name):
            return random_gen if name == "random_posts" else None

        patched_feeds = self._make_random_feed_with_pin()
        with (
            patch("app.lib.candidates.generate.get_generator", side_effect=fake_get_generator),
            patch.dict(FEEDS, patched_feeds),
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANDOM_FEED_URI, "limit": 10},
            )

        assert resp.status_code == 200
        assert resp.json()["feed"][0]["post"] == self.PINNED_URI

    @patch(
        "app.routers.xrpc.verify_auth_header",
        new_callable=AsyncMock,
        return_value="did:plc:testuser",
    )
    @patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=None)
    @patch("app.lib.feed_load_records.upsert_user", new_callable=AsyncMock)
    @patch("app.lib.feed_load_records.upsert_feed_activity", new_callable=AsyncMock)
    def test_pinned_post_is_excluded_from_observability_snapshot(self, *mocks):
        candidates = _make_candidates("did:plc:a", 12, "random_posts")
        random_gen = AsyncMock()
        random_gen.generate.return_value = CandidateResult(
            generator_name="random_posts", candidates=candidates
        )
        patched_feeds = self._make_random_feed_with_pin()
        with (
            patch(
                "app.lib.candidates.generate.get_generator",
                return_value=random_gen,
            ),
            patch.dict(FEEDS, patched_feeds),
            patch(
                "app.lib.feed_load_records.merge_feed_snapshot",
                new_callable=AsyncMock,
                return_value=False,
            ) as snapshot_write,
        ):
            response = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANDOM_FEED_URI, "limit": 9},
            )

        assert response.json()["feed"][0]["post"] == self.PINNED_URI
        assert snapshot_write.await_args is not None
        snapshot = snapshot_write.await_args.args[3]
        assert self.PINNED_URI not in snapshot.items
        assert snapshot.items == [f"at://did:plc:a/{index}" for index in range(8)]
        assert all(meta.at_uri != self.PINNED_URI for meta in snapshot.items_meta)

    @patch(
        "app.routers.xrpc.verify_auth_header",
        new_callable=AsyncMock,
        return_value="did:plc:testuser",
    )
    @patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=None)
    @patch("app.lib.feed_load_records.upsert_user", new_callable=AsyncMock)
    @patch("app.lib.feed_load_records.upsert_feed_activity", new_callable=AsyncMock)
    def test_pinned_post_not_duplicated_if_in_candidates(self, *mocks):
        """If the pinned URI is already in generated candidates, it appears only once."""

        candidates = [
            CandidatePost(
                at_uri=self.PINNED_URI, content="pinned", score=None, generator_name="random_posts"
            ),
            *_make_candidates("did:plc:a", 4, "random_posts"),
        ]
        random_gen = AsyncMock()
        random_gen.generate.return_value = CandidateResult(
            generator_name="random_posts", candidates=candidates
        )

        def fake_get_generator(name):
            return random_gen if name == "random_posts" else None

        patched_feeds = self._make_random_feed_with_pin()
        with (
            patch("app.lib.candidates.generate.get_generator", side_effect=fake_get_generator),
            patch.dict(FEEDS, patched_feeds),
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANDOM_FEED_URI, "limit": 10},
            )

        assert resp.status_code == 200
        post_uris = [item["post"] for item in resp.json()["feed"]]
        assert post_uris.count(self.PINNED_URI) == 1
        assert post_uris[0] == self.PINNED_URI

    @patch(
        "app.routers.xrpc.verify_auth_header",
        new_callable=AsyncMock,
        return_value="did:plc:testuser",
    )
    @patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=None)
    @patch("app.lib.feed_load_records.upsert_user", new_callable=AsyncMock)
    @patch("app.lib.feed_load_records.upsert_feed_activity", new_callable=AsyncMock)
    def test_pinned_page_cursor_does_not_skip_a_post(self, *mocks):
        """The pinned first page consumes limit-1 generated posts; the cursor
        must account for that so page 2 continues without skipping one."""

        candidates = _make_candidates("did:plc:a", 20, "random_posts")
        random_gen = AsyncMock()
        random_gen.generate.return_value = CandidateResult(
            generator_name="random_posts", candidates=candidates
        )

        def fake_get_generator(name):
            return random_gen if name == "random_posts" else None

        patched_feeds = self._make_random_feed_with_pin()
        with (
            patch("app.lib.candidates.generate.get_generator", side_effect=fake_get_generator),
            patch.dict(FEEDS, patched_feeds),
        ):
            first = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANDOM_FEED_URI, "limit": 10},
            ).json()

        assert first["feed"][0]["post"] == self.PINNED_URI
        assert first["feed"][-1]["post"] == "at://did:plc:a/8"
        assert FeedCursor.decode(first["cursor"]).offset == 9

        with patch.dict(FEEDS, patched_feeds):
            second = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANDOM_FEED_URI, "limit": 10, "cursor": first["cursor"]},
            ).json()

        assert second["feed"][0]["post"] == "at://did:plc:a/9"

    @patch(
        "app.routers.xrpc.verify_auth_header",
        new_callable=AsyncMock,
        return_value="did:plc:testuser",
    )
    @patch("app.routers.xrpc.get_user", new_callable=AsyncMock, return_value=None)
    @patch("app.lib.feed_load_records.upsert_user", new_callable=AsyncMock)
    @patch("app.lib.feed_load_records.upsert_feed_activity", new_callable=AsyncMock)
    def test_pinned_post_not_on_subsequent_pages(self, *mocks):
        """Pinned post does not appear when a cursor is sent (subsequent pages)."""

        patched_feeds = self._make_random_feed_with_pin()
        cache = InMemoryFeedCache()
        cached_uris = [f"at://did:plc:a/{i}" for i in range(20)]
        cache._store["testcacheid"] = cached_uris
        cache._docs["testcacheid"] = FeedCacheDocument(
            items=cached_uris,
            expires_at=datetime.now(UTC) + timedelta(minutes=10),
            user_did="did:plc:testuser",
            feed_name=RANDOM_FEED_RKEY,
        )
        app.state.feed_cache = cache

        cursor = FeedCursor(id="testcacheid", offset=10).encode()
        with patch.dict(FEEDS, patched_feeds):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANDOM_FEED_URI, "limit": 10, "cursor": cursor},
            )

        assert resp.status_code == 200
        post_uris = [item["post"] for item in resp.json()["feed"]]
        assert self.PINNED_URI not in post_uris


# ---------------------------------------------------------------------------
# Survey post injection
# ---------------------------------------------------------------------------


class TestSurveyPost:
    SURVEY_URI = "at://did:plc:notifyauthor/app.bsky.feed.post/surveypost"

    def _patched_feeds(self):
        cfg = FEEDS["your-feed"].model_copy(update={"survey_post_uri": self.SURVEY_URI})
        return {"your-feed": cfg, **{k: v for k, v in FEEDS.items() if k != "your-feed"}}

    def _eligible_activity(self):
        from ...documents import FeedActivityDocument

        return FeedActivityDocument(
            feed_name="your-feed",
            first_seen_at=datetime.now(UTC),
            last_seen_at=datetime.now(UTC),
            load_count=5,
        )

    def _eligible_user(self):
        from ...documents import UserDocument

        return UserDocument(user_did="did:plc:testuser", survey_post_last_seen_at=None)

    def _make_snapshot(self, uris: list[str], feed_name: str = "your-feed"):
        from ...documents import FeedSnapshotDocument

        return FeedSnapshotDocument(
            request_id="testid",
            items=uris,
            feed_name=feed_name,
            generated_at=datetime.now(UTC),
            expires_at=datetime.now(UTC) + timedelta(days=1),
        )

    @patch(
        "app.routers.xrpc.verify_auth_header",
        new_callable=AsyncMock,
        return_value="did:plc:testuser",
    )
    @patch("app.lib.feed_load_records.upsert_user", new_callable=AsyncMock)
    @patch("app.lib.feed_load_records.upsert_feed_activity", new_callable=AsyncMock)
    @patch("app.routers.xrpc._run_pipeline_capturing_with_timeout", new_callable=AsyncMock)
    @patch("app.lib.feed_load_records.get_feed_activity", new_callable=AsyncMock)
    @patch("app.routers.xrpc.get_user", new_callable=AsyncMock)
    def test_one_item_probe_skips_survey(
        self,
        mock_get_user,
        mock_get_activity,
        mock_pipeline,
        *_,
    ):
        """A freshness probe returns only its standalone pin and has no survey side effects."""

        mock_get_user.return_value = self._eligible_user()
        mock_get_activity.return_value = self._eligible_activity()
        mock_pipeline.return_value = (
            self._make_snapshot(["at://did:plc:a/0"]),
            [],
        )
        patched = self._patched_feeds()
        patched["your-feed"] = patched["your-feed"].model_copy(
            update={"pinned_post_uri": "at://first-time"}
        )

        with patch.dict(FEEDS, patched):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI, "limit": 1},
            )

        assert resp.status_code == 200
        assert [item["post"] for item in resp.json()["feed"]] == ["at://first-time"]
        mock_get_activity.assert_not_awaited()

    @patch(
        "app.routers.xrpc.verify_auth_header",
        new_callable=AsyncMock,
        return_value="did:plc:testuser",
    )
    @patch("app.lib.feed_load_records.upsert_user", new_callable=AsyncMock)
    @patch("app.lib.feed_load_records.upsert_feed_activity", new_callable=AsyncMock)
    @patch("app.routers.xrpc._run_pipeline_capturing_with_timeout", new_callable=AsyncMock)
    @patch("app.lib.feed_load_records.get_feed_activity", new_callable=AsyncMock)
    @patch("app.routers.xrpc.get_user", new_callable=AsyncMock)
    def test_survey_post_injected_at_position_6(
        self, mock_get_user, mock_get_activity, mock_pipeline, *_
    ):
        """Survey post appears at position 6 for eligible users."""

        mock_get_user.return_value = self._eligible_user()
        mock_get_activity.return_value = self._eligible_activity()
        uris = [f"at://did:plc:a/{i}" for i in range(20)]
        mock_pipeline.return_value = (self._make_snapshot(uris), [])

        with patch.dict(FEEDS, self._patched_feeds()):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI, "limit": 10},
            )

        assert resp.status_code == 200
        posts = [item["post"] for item in resp.json()["feed"]]
        assert posts[5] == self.SURVEY_URI
        assert len(posts) == 10
        assert self.SURVEY_URI not in posts[:5]
        assert self.SURVEY_URI not in posts[6:]

    @patch(
        "app.routers.xrpc.verify_auth_header",
        new_callable=AsyncMock,
        return_value="did:plc:testuser",
    )
    @patch("app.lib.feed_load_records.upsert_user", new_callable=AsyncMock)
    @patch("app.lib.feed_load_records.upsert_feed_activity", new_callable=AsyncMock)
    @patch("app.routers.xrpc._run_pipeline_capturing_with_timeout", new_callable=AsyncMock)
    @patch("app.lib.feed_load_records.get_feed_activity", new_callable=AsyncMock)
    @patch("app.routers.xrpc.get_user", new_callable=AsyncMock)
    def test_survey_not_shown_when_load_count_below_threshold(
        self, mock_get_user, mock_get_activity, mock_pipeline, *_
    ):
        """Survey post is suppressed when the user has fewer than 3 loads."""

        from ...documents import FeedActivityDocument

        mock_get_user.return_value = self._eligible_user()
        mock_get_activity.return_value = FeedActivityDocument(
            feed_name="your-feed",
            first_seen_at=datetime.now(UTC),
            last_seen_at=datetime.now(UTC),
            load_count=2,
        )
        uris = [f"at://did:plc:a/{i}" for i in range(20)]
        mock_pipeline.return_value = (self._make_snapshot(uris), [])

        with patch.dict(FEEDS, self._patched_feeds()):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI, "limit": 10},
            )

        assert resp.status_code == 200
        posts = [item["post"] for item in resp.json()["feed"]]
        assert self.SURVEY_URI not in posts

    @patch(
        "app.routers.xrpc.verify_auth_header",
        new_callable=AsyncMock,
        return_value="did:plc:testuser",
    )
    @patch("app.lib.feed_load_records.upsert_user", new_callable=AsyncMock)
    @patch("app.lib.feed_load_records.upsert_feed_activity", new_callable=AsyncMock)
    @patch("app.routers.xrpc._run_pipeline_capturing_with_timeout", new_callable=AsyncMock)
    @patch("app.lib.feed_load_records.get_feed_activity", new_callable=AsyncMock)
    @patch("app.routers.xrpc.get_user", new_callable=AsyncMock)
    def test_survey_not_shown_when_seen_within_7_days(
        self, mock_get_user, mock_get_activity, mock_pipeline, *_
    ):
        """Survey post is suppressed if the user saw it within the past 7 days."""

        from ...documents import UserDocument

        recently = datetime.now(UTC) - timedelta(days=3)
        mock_get_user.return_value = UserDocument(
            user_did="did:plc:testuser", survey_post_last_seen_at=recently
        )
        mock_get_activity.return_value = self._eligible_activity()
        uris = [f"at://did:plc:a/{i}" for i in range(20)]
        mock_pipeline.return_value = (self._make_snapshot(uris), [])

        with patch.dict(FEEDS, self._patched_feeds()):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI, "limit": 10},
            )

        assert resp.status_code == 200
        posts = [item["post"] for item in resp.json()["feed"]]
        assert self.SURVEY_URI not in posts

    @patch(
        "app.routers.xrpc.verify_auth_header",
        new_callable=AsyncMock,
        return_value="did:plc:testuser",
    )
    @patch("app.lib.feed_load_records.upsert_user", new_callable=AsyncMock)
    @patch("app.lib.feed_load_records.upsert_feed_activity", new_callable=AsyncMock)
    @patch("app.routers.xrpc._run_pipeline_capturing_with_timeout", new_callable=AsyncMock)
    @patch("app.lib.feed_load_records.get_feed_activity", new_callable=AsyncMock)
    @patch("app.routers.xrpc.get_user", new_callable=AsyncMock)
    def test_survey_shown_after_cooldown_expires(
        self, mock_get_user, mock_get_activity, mock_pipeline, *_
    ):
        """Survey post reappears after the 7-day cooldown."""

        from ...documents import UserDocument

        long_ago = datetime.now(UTC) - timedelta(days=8)
        mock_get_user.return_value = UserDocument(
            user_did="did:plc:testuser", survey_post_last_seen_at=long_ago
        )
        mock_get_activity.return_value = self._eligible_activity()
        uris = [f"at://did:plc:a/{i}" for i in range(20)]
        mock_pipeline.return_value = (self._make_snapshot(uris), [])

        with patch.dict(FEEDS, self._patched_feeds()):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI, "limit": 10},
            )

        assert resp.status_code == 200
        posts = [item["post"] for item in resp.json()["feed"]]
        assert posts[5] == self.SURVEY_URI

    @patch(
        "app.routers.xrpc.verify_auth_header",
        new_callable=AsyncMock,
        return_value="did:plc:testuser",
    )
    @patch("app.lib.feed_load_records.upsert_user", new_callable=AsyncMock)
    @patch("app.lib.feed_load_records.upsert_feed_activity", new_callable=AsyncMock)
    @patch("app.routers.xrpc._run_pipeline_capturing_with_timeout", new_callable=AsyncMock)
    @patch("app.lib.feed_load_records.get_feed_activity", new_callable=AsyncMock)
    @patch("app.routers.xrpc.get_user", new_callable=AsyncMock)
    def test_survey_not_in_observability_snapshot(
        self, mock_get_user, mock_get_activity, mock_pipeline, *_
    ):
        """Survey URI is excluded from the feed snapshot written for the transparency API."""

        mock_get_user.return_value = self._eligible_user()
        mock_get_activity.return_value = self._eligible_activity()
        uris = [f"at://did:plc:a/{i}" for i in range(20)]
        mock_pipeline.return_value = (self._make_snapshot(uris), [])

        with (
            patch.dict(FEEDS, self._patched_feeds()),
            patch(
                "app.lib.feed_load_records.merge_feed_snapshot", new_callable=AsyncMock, return_value=False
            ) as snap,
        ):
            resp = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI, "limit": 10},
            )

        assert resp.status_code == 200
        assert snap.await_args is not None
        snapshot = snap.await_args.args[3]
        assert self.SURVEY_URI not in snapshot.items

    @patch(
        "app.routers.xrpc.verify_auth_header",
        new_callable=AsyncMock,
        return_value="did:plc:testuser",
    )
    @patch("app.lib.feed_load_records.upsert_user", new_callable=AsyncMock)
    @patch("app.lib.feed_load_records.upsert_feed_activity", new_callable=AsyncMock)
    @patch("app.routers.xrpc._run_pipeline_capturing_with_timeout", new_callable=AsyncMock)
    @patch("app.lib.feed_load_records.get_feed_activity", new_callable=AsyncMock)
    @patch("app.routers.xrpc.get_user", new_callable=AsyncMock)
    def test_survey_cursor_offset_excludes_survey_uri(
        self, mock_get_user, mock_get_activity, mock_pipeline, *_
    ):
        """Cursor offset counts only generated posts so page 2 continues correctly."""

        mock_get_user.return_value = self._eligible_user()
        mock_get_activity.return_value = self._eligible_activity()
        uris = [f"at://did:plc:a/{i}" for i in range(20)]
        mock_pipeline.return_value = (self._make_snapshot(uris), [])

        patched = self._patched_feeds()
        # Disable pinned post so we control slot math precisely.
        patched["your-feed"] = patched["your-feed"].model_copy(update={"pinned_post_uri": None})

        with patch.dict(FEEDS, patched):
            first = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI, "limit": 10},
            ).json()

        posts = [item["post"] for item in first["feed"]]
        assert posts[5] == self.SURVEY_URI
        assert len(posts) == 10
        # 9 generated posts consumed (limit=10 minus 1 for survey)
        assert FeedCursor.decode(first["cursor"]).offset == 9

        with (
            patch.dict(FEEDS, patched),
            # This page starts a prefetch, which looks the pipeline up in its own module.
            patch("app.lib.cursor_session._run_pipeline_capturing_with_timeout", mock_pipeline),
        ):
            second = client.get(
                "/xrpc/app.bsky.feed.getFeedSkeleton",
                params={"feed": RANKED_FEED_URI, "limit": 10, "cursor": first["cursor"]},
            ).json()

        second_posts = [item["post"] for item in second["feed"]]
        # Page 2 starts immediately after the last generated post on page 1.
        assert second_posts[0] == "at://did:plc:a/9"
        assert self.SURVEY_URI not in second_posts


@patch(
    "app.routers.xrpc.verify_auth_header",
    new_callable=AsyncMock,
    return_value="did:plc:testuser",
)
@patch("app.lib.feed_load_records.upsert_user", new_callable=AsyncMock)
@patch("app.lib.feed_load_records.upsert_feed_activity", new_callable=AsyncMock)
@patch("app.routers.xrpc._run_pipeline_capturing_with_timeout", new_callable=AsyncMock)
@patch("app.lib.feed_load_records.get_feed_activity", new_callable=AsyncMock)
@patch("app.routers.xrpc.get_user", new_callable=AsyncMock)
class TestFavoriteVideoPost:
    VIDEO_URI = "at://did:plc:notifyauthor/app.bsky.feed.post/favoritevideo"
    SURVEY_URI = "at://did:plc:notifyauthor/app.bsky.feed.post/surveypost"
    PINNED_URI = "at://did:plc:notifyauthor/app.bsky.feed.post/pinned"
    GENERATED = [f"at://did:plc:a/{i}" for i in range(40)]

    def _patched_feeds(self, *, survey: bool = False, pinned: bool = True):
        cfg = FEEDS["your-feed"].model_copy(
            update={
                "favorite_video_post_uri": self.VIDEO_URI,
                "survey_post_uri": self.SURVEY_URI if survey else None,
                "pinned_post_uri": self.PINNED_URI if pinned else None,
                "explore_pinned_post_uri": None,
                "returning_pinned_post_uri": None,
            }
        )
        return {"your-feed": cfg, **{k: v for k, v in FEEDS.items() if k != "your-feed"}}

    def _snapshot(self):
        from ...documents import FeedSnapshotDocument

        return FeedSnapshotDocument(
            request_id="testid",
            items=list(self.GENERATED),
            feed_name="your-feed",
            generated_at=datetime.now(UTC),
            expires_at=datetime.now(UTC) + timedelta(days=1),
        )

    def _activity(self, load_count: int = 5):
        from ...documents import FeedActivityDocument

        return FeedActivityDocument(
            feed_name="your-feed",
            first_seen_at=datetime.now(UTC),
            last_seen_at=datetime.now(UTC),
            load_count=load_count,
        )

    def _load(self, feeds, *, limit: int = 30, roll: float = 0.0, position=min, cursor=None):
        params: dict[str, str | int] = {"feed": RANKED_FEED_URI, "limit": limit}
        if cursor is not None:
            params["cursor"] = cursor
        with (
            patch.dict(FEEDS, feeds),
            # The roll is in injected_posts, the position in the endpoint.
            patch("app.routers.xrpc.random") as rng,
            patch("app.lib.injected_posts.random", rng),
        ):
            rng.random.return_value = roll
            rng.randint.side_effect = lambda lo, hi: position(lo, hi)
            resp = client.get("/xrpc/app.bsky.feed.getFeedSkeleton", params=params)
        assert resp.status_code == 200
        return resp.json()

    def test_injected_directly_below_the_top_five(
        self, mock_get_user, mock_get_activity, mock_pipeline, *_
    ):
        mock_get_user.return_value = UserDocument(user_did="did:plc:testuser")
        mock_get_activity.return_value = self._activity()
        mock_pipeline.return_value = (self._snapshot(), [])

        with patch(
            "app.routers.xrpc._write_feed_snapshot_background", new_callable=AsyncMock
        ) as write_snapshot:
            posts = [item["post"] for item in self._load(self._patched_feeds())["feed"]]

        assert len(posts) == 30
        assert posts[0] == self.PINNED_URI
        assert posts[5] == self.VIDEO_URI
        assert posts.count(self.VIDEO_URI) == 1
        write_snapshot.assert_awaited_once()
        assert write_snapshot.await_args is not None
        assert write_snapshot.await_args.kwargs["injected_post_count"] == 2

    def test_random_position_can_reach_the_end_of_the_first_page(
        self, mock_get_user, mock_get_activity, mock_pipeline, *_
    ):
        mock_get_user.return_value = UserDocument(user_did="did:plc:testuser")
        mock_get_activity.return_value = self._activity()
        mock_pipeline.return_value = (self._snapshot(), [])

        posts = [item["post"] for item in self._load(self._patched_feeds(), position=max)["feed"]]

        assert len(posts) == 30
        assert posts[-1] == self.VIDEO_URI
        assert posts.count(self.VIDEO_URI) == 1

    def test_not_injected_when_the_roll_fails(
        self, mock_get_user, mock_get_activity, mock_pipeline, *_
    ):
        from app.lib.injected_posts import FAVORITE_VIDEO_POST_PROBABILITY

        mock_get_user.return_value = UserDocument(user_did="did:plc:testuser")
        mock_get_activity.return_value = self._activity()
        mock_pipeline.return_value = (self._snapshot(), [])

        posts = [
            item["post"]
            for item in self._load(self._patched_feeds(), roll=FAVORITE_VIDEO_POST_PROBABILITY)[
                "feed"
            ]
        ]

        assert self.VIDEO_URI not in posts
        assert len(posts) == 30

    def test_not_injected_after_settings_visit(
        self, mock_get_user, mock_get_activity, mock_pipeline, *_
    ):
        mock_get_user.return_value = UserDocument(
            user_did="did:plc:testuser", settings_visited_at=datetime.now(UTC)
        )
        mock_get_activity.return_value = self._activity()
        mock_pipeline.return_value = (self._snapshot(), [])

        posts = [item["post"] for item in self._load(self._patched_feeds())["feed"]]

        assert self.VIDEO_URI not in posts

    def test_not_injected_into_explore_previews(
        self, mock_get_user, mock_get_activity, mock_pipeline, *_
    ):
        mock_get_user.return_value = UserDocument(user_did="did:plc:testuser")
        mock_get_activity.return_value = self._activity()
        mock_pipeline.return_value = (self._snapshot(), [])

        posts = [item["post"] for item in self._load(self._patched_feeds(), limit=8)["feed"]]

        assert self.VIDEO_URI not in posts

    def test_survey_takes_the_slot_when_both_are_eligible(
        self, mock_get_user, mock_get_activity, mock_pipeline, *_
    ):
        mock_get_user.return_value = UserDocument(user_did="did:plc:testuser")
        mock_get_activity.return_value = self._activity()
        mock_pipeline.return_value = (self._snapshot(), [])

        posts = [item["post"] for item in self._load(self._patched_feeds(survey=True))["feed"]]

        assert posts[5] == self.SURVEY_URI
        assert self.VIDEO_URI not in posts

    def test_injected_when_the_survey_is_not_eligible(
        self, mock_get_user, mock_get_activity, mock_pipeline, *_
    ):
        mock_get_user.return_value = UserDocument(user_did="did:plc:testuser")
        mock_get_activity.return_value = self._activity(load_count=1)
        mock_pipeline.return_value = (self._snapshot(), [])

        posts = [item["post"] for item in self._load(self._patched_feeds(survey=True))["feed"]]

        assert self.SURVEY_URI not in posts
        assert posts[5] == self.VIDEO_URI

    def test_excluded_from_snapshot_and_cursor_offset(
        self, mock_get_user, mock_get_activity, mock_pipeline, *_
    ):
        mock_get_user.return_value = UserDocument(user_did="did:plc:testuser")
        mock_get_activity.return_value = self._activity()
        mock_pipeline.return_value = (self._snapshot(), [])
        feeds = self._patched_feeds(pinned=False)

        with patch(
            "app.lib.feed_load_records.merge_feed_snapshot", new_callable=AsyncMock, return_value=False
        ) as snap:
            first = self._load(feeds, limit=10)

        posts = [item["post"] for item in first["feed"]]
        assert posts[5] == self.VIDEO_URI
        assert len(posts) == 10
        assert snap.await_args is not None
        assert self.VIDEO_URI not in snap.await_args.args[3].items
        assert FeedCursor.decode(first["cursor"]).offset == 9

        second = self._load(feeds, limit=10, cursor=first["cursor"])
        second_posts = [item["post"] for item in second["feed"]]
        assert second_posts[0] == "at://did:plc:a/9"
        assert self.VIDEO_URI not in second_posts
