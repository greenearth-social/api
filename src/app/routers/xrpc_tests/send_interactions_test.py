"""Tests for sendInteractions."""

import asyncio
import logging
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from ...documents import ModelScoreMeta, PipelineItemMeta
from ...lib.interactions import _record_interactions
from ...lib.skeleton_items import _skeleton_items
from ...models_xrpc import Interaction
from .support import client

# ---------------------------------------------------------------------------
# /xrpc/app.bsky.feed.sendInteractions
# ---------------------------------------------------------------------------


def _make_token(did="did:plc:interactor", feed="your-feed", rid="req-1", iat=1730000000, lt=False):
    from app.lib.feed_context import FeedContextPayload, encode_feed_context

    return encode_feed_context(FeedContextPayload(did=did, feed=feed, rid=rid, iat=iat, lt=lt))


class TestShortEvent:
    def test_strips_defs_prefix(self):
        from app.lib.interactions import _short_event

        assert _short_event("app.bsky.feed.defs#interactionLike") == "interactionLike"

    def test_passes_through_unprefixed(self):
        from app.lib.interactions import _short_event

        assert _short_event("interactionLike") == "interactionLike"

    def test_falls_back_to_original_when_suffix_empty(self):
        from app.lib.interactions import _short_event

        assert _short_event("app.bsky.feed.defs#") == "app.bsky.feed.defs#"

    def test_empty_input_returns_empty(self):
        from app.lib.interactions import _short_event

        assert _short_event(None) == ""
        assert _short_event("") == ""


class TestSendInteractions:
    def test_returns_empty_object(self):
        resp = client.post("/xrpc/app.bsky.feed.sendInteractions", json={"interactions": []})
        assert resp.status_code == 200
        assert resp.json() == {}

    def test_accepts_well_formed_payload(self):
        # Patch the background recorder so the endpoint wiring is tested without
        # touching the (mock) Firestore client. The coroutine is created
        # synchronously when the endpoint calls it, so the call is recorded
        # before the request returns.
        with patch("app.routers.xrpc._record_interactions", new_callable=AsyncMock) as rec:
            resp = client.post(
                "/xrpc/app.bsky.feed.sendInteractions",
                json={
                    "interactions": [
                        {
                            "item": "at://post/1",
                            "event": "app.bsky.feed.defs#interactionLike",
                            "feedContext": _make_token(),
                        }
                    ]
                },
            )

        assert resp.status_code == 200
        assert resp.json() == {}
        rec.assert_called_once()
        interactions = rec.call_args[0][1]
        assert len(interactions) == 1
        assert interactions[0].item == "at://post/1"

    @pytest.mark.asyncio
    async def test_records_valid_interaction(self):
        from app.lib.interactions import _record_interactions
        from app.models_xrpc import Interaction

        ix = Interaction(
            item="at://post/1",
            event="app.bsky.feed.defs#interactionLike",
            feed_context=_make_token(did="did:plc:u", feed="your-feed", rid="r1"),
        )
        db = MagicMock()
        with patch("app.lib.interactions.record_interactions", new_callable=AsyncMock) as rec:
            await _record_interactions(db, [ix])

        rec.assert_called_once()
        (doc,) = rec.call_args[0][1]
        assert doc.user_did == "did:plc:u"
        assert doc.feed_name == "your-feed"
        assert doc.request_id == "r1"
        assert doc.item_uri == "at://post/1"
        # The app.bsky.feed.defs# prefix is stripped before storage.
        assert doc.event == "interactionLike"
        assert doc.feed_generated_at is not None

    @pytest.mark.asyncio
    @pytest.mark.parametrize("raw_score", [0.0, 0.25, None])
    @pytest.mark.parametrize("author_did", ["did:plc:author", None])
    async def test_raw_score_round_trips_to_storage_and_posthog(self, raw_score, author_did):
        (post,) = _skeleton_items(
            ["at://post/1"],
            [
                PipelineItemMeta(
                    at_uri="at://post/1",
                    author_did=author_did,
                    model_scores=[
                        ModelScoreMeta(
                            name="heavy_ranker", weight=1.0, score=0.25, raw_score=raw_score
                        )
                    ],
                )
            ],
            user_did="did:plc:u",
            feed_name="your-feed",
            request_id="request-1",
        )
        interaction = Interaction(
            item=post.post,
            event="app.bsky.feed.defs#interactionLike",
            feed_context=post.feed_context,
        )
        posthog = MagicMock()
        with (
            patch("app.lib.interactions.record_interactions", new_callable=AsyncMock) as rec,
            patch("app.lib.interactions.get_posthog_client", return_value=posthog),
            patch("app.lib.interactions.get_user", new_callable=AsyncMock, return_value=None),
        ):
            await _record_interactions(MagicMock(), [interaction])

        rec.assert_awaited_once()
        assert rec.await_args is not None
        (doc,) = rec.await_args.args[1]
        assert doc.heavy_ranker_score == raw_score
        assert doc.author_did == author_did
        posthog.capture.assert_called_once()
        properties = posthog.capture.call_args.kwargs["properties"]
        assert properties["heavy_ranker_score"] == raw_score
        assert properties["author_did"] == author_did

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("token_post_uri", "item_uri"),
        [
            ("at://post/other", "at://post/1"),
            (None, "at://post/1"),
            ("at://post/1", None),
            (None, None),
        ],
    )
    async def test_unbound_metadata_is_null_but_interaction_is_recorded(self, token_post_uri, item_uri):
        from ...lib.feed_context import FeedContextPayload, encode_feed_context

        token = encode_feed_context(FeedContextPayload(
            did="did:plc:u", feed="your-feed", rid="request-1", iat=1730000000,
            uri=token_post_uri, hrs=0.75, adid="did:plc:author",
        ))
        interaction = Interaction(
            item=item_uri,
            event="app.bsky.feed.defs#interactionLike",
            feed_context=token,
        )
        posthog = MagicMock()
        with (
            patch("app.lib.interactions.record_interactions", new_callable=AsyncMock) as rec,
            patch("app.lib.interactions.get_posthog_client", return_value=posthog),
            patch("app.lib.interactions.get_user", new_callable=AsyncMock, return_value=None),
        ):
            await _record_interactions(MagicMock(), [interaction])

        rec.assert_awaited_once()
        assert rec.await_args is not None
        (doc,) = rec.await_args.args[1]
        assert doc.user_did == "did:plc:u"
        assert doc.item_uri == item_uri
        assert doc.event == "interactionLike"
        assert doc.heavy_ranker_score is None
        assert doc.author_did is None
        posthog.capture.assert_called_once()
        properties = posthog.capture.call_args.kwargs["properties"]
        assert properties.get("item_uri") == item_uri
        assert properties["heavy_ranker_score"] is None
        assert properties["author_did"] is None

    @pytest.mark.asyncio
    async def test_drops_forged_token(self):
        from app.lib.interactions import _record_interactions
        from app.models_xrpc import Interaction

        ix = Interaction(
            item="at://post/1",
            event="app.bsky.feed.defs#interactionLike",
            feed_context="forged.token",
        )
        db = MagicMock()
        with patch("app.lib.interactions.record_interactions", new_callable=AsyncMock) as rec:
            await _record_interactions(db, [ix])

        rec.assert_not_called()

    @pytest.mark.asyncio
    async def test_drops_missing_token(self):
        from app.lib.interactions import _record_interactions
        from app.models_xrpc import Interaction

        ix = Interaction(item="at://post/1", event="app.bsky.feed.defs#interactionLike")
        db = MagicMock()
        with patch("app.lib.interactions.record_interactions", new_callable=AsyncMock) as rec:
            await _record_interactions(db, [ix])

        rec.assert_not_called()

    @pytest.mark.asyncio
    async def test_records_only_valid_interactions_in_mixed_batch(self):
        from app.lib.interactions import _record_interactions
        from app.models_xrpc import Interaction

        like = "app.bsky.feed.defs#interactionLike"
        repost = "app.bsky.feed.defs#interactionRepost"
        less = "app.bsky.feed.defs#requestLess"
        interactions = [
            Interaction(item="at://post/1", event=like, feed_context=_make_token()),
            Interaction(item="at://post/2", event=repost, feed_context="bad"),
            Interaction(item="at://post/3", event=less, feed_context=_make_token()),
        ]
        db = MagicMock()
        with patch("app.lib.interactions.record_interactions", new_callable=AsyncMock) as rec:
            await _record_interactions(db, interactions)

        # The valid two, in one write.
        rec.assert_awaited_once()
        assert rec.await_args is not None
        assert [doc.item_uri for doc in rec.await_args.args[1]] == ["at://post/1", "at://post/3"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("newly_pinned", [False, True])
    async def test_seen_event_records_seen_posts(self, newly_pinned):
        from app.lib.interactions import _record_interactions
        from app.models_xrpc import Interaction

        seen = "app.bsky.feed.defs#interactionSeen"
        interactions = [
            Interaction(item="at://post/1", event=seen, feed_context=_make_token(did="did:plc:u")),
            Interaction(item="at://post/2", event=seen, feed_context=_make_token(did="did:plc:u")),
        ]
        db = MagicMock()
        with (
            patch("app.lib.interactions.record_interactions", new_callable=AsyncMock),
            patch("app.lib.interactions.record_seen_posts", new_callable=AsyncMock) as seen_rec,
            patch(
                "app.lib.interactions.record_user_post_seen", return_value=newly_pinned
            ) as classify,
            patch("app.lib.interactions.record_feed_settings_state") as track,
        ):
            await _record_interactions(db, interactions)

        seen_rec.assert_called_once_with(
            db, "did:plc:u", ["at://post/1", "at://post/2"], load_test=False
        )
        classify.assert_awaited_once_with(db, "did:plc:u")
        if newly_pinned:
            track.assert_awaited_once_with(db, "did:plc:u")
        else:
            track.assert_not_called()

    @pytest.mark.asyncio
    async def test_interaction_and_seen_post_writes_run_together(self):
        """A report's writes overlap rather than queueing one after another."""
        from app.lib.interactions import _record_interactions
        from app.models_xrpc import Interaction

        seen = "app.bsky.feed.defs#interactionSeen"
        interactions = [
            Interaction(item="at://post/1", event=seen, feed_context=_make_token(did="did:plc:a")),
            Interaction(item="at://post/2", event=seen, feed_context=_make_token(did="did:plc:b")),
        ]
        started: set[str] = set()
        finished: set[str] = set()
        all_started = asyncio.Event()

        async def write(name: str) -> None:
            started.add(name)
            if len(started) == 3:
                all_started.set()
            # Each write finishes only once every write has begun: run one
            # after another, the first times out (and is logged, not raised).
            await asyncio.wait_for(all_started.wait(), timeout=1)
            finished.add(name)

        async def record_interactions(db, docs) -> None:
            await write("interactions")

        async def record_seen_posts(db, did, uris, *, load_test) -> None:
            await write(did)

        with (
            patch("app.lib.interactions.record_interactions", side_effect=record_interactions),
            patch("app.lib.interactions.record_seen_posts", side_effect=record_seen_posts),
            patch("app.lib.interactions.record_user_post_seen", new_callable=AsyncMock),
        ):
            await _record_interactions(MagicMock(), interactions)

        assert finished == {"interactions", "did:plc:a", "did:plc:b"}

    @pytest.mark.asyncio
    @pytest.mark.parametrize("failing", ["interactions", "seen_posts"])
    async def test_a_failed_write_is_logged_and_the_other_still_happens(self, failing, caplog):
        from app.lib.interactions import _record_interactions
        from app.models_xrpc import Interaction

        seen = "app.bsky.feed.defs#interactionSeen"
        ix = Interaction(item="at://post/1", event=seen, feed_context=_make_token(did="did:plc:u"))
        failure = RuntimeError("firestore unavailable")
        with (
            patch(
                "app.lib.interactions.record_interactions",
                new_callable=AsyncMock,
                side_effect=failure if failing == "interactions" else None,
            ) as rec,
            patch(
                "app.lib.interactions.record_seen_posts",
                new_callable=AsyncMock,
                side_effect=failure if failing == "seen_posts" else None,
            ) as seen_rec,
            patch("app.lib.interactions.record_user_post_seen", new_callable=AsyncMock) as classify,
            caplog.at_level(logging.ERROR, logger="app.lib.interactions"),
        ):
            await _record_interactions(MagicMock(), [ix])

        rec.assert_awaited_once()
        seen_rec.assert_awaited_once()
        # Later bookkeeping still runs.
        classify.assert_awaited_once()
        expected = (
            "Failed to record 1 interaction(s) for 1 user(s)"
            if failing == "interactions"
            else "Failed to record seen posts for user 'did:plc:u'"
        )
        assert [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR] == [expected]

    @pytest.mark.asyncio
    async def test_non_seen_events_do_not_record_seen_posts(self):
        from app.lib.interactions import _record_interactions
        from app.models_xrpc import Interaction

        like = "app.bsky.feed.defs#interactionLike"
        ix = Interaction(item="at://post/1", event=like, feed_context=_make_token())
        db = MagicMock()
        with (
            patch("app.lib.interactions.record_interactions", new_callable=AsyncMock),
            patch("app.lib.interactions.record_seen_posts", new_callable=AsyncMock) as seen_rec,
        ):
            await _record_interactions(db, [ix])

        seen_rec.assert_not_called()

    @pytest.mark.asyncio
    async def test_seen_not_denormalized_when_feed_disables_it(self, monkeypatch):
        """A feed with exclude_seen_posts off still stores the interaction but
        does not denormalize seen posts onto the user record."""
        from app.feeds import FEEDS
        from app.lib.interactions import _record_interactions
        from app.models_xrpc import Interaction

        monkeypatch.setattr(FEEDS["your-feed"], "exclude_seen_posts", False)
        seen = "app.bsky.feed.defs#interactionSeen"
        ix = Interaction(
            item="at://post/1",
            event=seen,
            feed_context=_make_token(feed="your-feed"),
        )
        db = MagicMock()
        with (
            patch("app.lib.interactions.record_interactions", new_callable=AsyncMock) as rec,
            patch("app.lib.interactions.record_seen_posts", new_callable=AsyncMock) as seen_rec,
            patch("app.lib.interactions.record_user_post_seen", new_callable=AsyncMock) as classify,
        ):
            await _record_interactions(db, [ix])

        rec.assert_called_once()  # raw interaction is still stored
        seen_rec.assert_not_called()  # but not denormalized
        classify.assert_awaited_once_with(db, "did:plc:interactor")

    @pytest.mark.asyncio
    async def test_seen_recorded_for_slate_feed(self):
        """A token for a feed outside FEEDS came from the slate API, which always
        excludes seen posts, so seen posts are denormalized for it."""
        from app.lib.interactions import _record_interactions
        from app.models_xrpc import Interaction

        seen = "app.bsky.feed.defs#interactionSeen"
        ix = Interaction(
            item="at://post/1", event=seen, feed_context=_make_token(feed="partner-feed")
        )
        db = MagicMock()
        with (
            patch("app.lib.interactions.record_interactions", new_callable=AsyncMock),
            patch("app.lib.interactions.record_seen_posts", new_callable=AsyncMock) as seen_rec,
            patch("app.lib.interactions.record_user_post_seen", new_callable=AsyncMock),
        ):
            await _record_interactions(db, [ix])

        seen_rec.assert_called_once_with(db, "did:plc:interactor", ["at://post/1"], load_test=False)

    @pytest.mark.asyncio
    async def test_load_test_interaction_is_tagged_and_skips_analytics(self):
        """An lt=True token tags the stored doc and never reaches PostHog."""
        from app.lib.interactions import _record_interactions
        from app.models_xrpc import Interaction

        like = "app.bsky.feed.defs#interactionLike"
        ix = Interaction(item="at://post/1", event=like, feed_context=_make_token(lt=True))
        db = MagicMock()
        with (
            patch("app.lib.interactions.record_interactions", new_callable=AsyncMock) as rec,
            patch("app.lib.interactions.get_posthog_client", return_value=MagicMock()),
            patch("app.lib.interactions.track_interaction") as track,
        ):
            await _record_interactions(db, [ix])

        rec.assert_awaited_once()
        assert rec.await_args is not None
        assert [doc.load_test for doc in rec.await_args.args[1]] == [True]
        track.assert_not_called()

    @pytest.mark.asyncio
    async def test_interaction_carries_the_handle_from_firestore(self):
        """The handle already stored by upsert_user is attached to the event,
        so interactions identify the user the same way feedLoaded does."""
        from app.lib.interactions import _record_interactions
        from app.models_xrpc import Interaction

        like = "app.bsky.feed.defs#interactionLike"
        ix = Interaction(item="at://post/1", event=like, feed_context=_make_token())
        db = MagicMock()
        user = MagicMock()
        user.username = "alice.bsky.app"
        with (
            patch("app.lib.interactions.record_interactions", new_callable=AsyncMock),
            patch("app.lib.interactions.get_posthog_client", return_value=MagicMock()),
            patch("app.lib.interactions.get_user", new_callable=AsyncMock, return_value=user),
            patch("app.lib.interactions.track_interaction") as track,
        ):
            await _record_interactions(db, [ix])

        track.assert_called_once()
        assert track.call_args.kwargs["username"] == "alice.bsky.app"

    @pytest.mark.asyncio
    async def test_interaction_handle_is_looked_up_once_per_user(self):
        """A batch of interactions from one user costs a single Firestore read —
        this runs per sendInteractions call, so it must not scale with batch size."""
        from app.lib.interactions import _record_interactions
        from app.models_xrpc import Interaction

        like = "app.bsky.feed.defs#interactionLike"
        interactions = [
            Interaction(item=f"at://post/{i}", event=like, feed_context=_make_token())
            for i in range(4)
        ]
        db = MagicMock()
        user = MagicMock()
        user.username = "alice.bsky.app"
        with (
            patch("app.lib.interactions.record_interactions", new_callable=AsyncMock),
            patch("app.lib.interactions.get_posthog_client", return_value=MagicMock()),
            patch(
                "app.lib.interactions.get_user", new_callable=AsyncMock, return_value=user
            ) as get_u,
            patch("app.lib.interactions.track_interaction") as track,
        ):
            await _record_interactions(db, interactions)

        assert get_u.await_count == 1
        assert track.call_count == 4

    @pytest.mark.asyncio
    async def test_interaction_is_still_tracked_when_the_handle_lookup_fails(self):
        """Identity enrichment is best-effort: losing the handle must not also
        lose the behavioural event."""
        from app.lib.interactions import _record_interactions
        from app.models_xrpc import Interaction

        like = "app.bsky.feed.defs#interactionLike"
        ix = Interaction(item="at://post/1", event=like, feed_context=_make_token())
        db = MagicMock()
        with (
            patch("app.lib.interactions.record_interactions", new_callable=AsyncMock),
            patch("app.lib.interactions.get_posthog_client", return_value=MagicMock()),
            patch(
                "app.lib.interactions.get_user",
                new_callable=AsyncMock,
                side_effect=RuntimeError("firestore down"),
            ),
            patch("app.lib.interactions.track_interaction") as track,
        ):
            await _record_interactions(db, [ix])

        track.assert_called_once()
        assert track.call_args.kwargs["username"] is None

    @pytest.mark.asyncio
    async def test_interaction_handle_is_none_for_an_unknown_user(self):
        from app.lib.interactions import _record_interactions
        from app.models_xrpc import Interaction

        like = "app.bsky.feed.defs#interactionLike"
        ix = Interaction(item="at://post/1", event=like, feed_context=_make_token())
        db = MagicMock()
        with (
            patch("app.lib.interactions.record_interactions", new_callable=AsyncMock),
            patch("app.lib.interactions.get_posthog_client", return_value=MagicMock()),
            patch("app.lib.interactions.get_user", new_callable=AsyncMock, return_value=None),
            patch("app.lib.interactions.track_interaction") as track,
        ):
            await _record_interactions(db, [ix])

        track.assert_called_once()
        assert track.call_args.kwargs["username"] is None

    @pytest.mark.asyncio
    async def test_load_test_interaction_skips_the_handle_lookup(self):
        """Load-test traffic never reaches PostHog, so it shouldn't pay for a
        Firestore read it has no use for."""
        from app.lib.interactions import _record_interactions
        from app.models_xrpc import Interaction

        like = "app.bsky.feed.defs#interactionLike"
        ix = Interaction(item="at://post/1", event=like, feed_context=_make_token(lt=True))
        db = MagicMock()
        with (
            patch("app.lib.interactions.record_interactions", new_callable=AsyncMock),
            patch("app.lib.interactions.get_posthog_client", return_value=MagicMock()),
            patch("app.lib.interactions.get_user", new_callable=AsyncMock) as get_u,
            patch("app.lib.interactions.track_interaction") as track,
        ):
            await _record_interactions(db, [ix])

        get_u.assert_not_awaited()
        track.assert_not_called()

    @pytest.mark.asyncio
    async def test_load_test_seen_recorded_to_separate_bucket(self, monkeypatch):
        """Load-test 'seen' events are recorded, but into the user's load-test
        bucket (load_test=True), never mixed with their real seen posts.

        A mixed batch produces two record_seen_posts calls — real and load-test —
        each routed by the feedContext lt claim.
        """
        from app.feeds import FEEDS
        from app.lib.interactions import _record_interactions
        from app.models_xrpc import Interaction

        monkeypatch.setattr(FEEDS["your-feed"], "exclude_seen_posts", True)
        seen = "app.bsky.feed.defs#interactionSeen"
        interactions = [
            Interaction(
                item="at://post/lt",
                event=seen,
                feed_context=_make_token(did="did:plc:u", feed="your-feed", lt=True),
            ),
            Interaction(
                item="at://post/real",
                event=seen,
                feed_context=_make_token(did="did:plc:u", feed="your-feed", lt=False),
            ),
        ]
        db = MagicMock()
        with (
            patch("app.lib.interactions.record_interactions", new_callable=AsyncMock),
            patch("app.lib.interactions.record_seen_posts", new_callable=AsyncMock) as seen_rec,
            patch("app.lib.interactions.record_user_post_seen", new_callable=AsyncMock) as classify,
        ):
            await _record_interactions(db, interactions)

        seen_rec.assert_any_call(db, "did:plc:u", ["at://post/real"], load_test=False)
        seen_rec.assert_any_call(db, "did:plc:u", ["at://post/lt"], load_test=True)
        assert seen_rec.await_count == 2
        classify.assert_awaited_once_with(db, "did:plc:u")
