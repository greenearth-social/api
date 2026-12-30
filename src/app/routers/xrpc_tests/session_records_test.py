"""Tests for what a feed load records in the background."""

from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock, patch

import pytest

from ...lib.feed_load_records import READY_SLATE_SHADOW_METRIC, _record_ready_slate_shadow


class TestPosthogTracking:
    """Verify PostHog events are emitted from XRPC background handlers."""

    @pytest.mark.asyncio
    async def test_record_session_calls_track_session(self):
        from unittest.mock import AsyncMock, MagicMock, patch

        from ...lib.feed_load_records import _record_session

        db = AsyncMock()
        request = MagicMock()
        request.app.state.id_resolver = AsyncMock()
        did_doc = MagicMock()
        did_doc.get_handle.return_value = "alice.bsky.app"
        request.app.state.id_resolver.did.resolve = AsyncMock(return_value=did_doc)

        mock_client = MagicMock()
        with patch("app.lib.feed_load_records.get_posthog_client", return_value=mock_client):
            with patch("app.lib.feed_load_records.track_session") as mock_track:
                await _record_session(request, "did:plc:abc", "your-feed", db, requested_limit=30)
                mock_track.assert_called_once()
                call_kwargs = mock_track.call_args
                assert call_kwargs.args[0] is mock_client
                assert call_kwargs.args[1] == "did:plc:abc"
                assert call_kwargs.args[2] == "alice.bsky.app"
                assert call_kwargs.args[3] == "your-feed"

    @pytest.mark.asyncio
    async def test_record_session_reports_page_size_and_cursor_state(self):
        """The limit and cursor presence ride along on feedLoaded.

        They are how traffic is attributed to a surface in the Bluesky app:
        each one asks for a different number of posts.
        """
        from unittest.mock import AsyncMock, MagicMock, patch

        from ...lib.feed_load_records import _record_session

        db = AsyncMock()
        request = MagicMock()
        request.app.state.id_resolver = AsyncMock()
        did_doc = MagicMock()
        did_doc.get_handle.return_value = "alice.bsky.app"
        request.app.state.id_resolver.did.resolve = AsyncMock(return_value=did_doc)

        with (
            patch("app.lib.feed_load_records.get_posthog_client", return_value=MagicMock()),
            patch("app.lib.feed_load_records.upsert_user", new=AsyncMock()),
            patch("app.lib.feed_load_records.upsert_feed_activity", new=AsyncMock()),
            patch("app.lib.feed_load_records.track_session") as mock_track,
        ):
            await _record_session(
                request,
                "did:plc:abc",
                "your-feed",
                db,
                requested_limit=15,
                is_initial_load=False,
            )

        assert mock_track.call_args.kwargs["requested_limit"] == 15
        assert mock_track.call_args.kwargs["has_cursor"] is True

    @pytest.mark.asyncio
    async def test_record_session_survives_handle_resolution_failure(self):
        """A DID that won't resolve must not cost us the session record.

        Resolution goes over the network to the PLC directory, so it fails for
        reasons unrelated to the user existing. Before this, one such failure
        skipped the user upsert, the feed-activity write and the analytics
        event outright.
        """
        from unittest.mock import AsyncMock, MagicMock, patch

        from ...lib.feed_load_records import _record_session

        db = AsyncMock()
        request = MagicMock()
        request.app.state.id_resolver = AsyncMock()
        request.app.state.id_resolver.did.resolve = AsyncMock(
            side_effect=RuntimeError("PLC directory unavailable")
        )

        with patch("app.lib.feed_load_records.get_posthog_client", return_value=MagicMock()):
            with patch("app.lib.feed_load_records.track_session") as mock_track:
                with patch("app.lib.feed_load_records.upsert_user", new=AsyncMock()) as mock_upsert:
                    with patch(
                        "app.lib.feed_load_records.upsert_feed_activity", new=AsyncMock()
                    ) as mock_activity:
                        await _record_session(
                            request, "did:plc:abc", "your-feed", db, requested_limit=30
                        )

        mock_upsert.assert_awaited_once()
        upsert_args = mock_upsert.await_args
        assert upsert_args is not None
        # The DID is the identity; the handle is enrichment we simply lack.
        assert upsert_args.args[1] == "did:plc:abc"
        assert upsert_args.args[2] is None
        mock_activity.assert_awaited_once()
        mock_track.assert_called_once()
        assert mock_track.call_args.args[2] is None

    @pytest.mark.asyncio
    async def test_record_interactions_calls_track_interaction(self):
        from unittest.mock import AsyncMock, MagicMock, patch

        from ...lib.feed_context import FeedContextPayload, encode_feed_context
        from ...lib.interactions import _record_interactions
        from ...models_xrpc import Interaction

        feed_context = encode_feed_context(
            FeedContextPayload(did="did:plc:abc", feed="your-feed", rid="reqid123", iat=0)
        )

        ix = Interaction(
            item="at://did/post/1",
            event="app.bsky.feed.defs#interactionLike",
            feed_context=feed_context,
        )

        db = AsyncMock()
        mock_client = MagicMock()
        with patch("app.lib.interactions.get_posthog_client", return_value=mock_client):
            with patch("app.lib.interactions.track_interaction") as mock_track:
                await _record_interactions(db, [ix])
                mock_track.assert_called_once()
                call_kwargs = mock_track.call_args
                assert call_kwargs.args[0] is mock_client
                assert call_kwargs.args[1] == "did:plc:abc"
                assert call_kwargs.args[2] == "interactionLike"
                assert call_kwargs.args[3] == "your-feed"
                assert call_kwargs.args[4] == "at://did/post/1"


class TestReadySlateShadowMetric:
    """``_record_ready_slate_shadow`` measures issue #633's would-be hit rate."""

    def _record(self, previous):
        collector = MagicMock()
        with patch("app.lib.feed_load_records.get_metric_collector", return_value=collector):
            _record_ready_slate_shadow(previous)
        return collector

    def _activity(self, **fields):
        from ...documents import FeedActivityDocument

        return FeedActivityDocument(feed_name="your-feed", **fields)

    def test_records_age_of_previous_render_and_newer_check(self):
        now = datetime.now(UTC)
        previous = self._activity(
            last_render_at=now - timedelta(minutes=40),
            last_check_at=now - timedelta(minutes=5),
        )

        collector = self._record(previous)

        calls = {
            call.kwargs["basis"]: call.args[1]
            for call in collector.record.call_args_list
            if call.args[0] == READY_SLATE_SHADOW_METRIC
        }
        assert calls["renders"] == pytest.approx(40 * 60, abs=5)
        assert calls["renders_or_checks"] == pytest.approx(5 * 60, abs=5)

    def test_check_older_than_render_does_not_lower_the_age(self):
        now = datetime.now(UTC)
        previous = self._activity(
            last_render_at=now - timedelta(minutes=3),
            last_check_at=now - timedelta(hours=2),
        )

        collector = self._record(previous)

        ages = [
            call.args[1]
            for call in collector.record.call_args_list
            if call.args[0] == READY_SLATE_SHADOW_METRIC
        ]
        assert ages == [pytest.approx(180, abs=5), pytest.approx(180, abs=5)]

    @pytest.mark.parametrize("has_document", [False, True])
    def test_no_prior_render_is_counted_not_timed(self, has_document):
        previous = self._activity() if has_document else None

        collector = self._record(previous)

        collector.record.assert_called_once_with("feed.ready_slate.shadow_no_prior_count", 1)
