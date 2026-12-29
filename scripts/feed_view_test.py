import asyncio
import base64
import importlib.util
import json
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

MODULE_PATH = Path(__file__).with_name("feed_view.py")
spec = importlib.util.spec_from_file_location("feed_view_cli", MODULE_PATH)
assert spec and spec.loader
feed_view = importlib.util.module_from_spec(spec)
spec.loader.exec_module(feed_view)


def _feed_context(payload: dict) -> str:
    """A feedContext-shaped token: base64url(payload).signature."""
    raw = base64.urlsafe_b64encode(json.dumps(payload).encode()).decode().rstrip("=")
    return f"{raw}.made-up-signature"


class TestFeedUri:
    def test_bare_name_expands_with_publisher(self):
        assert (
            feed_view.feed_uri("popularity", "did:web:test")
            == "at://did:web:test/app.bsky.feed.generator/popularity"
        )

    def test_full_uri_passes_through(self):
        uri = "at://did:web:other/app.bsky.feed.generator/custom"
        assert feed_view.feed_uri(uri, "did:web:test") == uri

    def test_mysky_alias_maps_to_stable_feed_id(self):
        assert feed_view.canonical_cli_feed("mysky") == "your-feed"
        assert feed_view.canonical_cli_feed("MySky") == "your-feed"

    def test_full_uri_is_not_normalized(self):
        uri = "at://did:web:other/app.bsky.feed.generator/mysky"
        assert feed_view.canonical_cli_feed(uri) == uri

    def test_display_name_keeps_label_and_canonical_id(self):
        assert feed_view.feed_display_name("your-feed") == "MySky (your-feed)"


class TestRequestIdFromFeedContext:
    def test_extracts_rid(self):
        token = _feed_context({"did": "did:plc:x", "feed": "popularity", "rid": "abc123"})
        assert feed_view.request_id_from_feed_context(token) == "abc123"

    def test_none_context_returns_none(self):
        assert feed_view.request_id_from_feed_context(None) is None

    def test_empty_string_returns_none(self):
        assert feed_view.request_id_from_feed_context("") is None

    def test_missing_rid_returns_none(self):
        token = _feed_context({"did": "did:plc:x", "feed": "popularity"})
        assert feed_view.request_id_from_feed_context(token) is None

    def test_garbage_payload_returns_none(self):
        assert feed_view.request_id_from_feed_context("not-a-token.sig") is None

    def test_non_dict_payload_returns_none(self):
        raw = base64.urlsafe_b64encode(json.dumps([1, 2, 3]).encode()).decode().rstrip("=")
        assert feed_view.request_id_from_feed_context(f"{raw}.sig") is None

    def test_non_string_rid_returns_none(self):
        token = _feed_context({"rid": 42})
        assert feed_view.request_id_from_feed_context(token) is None


class TestWaitForPipelineMeta:
    def test_waits_until_snapshot_is_readable(self, monkeypatch):
        calls = 0

        async def load(_user_did, _request_id):
            nonlocal calls
            calls += 1
            return {"items": {}} if calls == 3 else None

        monkeypatch.setattr(feed_view, "load_pipeline_meta", load)

        result = asyncio.run(
            feed_view.wait_for_pipeline_meta("did:plc:test", "request-1", timeout=1, interval=0)
        )

        assert result == {"items": {}}
        assert calls == 3

    def test_returns_none_after_timeout(self, monkeypatch):
        async def load(_user_did, _request_id):
            return None

        monkeypatch.setattr(feed_view, "load_pipeline_meta", load)

        result = asyncio.run(
            feed_view.wait_for_pipeline_meta("did:plc:test", "request-1", timeout=0, interval=0)
        )

        assert result is None


class TestParseCreatedAt:
    def test_parses_z_suffix(self):
        dt = feed_view._parse_created_at("2026-07-21T16:18:15Z")
        assert dt == datetime(2026, 7, 21, 16, 18, 15, tzinfo=UTC)

    def test_none_returns_none(self):
        assert feed_view._parse_created_at(None) is None

    def test_bad_value_returns_none(self):
        assert feed_view._parse_created_at("not a date") is None


class TestAuthorLabel:
    def test_did_when_present(self):
        assert feed_view._author_label("did:plc:abc") == "did:plc:abc"

    def test_none_falls_back(self):
        assert feed_view._author_label(None) == "unknown author"


def _meta(**kwargs):
    base = dict(generators=[], rank=None, rank_score=None)
    base.update(kwargs)
    return SimpleNamespace(**base)


class TestRenderPost:
    def _source(self, **overrides):
        base = {
            "at_uri": "at://did:plc:abc/app.bsky.feed.post/xyz",
            "author_did": "did:plc:abc",
            "content": "hello world",
            "created_at": "2026-07-21T16:18:15Z",
            "like_count": 12,
        }
        base.update(overrides)
        return base

    def test_missing_source_is_flagged(self):
        text = feed_view.render_post(
            position=1, uri="at://did:plc:abc/app.bsky.feed.post/xyz", source=None, meta=None
        )
        assert "not in Elasticsearch" in text.plain

    def test_renders_author_content_and_likes(self):
        text = feed_view.render_post(
            position=2, uri="at://x", source=self._source(), meta=None
        ).plain
        assert "did:plc:abc" in text
        assert "hello world" in text
        assert "12" in text

    def test_empty_content_shows_placeholder(self):
        text = feed_view.render_post(
            position=1, uri="at://x", source=self._source(content=""), meta=None
        ).plain
        assert "(no text)" in text

    def test_pipeline_meta_adds_generator_and_rank(self):
        meta = _meta(
            generators=[SimpleNamespace(name="popularity", score=1.0)], rank=3, rank_score=0.42
        )
        text = feed_view.render_post(
            position=1, uri="at://x", source=self._source(), meta=meta
        ).plain
        assert "popularity" in text
        assert "#3" in text
        assert "0.4200" in text

    def test_no_meta_omits_pipeline_line(self):
        text = feed_view.render_post(
            position=1, uri="at://x", source=self._source(), meta=None
        ).plain
        assert "via" not in text


class TestUxPosts:
    # conftest.py resolves every managed post to at://<publisher>/.../test-<name>.
    def _uri(self, name):
        return feed_view.ux_posts.resolved_uris()[name]

    def test_maps_resolved_uris_to_names(self):
        by_uri = feed_view.ux_posts_by_uri()
        assert by_uri[self._uri(feed_view.ux_posts.PIN_YOUR_FEED)] == "pin-your-feed.md"
        assert by_uri[self._uri(feed_view.ux_posts.SURVEY_YOUR_FEED)] == "survey-your-feed.md"

    def test_rendered_from_content_not_flagged_missing(self):
        name = feed_view.ux_posts.PIN_YOUR_FEED
        text = feed_view.render_post(
            position=1, uri=self._uri(name), source=None, meta=None, ux_post=name
        ).plain
        assert "UX post: pin-your-feed" in text
        assert "Start here to customize your algorithm" in text
        assert "not in Elasticsearch" not in text

    def test_placeholder_says_what_it_stands_in_for(self):
        name = feed_view.ux_posts.PLACEHOLDER
        text = feed_view.render_post(
            position=1, uri=self._uri(name), source=None, meta=None, ux_post=name
        ).plain
        assert "isn't published yet" in text

    def test_page_does_not_count_ux_posts_as_unhydrated(self, monkeypatch):
        printed = []
        monkeypatch.setattr(feed_view.console, "print", lambda *a, **k: printed.append(a))
        pin = self._uri(feed_view.ux_posts.PIN_YOUR_FEED)
        dangling = "at://did:plc:gone/app.bsky.feed.post/xyz"
        feed_view.render_page(
            feed="your-feed",
            user_did="did:plc:abc",
            skeleton={"feed": [{"post": pin}, {"post": dangling}]},
            hydrated={},
            pipeline=None,
            start_position=1,
            ux_post_names=feed_view.ux_posts_by_uri(),
        )
        summary = [str(a[0]) for a in printed if a and "could not be hydrated" in str(a[0])]
        assert len(summary) == 1
        assert summary[0].startswith("[yellow]1 post could not be hydrated")


class TestBuildParser:
    def test_defaults(self):
        args = feed_view.build_parser().parse_args([])
        assert args.feed == feed_view.DEFAULT_FEED
        assert args.limit == 20
        assert args.pages == 1
        assert args.no_pipeline is False

    def test_mysky_alias_is_accepted_for_normalization(self):
        args = feed_view.build_parser().parse_args(["mysky"])
        assert feed_view.canonical_cli_feed(args.feed) == "your-feed"

    def test_feed_and_flags(self):
        args = feed_view.build_parser().parse_args(
            ["random", "--user", "did:plc:z", "--limit", "5", "--no-pipeline"]
        )
        assert args.feed == "random"
        assert args.user == "did:plc:z"
        assert args.limit == 5
        assert args.no_pipeline is True
