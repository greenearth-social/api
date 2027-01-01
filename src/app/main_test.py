"""Tests for app-level middleware in main.py."""

from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi import FastAPI, Request
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient

from . import main
from .lib import average_user_embedding as prior_module
from .lib import inflight
from .lib.request_less_history import get_request_less_history_service
from .main import (
    _es_connections_per_node,
    _is_deployed_environment,
    _reject_llm_cg_open_in_deployment,
    _resolve_endpoint,
    app,
)


def _request_for(path: str, method: str = "GET") -> Request:
    scope = {
        "type": "http",
        "method": method,
        "path": path,
        "headers": [],
        "app": app,
    }
    return Request(scope)


def test_resolve_endpoint_returns_route_name():
    assert (
        _resolve_endpoint(_request_for("/xrpc/app.bsky.feed.getFeedSkeleton"))
        == "get_feed_skeleton"
    )
    assert (
        _resolve_endpoint(_request_for("/candidates/generate", method="POST"))
        == "candidates_generate"
    )
    assert _resolve_endpoint(_request_for("/health")) == "healthcheck"


def test_resolve_endpoint_none_for_unknown_path():
    assert _resolve_endpoint(_request_for("/no/such/route")) is None


def test_es_connections_per_node_default(monkeypatch):
    monkeypatch.delenv("GE_ES_CONNECTIONS_PER_NODE", raising=False)
    assert _es_connections_per_node() == 100


def test_es_connections_per_node_from_env(monkeypatch):
    monkeypatch.setenv("GE_ES_CONNECTIONS_PER_NODE", "25")
    assert _es_connections_per_node() == 25


def test_es_connections_per_node_invalid_falls_back(monkeypatch):
    monkeypatch.setenv("GE_ES_CONNECTIONS_PER_NODE", "lots")
    assert _es_connections_per_node() == 100


@pytest.mark.parametrize("env_value", ["prod", "production", "stage", "staging", "PROD", " stage "])
def test_is_deployed_environment_true_for_stage_and_prod(monkeypatch, env_value):
    monkeypatch.setenv("ENVIRONMENT", env_value)
    monkeypatch.delenv("GE_ENVIRONMENT", raising=False)
    assert _is_deployed_environment() is True


@pytest.mark.parametrize("env_value", ["local", "dev", "development", "", "test"])
def test_is_deployed_environment_false_for_local_and_dev(monkeypatch, env_value):
    monkeypatch.setenv("ENVIRONMENT", env_value)
    monkeypatch.delenv("GE_ENVIRONMENT", raising=False)
    assert _is_deployed_environment() is False


def test_is_deployed_environment_false_when_unset(monkeypatch):
    monkeypatch.delenv("ENVIRONMENT", raising=False)
    monkeypatch.delenv("GE_ENVIRONMENT", raising=False)
    assert _is_deployed_environment() is False


def test_is_deployed_environment_checks_ge_environment_fallback(monkeypatch):
    monkeypatch.delenv("ENVIRONMENT", raising=False)
    monkeypatch.setenv("GE_ENVIRONMENT", "prod")
    assert _is_deployed_environment() is True


# The guard is called directly rather than through the lifespan: a clean
# startup goes on to build real GCP clients, which needs credentials CI lacks.
@pytest.mark.parametrize("env_value", ["prod", "stage"])
def test_llm_cg_open_is_rejected_when_deployed(monkeypatch, env_value):
    monkeypatch.setenv("GE_LLM_CG_OPEN", "true")
    monkeypatch.setenv("ENVIRONMENT", env_value)
    with pytest.raises(RuntimeError, match="GE_LLM_CG_OPEN"):
        _reject_llm_cg_open_in_deployment()


def test_llm_cg_open_is_fine_locally(monkeypatch):
    monkeypatch.setenv("GE_LLM_CG_OPEN", "true")
    monkeypatch.delenv("ENVIRONMENT", raising=False)
    monkeypatch.delenv("GE_ENVIRONMENT", raising=False)
    _reject_llm_cg_open_in_deployment()


def test_deployed_is_fine_without_llm_cg_open(monkeypatch):
    monkeypatch.setenv("GE_LLM_CG_OPEN", "")
    monkeypatch.setenv("ENVIRONMENT", "prod")
    _reject_llm_cg_open_in_deployment()


def test_inflight_middleware_tracks_and_releases_requests():
    """The counter must rise inside the handler and return to zero after."""
    inflight.reset_for_test()
    seen: list[int] = []

    @app.get("/_inflight_probe")
    async def _probe():
        seen.append(inflight.current())
        return {"ok": True}

    try:
        # No context manager: entering it would run the lifespan, which
        # requires real ES/Firestore configuration this test does not need.
        assert TestClient(app).get("/_inflight_probe").status_code == 200
    finally:
        app.router.routes = [
            r for r in app.router.routes if getattr(r, "path", None) != "/_inflight_probe"
        ]

    assert seen == [1]
    assert inflight.current() == 0


def test_inflight_middleware_releases_on_handler_exception():
    """A failing handler must not leak the process into a permanently-busy state,
    which would make the event-loop monitor record throttled samples forever."""
    inflight.reset_for_test()

    @app.get("/_inflight_boom")
    async def _boom():
        raise RuntimeError("boom")

    try:
        TestClient(app, raise_server_exceptions=False).get("/_inflight_boom")
    finally:
        app.router.routes = [
            r for r in app.router.routes if getattr(r, "path", None) != "/_inflight_boom"
        ]

    assert inflight.current() == 0


class _RecordingCollector:
    def __init__(self):
        self.calls: list[tuple[str, float, dict[str, str]]] = []

    def record(self, name: str, value: float, **attributes: str) -> None:
        self.calls.append((name, value, dict(attributes)))


@pytest.mark.parametrize(
    ("marks_start", "fails", "expected"),
    [
        (True, False, [{"traffic": "real", "page": "first", "status": "2xx"}]),
        (True, True, [{"traffic": "real", "page": "first", "status": "5xx"}]),
        (False, False, []),
    ],
)
def test_feed_request_duration_recorded_from_handler_marks(marks_start, fails, expected):
    """The middleware records feed.request.duration_ms with the labels the handler
    set, even though the handler runs in a copied context; routes that never
    mark the start of generation are not recorded."""
    from typing import cast

    from .lib.metrics import MetricCollector, set_metric_collector
    from .lib.request_context import set_request_shape, set_traffic, start_feed_timing

    collector = _RecordingCollector()

    @app.get("/_feed_timing_probe")
    async def _probe():
        if marks_start:
            start_feed_timing()
        set_traffic("real")
        set_request_shape(page="first")
        if fails:
            raise RuntimeError("boom")
        return {"ok": True}

    set_metric_collector(cast(MetricCollector, collector))
    try:
        TestClient(app, raise_server_exceptions=False).get("/_feed_timing_probe")
    finally:
        set_metric_collector(None)
        app.router.routes = [
            r for r in app.router.routes if getattr(r, "path", None) != "/_feed_timing_probe"
        ]

    calls = [c for c in collector.calls if c[0] == "feed.request.duration_ms"]
    assert [attrs for _, _, attrs in calls] == expected


def _stub_startup_services(monkeypatch) -> None:
    """Stub every lifespan dependency that would need cloud access."""
    # Elasticsearch.options() is synchronous even on its async client.
    es = MagicMock(close=AsyncMock())
    monkeypatch.setattr(main, "AsyncElasticsearch", MagicMock(return_value=es))
    monkeypatch.setattr(main, "SlowQueryLoggingES", lambda es: es)
    metrics = MagicMock(shutdown=AsyncMock())
    monkeypatch.setattr(main, "MetricCollector", MagicMock(return_value=metrics))
    for name in (
        "init_id_resolver",
        "init_firestore_client",
        "init_firebase_auth",
        "init_http_client",
        "start_eventloop_monitor",
        "set_metric_collector",
        "set_popularity_cache",
        "set_followed_users_cache",
        "set_user_history_cache",
        "set_posthog_client",
        "FirestoreFeedCache",
    ):
        monkeypatch.setattr(main, name, MagicMock())
    for name in (
        "PopularityCache", "FollowedUsersCache", "FirestoreUserHistoryCache", "RequestLessHistoryService"
    ):
        monkeypatch.setattr(main, name, MagicMock(return_value=MagicMock(drain=AsyncMock())))
    for name in ("close_http_client", "close_did_client", "stop_eventloop_monitor"):
        monkeypatch.setattr(main, name, AsyncMock())
    monkeypatch.setattr(main.xrpc, "drain_background_tasks", AsyncMock())
    monkeypatch.setattr(main, "get_posthog_client", lambda: None)


@pytest.mark.parametrize("configured", [False, True])
@pytest.mark.parametrize("producer_timeout", [False, True])
def test_lifespan_loads_prior_once_and_keeps_api_available_on_failure(
    monkeypatch, tmp_path, configured, producer_timeout
):
    """Optional prior loading cannot take unrelated API routes offline."""
    from pathlib import Path

    monkeypatch.setenv("GE_ELASTICSEARCH_API_KEY", "test-key")
    monkeypatch.setenv("GE_FEED_CONTEXT_SECRET", "test-secret")
    monkeypatch.setenv("ENVIRONMENT", "test")
    monkeypatch.delenv("GE_POSTHOG_API_KEY", raising=False)
    monkeypatch.delenv("GE_DEV_SESSION_SECRET", raising=False)
    if configured:
        uri = (
            Path(__file__).resolve().parents[2] / "scripts/fixtures/average_user_embedding_v1.json"
        )
    else:
        uri = tmp_path / "missing.json"
    monkeypatch.setenv("GE_AVERAGE_USER_EMBEDDING_URI", str(uri))

    # Exercise real loading and lifespan cleanup with a valid or missing file.
    # Stub unrelated startup services so API availability needs no cloud access.
    load = MagicMock(wraps=prior_module._load_average_user_embedding)
    monkeypatch.setattr(prior_module, "_load_average_user_embedding", load)
    _stub_startup_services(monkeypatch)
    shutdown_order = []
    es = MagicMock(close=AsyncMock(side_effect=lambda: shutdown_order.append("es")))
    monkeypatch.setattr(main, "AsyncElasticsearch", MagicMock(return_value=es))
    history_service = MagicMock(
        drain=AsyncMock(side_effect=lambda: shutdown_order.append("history"))
    )
    history_constructor = MagicMock(return_value=history_service)
    monkeypatch.setattr(main, "RequestLessHistoryService", history_constructor)

    async def drain_producers(timeout):
        assert timeout == 5.0
        assert get_request_less_history_service() is history_service
        shutdown_order.append("producers")
        if producer_timeout:
            raise TimeoutError

    monkeypatch.setattr(main.xrpc, "drain_background_tasks", drain_producers)
    db = MagicMock()
    monkeypatch.setattr(main, "init_firestore_client", MagicMock(return_value=db))
    db.close.side_effect = lambda: shutdown_order.append("firestore")

    local_app = FastAPI(lifespan=main.lifespan)
    local_app.include_router(main.health.router)
    with TestClient(local_app) as client:
        assert (prior_module.get_average_user_embedding() is not None) is configured
        assert get_request_less_history_service() is history_service
        assert local_app.state.request_less_history is history_service
        es.options.assert_called_once_with(
            max_retries=0,
            retry_on_timeout=False,
            request_timeout=main.HYDRATION_TIMEOUT_SECONDS,
        )
        history_constructor.assert_called_once_with(db, es.options.return_value)
        assert client.get("/health").status_code == 200
        assert client.get("/health").status_code == 200
        load.assert_called_once_with(str(uri))

    assert prior_module.get_average_user_embedding() is None
    assert get_request_less_history_service() is None
    assert shutdown_order == ["producers", "history", "es", "firestore"]


def _api_routes(routes):
    """Every APIRoute, including those inside included routers.

    FastAPI keeps an included router as a wrapper route rather than flattening
    it into ``app.routes``; walk it the same way ``main._match_route`` does.
    """
    for route in routes:
        if isinstance(route, APIRoute):
            yield route
            continue
        sub = getattr(route, "routes", None)
        if sub is None:
            sub = getattr(getattr(route, "original_router", None), "routes", None)
        if sub is not None:
            yield from _api_routes(sub)


def _required_scopes(dependant) -> set[str]:
    """Named scopes enforced anywhere in a route's dependency tree."""
    scopes: set[str] = set()
    for dependency in dependant.dependencies:
        scope = getattr(dependency.call, "required_scope", None)
        if scope is not None:
            scopes.add(scope)
        scopes |= _required_scopes(dependency)
    return scopes


def test_scoped_endpoints_document_their_scope():
    """Every endpoint that requires a non-default scope says so in its docs.

    A partner reading /docs must be able to tell which scope their key needs,
    so both the endpoint description and its documented 403 name the scope.
    """
    spec = app.openapi()
    scoped = []
    for route in _api_routes(app.routes):
        for scope in _required_scopes(route.dependant) - {"default"}:
            for method in route.methods or ():
                op = spec["paths"][route.path_format][method.lower()]
                scoped.append(f"{method} {route.path_format}")
                assert f"`{scope}`" in op.get("description", ""), (method, route.path)
                assert scope in op["responses"]["403"]["description"], (method, route.path)
                assert "401" in op["responses"], (method, route.path)

    # The check only means something if it found the scoped endpoints.
    assert "POST /slate/generate" in scoped
    assert "POST /slate/interactions" in scoped
    assert "GET /users/{user_did}/feeds/preferences" in scoped
    assert "PATCH /users/{user_did}/feeds/preferences/{feed_name}" in scoped


@pytest.mark.parametrize("secret_key", [None, "phs_test"])
def test_deployed_api_requires_the_posthog_secret_key(monkeypatch, secret_key):
    """Without it every feed request would evaluate flags with a PostHog call."""
    monkeypatch.setenv("GE_ELASTICSEARCH_API_KEY", "test-key")
    monkeypatch.setenv("GE_FEED_CONTEXT_SECRET", "test-secret")
    monkeypatch.setenv("ENVIRONMENT", "stage")
    monkeypatch.setenv("GE_POSTHOG_API_KEY", "phc_test")
    monkeypatch.delenv("GE_AVERAGE_USER_EMBEDDING_URI", raising=False)
    if secret_key is None:
        monkeypatch.delenv("GE_POSTHOG_SECRET_KEY", raising=False)
    else:
        monkeypatch.setenv("GE_POSTHOG_SECRET_KEY", secret_key)
    _stub_startup_services(monkeypatch)
    init_posthog = MagicMock()
    monkeypatch.setattr(main, "init_posthog_client", init_posthog)

    local_app = FastAPI(lifespan=main.lifespan)
    if secret_key is None:
        with pytest.raises(RuntimeError, match="GE_POSTHOG_SECRET_KEY"):
            with TestClient(local_app):
                pass
        init_posthog.assert_not_called()
    else:
        with TestClient(local_app):
            pass
        init_posthog.assert_called_once_with(
            "phc_test", "https://us.i.posthog.com", secret_key="phs_test"
        )


@pytest.mark.parametrize(
    ("accept_encoding", "size", "compressed"),
    [("gzip", 50_000, True), ("gzip", 100, False), ("identity", 50_000, False)],
)
def test_responses_are_gzipped_for_callers_that_accept_it(accept_encoding, size, compressed):
    @app.get("/_gzip_probe")
    async def _probe():
        return {"text": "x" * size}

    try:
        response = TestClient(app).get("/_gzip_probe", headers={"Accept-Encoding": accept_encoding})
    finally:
        app.router.routes = [
            r for r in app.router.routes if getattr(r, "path", None) != "/_gzip_probe"
        ]

    assert response.status_code == 200
    assert response.json() == {"text": "x" * size}
    assert (response.headers.get("content-encoding") == "gzip") is compressed
    # Middleware outside the compression still stamps its headers.
    assert "x-request-id" in response.headers


def test_lifespan_requires_a_did_key(monkeypatch):
    monkeypatch.setenv("GE_ELASTICSEARCH_API_KEY", "test-key")
    monkeypatch.setenv("GE_FEED_CONTEXT_SECRET", "test-secret")
    monkeypatch.delenv("GE_DID_API_KEY")
    with pytest.raises(RuntimeError, match="GE_DID_API_KEY"):
        with TestClient(FastAPI(lifespan=main.lifespan)):
            pass
