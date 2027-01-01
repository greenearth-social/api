import logging
import os
import uuid
from collections.abc import Sequence
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.middleware.gzip import GZipMiddleware

def _is_deployed_environment() -> bool:
    """True when running in a deployed environment (stage/prod) rather than local dev or tests."""
    env = (os.environ.get("ENVIRONMENT") or os.environ.get("GE_ENVIRONMENT") or "").strip().lower()
    return env in ("prod", "production", "stage", "staging")


# Configure the root logger so app modules' messages reach stderr. Uvicorn only
# configures handlers on its own loggers (uvicorn.error, uvicorn.access), so
# without this our `timed()` spans and `profile_written` lines are silently
# dropped. Uvicorn's access logging is independent and keeps emitting per-request
# lines at its own level regardless of the root level set here.
def _default_log_level() -> str:
    """Pick a default level based on the deployment environment.

    Stage and prod default to WARNING so INFO spam (timed spans, HTTP client
    INFO, ES transport INFO) is suppressed in deployed services while warnings
    and errors still surface. Local dev and tests default to INFO.
    ``GE_LOG_LEVEL`` overrides this when set.
    """
    return "WARNING" if _is_deployed_environment() else "INFO"


logging.basicConfig(
    level=os.environ.get("GE_LOG_LEVEL", _default_log_level()).upper(),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    force=True,
)
logging.getLogger("httpx").setLevel(logging.WARNING)

logger = logging.getLogger(__name__)

from .routers import (
    candidates, diversify, embeddings, feed_transparency, health, llm_query_vectors, rank,
    redirect, skylight, slate, telemetry, user_preferences, xrpc,
)
from .security import RequireApiKey
from .lib.atproto_auth import init_id_resolver
from .lib.average_user_embedding import (  # noqa: E402 - configure logging before app imports
    init_average_user_embedding,
    set_average_user_embedding,
)
from .lib.firebase_auth import init_firebase_auth
from .lib.api_keys import get_usage_meter
from .lib.es_client import SlowQueryLoggingES, install_retry_counter
from .lib.eventloop_monitor import start_eventloop_monitor, stop_eventloop_monitor
from .lib.candidates.popularity_cache import PopularityCache, set_popularity_cache
from .lib.candidates.llm_query_vector import set_llm_query_vector_db
from .lib.did import close_did_client
from .lib.feed_cache import FirestoreFeedCache
from .lib.followed_users_cache import FollowedUsersCache, set_followed_users_cache
from .lib.firestore import init_firestore_client
from .lib.http_client import close_http_client, init_http_client
from .lib.llm_query_vector_fit import close_anthropic_client
from .lib import inflight
from .lib.metrics import MetricCollector, get_metric_collector, set_metric_collector
from .lib.posthog_client import get_posthog_client, init_posthog_client, set_posthog_client
from .lib.profiling import install_profiling
from .lib.request_context import (
    begin_feed_timing,
    reset_endpoint,
    reset_feed_timing,
    reset_request_id,
    set_endpoint,
    set_request_id,
)
from .lib.request_less_history import (
    HYDRATION_TIMEOUT_SECONDS,
    RequestLessHistoryService,
    set_request_less_history_service,
)
from .lib.telemetry import record_feed_request
from .lib.user_history_cache import (
    FirestoreUserHistoryCache,
    set_user_history_cache,
)

from elasticsearch import AsyncElasticsearch
from starlette.routing import BaseRoute, Match
from starlette.types import Scope


def _es_connections_per_node() -> int:
    """Size of the ES client's per-node connection pool.

    One feed render fans out to ~6-8 concurrent ES searches, so the
    transport default of 10 connections serializes renders under load:
    queries queue inside aiohttp while the event loop sits idle, showing
    up as slow trivial queries and generator timeouts (api#344). aiohttp's
    global connector limit is 100, so values above that have no effect.
    """
    try:
        return int(os.environ.get("GE_ES_CONNECTIONS_PER_NODE", "100"))
    except ValueError:
        return 100


def _reject_dev_session_secret_in_deployment() -> None:
    """Refuse to run with the dev-session escape hatch enabled outside local dev.

    GE_DEV_SESSION_SECRET lets a caller assume any user's identity without an
    AT Protocol JWT (see routers.xrpc.dev_session_did). That is only ever
    acceptable locally, so refuse to start rather than serve deployed traffic
    with it enabled — a misconfiguration here is silent and total.
    """
    if os.environ.get("GE_DEV_SESSION_SECRET") and _is_deployed_environment():
        raise RuntimeError(
            "GE_DEV_SESSION_SECRET must not be set in a deployed environment: "
            "it allows unauthenticated impersonation of any user"
        )


def _reject_llm_cg_open_in_deployment() -> None:
    """Refuse to run with the llm-cg gate forced open outside local dev.

    GE_LLM_CG_OPEN=true skips the PostHog flag and lets every signed-in user
    fit prompt vectors (~$0.13 in model calls each; see
    lib.posthog_client.llm_cg_enabled). Only for the devenv, which has no
    PostHog; deployed, the flag decides who is in the beta.
    """
    if os.environ.get("GE_LLM_CG_OPEN", "").lower() == "true" and _is_deployed_environment():
        raise RuntimeError(
            "GE_LLM_CG_OPEN must not be set in a deployed environment: "
            "it opens the prompt-fit endpoint to every user"
        )


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Lifespan handler that validates required environment variables and
    constructs an `AsyncElasticsearch` client attached to `app.state.es`.

    The client is closed on shutdown.
    """
    if not os.environ.get("GE_ELASTICSEARCH_API_KEY"):
        raise RuntimeError("GE_ELASTICSEARCH_API_KEY environment variable is required")

    if not os.environ.get("GE_FEED_CONTEXT_SECRET"):
        raise RuntimeError("GE_FEED_CONTEXT_SECRET environment variable is required")

    if not os.environ.get("GE_DID_API_KEY"):
        raise RuntimeError("GE_DID_API_KEY environment variable is required")

    _reject_dev_session_secret_in_deployment()
    _reject_llm_cg_open_in_deployment()

    es_url = os.environ.get("GE_ELASTICSEARCH_URL", "https://localhost:9200")
    es_api_key = os.environ.get("GE_ELASTICSEARCH_API_KEY")
    es_verify = os.environ.get("GE_ELASTICSEARCH_VERIFY_SSL", "false").lower() in (
        "1",
        "true",
        "yes",
    )

    es = AsyncElasticsearch(
        hosts=[es_url],
        api_key=es_api_key,
        verify_certs=es_verify,
        request_timeout=20,
        connections_per_node=_es_connections_per_node(),
    )

    metrics = MetricCollector(
        service_name=os.environ.get("GE_SERVICE_NAME", "greenearth-api"),
        env=os.environ.get("ENVIRONMENT", "local"),
        export_interval_sec=int(os.environ.get("GE_METRICS_EXPORT_INTERVAL_SEC", "60")),
    )
    set_metric_collector(metrics)
    eventloop_task = start_eventloop_monitor()

    posthog_api_key = os.environ.get("GE_POSTHOG_API_KEY")
    posthog_host = os.environ.get("GE_POSTHOG_HOST", "https://us.i.posthog.com")
    posthog_secret_key = os.environ.get("GE_POSTHOG_SECRET_KEY") or None
    if posthog_api_key and posthog_secret_key is None and _is_deployed_environment():
        # Without it every feed request evaluates flags with a PostHog call.
        raise RuntimeError("GE_POSTHOG_SECRET_KEY environment variable is required in stage/prod")
    if posthog_api_key:
        set_posthog_client(
            init_posthog_client(posthog_api_key, posthog_host, secret_key=posthog_secret_key)
        )
    elif _is_deployed_environment():
        # Local dev intentionally runs without PostHog (no key = silent no-op), but a
        # deployed environment missing the key means the analytics secret didn't wire
        # up correctly -- fail loudly rather than silently drop user metrics.
        raise RuntimeError("GE_POSTHOG_API_KEY environment variable is required in stage/prod")

    app.state.es = SlowQueryLoggingES(es)
    install_retry_counter()
    app.state.id_resolver = init_id_resolver()
    app.state.firestore = init_firestore_client()
    app.state.feed_cache = FirestoreFeedCache(app.state.firestore)
    app.state.popularity_cache = PopularityCache(app.state.firestore)
    set_popularity_cache(app.state.popularity_cache)
    app.state.followed_users_cache = FollowedUsersCache(app.state.firestore)
    set_followed_users_cache(app.state.followed_users_cache)
    app.state.user_history_cache = FirestoreUserHistoryCache(app.state.firestore)
    set_user_history_cache(app.state.user_history_cache)
    # Retry accounting belongs to the request less  history service, so override
    # the automatic ES retry behavior
    app.state.request_less_history = RequestLessHistoryService(
        app.state.firestore,
        SlowQueryLoggingES(
            es.options(
                max_retries=0,
                retry_on_timeout=False,
                request_timeout=HYDRATION_TIMEOUT_SECONDS,
            )
        ),
    )
    set_request_less_history_service(app.state.request_less_history)
    set_llm_query_vector_db(app.state.firestore)
    try:
        init_firebase_auth()
    except Exception:
        logger.warning(
            "Firebase Admin SDK initialization failed; feed-transparency endpoints will return 500"
        )
    init_http_client()
    # Load once per worker before requests are served. The loader handles an
    # unavailable optional prior so it does not prevent the API from starting.
    await init_average_user_embedding()
    try:
        yield
    finally:
        # Feed snapshot, session and discard writes run after their responses are
        # sent. Give them a bounded window inside Cloud Run's 10 s SIGTERM grace
        # before the Firestore client below is closed.
        try:
            await xrpc.drain_background_tasks(timeout=5.0)
        except Exception:
            pass
        # Interaction tasks may still be running. The history service stops
        # accepting new writes and drains only its own writes and hydration.
        try:
            await app.state.request_less_history.drain()
        except Exception:
            logger.warning("Failed to drain requestLess history hydration", exc_info=True)
        finally:
            set_request_less_history_service(None)
        # Do not carry a prior into a later lifespan in the same process (tests
        # can start the app repeatedly with different artifact configurations).
        set_average_user_embedding(None)
        # Let in-flight popularity refreshes finish before the clients they
        # write through are closed.
        set_popularity_cache(None)
        try:
            await app.state.popularity_cache.drain()
        except Exception:
            pass
        set_llm_query_vector_db(None)
        set_followed_users_cache(None)
        try:
            await app.state.followed_users_cache.drain()
        except Exception:
            pass
        set_user_history_cache(None)
        try:
            await app.state.user_history_cache.drain()
        except Exception:
            pass
        # API-key usage is counted in process; write what is pending.
        try:
            await get_usage_meter().drain()
        except Exception:
            pass
        try:
            await es.close()
        except Exception:
            pass
        try:
            app.state.firestore.close()
        except Exception:
            pass
        try:
            await close_http_client()
        except Exception:
            pass
        try:
            await close_did_client()
        except Exception:
            pass
        try:
            await close_anthropic_client()
        except Exception:
            pass
        try:
            await stop_eventloop_monitor(eventloop_task)
        except Exception:
            pass
        try:
            await metrics.shutdown()
        except Exception:
            pass
        set_metric_collector(None)
        try:
            ph = get_posthog_client()
            if ph is not None:
                ph.shutdown()
        except Exception:
            pass
        set_posthog_client(None)


_DESCRIPTION = """\
The Green Earth API powers Bluesky content recommendation for the
[Green Earth](https://greenearth.social) feed generator.  External
Atmosphere Protocol developers can use it as a building block for their
own content-discovery pipelines.

## Pipeline overview

The core recommendation pipeline has three stages that can be used
independently or chained together:

1. **Candidates** – retrieve posts from one or more named generators
   (popularity, two-tower, followed users, network likes, random …).
   Set `detail: "complete"` to also get data ranking doesn't need, such as
   each post's per-attribute scores.
2. **Rank** – score the candidate list with a trained engagement-prediction
   model and return posts in descending score order.
3. **Diversify** – rerank the ordered list with Maximal Marginal Relevance
   (MMR) to reduce topical redundancy while preserving relevance.

A typical integration calls `/candidates/generate`, pipes the result into
`/rank/predict`, then optionally calls `/diversify` before presenting posts
to a user.

## Single-call slate generation

`POST /slate/generate` runs the whole pipeline — the same one that serves
our own Bluesky feeds — in one request, so an integration hosted far from
us pays one round-trip instead of three. The request body configures every
stage: which generators to run and how to weight them (including an
`external` generator for candidates you retrieved yourself), which rank
models to combine, whether to diversify, and the slate cutoffs. The
response is one page of ranked posts with their pipeline metadata, a
`feed_context` token per item for reporting interactions, and a cursor for
the next page. See the endpoint's own documentation for paging semantics.

Set `preview: true` from a settings UI: a preview re-shows the user's last
feed load when the settings are unchanged, and after they save, their next
feed load with the same settings opens on the slate they last previewed.

## Content search

The **Skylight** endpoint (`/skylight/search`) provides standalone full-text
search over posts that contain video, returning each result's stored MiniLM
embedding.  It is independent of the candidate/rank/diversify pipeline and
can be used on its own.

## Authentication

Most endpoints require an `X-API-Key` header.  Use the **Authorize**
button above to set your key.

Some endpoints also require the key to be granted a named **scope**. The
endpoints that act on behalf of a specific user, `/slate/generate`,
`/slate/interactions` and the `/users/{user_did}/…` endpoints,
require the `user-config` scope.
Each endpoint's description says which scope it needs; a key without it gets
HTTP 403.

The AT Protocol XRPC endpoints (`/xrpc/…`) use JWT authentication issued
by the Bluesky AppView and do not require an API key.
"""

_TAGS = [
    {
        "name": "candidates",
        "description": (
            "Retrieve candidate posts from registered generators. "
            "Each generator targets a different content source (popularity, "
            "two-tower, followed users, network likes, random …). Multiple "
            "generators can be combined with relative weights in a single request."
        ),
    },
    {
        "name": "rank",
        "description": (
            "Score and order candidate posts using trained engagement-prediction "
            "models. Pass the output of `/candidates/generate` directly as the "
            "request body and receive candidates back in descending score order."
        ),
    },
    {
        "name": "diversify",
        "description": (
            "Rerank an ordered candidate list using Maximal Marginal Relevance "
            "(MMR) to reduce topical redundancy while preserving relevance. "
            "Typically called as the final step after ranking."
        ),
    },
    {
        "name": "slate",
        "description": (
            "The whole ranking pipeline in one call: candidate generation (yours "
            "and ours, weighted), ranking, diversification and slate cutoffs, "
            "configured per request and paginated with a cursor. For integrations "
            "that would otherwise chain `/candidates/generate`, `/rank/predict` "
            "and `/diversify`. `/slate/interactions` reports what the user did with "
            "the posts served. Requires an API key with the `user-config` scope."
        ),
    },
    {
        "name": "user-preferences",
        "description": (
            "Act on a specific user's feed settings on their behalf: read and "
            "update their feed controls, preview a feed with unsaved settings and "
            "accept the preview, and list recent feed loads with the pipeline detail "
            "behind each post. Same validation and side effects as the user doing "
            "it in Settings. Requires an API key with the `user-config` scope."
        ),
    },
    {
        "name": "skylight",
        "description": (
            "Standalone full-text search over posts that contain video. "
            "Independent of the candidate/rank/diversify pipeline, for "
            "applications that need direct content search (e.g. the Skylight app)."
        ),
    },
    {
        "name": "llm-query-vectors",
        "description": (
            "Fit a MiniLM query vector to a free-text prompt: an LLM expands the "
            "prompt to keywords, scores a sample of matching posts, and a ridge "
            "regression turns (embedding, score) pairs into a vector stored per "
            "user in Firestore for candidate retrieval. Admin API key."
        ),
    },
    {
        "name": "embeddings",
        "description": (
            "Compute a user's embedding from their engagement history, for "
            "offline jobs such as the average-user-embedding build."
        ),
    },
    {
        "name": "feed-transparency",
        "description": (
            "Backs the Green Earth web app: a user's recent feed loads with "
            "pipeline detail, their feed preferences, and settings previews. "
            "Authenticated with a Firebase ID token rather than an API key."
        ),
    },
    {
        "name": "redirect",
        "description": (
            "Short-link redirects (`/r/{slug}`) that append UTM parameters, and "
            "admin endpoints to manage them."
        ),
    },
    {
        "name": "health",
        "description": "Service liveness check.",
    },
    {
        "name": "xrpc",
        "description": (
            "AT Protocol endpoints that implement the Bluesky feed generator "
            "specification (`app.bsky.feed.describeFeedGenerator`, "
            "`app.bsky.feed.getFeedSkeleton`, `app.bsky.feed.sendInteractions` "
            "and the service's `/.well-known/did.json`). They are public and "
            "take no API key; requests made for a user carry an AT Protocol JWT."
        ),
    },
]

app = FastAPI(
    title="Green Earth API",
    description=_DESCRIPTION,
    version="0.1.0",
    contact={
        "name": "Green Earth community",
        "url": "https://discord.com/invite/8bWEyrkrJC",
    },
    openapi_tags=_TAGS,
    lifespan=lifespan,
)


# Compress JSON for callers that accept gzip. A first slate page from
# POST /slate/generate is about 70 KB, which BridgEU fetches across the
# Atlantic; uncompressed, it takes several more round trips to arrive.
# Registered before every other middleware so it is the innermost, and the
# timing and in-flight middlewares enclose the compression too. Level 6 is
# zlib's default: Starlette's 9 costs more CPU for little smaller output.
app.add_middleware(GZipMiddleware, minimum_size=1000, compresslevel=6)

# Register profiling middleware first so that when both are stacked it ends up
# *inside* request_id_mw. Starlette runs the last-registered middleware first
# (outermost); we want request_id_mw outer so the rid is set before profile_mw
# tries to read it for the output filename.
install_profiling(app)


def _resolve_endpoint(request: Request) -> str | None:
    """Return the name of the route that will handle *request*.

    Matching is done up front (before ``call_next``) so the endpoint is
    available as a ContextVar throughout request handling, including in
    background tasks spawned from the handler. Returns ``None`` for requests
    that don't fully match a named route (e.g. 404s), so we never tag metrics
    with an arbitrary, high-cardinality label.
    """
    return _match_route(request.app.routes, request.scope)


def _match_route(routes: Sequence[BaseRoute], scope: Scope) -> str | None:
    """Recursively walk *routes* to find the name of the first fully-matching route.

    Handles nested route containers (Starlette ``Mount``, FastAPI included
    routers) by checking ``route.routes`` and, if absent, the ``routes``
    attribute of an ``original_router`` field (FastAPI's internal wrapper).
    """
    for route in routes:
        match, _ = route.matches(scope)
        if match is not Match.FULL:
            continue
        name = getattr(route, "name", None)
        if name is not None:
            return name
        # Route matched but carries no name — recurse into its sub-routes.
        sub: Sequence[BaseRoute] | None = getattr(route, "routes", None)
        if sub is None:
            orig = getattr(route, "original_router", None)
            sub = getattr(orig, "routes", None)
        if sub is not None:
            result = _match_route(sub, scope)
            if result is not None:
                return result
    return None


@app.middleware("http")
async def request_id_mw(request: Request, call_next):
    """Stamp a server-generated request ID and the endpoint on every request.

    The ID is set as a ContextVar so log lines emitted on the request
    path (via ``timed()`` or otherwise) can include it. We deliberately
    ignore any inbound ``x-request-id`` header to avoid log forging or
    correlation poisoning from untrusted callers.

    The matched endpoint name is likewise stored in a ContextVar so metrics
    recorded anywhere on the request path are tagged with the endpoint that
    generated them (see ``MetricCollector.record``).

    Feed endpoints mark the start of generation on the ``FeedRequestTiming``
    installed here; ``feed.request.duration_ms`` is recorded once
    ``call_next`` returns, which is when the response starts.
    """
    rid = uuid.uuid4().hex[:12]
    rid_token = set_request_id(rid)
    endpoint = _resolve_endpoint(request)
    endpoint_token = set_endpoint(endpoint) if endpoint is not None else None
    timing, timing_token = begin_feed_timing()
    try:
        try:
            response = await call_next(request)
        except Exception:
            record_feed_request(logger, timing, 500)
            raise
        record_feed_request(logger, timing, response.status_code)
    finally:
        reset_feed_timing(timing_token)
        reset_request_id(rid_token)
        if endpoint_token is not None:
            reset_endpoint(endpoint_token)
    response.headers["x-request-id"] = rid
    return response


# Registered last so it is the outermost middleware: the in-flight window has
# to enclose everything else on the request path, or the event-loop monitor
# will see intervals that are only partly covered by a request and discard
# samples it should have kept.
@app.middleware("http")
async def inflight_mw(request: Request, call_next):
    """Track concurrent in-flight requests for the whole process.

    Gates the event-loop lag monitor (see ``lib/eventloop_monitor.py``): a
    CPU-throttled idle instance must not contribute samples. ``http.in_flight``
    is also the per-instance concurrency signal for right-sizing Cloud Run's
    ``--concurrency``, which Cloud Run's own ``max_request_concurrencies``
    only reports as a coarse per-minute maximum (issue #389).
    """
    count = inflight.begin()
    collector = get_metric_collector()
    if collector is not None:
        collector.record("http.in_flight", count)
    try:
        return await call_next(request)
    finally:
        inflight.end()


app.include_router(candidates.router)
app.include_router(embeddings.router)
app.include_router(diversify.router)
app.include_router(feed_transparency.router)
app.include_router(health.router)
app.include_router(llm_query_vectors.router)
app.include_router(rank.router)
app.include_router(skylight.router)
app.include_router(slate.router)
app.include_router(telemetry.router)
app.include_router(redirect.router)
app.include_router(user_preferences.router)
app.include_router(xrpc.router)


@app.get("/")
async def root(_api_key: RequireApiKey):
    return {"message": "Green Earth API"}
