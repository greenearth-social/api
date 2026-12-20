"""Process-wide shared ``httpx.AsyncClient``.

Inference and Bluesky calls previously constructed a fresh
``httpx.AsyncClient`` per invocation, paying a TLS handshake every
time. This module hoists one client to app scope so its connection
pools live across requests.

The lifespan handler calls :func:`init_http_client` at startup and
:func:`close_http_client` at shutdown. Other callers obtain the
client via :func:`get_http_client`; outside of app lifetime (e.g.
tests that bypass lifespan) it lazily creates a client so callers
never get ``None``.

The client is wrapped in :class:`~app.lib.client_metrics.InFlightTransport`,
which samples ``client.in_flight`` per host — the queue-position signal for
this pool (see issue #344). ``GE_HTTP_MAX_CONNECTIONS`` makes the pool cap
explicit and chartable; it must be set on the inner transport because the
client-level ``limits=`` kwarg is ignored once a custom ``transport=`` is
supplied.

The client speaks HTTP/2 where the server offers it (the inference service
and Bluesky's AppView both do), so concurrent calls to one host share a
single connection instead of each holding one. Idle connections are kept for
``GE_HTTP_KEEPALIVE_SEC`` (default 120 s) rather than httpx's 5 s: an
instance serving ~1 request a second often goes longer than 5 s between calls
to a host, and every reconnect pays a TCP and TLS handshake (~100 ms).
HTTP/2 needs the ``h2`` package, which ``firebase-admin`` brings in through
its ``httpx[http2]`` requirement; without it the client fails at startup.

Google's front end closes an HTTP/2 connection after it has been open about an
hour, whether or not it is busy, and on deploys and scaling. The next request
on it fails at once with a protocol error (``Invalid input
ConnectionInputs.RECV_PING in state ConnectionState.CLOSED``), before the
server has seen it, and a shorter keep-alive cannot prevent that.
:class:`ClosedConnectionRetryTransport` sends such a request once more, on a
new connection. Every caller of this client only reads (inference scoring,
Bluesky lookups), so sending one again is safe; a caller that writes needs
its own client.
"""

from __future__ import annotations

import os

import httpx

from .client_metrics import ClosedConnectionRetryTransport, InFlightTransport

_client: httpx.AsyncClient | None = None


DEFAULT_KEEPALIVE_SECONDS = 120.0


def _keepalive_seconds() -> float:
    try:
        return float(os.environ.get("GE_HTTP_KEEPALIVE_SEC", DEFAULT_KEEPALIVE_SECONDS))
    except ValueError:
        return DEFAULT_KEEPALIVE_SECONDS


def init_http_client() -> httpx.AsyncClient:
    global _client
    if _client is None:
        max_connections = int(os.environ.get("GE_HTTP_MAX_CONNECTIONS", "100"))
        limits = httpx.Limits(
            max_connections=max_connections,
            max_keepalive_connections=20,
            keepalive_expiry=_keepalive_seconds(),
        )
        _client = httpx.AsyncClient(
            timeout=30.0,
            transport=InFlightTransport(
                ClosedConnectionRetryTransport(httpx.AsyncHTTPTransport(limits=limits, http2=True))
            ),
        )
    return _client


async def close_http_client() -> None:
    global _client
    if _client is not None:
        try:
            await _client.aclose()
        finally:
            _client = None


def get_http_client() -> httpx.AsyncClient:
    if _client is None:
        return init_http_client()
    return _client
