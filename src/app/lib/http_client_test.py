"""Tests for the process-wide shared HTTP client's connection settings."""

import asyncio

import httpx
import pytest

from . import http_client
from .client_metrics import ClosedConnectionRetryTransport, InFlightTransport


@pytest.fixture(autouse=True)
def fresh_client():
    asyncio.run(http_client.close_http_client())
    yield
    asyncio.run(http_client.close_http_client())


def _pool(client: httpx.AsyncClient):
    transport = client._transport
    assert isinstance(transport, InFlightTransport)
    retry = transport._inner
    assert isinstance(retry, ClosedConnectionRetryTransport)
    assert isinstance(retry._inner, httpx.AsyncHTTPTransport)
    return retry._inner._pool


def test_speaks_http2_and_keeps_idle_connections(monkeypatch):
    monkeypatch.delenv("GE_HTTP_KEEPALIVE_SEC", raising=False)

    pool = _pool(http_client.init_http_client())

    assert pool._http2 is True
    assert pool._keepalive_expiry == http_client.DEFAULT_KEEPALIVE_SECONDS


def test_keepalive_is_configurable(monkeypatch):
    monkeypatch.setenv("GE_HTTP_KEEPALIVE_SEC", "30")

    assert _pool(http_client.init_http_client())._keepalive_expiry == 30.0


def test_invalid_keepalive_falls_back_to_the_default(monkeypatch):
    monkeypatch.setenv("GE_HTTP_KEEPALIVE_SEC", "soon")

    pool = _pool(http_client.init_http_client())

    assert pool._keepalive_expiry == http_client.DEFAULT_KEEPALIVE_SECONDS
