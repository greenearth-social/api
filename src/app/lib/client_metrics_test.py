"""Tests for client queue-position metrics."""

import asyncio
from types import SimpleNamespace
from typing import Any, cast

import httpx
import pytest

from app.lib import client_metrics


# The trace callbacks ignore their session and params arguments; the cast
# keeps the type checker happy without fabricating aiohttp internals.
UNUSED = cast(Any, None)


class _RecordingCollector:
    def __init__(self):
        self.records = []

    def record(self, name, value, **attrs):
        self.records.append((name, value, attrs))


@pytest.mark.asyncio
async def test_aiohttp_trace_records_pool_wait(monkeypatch):
    collector = _RecordingCollector()
    monkeypatch.setattr(client_metrics, "get_metric_collector", lambda: collector)

    tc = client_metrics.aiohttp_trace_config("perspective")
    ctx = SimpleNamespace()
    await tc.on_connection_queued_start[0](UNUSED, ctx, UNUSED)
    await tc.on_connection_queued_end[0](UNUSED, ctx, UNUSED)

    [(name, value, attrs)] = collector.records
    assert name == "client.pool.wait_ms"
    assert value >= 0
    assert attrs == {"client": "perspective"}


@pytest.mark.asyncio
async def test_aiohttp_trace_records_connect_duration(monkeypatch):
    collector = _RecordingCollector()
    monkeypatch.setattr(client_metrics, "get_metric_collector", lambda: collector)

    tc = client_metrics.aiohttp_trace_config("perspective")
    ctx = SimpleNamespace()
    await tc.on_connection_create_start[0](UNUSED, ctx, UNUSED)
    await tc.on_connection_create_end[0](UNUSED, ctx, UNUSED)

    [(name, _, attrs)] = collector.records
    assert name == "client.connect.duration_ms"
    assert attrs == {"client": "perspective"}


@pytest.mark.asyncio
async def test_aiohttp_trace_end_without_start_records_nothing(monkeypatch):
    collector = _RecordingCollector()
    monkeypatch.setattr(client_metrics, "get_metric_collector", lambda: collector)
    tc = client_metrics.aiohttp_trace_config("perspective")
    await tc.on_connection_queued_end[0](UNUSED, SimpleNamespace(), UNUSED)
    assert collector.records == []


class _BlockingTransport(httpx.AsyncBaseTransport):
    """Inner transport that parks until released, to overlap requests."""

    def __init__(self):
        self.release = asyncio.Event()

    async def handle_async_request(self, request):
        await self.release.wait()
        return httpx.Response(200, request=request)


@pytest.mark.asyncio
async def test_in_flight_transport_counts_concurrent_requests(monkeypatch):
    collector = _RecordingCollector()
    monkeypatch.setattr(client_metrics, "get_metric_collector", lambda: collector)

    inner = _BlockingTransport()
    transport = client_metrics.InFlightTransport(inner)
    client = httpx.AsyncClient(transport=transport)

    async def _get():
        return await client.get("http://inference.test/x")

    t1 = asyncio.create_task(_get())
    t2 = asyncio.create_task(_get())
    await asyncio.sleep(0.01)  # let both reach the transport
    inner.release.set()
    await asyncio.gather(t1, t2)
    await client.aclose()

    values = [v for n, v, a in collector.records
              if n == "client.in_flight" and a == {"host": "inference.test"}]
    assert sorted(values) == [1, 2]


@pytest.mark.asyncio
async def test_in_flight_transport_decrements_on_error(monkeypatch):
    collector = _RecordingCollector()
    monkeypatch.setattr(client_metrics, "get_metric_collector", lambda: collector)

    class _FailingTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request):
            raise httpx.ConnectError("boom", request=request)

    transport = client_metrics.InFlightTransport(_FailingTransport())
    client = httpx.AsyncClient(transport=transport)
    with pytest.raises(httpx.ConnectError):
        await client.get("http://inference.test/x")

    # After the failure the counter must be back at zero: a fresh request
    # records in-flight 1, not 2.
    inner = _BlockingTransport()
    transport2 = client_metrics.InFlightTransport(inner)
    # same tracker instance matters — reuse transport, swap inner:
    transport._inner = inner
    inner.release.set()
    await client.get("http://inference.test/x")
    await client.aclose()

    values = [v for n, v, a in collector.records if n == "client.in_flight"]
    assert values == [1, 1]


class _ClosedFirst(httpx.AsyncBaseTransport):
    """Fails the first ``failures`` requests with ``error``, then answers with what it was sent."""

    def __init__(self, error, failures=1):
        self.error = error
        self.failures = failures
        self.bodies = []

    async def handle_async_request(self, request):
        self.bodies.append(await request.aread())
        if len(self.bodies) <= self.failures:
            raise self.error
        return httpx.Response(200, content=self.bodies[-1])


def _retries(collector):
    return [a for n, _, a in collector.records if n == "client.retry_count"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error",
    [
        httpx.LocalProtocolError(
            "Invalid input ConnectionInputs.RECV_PING in state ConnectionState.CLOSED"
        ),
        httpx.RemoteProtocolError("Server disconnected without sending a response."),
    ],
)
async def test_request_on_a_closed_connection_is_sent_again(monkeypatch, error):
    collector = _RecordingCollector()
    monkeypatch.setattr(client_metrics, "get_metric_collector", lambda: collector)
    inner = _ClosedFirst(error)

    async with httpx.AsyncClient(
        transport=client_metrics.ClosedConnectionRetryTransport(inner)
    ) as client:
        response = await client.post("http://inference.test/score", json={"ids": [1, 2]})

    assert response.status_code == 200
    assert response.json() == {"ids": [1, 2]}
    assert inner.bodies == [b'{"ids":[1,2]}'] * 2
    assert _retries(collector) == [{"host": "inference.test"}]


@pytest.mark.asyncio
async def test_request_is_sent_again_only_once(monkeypatch):
    collector = _RecordingCollector()
    monkeypatch.setattr(client_metrics, "get_metric_collector", lambda: collector)
    inner = _ClosedFirst(httpx.RemoteProtocolError("closed"), failures=2)

    async with httpx.AsyncClient(
        transport=client_metrics.ClosedConnectionRetryTransport(inner)
    ) as client:
        with pytest.raises(httpx.RemoteProtocolError):
            await client.get("http://inference.test/x")

    assert len(inner.bodies) == 2
    assert len(_retries(collector)) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error",
    [httpx.ConnectError("refused"), httpx.ReadTimeout("slow"), httpx.ReadError("reset")],
)
async def test_other_failures_are_not_sent_again(monkeypatch, error):
    collector = _RecordingCollector()
    monkeypatch.setattr(client_metrics, "get_metric_collector", lambda: collector)
    inner = _ClosedFirst(error)

    async with httpx.AsyncClient(
        transport=client_metrics.ClosedConnectionRetryTransport(inner)
    ) as client:
        with pytest.raises(type(error)):
            await client.get("http://inference.test/x")

    assert len(inner.bodies) == 1
    assert _retries(collector) == []


@pytest.mark.asyncio
async def test_failure_while_the_body_streams_is_not_sent_again(monkeypatch):
    collector = _RecordingCollector()
    monkeypatch.setattr(client_metrics, "get_metric_collector", lambda: collector)

    class _BrokenBody(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield b"{"
            raise httpx.RemoteProtocolError("connection closed mid-body")

    class _HeadersThenBroken(httpx.AsyncBaseTransport):
        calls = 0

        async def handle_async_request(self, request):
            self.calls += 1
            return httpx.Response(200, stream=_BrokenBody())

    inner = _HeadersThenBroken()
    async with httpx.AsyncClient(
        transport=client_metrics.ClosedConnectionRetryTransport(inner)
    ) as client:
        with pytest.raises(httpx.RemoteProtocolError):
            await client.get("http://inference.test/x")

    assert inner.calls == 1
    assert _retries(collector) == []
