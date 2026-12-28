"""Tests for the DiD client, run against a real local HTTP server."""

import asyncio

import pytest
from aiohttp import web

from . import did

_ATTRIBUTES = ["toxicity", "reasoning_experimental"]


def _ok(texts: list[str]) -> web.Response:
    """Scores that identify their text, so that order can be checked."""
    return web.json_response(
        {
            "model": did.MODEL,
            "scores": [
                {"toxicity": len(text) / 10_000, "reasoning_experimental": 0.5} for text in texts
            ],
        }
    )


class _Server:
    """Answers each request with the next of *replies*, then with real scores."""

    def __init__(self, *replies):
        self._replies = list(replies)
        self.requests: list[dict] = []
        self.authorization: list[str | None] = []

    async def handle(self, request: web.Request) -> web.StreamResponse:
        body = await request.json()
        self.requests.append(body)
        self.authorization.append(request.headers.get("Authorization"))
        reply = self._replies.pop(0) if self._replies else None
        if reply == "hang":
            await asyncio.sleep(1)  # past the client's timeout
        if isinstance(reply, int):
            return web.json_response({"error": "no"}, status=reply)
        if reply is not None:
            return web.json_response(reply)
        return _ok(body["texts"])


def _score(server: _Server, texts: list[str], monkeypatch) -> list[dict[str, float]]:
    async def _run():
        app = web.Application()
        app.router.add_post("/api/v1/score", server.handle)
        runner = web.AppRunner(app, shutdown_timeout=0)
        await runner.setup()
        await web.TCPSite(runner, "127.0.0.1", 0).start()
        port = runner.addresses[0][1]
        monkeypatch.setenv("GE_DID_HOST", f"http://127.0.0.1:{port}/")
        client = did.DiDClient()
        try:
            return await client.score(texts, _ATTRIBUTES)
        finally:
            await client.close()
            await runner.cleanup()

    return asyncio.run(_run())


class TestDiDClient:
    def test_request_and_order(self, monkeypatch):
        server = _Server()
        scores = _score(server, ["a", "bbb", "cc"], monkeypatch)

        assert [s["toxicity"] for s in scores] == [0.0001, 0.0003, 0.0002]
        assert server.requests == [
            {"texts": ["a", "bbb", "cc"], "attributes": _ATTRIBUTES, "model": "keepmesane-v1"}
        ]
        assert server.authorization == ["Bearer test-dummy-key"]

    def test_long_text_is_cut_to_the_service_limit(self, monkeypatch):
        server = _Server()
        _score(server, ["é" * 5000], monkeypatch)
        assert server.requests[0]["texts"] == ["é" * 2000]

    @pytest.mark.parametrize("reply", [500, 503, "hang"])
    def test_retries_an_outage_once(self, reply, monkeypatch):
        monkeypatch.setattr(did, "_TIMEOUT_SECONDS", 0.2)
        server = _Server(reply)
        assert len(_score(server, ["a"], monkeypatch)) == 1
        assert len(server.requests) == 2

    def test_gives_up_after_the_second_failure(self, monkeypatch):
        server = _Server(503, 503)
        with pytest.raises(did.aiohttp.ClientResponseError) as caught:
            _score(server, ["a"], monkeypatch)
        assert caught.value.status == 503
        assert len(server.requests) == 2

    @pytest.mark.parametrize("status", [400, 401, 413, 422, 429])
    def test_does_not_retry_a_refusal(self, status, monkeypatch):
        server = _Server(status)
        with pytest.raises(did.aiohttp.ClientResponseError) as caught:
            _score(server, ["a"], monkeypatch)
        assert caught.value.status == status
        assert len(server.requests) == 1

    @pytest.mark.parametrize(
        "body",
        [
            {},
            [],
            {"scores": []},
            {"scores": [{"toxicity": 0.1}]},
            {"scores": [{"toxicity": 0.1, "reasoning_experimental": None}]},
            {"scores": [None]},
        ],
    )
    def test_rejects_scores_it_cannot_use(self, body, monkeypatch):
        with pytest.raises(did.DiDResponseError):
            _score(_Server(body), ["a"], monkeypatch)

    def test_requires_a_key(self, monkeypatch):
        monkeypatch.delenv("GE_DID_API_KEY")
        with pytest.raises(RuntimeError, match="GE_DID_API_KEY"):
            did.DiDClient()


def test_close_did_client(monkeypatch):
    client = did.DiDClient()
    monkeypatch.setattr(did, "_client", client)

    async def _run():
        session = client._get_session()
        await did.close_did_client()
        assert session.closed
        await did.close_did_client()  # nothing left to close

    asyncio.run(_run())
    assert did._client is None


@pytest.fixture
def clock(monkeypatch) -> list[float]:
    now = [1000.0]
    monkeypatch.setattr(did.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(did.time, "time", lambda: now[0])
    return now


class TestOutagePause:
    def test_pauses_then_lets_one_probe_through(self, clock):
        pause = did.OutagePause()
        for _ in range(3):
            assert pause.allow()
            pause.failed()
        assert not pause.allow()

        clock[0] += 30
        assert pause.allow()
        assert not pause.allow()  # only one probe at a time

        pause.failed()
        clock[0] += 29
        assert not pause.allow()
        clock[0] += 1
        assert pause.allow()
        pause.succeeded()
        assert pause.allow() and pause.allow()

    def test_a_success_restarts_the_count(self, clock):
        pause = did.OutagePause()
        for _ in range(5):
            pause.failed()
            pause.failed()
            pause.succeeded()
        assert pause.allow()


def test_minute_quota(clock):
    quota = did.MinuteQuota(10)
    assert quota.take(7) == 7
    assert quota.take(7) == 3
    assert quota.take(1) == 0
    clock[0] += 60
    assert quota.take(1) == 1
