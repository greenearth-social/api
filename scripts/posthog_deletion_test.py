import json

import httpx
import pytest
from posthog_deletion import Analytics, AnalyticsError

DID = "did:plc:alice"
PERSON = "9db06171-abd8-4d0c-8453-8fdfbcd15d2e"
PROFILE = {"results": [{"uuid": PERSON, "distinct_ids": [DID]}]}
ACCEPTED = {
    "persons_found": 1,
    "deletion_errors": [],
    "persons_queued_for_deletion": 1,
    "events_queued_for_deletion": True,
    "recordings_queued_for_deletion": True,
}


def client(*responses):
    calls = []
    replies = iter(responses)

    def respond(request):
        assert request.url.host == "us.posthog.com"
        assert request.headers["Authorization"] == "Bearer test"
        calls.append(request)
        code, data = next(replies)
        return httpx.Response(code, json=data)

    return Analytics("42", "test", httpx.MockTransport(respond)), calls


@pytest.mark.asyncio
async def test_queue_and_verify_exact_identity():
    row = {
        "person_uuid": PERSON,
        "created_at": "2026-01-02T00:00:00Z",
        "status": "completed",
        "delete_verified_at": "2026-01-03T00:00:00Z",
    }
    ph, calls = client((200, PROFILE), (202, ACCEPTED), (200, [row]), (200, {"results": [row]}))
    await ph.submit(DID, PERSON)
    assert json.loads(calls[1].content) == {
        "distinct_ids": [DID],
        "delete_events": True,
        "delete_recordings": True,
    }
    assert await ph.status(PERSON, "2026-01-04T00:00:00Z") == "unknown"
    assert await ph.status(PERSON, "2026-01-01T00:00:00Z") == "completed"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "profile",
    [
        {"results": []},
        {"results": PROFILE["results"] * 2},
        {"results": [{"uuid": PERSON, "distinct_ids": [DID, "did:plc:bob"]}]},
    ],
)
async def test_rejects_missing_or_ambiguous_match(profile):
    ph, calls = client((200, profile))
    with pytest.raises(AnalyticsError):
        await ph.submit(DID, PERSON)
    assert len(calls) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "response",
    [
        (403, {}),
        (429, {}),
        (202, {**ACCEPTED, "deletion_errors": ["failed"]}),
        (202, {**ACCEPTED, "events_queued_for_deletion": False}),
    ],
)
async def test_rejects_partial_or_failed_deletion(response):
    ph, _ = client((200, PROFILE), response)
    with pytest.raises(AnalyticsError):
        await ph.submit(DID, PERSON)
