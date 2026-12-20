"""PostHog deletion transport. No capture credentials, automatic redirects or body logging."""

from __future__ import annotations

import os
from datetime import datetime
from uuid import UUID

import httpx


class AnalyticsError(RuntimeError):
    """Safe operator diagnostic without provider response bodies."""


class Analytics:
    def __init__(self, project: str, key: str, transport=None):
        if not project.isdecimal() or not key:
            raise AnalyticsError("Missing PostHog project or operator credential")
        self.project = project
        self.client = httpx.AsyncClient(
            base_url=f"https://us.posthog.com/api/projects/{project}/",
            headers={"Authorization": f"Bearer {key}"},
            timeout=25,
            transport=transport,
        )

    @classmethod
    def for_environment(cls, environment: str):
        if environment == "dev":
            return None
        stage = os.getenv("GE_POSTHOG_PROJECT_ID_STAGE", "")
        prod = os.getenv("GE_POSTHOG_PROJECT_ID_PROD", "")
        if not stage.isdecimal() or not prod.isdecimal() or stage == prod:
            raise AnalyticsError(
                "Configure distinct GE_POSTHOG_PROJECT_ID_STAGE and GE_POSTHOG_PROJECT_ID_PROD"
            )
        return cls(
            stage if environment == "stage" else prod, os.getenv("POSTHOG_PERSONAL_API_KEY", "")
        )

    async def request(self, method, path, *, expected=200, **kwargs):
        response = await self.client.request(method, path, **kwargs)
        if response.status_code != expected:
            raise AnalyticsError(f"PostHog returned HTTP {response.status_code}")
        return response.json()

    async def person(self, did: str) -> str | None:
        page = await self.request("GET", "persons/", params={"distinct_id": did})
        people = page["results"]
        if not isinstance(people, list) or page.get("next") or len(people) > 1:
            raise AnalyticsError("Ambiguous PostHog identity")
        if not people:
            return None
        ids = people[0]["distinct_ids"]
        if (
            not isinstance(ids, list)
            or did not in ids
            or any(d.startswith("did:") and d != did for d in ids)
        ):
            raise AnalyticsError("PostHog profile does not uniquely match this account")
        return str(UUID(str(people[0].get("uuid") or people[0]["id"])))

    async def has_events(self, did: str) -> bool:
        # A missing profile does not imply personless events were removed.
        body = await self.request(
            "POST",
            "query/",
            json={
                "query": {
                    "kind": "HogQLQuery",
                    "query": "SELECT count() FROM events WHERE distinct_id = {did}",
                    "values": {"did": did},
                },
                "refresh": "force_blocking",
            },
        )
        return int(body["results"][0][0]) > 0

    async def submit(self, did: str, person: str) -> None:
        if await self.person(did) != person:
            raise AnalyticsError("PostHog identity changed during deletion")
        result = await self.request(
            "POST",
            "persons/bulk_delete/",
            expected=202,
            json={
                "distinct_ids": [did],
                "delete_events": True,
                "delete_recordings": True,
            },
        )
        if (
            result.get("deletion_errors") != []
            or result.get("persons_found") != 1
            or result.get("persons_queued_for_deletion") != 1
            or result.get("events_queued_for_deletion") is not True
            or result.get("recordings_queued_for_deletion") is not True
        ):
            raise AnalyticsError(
                "Partial or unconfirmed PostHog deletion. Check status before retrying"
            )

    async def status(self, person: str, since: str) -> str:
        page = await self.request(
            "GET",
            "persons/deletion_status/",
            params={
                "person_uuid": person,
                "status": "all",
            },
        )
        rows = page["results"] if isinstance(page, dict) else page
        matches = [
            row
            for row in rows
            if row["person_uuid"] == person
            and datetime.fromisoformat(row["created_at"]) >= datetime.fromisoformat(since)
        ]
        if not matches:
            return "unknown"
        if all(row["status"] == "completed" and row.get("delete_verified_at") for row in matches):
            return "completed"
        return "pending"
