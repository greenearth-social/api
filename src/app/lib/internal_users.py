"""The Green Earth team's Bluesky accounts, from ``app/internal_users.json``.

The list is checked into this repo so changing who counts as internal is
reviewed and deployed with the code it affects, and a rollback keeps the list
it was built with. internal-tools' devenv reads the same file from its sibling
api checkout.

Feature flags stay in PostHog: every evaluation sends ``is_internal`` as a
person property, and flags meant for the team target ``is_internal = true``.
The SDK can evaluate that locally, so flags never cost a PostHog round trip.
"""

from __future__ import annotations

import json
from functools import lru_cache
from pathlib import Path

INTERNAL_USERS_FILE = Path(__file__).resolve().parents[1] / "internal_users.json"


@lru_cache(maxsize=1)
def internal_dids() -> frozenset[str]:
    """Every team account's DID. Raises on a malformed file, at first use."""
    data = json.loads(INTERNAL_USERS_FILE.read_text())
    dids: list[str] = []
    for entry in data["users"]:
        did = entry["did"]
        if not isinstance(did, str) or not did.startswith("did:"):
            raise ValueError(f"internal_users.json: invalid DID {did!r}")
        dids.append(did)
    if len(set(dids)) != len(dids):
        raise ValueError("internal_users.json: duplicate DID")
    return frozenset(dids)


def is_internal(did: str | None) -> bool:
    """Whether *did* belongs to the team."""
    return did is not None and did in internal_dids()
