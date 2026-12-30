"""Identities ``getFeedSkeleton`` can use when there is no AT Protocol JWT.

The Cloud Scheduler probe has no helper here; ``routers/xrpc.py`` checks its
secret inline.
"""

from __future__ import annotations

import hmac
import os

from fastapi import HTTPException, Request

# Stand-in identity for a logged-out caller on a feed that serves anonymously
# (``logged_out="serve"``). Deliberately not a resolvable ``did:plc``, so it can
# never collide with a real user: nothing keyed on a user is written for these
# requests, and this makes any such write obvious if one is ever added.
ANONYMOUS_DID = "did:ge:anonymous"


def dev_session_did(request: Request) -> str | None:
    """DID for a development session, or ``None`` when the request isn't one.

    ``getFeedSkeleton`` normally authenticates an AT Protocol JWT signed by the
    caller's Bluesky identity. A local environment has no such identity and no
    way to mint one, so without this there is no way to exercise the
    signed-in-user path — the one that writes feed snapshots, user records and
    activity — outside production.

    Deliberately *not* the Cloud Scheduler probe bypass, which exists for
    monitoring and is excluded from user data for that reason. This stands in
    for a real session and is treated as one everywhere downstream.

    Enabled only by ``GE_DEV_SESSION_SECRET``, which ``main.lifespan`` refuses
    to start with in a deployed environment. Requests supply the secret in
    ``X-Dev-Session`` and the user in ``X-Dev-Session-DID``.
    """
    secret = os.environ.get("GE_DEV_SESSION_SECRET")
    if not secret:
        return None
    if not hmac.compare_digest(request.headers.get("X-Dev-Session", ""), secret):
        return None

    did = request.headers.get("X-Dev-Session-DID", "").strip()
    if not did.startswith("did:plc:"):
        # The secret matched, so this is a developer getting it wrong rather
        # than stray traffic — say so instead of falling through to a 401.
        raise HTTPException(
            status_code=400,
            detail="X-Dev-Session-DID must be a did:plc DID",
        )
    return did


def load_test_did(request: Request) -> str | None:
    """DID for a simulated load-test session, or ``None`` when not one.

    Load testing drives ``getFeedSkeleton`` for a chosen set of real Bluesky
    DIDs to measure how the serving path behaves under load — including the
    cold-start path for users we've never seen. There is no AT Protocol JWT for
    those requests, so like the probe and dev-session bypasses this stands in an
    identity based on a shared secret.

    Unlike ``dev_session_did`` — which is refused in deployed environments —
    this is *meant* to run in stage/prod: that is where the load matters. To
    keep it safe, every record it produces is tagged as test data
    (``created_by_load_test`` on new user docs, ``lt`` on feedContext tokens,
    ``load_test`` on interactions and cache entries, and a ``load_test`` metric
    label), analytics (PostHog) are skipped for it, and the tagged data can be
    deleted afterwards. Otherwise it is treated as a real session downstream so
    the full write path is exercised.

    Enabled only by ``GE_LOAD_TEST_SECRET``. Requests supply the secret in
    ``X-Load-Test-Secret`` and the user in ``X-Load-Test-DID``.
    """
    secret = os.environ.get("GE_LOAD_TEST_SECRET")
    if not secret:
        return None
    if not hmac.compare_digest(request.headers.get("X-Load-Test-Secret", ""), secret):
        return None

    did = request.headers.get("X-Load-Test-DID", "").strip()
    if not did.startswith("did:plc:"):
        # The secret matched, so this is an operator getting it wrong rather
        # than stray traffic — say so instead of falling through to a 401.
        raise HTTPException(
            status_code=400,
            detail="X-Load-Test-DID must be a did:plc DID",
        )
    return did
