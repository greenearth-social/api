#!/usr/bin/env python3
"""Delete a user's data from the Green Earth observability app.

Run from the api/ directory (dry-run is the default):
    pipenv run python scripts/delete_user.py --did did:plc:abc123
    pipenv run python scripts/delete_user.py --did did:plc:abc123 --execute

Defaults to the local Firestore emulator (``--environment dev``). Target a
deployed environment with ``--environment stage`` / ``--environment prod``
(requires GCP credentials, e.g. ``gcloud auth application-default login``);
``--env`` is accepted as an alias:
    pipenv run python scripts/delete_user.py --did did:plc:abc123 --environment stage

Reads Firestore connection from the same env vars as scripts/apikeys.py
(GE_FIRESTORE_PROJECT, GE_FIRESTORE_DATABASE, GE_FIRESTORE_EMULATOR_HOST). Production is
database "greenearth-prod"; ``--environment prod`` sets it explicitly. Firebase Auth uses
Application Default Credentials (or FIREBASE_AUTH_EMULATOR_HOST for the emulator).

Before deleting anything, this script revokes the user's OAuth grant by
calling this api's own ``POST /api/oauth/revoke`` endpoint with an admin
``X-API-Key``. That requires two environment variables when ``--execute``
needs to revoke (i.e. unless ``--skip-oauth-revocation`` applies):

    GE_API_URL          base URL of the api to call, e.g. https://greenearth-api-stage-...run.app
    GE_ADMIN_API_KEY     an admin gea_... key (never logged or printed)

If revocation reports outcome ``failed``, no data is deleted and the script
exits non-zero, printing a secret-free reason (``not_configured: <VAR>``,
``status_<code>``, a transport exception class, or ``invalid_response``).
Check --status and use --resume after resolving any failures.

Use --revoke-only for a standalone disconnect, --status to inspect a deletion
and --resume to continue a blocked or queued deletion. Production deletion
requires both PostHog project IDs and a personal API key. See the runbook.

Each API revocation attempt is audited in ``oauth_revocations`` with actor ``admin:<key_id>``,
so who ran it is only recorded if every operator uses their own admin key.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import re
import sys
import time
from dataclasses import dataclass
from datetime import UTC, datetime

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

import httpx  # noqa: E402
from google.api_core.exceptions import Conflict, FailedPrecondition  # noqa: E402
from google.cloud.firestore import DELETE_FIELD, FieldFilter  # noqa: E402
from posthog_deletion import Analytics, AnalyticsError

from app.lib.did import is_valid_did  # noqa: E402
from app.lib.feed_cache import FEED_CACHE_COLLECTION  # noqa: E402
from app.lib.firestore import (  # noqa: E402
    FIRESTORE_WRITE_BATCH_LIMIT,
    INTERACTIONS_COLLECTION,
    USERS_COLLECTION,
    init_firestore_client,
    user_doc_id,
)
from app.lib.followed_users_cache import FOLLOWED_USERS_CACHE_COLLECTION  # noqa: E402
from app.lib.user_history_cache import (  # noqa: E402
    USER_HISTORY_CACHE_COLLECTION,
    _user_history_cache_key,
)

# GCP project + Firestore database per environment. Both environments live in
# the same project and are separated by database (see scripts/gcp_setup.sh).
GCP_PROJECT = "greenearth-471522"
_ENVIRONMENTS = {
    "stage": "greenearth-stage",
    "prod": "greenearth-prod",
}

OAUTH_GRANTS_COLLECTION = "oauth_grants"
REVOKE_TIMEOUT_SECONDS = 55.0
SUCCESS_OUTCOMES = frozenset({"revoked", "already_revoked", "no_session"})

NOT_DELETED_FROM_CODE = [
    "PostHog anonymous events not linked to this account and external exports",
    "Elasticsearch posts/likes/inferences: public firehose mirror, not deleted by this script",
    "Parquet exports / ML training data (engagement-prediction repo): not deleted",
    "Firestore backups / point-in-time recovery: expire per retention policy",
    "Cloud Logging (api and function logs contain the DID): expire per retention policy",
    "feed_cache entries written before user_did was recorded: expire via TTL",
    "OAuth grants created before revocation shipped have no stored token and cannot be "
    "revoked from code: the user must revoke the app in Bluesky settings",
    "oauth_revocations audit entries (DID, actor, outcome, timestamp): retained by design",
]


@dataclass
class StoreResult:
    store: str
    found: int
    left_in_place: str | None = None


@dataclass(frozen=True)
class RevokeResult:
    """``reason`` explains a ``failed`` outcome and never contains a secret."""

    outcome: str
    reason: str | None = None


def _firestore_project() -> str:
    return os.environ.get("GE_FIRESTORE_PROJECT", os.environ.get("PROJECT_ID", "(default)"))


def _firestore_database() -> str:
    return os.environ.get("GE_FIRESTORE_DATABASE", "(default)")


def revoke_target() -> str:
    return os.environ.get("GE_API_URL") or "(unset)"


def target_line() -> str:
    return (
        f"Target: project={_firestore_project()} database={_firestore_database()} "
        f"emulator={os.environ.get('GE_FIRESTORE_EMULATOR_HOST') or 'no'} "
        f"revoke={revoke_target()}"
    )


class FirebaseAuthBackend:
    def __init__(self) -> None:
        from app.lib.firebase_auth import init_firebase_auth

        init_firebase_auth()

    def exists(self, uid: str) -> bool:
        from firebase_admin import auth

        try:
            auth.get_user(uid)
            return True
        except auth.UserNotFoundError:
            return False

    def delete(self, uid: str) -> None:
        from firebase_admin import auth

        auth.revoke_refresh_tokens(uid)
        auth.delete_user(uid)


def _configure_environment(env: str) -> None:
    """Point Firestore at the chosen environment, in-process.

    ``dev`` (the default) leaves the environment untouched so the local
    ``.env`` (Firestore emulator) is used. ``stage``/``prod`` set the project
    and database explicitly and clear any emulator host — done here rather
    than via shell env vars because ``pipenv`` loads ``.env`` over inline vars.
    """
    if env == "dev":
        return
    os.environ["GE_FIRESTORE_PROJECT"] = GCP_PROJECT
    os.environ["GE_FIRESTORE_DATABASE"] = _ENVIRONMENTS[env]
    os.environ.pop("GE_FIRESTORE_EMULATOR_HOST", None)
    os.environ.pop("FIRESTORE_EMULATOR_HOST", None)
    print(f"→ {env} (database {_ENVIRONMENTS[env]})")


async def _count_tree(doc_ref) -> int:
    total = 1 if (await doc_ref.get()).exists else 0
    async for coll in doc_ref.collections():
        async for child in coll.list_documents():
            total += await _count_tree(child)
    return total


async def _delete_tree(db, doc_ref, execute: bool) -> int:
    count = await _count_tree(doc_ref)
    if execute and count:
        await db.recursive_delete(doc_ref)
    return count


async def _delete_doc(doc_ref, execute: bool) -> int:
    if not (await doc_ref.get()).exists:
        return 0
    if execute:
        await doc_ref.delete()
    return 1


def _snap_state(snap) -> str:
    if not snap.exists:
        return "absent"
    return "revoked" if (snap.to_dict() or {}).get("status") == "revoked" else "active"


async def grant_state(db, did: str) -> str:
    """Read the stored OAuth grant doc's status: "active", "revoked", or "absent"."""
    return _snap_state(await db.collection(OAUTH_GRANTS_COLLECTION).document(did).get())


async def revoke_via_api(did: str, client: httpx.AsyncClient | None = None) -> RevokeResult:
    """Revoke ``did``'s OAuth grant via this api's own admin-authenticated endpoint.

    Never raises: any failure (missing config, transport error, unexpected
    status/body) maps to outcome "failed", same as the endpoint's own 502,
    with a reason that never includes the key or response text.
    """
    base, key = os.environ.get("GE_API_URL"), os.environ.get("GE_ADMIN_API_KEY")
    if not base:
        return RevokeResult("failed", "not_configured: GE_API_URL")
    if not key:
        return RevokeResult("failed", "not_configured: GE_ADMIN_API_KEY")
    http = client or httpx.AsyncClient()
    try:
        response = await http.post(
            f"{base.rstrip('/')}/api/oauth/revoke",
            json={"did": did},
            headers={"X-API-Key": key},
            timeout=REVOKE_TIMEOUT_SECONDS,
        )
    except Exception as exc:  # noqa: BLE001
        return RevokeResult("failed", type(exc).__name__)
    finally:
        await http.aclose()
    if response.status_code != 200:
        return RevokeResult("failed", f"status_{response.status_code}")
    try:
        body = response.json()
    except ValueError:
        return RevokeResult("failed", "invalid_response")
    outcome = body.get("outcome") if isinstance(body, dict) else None
    if not isinstance(outcome, str) or outcome not in SUCCESS_OUTCOMES or body.get("did") != did:
        return RevokeResult("failed", "invalid_response")
    return RevokeResult(outcome)


async def _delete_query(db, query, execute: bool) -> int:
    count = pending = 0
    batch = db.batch()
    async for snap in query.select([]).stream():
        count += 1
        if execute:
            batch.delete(snap.reference)
            pending += 1
            if pending == FIRESTORE_WRITE_BATCH_LIMIT:
                await batch.commit()
                batch, pending = db.batch(), 0
    if execute and pending:
        await batch.commit()
    return count


async def delete_user_data(db, did: str, execute: bool, auth_backend) -> list[StoreResult]:
    """Delete every store this script owns for one user (dry-run unless ``execute``).

    Deletion order is Firebase Auth first (stops session refresh), then
    Firestore. Not one transaction: Firestore caps transactions at 500 writes
    and the stores span collections; every step is idempotent so a failed run
    is re-runnable.
    """
    key = user_doc_id(did)
    results: list[StoreResult] = []

    auth_exists = await asyncio.to_thread(auth_backend.exists, did)
    if auth_exists and execute:
        await asyncio.to_thread(auth_backend.delete, did)
    results.append(StoreResult("firebase auth user", 1 if auth_exists else 0))

    results.append(
        StoreResult(
            f"firestore {USERS_COLLECTION}/{key} (+ subcollections)",
            await _delete_tree(db, db.collection(USERS_COLLECTION).document(key), execute),
        )
    )
    results.append(
        StoreResult(
            f"firestore {FOLLOWED_USERS_CACHE_COLLECTION}/{key}",
            await _delete_doc(
                db.collection(FOLLOWED_USERS_CACHE_COLLECTION).document(key), execute
            ),
        )
    )
    results.append(
        StoreResult(
            f"firestore {USER_HISTORY_CACHE_COLLECTION}/{_user_history_cache_key(did)}",
            await _delete_doc(
                db.collection(USER_HISTORY_CACHE_COLLECTION).document(_user_history_cache_key(did)),
                execute,
            ),
        )
    )
    for name, field in (
        (INTERACTIONS_COLLECTION, "user_did"),
        (FEED_CACHE_COLLECTION, "user_did"),
        ("feedback", "uid"),
    ):
        query = db.collection(name).where(filter=FieldFilter(field, "==", did))
        results.append(
            StoreResult(f"firestore {name} where {field}", await _delete_query(db, query, execute))
        )
    results.append(await _delete_grant(db, did, execute))
    return results


async def _delete_grant(db, did: str, execute: bool) -> StoreResult:
    """Delete ``oauth_grants/{did}`` only while it is a tombstone.

    A login between revocation and this point stores a fresh active grant —
    the only material able to revoke it — so an active doc is left alone, and
    the delete carries an update_time precondition so a login landing between
    this read and the delete fails it instead of being destroyed.
    """
    store = f"firestore {OAUTH_GRANTS_COLLECTION}/{did}"
    ref = db.collection(OAUTH_GRANTS_COLLECTION).document(did)
    snap = await ref.get()
    state = _snap_state(snap)
    if state == "absent":
        return StoreResult(store, 0)
    if not execute:
        return StoreResult(store, 1)
    if state == "active":
        return StoreResult(store, 1, "an active grant appeared during the run")
    try:
        await ref.delete(option=db.write_option(last_update_time=snap.update_time))
    except FailedPrecondition:
        return StoreResult(store, 1, "the grant changed during the run")
    return StoreResult(store, 1)


def format_report(did: str, execute: bool, results: list[StoreResult], grant_line: str) -> str:
    verb = "deleted" if execute else "would delete"
    lines = [f"{'EXECUTE' if execute else 'DRY RUN'} for {did}", ""]
    for r in results:
        status = verb if r.found else "nothing to delete"
        if r.left_in_place:
            status = f"left in place: {r.left_in_place}"
        lines.append(f"  {r.store:<55} {r.found:>6} {status}")
    lines += ["", f"OAuth grant: {grant_line}"]
    lines += ["", "NOT deleted by this script (handle separately):"]
    lines += [f"  - {item}" for item in NOT_DELETED_FROM_CODE]
    return "\n".join(lines)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Delete a user's data (dry-run by default).")
    parser.add_argument("--did")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true", help="report only (default)")
    mode.add_argument("--execute", action="store_true", help="actually delete")
    parser.add_argument(
        "--environment",
        "--env",
        dest="environment",
        choices=["dev", "stage", "prod"],
        default="dev",
        help="Target environment: dev uses the local Firestore emulator (default); "
        "stage/prod connect to the corresponding Firestore database",
    )
    parser.add_argument(
        "--skip-oauth-revocation",
        action="store_true",
        help="skip revocation; only allowed when no active grant is stored",
    )
    mode.add_argument("--revoke-only", action="store_true", help="revoke without deleting any data")
    mode.add_argument("--resume", action="store_true", help="continue a pending deletion")
    mode.add_argument(
        "--verify-queued",
        action="store_true",
        help="check queued PostHog deletions without submitting any new work",
    )
    mode.add_argument("--status", action="store_true", help="read only")
    parser.add_argument(
        "--wait", type=int, default=300, help="seconds to poll PostHog before returning pending"
    )
    args = parser.parse_args(argv)
    if args.wait < 0 or (args.skip_oauth_revocation and (args.resume or args.revoke_only)):
        parser.error("invalid wait or skip option")
    if args.verify_queued:
        if args.did or args.skip_oauth_revocation or args.environment != "prod":
            parser.error("--verify-queued requires --environment prod and no DID or skip flag")
        return args
    if not args.did or not is_valid_did(args.did):
        parser.error(f"--did is not a well-formed DID: {args.did!r}")
    return args


async def run(args: argparse.Namespace, db, auth_backend, revoker=revoke_via_api) -> int:
    try:
        state = await grant_state(db, args.did)
        if args.skip_oauth_revocation and (state == "active" or await pending_count(db, args.did)):
            print(
                "ERROR: an active OAuth grant is stored for this DID; refusing "
                "--skip-oauth-revocation. Run without it so the grant is revoked first.",
                file=sys.stderr,
            )
            return 1
        if not args.execute:
            grant_line = {
                "active": "would revoke (active grant)",
                "revoked": "already revoked",
                "absent": "none stored",
            }[state]
        elif args.skip_oauth_revocation:
            grant_line = f"revocation skipped (grant {state})"
        else:
            result = await revoker(args.did)
            if result.outcome not in SUCCESS_OUTCOMES:
                print(
                    f"ERROR: OAuth revocation failed (reason: {result.reason or 'unknown'}); "
                    "no data was deleted. Resolve the failure and re-run with --resume.",
                    file=sys.stderr,
                )
                return 1
            if await grant_state(db, args.did) == "active" or await pending_count(db, args.did):
                print(
                    f"ERROR: revocation reported {result.outcome} but an active grant is still "
                    f"stored in {_firestore_project()}/{_firestore_database()}; "
                    f"GE_API_URL ({revoke_target()}) and --environment probably target "
                    "different environments — nothing was deleted.",
                    file=sys.stderr,
                )
                return 1
            grant_line = result.outcome
        results = await delete_user_data(db, args.did, args.execute, auth_backend)
    except Exception as exc:  # noqa: BLE001
        print(f"ERROR: {type(exc).__name__} while processing account", file=sys.stderr)
        return 1
    print(format_report(args.did, args.execute, results, grant_line))
    left = [r for r in results if r.left_in_place]
    for r in left:
        print(
            f"ERROR: {r.store} was left in place ({r.left_in_place}, likely a new login); "
            "it still needs revoking. Re-run with --resume.",
            file=sys.stderr,
        )
    return 1 if left else 0


def configure_target(args: argparse.Namespace) -> None:
    """Reject mismatches before creating clients or sending operator credentials."""
    if args.environment == "dev":
        if args.revoke_only:
            if not re.fullmatch(
                r"http://(localhost|127\.0\.0\.1|api):[0-9]{1,5}/?", revoke_target()
            ):
                raise ValueError("Dev requires a local GE_API_URL")
            if not os.getenv("GE_ADMIN_API_KEY"):
                raise ValueError("Missing GE_ADMIN_API_KEY")
            return
        for name in ("GE_FIRESTORE_EMULATOR_HOST", "FIREBASE_AUTH_EMULATOR_HOST"):
            if not re.fullmatch(
                r"(localhost|127\.0\.0\.1|firebase):[0-9]{1,5}", os.getenv(name, "")
            ):
                raise ValueError(f"{name} must point to a local emulator")
        if os.getenv("GE_FIRESTORE_DATABASE", "(default)") != "(default)":
            raise ValueError("Dev requires the default emulator database")
        os.environ.setdefault("GE_FIRESTORE_PROJECT", os.getenv("PROJECT_ID") or GCP_PROJECT)
        os.environ.setdefault("GE_API_URL", "http://127.0.0.1:8000")
        if not re.fullmatch(r"http://(localhost|127\.0\.0\.1|api):[0-9]{1,5}/?", revoke_target()):
            raise ValueError("Dev requires a local API URL")
    else:
        from apikeys import resolve_destination

        target = resolve_destination(args)
        if os.getenv("FIREBASE_AUTH_EMULATOR_HOST"):
            raise ValueError("Cloud Auth cannot use an emulator")
        if os.environ.get("GE_API_URL", target.api_url).rstrip("/") != target.api_url:
            raise ValueError("GE_API_URL conflicts with selected environment")
        if args.environment == "stage" and (args.execute or args.resume):
            raise ValueError(
                "Stage shares Firebase Auth with production. Use isolated emulators for deletion"
            )
        os.environ["GE_API_URL"] = target.api_url
        _configure_environment(args.environment)
    if (
        (args.execute or args.revoke_only)
        and not args.skip_oauth_revocation
        and not os.getenv("GE_ADMIN_API_KEY")
    ):
        raise ValueError("Missing GE_ADMIN_API_KEY")


async def pending_count(db, did: str) -> int:
    query = db.collection("oauth_pending").where(filter=FieldFilter("did", "==", did))
    return await _delete_query(db, query, False)


async def orchestrate(args, db, auth, analytics, *, revoke=revoke_via_api, poll_seconds=30):
    """Serialize mutating operator runs, including resumes after a dropped connection."""
    if not (args.execute or args.resume):
        return await _process(args, db, auth, analytics, revoke, poll_seconds)
    lock = db.collection("deletion_locks").document(args.did)
    try:
        receipt = await lock.create({"started": datetime.now(UTC)})
    except Conflict as exc:
        raise ValueError(
            "Deletion is already running. Check for a stale lock after a crash"
        ) from exc
    try:
        return await _process(args, db, auth, analytics, revoke, poll_seconds)
    finally:
        await lock.delete(option=db.write_option(last_update_time=receipt.update_time))


async def _process(args, db, auth, analytics, revoke, poll_seconds):
    """Persist progress outside the user tree. Exit 2 means pending, never success."""
    did = args.did
    marker = db.collection("account_deletions").document(did)
    snap = await marker.get()
    state = snap.to_dict() or {}
    if args.verify_queued and (
        not analytics or not state.get("paused") or state.get("phase") != "queued"
    ):
        # Recheck under the lock. A stale scheduled run must never initiate deletion.
        return 0
    if args.status:
        print("Deletion:", state.get("phase", "not requested"))
        if state.get("person") and state.get("submitted"):
            if not analytics or state["project"] != analytics.project:
                raise AnalyticsError("PostHog project changed")
            print("Events:", await analytics.status(state["person"], state["submitted"]))
        return 2 if state.get("paused") else 0

    person = await analytics.person(did) if analytics else None
    # Exercise query access up front, before any irreversible Firebase work.
    has_events = await analytics.has_events(did) if analytics else False
    pending = await pending_count(db, did)
    print("Pending OAuth grants:", pending)
    print(
        "PostHog:",
        f"project {analytics.project}, matched={bool(person)}, events={has_events}"
        if analytics
        else "off (dev)",
    )
    if not args.execute and not args.resume:
        return await run(args, db, auth, revoke)
    project = analytics.project if analytics else None
    if args.resume:
        if not state.get("paused"):
            if state.get("phase") == "complete":
                print("Already verified")
                return 0
            raise ValueError("No pending deletion to resume")
        if state.get("phase") not in ("revoking", "source_deleted", "submitting", "queued"):
            raise ValueError("Unknown deletion state. Inspect the operation before resuming")
        if project != state["project"]:
            raise ValueError("PostHog project changed")
        if state.get("phase") == "revoking" and not os.getenv("GE_ADMIN_API_KEY"):
            raise ValueError("Missing GE_ADMIN_API_KEY for resume")
    else:
        if state.get("paused"):
            raise ValueError("Deletion already pending. Use --resume")
        if args.skip_oauth_revocation and (pending or await grant_state(db, did) == "active"):
            raise ValueError("Cannot skip active or pending grants")
        if analytics and not person and has_events:
            raise AnalyticsError("Events exist without a profile. Resolve them before deletion")
        state = {
            "paused": True,
            "phase": "revoking",
            "project": project,
            "person": person,
            "started": datetime.now(UTC).isoformat(),
        }

    # Compare-and-set on every transition. A stale process cannot reopen a finished request.
    version = snap.update_time if snap.exists else None

    async def save():
        nonlocal version
        if version is None:
            result = await marker.create(state)
        else:
            result = await marker.update(state, option=db.write_option(last_update_time=version))
        version = result.update_time

    await save()
    args.execute = True
    if state["phase"] == "revoking":
        # Verify Auth access before provider operations.
        await asyncio.to_thread(auth.exists, did)
        if await run(args, db, auth, revoke):
            return 1
        state["phase"] = "source_deleted"
        await save()
    if analytics:
        if state["phase"] == "source_deleted":
            current = await analytics.person(did)
            if state["person"] and current != state["person"]:
                raise AnalyticsError("Profile changed before PostHog deletion")
            state["person"] = current
            if current:
                state["submitted"] = datetime.now(UTC).isoformat()
                state["phase"] = "submitting"
                await save()
        if state["phase"] == "submitting":
            # Recover from a lost acknowledgement by checking the original UUID.
            if await analytics.status(state["person"], state["submitted"]) == "unknown":
                await analytics.submit(did, state["person"])
            state["phase"] = "queued"
            await save()
        if state["phase"] == "queued":
            for attempt in range(1 + args.wait // poll_seconds):
                if attempt:
                    await asyncio.sleep(poll_seconds)
                if await analytics.status(state["person"], state["submitted"]) == "completed":
                    break
            else:
                print(
                    "PostHog pending. Collection remains paused. Run --resume to verify.",
                    file=sys.stderr,
                )
                return 2
        late_person = await analytics.person(did)
        if late_person and late_person != state["person"]:
            # Never silently target a different profile. Require an operator resume.
            state.update(phase="source_deleted", person=late_person)
            state.pop("submitted", None)
            await save()
            raise AnalyticsError("New PostHog profile. Verify the match before using --resume")
        if late_person or await analytics.has_events(did):
            raise AnalyticsError("PostHog data remains. Keep paused and reconcile late activity")
    remaining = await delete_user_data(db, did, False, auth)
    if await pending_count(db, did) or any(result.found for result in remaining):
        # A late writer may have won a race. Re-enter the guarded path on resume.
        state.update(phase="revoking", person=None)
        state.pop("submitted", None)
        await save()
        raise ValueError("Late data found. Resume to perform the guarded cleanup again")
    # Replace the operation with a cutoff only. Older feed contexts have no expiry.
    await marker.update(
        {
            "phase": "complete",
            "paused": False,
            "cutoff": int(time.time()),
            **{key: DELETE_FIELD for key in state if key not in ("paused", "phase")},
        },
        option=db.write_option(last_update_time=version),
    )
    print("Verified. Collection is enabled for fresh activity.")
    return 0


async def verify_queued(args, db, auth, analytics):
    """Recheck accepted requests only. Alert via nonzero exit on stalled operations."""
    query = db.collection("account_deletions").where(filter=FieldFilter("paused", "==", True))
    stalled = 0
    async for doc in query.stream():
        try:
            state = doc.to_dict()
            if not is_valid_did(doc.id):
                raise ValueError("Invalid account marker")
            if state["phase"] == "queued":
                check = argparse.Namespace(**vars(args))
                check.did, check.resume, check.wait = doc.id, True, 0
                if await orchestrate(check, db, auth, analytics) == 0:
                    continue
            if (
                datetime.now(UTC) - datetime.fromisoformat(state["started"])
            ).total_seconds() > 86400:
                stalled += 1
        except Exception as exc:
            print("Verification failed:", type(exc).__name__, file=sys.stderr)
            stalled += 1
    if stalled:
        print("Account deletions requiring review:", stalled, file=sys.stderr)
        return 1
    return 0


async def operate(args):
    if args.revoke_only:
        result = await revoke_via_api(args.did)
        print("OAuth grant:", result.outcome, result.reason or "")
        return 0 if result.outcome in SUCCESS_OUTCOMES else 1
    analytics = Analytics.for_environment(args.environment)
    try:
        handler = verify_queued if args.verify_queued else orchestrate
        return await handler(args, init_firestore_client(), FirebaseAuthBackend(), analytics)
    finally:
        if analytics:
            await analytics.client.aclose()


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        configure_target(args)
        print(target_line())
        return asyncio.run(operate(args))
    except (ValueError, AnalyticsError) as exc:
        print(f"Stopped: {exc}", file=sys.stderr)
    except Exception as exc:
        print(f"Stopped: {type(exc).__name__}. Check --status before retrying.", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
