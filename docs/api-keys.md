# API Key Management

Keys live in the fixed Firestore collection `api_keys` under project
`greenearth-471522`. **Every command must select a database** using
`--environment stage` (`greenearth-stage`) or `--environment prod`
(`greenearth-prod`). The collection name is already hardcoded; there is no
collection-selection parameter and no interactive approval step.

## Setup

Use Python 3.13 and install the locked API dependencies:

```bash
cd api
pipenv sync --dev
gcloud auth application-default login
```

`--help` works without credentials or application/ML dependencies. The CLI
loads `api/.env` before validating the destination, refuses conflicting
project/database variables, and refuses either Firestore emulator variable.
Unset stale settings rather than working around these checks. The shared
application client's defaults are unchanged.

Key records also have a `scopes` list of named capabilities. Every key includes
`default`, including existing records without a `scopes` field and keys with an
empty or custom scope list. This is resolved when reading the record; existing
keys need no rotation or backfill. Admin status does not grant additional scopes.
Pass `--scope <name>` when generating a key to grant a named capability; repeat
the option to grant multiple scopes. Omitting it issues a key with only
`default`. The `create_api_key` helper also accepts a `scopes` keyword argument.

## Requiring a scope in an endpoint

Use `Depends(require_api_scope("user-config"))` from `app.security` to require a
named scope. For example:

```python
from typing import Annotated

from fastapi import Depends

from app.security import require_api_scope


@router.get("/example")
async def example(key_id: Annotated[str, Depends(require_api_scope("user-config"))]):
    return {"key_id": key_id}
```

The dependency returns the authenticated key ID. Missing, invalid, or revoked
keys receive HTTP 401; valid keys missing the required scope receive HTTP 403.
Admin keys must also have the named scope explicitly.

Authentication stays off Firestore on most requests: each instance caches an
active key's document for 60 seconds, so a revocation takes effect within a
minute. The secret is still checked on every request. Usage (`monthly_call_count`,
`last_used_at`) is counted in process and written once per key every 30
seconds, so `usage` and `list` lag by up to that long, and an instance that is
killed loses its last interval of counts.

Omitting the scope (`require_api_scope()`) requires `default`, as do the existing
`verify_api_key` and `RequireApiKey` dependencies. `RequireAdminApiKey` continues
to check the separate admin flag. Combining these dependencies authenticates and
counts key usage once per request, including when a router requires default
access and an endpoint adds a named scope. Public and Firebase-authenticated
endpoints retain their existing authentication.

## Commands

Run from `api/`; `--environment` can be placed before or after the subcommand:

```bash
pipenv run python scripts/apikeys.py generate --environment prod developer@example.com
# Optional named capabilities (repeat --scope for additional scopes)
pipenv run python scripts/apikeys.py generate --environment prod service@example.com --scope user-config
pipenv run python scripts/apikeys.py list --environment prod
pipenv run python scripts/apikeys.py usage --environment prod KEY_ID
pipenv run python scripts/apikeys.py rotate --environment prod KEY_ID
pipenv run python scripts/apikeys.py revoke --environment prod KEY_ID
```

Use `--environment stage` for staging. Add `--admin` to `generate` only for
Green Earth team keys. Rotation preserves the previous key's admin status and all effective scopes.

There is **one active key per normalized email per database**. Emails are
trimmed and lowercased; provider-specific aliases are not merged. Generate
refuses existing active owners (including legacy records); use explicit
`rotate KEY_ID` instead. Rotation immediately invalidates the old key and
atomically activates its replacement. Concurrent operations use a deterministic
`api_key_owners` record and Firestore transactions. Administrative operations
scan the small key collection to catch legacy case/whitespace differences;
they are not designed as a high-volume public issuance API.

Keys have format `gea_<8-char key_id><48-char secret>` and are sent in the
`X-API-Key` header. Only a SHA-256 hash is stored. Plaintext is displayed once;
keep it in a secure credential store. It cannot be retrieved by `list` or `usage`.

The CLI prints the project, database, fixed collection, API URL, and key ID,
and verifies new keys against the selected API. **A verification failure can
occur after creation succeeded.** Do not run generate again: inspect the
reported key ID and destination. If plaintext was lost or the outcome is
uncertain, inspect metadata and explicitly rotate the existing active key.
Only one active replacement is permitted; rotation is not silently retried
as a new operation after an uncertain result.

## Duplicate cleanup

```bash
# Read-only report with latest-used keep/revoke decisions
pipenv run python scripts/apikeys.py deduplicate --environment prod
# Recompute in a transaction, revoke duplicates, and populate the owner index
pipenv run python scripts/apikeys.py deduplicate --environment prod --apply
# Select a retained key explicitly when usage/privileges are ambiguous
pipenv run python scripts/apikeys.py deduplicate --environment prod --keep KEY_ID --apply
```

Cleanup retains the most recently successfully used active key per owner.
`last_used_at` is initialized at creation, so a fresh unused key must not
outrank a used key. Monthly counters are not lifetime counters. Unused or tied
keys and different admin status or scopes require an explicit `--keep KEY_ID`;
repeat `--keep` for different ambiguous owners. Apply recomputes the current
choices, so a report is not a frozen plan. Revoked records remain for audit;
no key hashes are changed and no plaintext is generated. A single bounded
transaction prevents partial cleanup when any owner remains ambiguous.

Use the official CLI for administration; do not bypass destination/uniqueness
checks with ad hoc Firestore scripts. See [the issuance runbook](internal/api-key-issuance.md).
