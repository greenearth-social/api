# Disconnect a Bluesky grant or delete an account

Use the account's full DID. Confirm the request and environment before taking action. Treat DIDs and reports as sensitive. Keep secrets in the environment, outside shell history, terminal captures and tickets.

## Disconnect only

An administrator supplies an individual admin key in `GE_ADMIN_API_KEY`. From the API directory, run the following against a disposable local identity.

```sh
export GE_API_URL=http://127.0.0.1:8000
pipenv run python scripts/delete_user.py --environment dev --did did:plc:example --revoke-only
```

This calls `POST /api/oauth/revoke` with `{"did":"did:plc:example"}` and `X-API-Key`. A signed-in user can send the same request for their own DID using a Firebase bearer ID token. If both credentials are present, the API checks the key. Revoke keeps the account, history and analytics intact. There is no disconnect button. No PostHog credentials are required for this mode.

| Result | Meaning and action |
| --- | --- |
| 200 revoked or already_revoked | Tracked access was revoked or already inactive. Check the provider's connected apps with the user. |
| 200 no_session | No grant was found. Older logins and providers that issued no refresh token can leave permissions outside Green Earth's control. Disconnect Green Earth manually from Bluesky's connected apps. |
| 401, 403 or 422 | Correct the credential, owner or DID. |
| 502 failed, 503, timeout or malformed reply | Treat the result as unresolved. Check private invocation, provider and key access. A large backlog or a leased retry may need another call. Successful partial cleanup persists. |

The API records actor, DID, outcome, time and a safe error category in `oauth_revocations`. Investigate audit write errors in API logs. Preserve both session keys and all unresolved encrypted records during rollback.

## Before any deletion

- **Local** requires `GE_FIRESTORE_EMULATOR_HOST` and `FIREBASE_AUTH_EMULATOR_HOST` as local host and port pairs. Use the same project and default database for the API, functions and emulators. The dev API defaults to loopback port 8000 for deletion. PostHog is disabled in dev.
- **Stage** shares a Firebase Auth project with production. Revoke and preview are available. The tool blocks stage execution and resume. Use emulators for destructive testing and a separate sandbox for provider tests.
- **Cloud** requires Application Default Credentials for the selected project. Clear emulator variables and incompatible local overrides. Check the API URL, project and named database against `scripts/apikeys.py` and the target printed by the command. Check that the private function reads the same database and key. The API uses a Google ID token with the function URL as its audience.
- **Analytics** requires distinct numeric `GE_POSTHOG_PROJECT_ID_STAGE` and `GE_POSTHOG_PROJECT_ID_PROD` and a scoped `POSTHOG_PERSONAL_API_KEY` for the selected project on `https://us.posthog.com`. Independently confirm which project receives the API, web and survey events. The CLI checks exact DID membership, query access and response shape. It cannot prove the configured mapping or write permission from a dry run. Verify person read/write, query and deletion permissions with disposable data before rollout.
- **Ingestion** must be ready before execution. Deploy rules and client and server guards, drain outstanding requests, flush or stop old writers and verify any direct PostHog ingestion path. Existing browser tabs with an old bundle can bypass new client checks. Drain those clients or enforce an ingestion filter before enabling live deletion. Check delayed batches and backfills for the DID.

## Preview and execute

Preview is the default. Review the matched profile, event presence, current and pending grants, records in each store and excluded copies. Never guess between profiles. Check the requested DID and a second unaffected account in a disposable environment.

```sh
pipenv run python scripts/delete_user.py --environment dev --did did:plc:example
pipenv run python scripts/delete_user.py --environment dev --did did:plc:example --execute
pipenv run python scripts/delete_user.py --environment dev --did did:plc:example --status
pipenv run python scripts/delete_user.py --environment dev --did did:plc:example --resume --wait 300
```

**Execution is irreversible.** The script locks the DID and records a pause outside the user tree. It verifies Auth access, revokes current and pending grants and checks Firestore again before removing the identity. `--skip-oauth-revocation` is rejected if any grant is active or pending. An unsuccessful revocation preserves the source data and pause. After a partial cleanup, repeat with `--resume` to process remaining records.

Cleanup covers Firebase Auth, the user document and descendants, follow and history caches, keyed feed cache records, interactions, feedback by full UID and the revoked grant. The script checks PostHog independently of feedback. It queues deletion of a matched person, events and recordings, validating the queue counts and errors. Acknowledgement alone leaves collection paused. Verification checks the request time and person UUID, verified event deletion, profile absence, the DID event count and the source stores again. See the [PostHog deletion guide](https://posthog.com/docs/privacy/data-storage) and [Persons API](https://posthog.com/docs/api/persons).

## Recovery and monitoring

- Exit 0 means the requested command succeeded. For a deletion, look for the verified completion report. A preview or status check never executes a deletion.
- Exit 2 indicates a pending request. Polling defaults to five minutes. Use `--wait 0` to return immediately. Inspect `--status` and run `--resume` to verify the original request.
- Exit 1 indicates an error. Check credentials, project, provider status and the protected operation. Keep the pause in place. Reconcile an ambiguous response, orphaned events, a changed profile or late writes before resuming. A hard crash can leave `deletion_locks/{did}`. Confirm the original process has stopped before clearing only its stale lock. Never remove the pause to force success.
- After validation, schedule `pipenv run python scripts/delete_user.py --environment prod --verify-queued` every 15 minutes on a trusted operator runner. It rechecks queued requests without starting new deletions or resubmitting provider requests. Alert on nonzero exits and missed runs. Errors and pauses older than 24 hours require investigation. The verifier uses the same project configuration and read access plus permission to update markers and acquire locks. It needs no admin API key.
- The separate Firebase worker retries superseded grants every five minutes. Alert on missed runs, “Persistent OAuth cleanup failure” and “OAuth cleanup pending for over one hour”. Verify that overlap and restarts leave the new active grant intact. Never expire pending grants by TTL.

Completion removes temporary identifiers from `account_deletions/{did}`, retaining the completed state and time cutoff to reject pre-deletion interactions and sessions. Fresh activity can create new records. Test a stale interaction, a fresh feed request, a new login and an unaffected second user.

## Separate follow-up

Account deletion does not erase public firehose content, other people's references, unlinked anonymous activity, exported datasets, ML copies, pre-identity TTL cache entries, backups, logs or revocation audits. Record the relevant owners and retention decisions separately. Confirm any linked recording removal with the provider where independent evidence is required. If rollout fails, stop new executions, preserve the pause and retry queue, and keep a compatible reader and the original encryption keys available.
