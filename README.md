# Green Earth API

An API server for handling bluesky content recommendation requests.

## Contributing

Interested in contributing? We'd love to have you! 

First, please join our discord and introduce yourself: https://discord.com/invite/8bWEyrkrJC. Unless you've joined the discord and engaged with the community there, all issues/PRs will be auto-closed.

## Prerequisites

- Python 3.13+
- pipenv

## Installation

1. Clone the repository

1. Install dependencies:

   ```bash
   pipenv install
   ```

   Scripts that import `app.*` add the checkout's `src/` directory to their
   Python import path.

1. Install development dependencies:

   ```bash
   pipenv install --dev
   ```

After switching branches or merging dependency changes, refresh the virtualenv
from the committed lockfile:

```bash
pipenv sync --dev
```

The average-embedding producer and API consumer both require `jsonschema`, which
is included in the runtime dependencies.

## Running the Server

> **Tip**: The easiest way to run the API locally is the dev environment in
> `internal-tools/devenv`, which runs it alongside seeded Elasticsearch,
> inference and the Firebase emulators with no credentials. `devctl test api`
> runs this suite in its container. The host setup below is for working
> without it.

Start the development server with auto-reload:

```bash
pipenv run uvicorn src.app.main:app --reload
```

The API will be available at `http://localhost:8000`.

> **Note**: The server refuses to start without `GE_ELASTICSEARCH_API_KEY` and
> `GE_FEED_CONTEXT_SECRET`. Most local development queries Elasticsearch and
> therefore requires a valid Elasticsearch API key; a dummy key is suitable
> only for tests or paths that do not access Elasticsearch. The feed-context
> secret may use a local dummy value. See [`.env.example`](.env.example) for the
> full configuration. In stage/prod, `GE_POSTHOG_API_KEY` is also required.

## Running Tests

Execute all tests:

```bash
pipenv run pytest
```

Run tests with verbose output:

```bash
pipenv run pytest -v
```

## Firestore (Local Development)

The API uses Cloud Firestore for persistent user data. For local development
use the [Firestore Emulator](https://cloud.google.com/firestore/docs/emulator)
so you don't need a live GCP project.

### Install the emulator

```bash
# Requires Node.js
npm install -g firebase-tools
```

The frontend repository is the sole owner of Firebase configuration, including
the Firestore emulator and Emulator UI settings.

### Start the emulator

```bash
cd ../frontend
npm run emulators:firestore
```

The Emulator UI is available at:

```text
http://127.0.0.1:4000
```

### Configure the API to use it

Set the following in your `.env` (see `.env.example`):

```bash
GE_FIRESTORE_EMULATOR_HOST=127.0.0.1:8080
GE_FIRESTORE_PROJECT=greenearth-471522
```

The API reads this on startup and routes all Firestore traffic to the
emulator. No GCP credentials are needed when the emulator is active.
The real project identifier selects the same local namespace used by the
frontend; `GE_FIRESTORE_EMULATOR_HOST` ensures requests do not reach production.

> **Note**: The emulator does not persist data across restarts by default.
> Add `--export-on-exit` / `--import` flags if you want persistence between
> sessions.

### Firestore rate-limiter concurrency tests

With the emulator running, execute these opt-in tests from `api/`:

```bash
FIRESTORE_QUOTA_TEST_EMULATOR_HOST=127.0.0.1:8080 \
  pipenv run pytest src/app/lib/firestore_rate_limiter_emulator_test.py -v
```

These tests require an explicit emulator address, use anonymous credentials and
a unique demo project per test, and delete their own quota documents afterward.
Without the explicit test environment variable they are skipped, including in
the normal test suite.

## LLM Query-Vector Fit Limits

`src/app/lib/firestore_rate_limiter.py` provides a reusable `FirestoreRateLimiter`
with a configurable rolling per-user window and global UTC calendar-day cap.
Each limiter's name isolates its counters at
`users/{user_doc_id}/rate_limits/{name}` and `{name}_daily/{YYYY-MM-DD}`.
The query-vector endpoint configures it with the name `llm_query_vector_fit`.

`POST /api/feeds/llm-query-vectors/fit` admits at most 12 attempts per user in a
rolling six hours and 1,000 attempts globally per UTC calendar day. Firestore
reserves both quotas atomically before fitting. Each admitted request consumes
one attempt, including requests that later fail or are cancelled; attempts are
not refunded. Invalid, unauthorized, feature-disabled, and rate-limited requests
consume nothing. Quota documents are created lazily on first admission;
existing fitted vectors are not backfilled.

An exhausted quota returns HTTP 429 with a `Retry-After` header and structured
`detail`: `code="llm_query_vector_rate_limited"`, `scopes` (`user`, `global`, or
both), `message`, UTC `retry_at`, and `retry_after_seconds`. The retry time is the
earliest capacity available from current usage, using the later reset when both
quotas are exhausted; it does not reserve a future attempt. If Firestore cannot
verify or reserve quota, the API returns 503 without starting fitting.

Cloud Monitoring receives `llm_query_vector.fit.cap_reached_count` with
`scope="user"` or `scope="global"` when an admitted request fills that quota.
Both scopes are recorded when both fill together. Rejected requests do not emit
this metric; a user can fill the rolling quota again after old attempts expire.

The fit endpoint also records the following counters, all prefixed with
`llm_query_vector.fit.`:

| Metric suffix | When recorded | Additional labels |
| --- | --- | --- |
| `attempted_count` | Once after authentication, feature gating, and prompt validation, before checking quota; includes requests subsequently rejected. | None |
| `failed_limited_count` | Once when quota rejects the request with HTTP 429. | `scope`: `user`, `global`, or `both` |
| `failed_exc_count` | Once for a failure other than quota exhaustion, including cancellation. | `reason`: `quota_store`, `pool_too_small`, `timeout`, `upstream`, `storage`, or `cancelled` |
| `success_count` | Once after the vector is stored and the response is constructed successfully. | None |

Requests rejected for authentication, feature access, or invalid prompts, and
`GET /api/feeds/llm-query-vectors/current`, do not emit these counters. Metrics
are recorded outside the retryable quota transaction and have no user IDs or
prompts as labels. A request rejected by both quotas records one
`failed_limited_count` observation with `scope="both"`.

## API Key Management

Keys live in the fixed Firestore collection `api_keys` under project
`greenearth-471522`. **Every command must select a database** using
`--environment stage` (`greenearth-stage`) or `--environment prod`
(`greenearth-prod`). The collection name is already hardcoded; there is no
collection-selection parameter and no interactive approval step.

### Setup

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

### Requiring a scope in an endpoint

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

### Commands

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

### Duplicate cleanup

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
checks with ad hoc Firestore scripts. See [the issuance runbook](docs/internal/api-key-issuance.md).

## API Documentation

Interactive API documentation is automatically generated by FastAPI:

- **Swagger UI**: <http://localhost:8000/docs>
- **ReDoc**: <http://localhost:8000/redoc>

### Slate API (the pipeline in one call)

`POST /slate/generate` runs the same generate → rank → diversify → cutoff
pipeline that serves the published feeds, configured from the request body
instead of `src/app/feeds.py`, and pages through the result with a cursor. It
exists for partners who host part of the pipeline themselves and would
otherwise chain `/candidates/generate`, `/rank/predict` and `/diversify` across
a long network path (issue #542).

It acts on behalf of the user named in `user_did`, reading their seen and
discarded history and recording discards, so it requires an API key granted the
`user-config` scope, like the user-preferences service endpoints. Keys without it
get HTTP 403; missing or invalid keys get HTTP 401. Issue one with:

```bash
pipenv run python scripts/apikeys.py generate --environment prod partner@example.com --scope user-config
```

```bash
curl --fail-with-body http://localhost:8000/slate/generate \
  -H "X-API-Key: $GE_API_KEY" -H 'Content-Type: application/json' \
  -d '{
    "feed_name": "partner-test",
    "user_did": "did:plc:YOUR_DID",
    "limit": 10,
    "num_candidates": 50,
    "generators": [{"name": "external", "weight": 0.5}, {"name": "popularity", "weight": 0.5}],
    "external_candidates": [{"at_uri": "at://did:plc:.../app.bsky.feed.post/...", "score": 0.9}],
    "rankers": [{"name": "heavy_ranker", "weight": 1.0}, {"name": "perspective", "weight": 1.0}],
    "diversify": true,
    "min_rank_score": 0.15,
    "max_render_share": 0.5
  }'
```

- `feed_name` is chosen by the caller and labels the feed in Cloud Monitoring
  (`feed_name`), PostHog (`slateGenerated`), the cursor session and every
  item's `feed_context`. The `endpoint` label (`slate_generate` vs
  `get_feed_skeleton`) is what separates partner traffic from Bluesky traffic
  in both.
- `external` is a generator like any other: it takes its weighted share of
  `num_candidates` from `external_candidates`. Only the URI and an optional
  score come from the caller; everything else is loaded from our index, and a
  URI we don't have is dropped (visible in `generator_diagnostics`).
- The user's seen and low-score-discarded posts are excluded on top of the
  caller's `exclude_uris`, and new low-score discards are recorded, exactly as
  for the published feeds.
- Paging never regenerates. A cursor request sends only `feed_name`,
  `user_did`, `limit` and `cursor`. The last page has `cursor: null`; a cursor
  used past that or after the ten-minute session TTL gets **410** with
  `detail.code` of `cursor_exhausted` or `cursor_expired` — start a new session.
- Settings previews: a partner's settings UI sends `"preview": true`. A
  preview has no side effects on the user's history (no discards recorded,
  seen posts stay eligible). If its settings match the user's last feed load it
  re-shows that load (`served_from: "last_load"`); otherwise it generates and is
  kept as the user's most recent preview. The next feed load whose settings
  match that preview is served it, once (`served_from: "preview"`); any other
  settings drop it and generate. "Settings" means the configuration minus
  `external_candidates`, `exclude_uris`, `limit`, `cursor` and `preview`. This
  is the slate-API equivalent of the Settings preview handoff. The last load
  and the preview are kept in `users/{did}/slate_api_slates`, one document each
  per key and feed. Preview requests carry `traffic=preview` in metrics, and
  feed loads count preview handoffs in `feed.slate_preview.claim_count` by
  `outcome`.
- Interactions with slate items go to `POST /slate/interactions`, which takes
  the `app.bsky.feed.sendInteractions` body and needs a key with the
  `user-config` scope (issue #544). A partner that passes each item's
  `feed_context` through as its skeleton's `feedContext` can forward what
  Bluesky sends back unchanged. `interactionSeen` events exclude the post from
  the user's later slates; reporting them is optional for callers that track
  seen posts themselves and send `exclude_uris`. The response counts how many
  interactions were `accepted` and how many were `dropped` for a missing or
  invalid `feed_context`.

## Deployment

The API is deployed to Google Cloud Run using buildpacks.

### Prerequisites for Deployment

- [gcloud CLI](https://cloud.google.com/sdk/docs/install) installed and authenticated
- kubectl installed (for accessing Elasticsearch internal load balancer)
- Appropriate GCP project permissions

### First-Time Setup

Run inference setup first for the target environment. It owns creation of
`gs://<project-id>-engagement-prediction-model-<environment>` and configures the
stable inference hostname. From the API checkout:

```bash
# Stage
(cd ../inference-service && GE_ENVIRONMENT=stage ./scripts/gcp_setup.sh)

# Production
(cd ../inference-service && GE_ENVIRONMENT=prod ./scripts/gcp_setup.sh)
```

Then run the API setup script once per environment. It requires the model bucket
to exist; it grants read access but does not create the bucket:

```bash
# For staging environment (default)
./scripts/gcp_setup.sh

# For production environment
./scripts/gcp_setup.sh --environment prod

# With explicit Elasticsearch configuration
GE_ELASTICSEARCH_URL="https://custom-es:9200" \
GE_ELASTICSEARCH_API_KEY="your-api-key" \
./scripts/gcp_setup.sh
```

This script will:

- Enable required GCP APIs (Cloud Run, Secret Manager, etc.)
- Create a service account with appropriate IAM roles
- Grant `api-runner-<environment>@<project-id>.iam.gserviceaccount.com` bucket-scoped
  `roles/storage.objectViewer` on that environment's existing model bucket
- Configure the Elasticsearch connection using `GE_ELASTICSEARCH_URL` as non-secret config and `GE_ELASTICSEARCH_API_KEY` as a Secret Manager secret
- Create Secret Manager secrets for `GE_FEED_CONTEXT_SECRET` (auto-generated), `GE_POSTHOG_API_KEY`, `GE_PERSPECTIVE_API_KEY`, `GE_ANTHROPIC_API_KEY`, and `GE_BSKY_APP_PASSWORD`
- Verify VPC connector for internal network access
- Ensure the environment's Firestore database exists

Firestore rules, indexes, and TTL policies are owned by the frontend repository
and applied by its stage and production deployment workflows.

After adopting frontend-owned Firestore deployment, rerun `./scripts/gcp_setup.sh`
once before the next frontend deployment. This grants the frontend deployment
service account the index-administrator permission required for composite indexes
and TTL policies. The role is project-wide, so either environment's setup is
sufficient.

> **Note**: The API uses a separate readonly Elasticsearch API key (`elasticsearch-api-key-readonly`)
> that only has read access. This key is created by running `ingest/scripts/k8s_recreate_api_keys.sh` in the
> ingex repository, which creates both the ingest (read/write) and API (readonly) keys.

### Deploying the Service

Deploy to Cloud Run:

```bash
# Deploy to staging (default)
./scripts/deploy.sh

# Deploy to production
./scripts/deploy.sh --environment prod

# Deploy with custom configuration
./scripts/deploy.sh \
  --environment prod \
  --min-instances 4 \
  --max-instances 12
```

Instance limits are set on the service (`gcloud run deploy --min/--max`) and
written on every deploy, so `deploy.sh` is the source of truth: prod runs
2–8 instances and stage 1–20 (rationale in the comment above
`API_INSTANCES_MIN_PROD`). `--min-instances`/`--max-instances` override them
for one deploy. To change them without deploying, e.g. to raise the prod floor
during an incident:

```bash
gcloud run services update greenearth-api-prod --region us-east1 --min 4
```

The next deploy puts them back, so make a lasting change in `deploy.sh`.

The deployment script will:

- Refuse to run with a dirty working tree (see below)
- Resolve and validate the promoted average embedding, then pin its timestamped
  artifact URI on the revision (unless explicitly disabled)
- Prepare the managed UX posts and validate feed-publisher credentials before
  changing Cloud Run
- Generate `requirements.txt` from `Pipfile`
- Auto-detect the Elasticsearch internal load balancer IP
- Build the container using Google Cloud buildpacks
- Deploy to Cloud Run with proper environment variables and secrets
- Stamp the deployed git sha onto the revision and the debug feed records
- Synchronize production public descriptions verbatim from `src/app/feeds.py`
- Stamp stage/dev descriptions with `Built by Caterpie` and the deployed git sha

API deployments do not change Firebase configuration. Deploy Firebase rules,
indexes, TTL policies, Functions, and Hosting from the frontend repository.

When an API release depends on new Firestore configuration, deploy that
configuration to the target environment **before** deploying the API revision:

```bash
cd ../frontend
./scripts/deploy-firestore.sh stage  # or: ./scripts/deploy-firestore.sh prod

cd ../api
./scripts/deploy.sh                  # or: ./scripts/deploy.sh --environment prod
```

This ordering is required for the shared user-history cache. Its documents
contain base64-encoded embedding arrays and require the
`user_history_cache.*` indexing exemption from the frontend repository's
`firestore.indexes.json`. If the API is deployed first, cache writes fail open:
feed generation continues from Elasticsearch, but the cache cannot populate
and each request repeats the uncached work.

#### Deployments must be from a clean tree (git sha traceability)

So we always know exactly what code is live, `deploy.sh` **refuses to deploy
with uncommitted changes**. Deploying an unpushed branch is fine — only a dirty
working tree is rejected. Commit or stash first, then deploy.

Each deploy stamps its short git sha in three places:

- **Cloud Run env var `GE_GIT_SHA`** — the running app reports it at
  `GET /health` (`{"status":"ok","git_sha":"e9f07f5"}`). Use this to confirm
  which revision is live.
- **Cloud Run label `git-sha=<sha>`** — tags the service/revision so past
  deployments are identifiable when picking a rollback target
  (`./scripts/rollback.sh --list`; see
  [Rolling back a deployment](#rolling-back-a-deployment)).
- **Debug feed display names + descriptions** — every internal ("debug") feed
  record is published as e.g. `GE e2 S e9f07f5`, with `Built by Caterpie · e9f07f5`
  in the description. All stage/dev feeds, including copies of public feeds, use
  this description and have the sha in their name. Public production feeds are unstamped.

**Reporting a bug against a feed?** Open the debug feed in Bluesky and copy the
trailing sha from its name (e.g. `e9f07f5`) into the report — it pins the bug to
the exact deployed code. You can also read the live sha off `GET /health`.

#### Rolling back a deployment

`deploy.sh` builds from source, so the repo never names an image tag — the
durable record of a past deployment is its **Cloud Run revision**, which pins
both the built image digest and the env/secret configuration it ran with.
Rolling back re-points traffic at an older revision. No rebuild, no waiting on a
build, and no risk of an old git sha resolving different dependencies.

```bash
./scripts/rollback.sh --environment prod --list   # see candidates + git shas
./scripts/rollback.sh --environment prod          # back to the previous deploy
./scripts/rollback.sh --environment prod --to 7176a35   # or a specific target
```

`--to` accepts a revision name or a git sha. With no `--to`, the target is the
newest Ready revision older than the one serving, with a different git sha. The
script prompts for confirmation (`--yes` skips it, `--dry-run` shows the exact
`gcloud` command without running it), then verifies the rollback landed by
polling `GET /health` until it reports the target's sha.

Rollbacks are manual by design. Cloud Run's own health-check behavior is
untouched — a revision that never becomes Ready never receives traffic.

**Getting back out:** a rollback pins traffic to a named revision, taking
`LATEST` out of the traffic split. `deploy.sh` resets traffic to `LATEST` after
every successful deploy, so deploying the fix is all it takes — there is no
separate "un-rollback" step. (Because the reset runs only on success, a failed
build leaves traffic safely on the rolled-back revision.)

**Two deploy side effects are not rolled back**, both harmless:

- Pinned posts and feed generator records published by the newer deploy stay
  live. This is deliberate — old records are retained precisely so rolled-back
  revisions keep working (see the public feed pin lifecycle below).
- Debug feed display names keep showing the newer sha until the next deploy.

**When to rebuild from git instead.** Revision rollback restores the old
`GE_ELASTICSEARCH_URL` along with everything else. If the Elasticsearch internal
LB IP has moved since that revision was deployed, the restored address is dead —
`rollback.sh` warns about this when it can reach the cluster. It is also the
fallback when the revision you want has been garbage-collected. In both cases:

```bash
git checkout <sha> && ./scripts/deploy.sh --environment prod
```

Elasticsearch itself rolls back separately; see the
[ingex index README](../ingex/index/README.md).

Inference endpoint resolution order during deploy:

1. Explicit `GE_INFERENCE_BASE_URL` / `--inference-base-url` (best for local overrides)
2. Mapped domain from `GE_INFERENCE_DOMAIN` (or env default)
3. If mapping is disabled and no base URL is provided, two-tower candidate generation and heavy ranking calls will fail

Default mapped inference domains:

- stage: `https://inference-stage.greenearth.social`
- prod: `https://inference.greenearth.social`

### Configuration Options

You can override deployment defaults using environment variables or command-line flags:

```bash
# Using environment variables
PROJECT_ID=your-project \
  REGION=us-west1 \
  ENVIRONMENT=prod \
  GE_ELASTICSEARCH_URL=https://custom-es:9200 \
  ./scripts/deploy.sh

# Using command-line flags
./scripts/deploy.sh \
  --project-id your-project \
  --region us-west1 \
  --environment prod \
  --min-instances 4 \
  --max-instances 12
```

Deployment selects the promoted average user embedding from the environment's
model bucket. [Promote an artifact](#inspect-and-promote-an-artifact) before the
first standard deployment, or explicitly pass `--without-average-user-embedding`.
Use `--average-user-embedding-uri` to select an exact artifact for one deployment.

Available configuration inputs across `gcp_setup.sh` and `deploy.sh`:

- `PROJECT_ID` - GCP project ID (default: greenearth-471522)
- `REGION` - GCP region (default: us-east1)
- `ENVIRONMENT` - Environment name (default: stage)
- `GE_ELASTICSEARCH_URL` - Elasticsearch endpoint (auto-detected by `deploy.sh` if not set)
- `GE_ELASTICSEARCH_API_KEY` - Elasticsearch readonly API key (accepted by `gcp_setup.sh`, then stored in Secret Manager for deploys)
- `GE_AVERAGE_USER_EMBEDDING_URI` - Optional exact timestamped GCS artifact override; otherwise deploy resolves the environment's promoted default
- `GE_FEED_CONTEXT_SECRET` - HMAC secret for feed context tokens (auto-generated by `gcp_setup.sh`, stored in Secret Manager)
- `GE_POSTHOG_API_KEY` - PostHog project API key (required in stage/prod; pass to `gcp_setup.sh` via `--posthog-api-key`)
- `GE_POSTHOG_SECRET_KEY` - PostHog project secret API key with read access to feature flags (required in stage/prod). Feature flags are evaluated in process from definitions polled every 30 s instead of a PostHog `/flags` call per feed request. Flags whose targeting the SDK cannot evaluate locally still fall back to that call. Pass it to `gcp_setup.sh` via `--posthog-secret-key`; it is stored as `posthog-secret-key-<env>`. Every evaluation sends the person property `is_internal`, true for the team accounts listed in `src/app/internal_users.json`; flags meant for the team should target `is_internal` equals `true` rather than a cohort, so they stay locally evaluable
- `GE_LLM_CG_OPEN` - Set to `true` to open the prompt source (`llm-cg` PostHog flag) to every user of the instance. Local development only; unset in stage/prod
- `GE_PERSPECTIVE_API_KEY` - Perspective API key for toxicity scoring (pass to `gcp_setup.sh` via `--perspective-api-key`)
- `GE_PERSPECTIVE_QPM` - Serving's share of the Perspective quota, in requests per minute (default: `3000`). The quota is 36 000 RPM per GCP project, shared with `ingex` (prod and stage), which scores nearly every post at ingest, and with offline scoring jobs on the same key. Serving is only a backstop for posts ingest has not scored, so its slice is small; the full split is in the comment on `_QUOTA_RPM` in `src/app/lib/perspective.py`. This limiter is per-process and the api runs several processes, so the true ceiling is a multiple of this number.
- `GE_PERSPECTIVE_HOST` - Perspective API host override (default: `https://commentanalyzer.googleapis.com`), used by the local dev stub
- `GE_ANTHROPIC_API_KEY` - Anthropic API key for LLM query-vector fitting, `POST /api/feeds/llm-query-vectors/fit` (pass to `gcp_setup.sh` via `--anthropic-api-key`)
- `GE_BSKY_APP_PASSWORD` - Bluesky app password for feed publishing (pass to `gcp_setup.sh` via `--bsky-app-password`)
- `GE_INFERENCE_BASE_URL` - Explicit inference endpoint override (highest priority)
- `GE_INFERENCE_DOMAIN` - Domain-mapped inference host used when base URL override is not set
- `GE_ENABLE_INFERENCE_DOMAIN_MAPPING` - Toggle mapped-domain resolution in `deploy.sh` (default: true)
- `--min-instances` / `--max-instances` - Service-level instance limits for one deploy (defaults: prod 2–8, stage 1–20, set in `deploy.sh`)

For occasional local inference development while keeping stage/prod defaults:

```bash
GE_INFERENCE_BASE_URL="http://127.0.0.1:8001" ./scripts/deploy.sh --environment stage
```

### Accessing the Deployed Service

After deployment, the script will output the service URL:

```text
Service URL: https://greenearth-api-<hash>-<region>.a.run.app
```

Test the deployed service:

```bash
# Health check
curl https://greenearth-api-<hash>-<region>.a.run.app/health

# API documentation
open https://greenearth-api-<hash>-<region>.a.run.app/docs
```

## Feed Generator (AT Protocol)

The API serves as an AT Protocol feed generator, implementing the
`app.bsky.feed.describeFeedGenerator` and `app.bsky.feed.getFeedSkeleton`
XRPC endpoints.

### Available Feeds

See `src/app/feeds.py`

Feeds with a politics control default to `0.5` when no saved preference overrides
it. Existing explicit preferences are retained.

### Testing Feeds in Development

Bluesky's AppView needs to reach your feed generator over the public internet.
Use [Tailscale Funnel](https://tailscale.com/kb/1223/funnel) or
[NGrok](https://ngrok.com/docs/guides/share-localhost/quickstart#4-put-your-app-online) 
to expose the local server at a stable public URL.

#### 1. Pull secrets and configure `.env`

```bash
PROJECT_ID="greenearth-471522"

# NOTE: Get these secrets from GCP.
cp .env.example .env

cat >> .env <<EOF
export GE_ELASTICSEARCH_API_KEY="$GE_ELASTICSEARCH_API_KEY"
export GE_INFERENCE_API_KEY="$GE_INFERENCE_API_KEY"
export GE_FEED_CONTEXT_SECRET="$GE_FEED_CONTEXT_SECRET"
export GE_PERSPECTIVE_API_KEY="$GE_PERSPECTIVE_API_KEY"
export GE_ANTHROPIC_API_KEY="$GE_ANTHROPIC_API_KEY"
EOF
source .env

cat >> .env <<EOF
export GE_ELASTICSEARCH_URL="https://localhost:9200"
export GE_ELASTICSEARCH_VERIFY_SSL="false"
export GE_INFERENCE_BASE_URL="https://inference.greenearth.social"
export GE_FIRESTORE_EMULATOR_HOST="127.0.0.1:8080"
export GE_FIRESTORE_PROJECT="greenearth-471522"
export GE_BSKY_APP_PASSWORD="<your-dev-account-app-password>"
EOF
source .env
```

#### 2. Start supporting services (separate terminals)

**Firestore emulator** (requires Java — install with `brew install --cask temurin`):

```bash
cd ../frontend
npm run emulators:firestore
```

**Elasticsearch port-forward** (prod ES runs on a private VPC):

```bash
gcloud container clusters get-credentials greenearth-prod-cluster \
  --region=us-east1 --project=greenearth-471522
kubectl port-forward svc/greenearth-es-internal-lb 9200:9200 -n greenearth-prod
```

#### 3. Expose the API via Tailscale Funnel (or ngrok)

```bash
# If you see a "shields-up" error, run this first:
sudo tailscale set --shields-up=false

tailscale funnel 8000
# prints your stable URL, e.g. https://your-machine.tail1234.ts.net
```

Alternatively, use [ngrok](https://ngrok.com/) — paid accounts get a stable
URL, free accounts get a random URL that changes on each restart (requiring a
re-run of `publish_feed.py`):

```bash
ngrok http --url your-subdomain.ngrok.dev 8000  # paid, stable
ngrok http 8000                                  # free, random URL
```

#### 4. Start the API

```bash
export GE_FEED_GENERATOR_DID="did:web:your-machine.tail1234.ts.net"
pipenv run uvicorn src.app.main:app --reload --port 8000
```

Verify it's reachable:

```bash
curl https://your-machine.tail1234.ts.net/.well-known/did.json
```

#### 5. Publish feeds to your dev Bluesky account

Use a dedicated dev Bluesky account (e.g. `caterpie-internal.bsky.social`).
Get an [App Password](https://bsky.app/settings/app-passwords) for it and set
`GE_BSKY_APP_PASSWORD` in `.env`. The `--handle` option accepts a DID or a handle
including the full domain; use the account's stable DID to avoid handle changes.

```bash
# Publish a single feed
pipenv run python scripts/publish_feed.py \
  --handle did:plc:s4tl2ajfsnstzuxtegl7r33g \
  --feed-name unranked-your-feed \
  --environment dev \
  --app-password $GE_BSKY_APP_PASSWORD

# Or publish all feeds at once
pipenv run python scripts/publish_feed.py \
  --handle did:plc:s4tl2ajfsnstzuxtegl7r33g \
  --all \
  --environment dev \
  --app-password $GE_BSKY_APP_PASSWORD
```

Because Tailscale Funnel gives you a stable hostname, you only need to publish
once — the URL doesn't change between sessions.

Other useful `publish_feed.py` flags:

- `--delete` / `--delete-all` — remove feed records
- `--list` — list all published feeds under the handle
- `--generator-did` — override `GE_FEED_GENERATOR_DID`
- `--pds` — use a different PDS (default: `https://bsky.social`)

#### Updating public feed descriptions

`src/app/feeds.py` is the source of truth for production public feed descriptions.
Edit the feed's `description` there; the next production deployment's feed sync
publishes that exact text, replacing any existing copy. Include any desired
attribution in the configured text: the publisher does not append a footer.

All stage/dev feeds, including copies of public feeds, use
`Built by Caterpie · <git_sha>` instead. This also applies to feeds published by
`internal-tools/devenv`, which runs the publisher with `--sync --environment dev`.
Production internal feeds use the same Caterpie description. If no git sha is
available, the fallback is `Built by Caterpie`.

To update only descriptions **without deploying the API**, run the dedicated
script from `api/`. It uses the same environment-specific description rules and
preserves other record fields, including the display name, avatar, service DID,
and creation date:

```bash
# Preview and apply the stage diagnostic description using the deployed short SHA.
# Replace <deployed-sha> with the stage revision's git SHA.
pipenv run python scripts/update_feed_descriptions.py \
  --environment stage --feed-name your-feed --git-sha '<deployed-sha>' --dry-run
pipenv run python scripts/update_feed_descriptions.py \
  --environment stage --feed-name your-feed --git-sha '<deployed-sha>'

# Preview and apply the configured public copy to production.
pipenv run python scripts/update_feed_descriptions.py \
  --environment prod --feed-name your-feed --dry-run
pipenv run python scripts/update_feed_descriptions.py \
  --environment prod --feed-name your-feed
```

The dry run prints the existing and proposed text without writing records. Omit
`--feed-name` to update all public feeds. Stage maps canonical names from
`feeds.py` to Caterpie rkeys (`your-feed` becomes `a0-yf`); production uses the
canonical rkeys on the MySky account. The script leaves already matching records
unchanged and exits nonzero if a target is missing or invalid. It reads the
appropriate Bluesky app password from GCP Secret Manager unless
`GE_BSKY_APP_PASSWORD` or `--app-password` is supplied.

For stage, `--git-sha` overrides `GE_GIT_SHA` and then the local API checkout's
HEAD. When changing descriptions without deploying, use the deployed revision's
short SHA so the diagnostic description identifies the code actually serving it.

Both deployment sync and the description updater retain existing
`descriptionFacets` only when the description is unchanged. When text changes,
they remove the old facets because their byte offsets no longer apply. Warnings
about a missing local UX post manifest do not prevent description updates.

### UX posts

"UX posts" are the posts we insert into feeds for product reasons rather than because
they were ranked: the SETTINGS pin at the top of each public feed, the "you must be
logged in" explainer, and the user-interview survey post. Their content is versioned
in `assets/ux_posts/` as plain text with `[label](url)` markdown links and optional
native-video assets. `scripts/manage_ux_posts.py` converts the links into Bluesky
rich-text facets and uploads videos when a managed post declares one.

Settings links in those files use the production URL as their checked-in
canonical form. Posts published from `notify.mysky.social` keep that link.
Stage posts published from `caterpie-internal.bsky.social` keep the same visible
copy but render Settings as plain text, so temporary stage URLs are never
publicly linked from Bluesky.

Production publishes them to the **notifications account**, `notify.mysky.social`
(`did:plc:66mudnfk2p4olwpaskmrw2vq`), not the brand account. Editing a post publishes
a new record, so keeping them off `mysky.social` means its followers never see a
republished revision in their timeline (issue #404). Stage publishes them to its
existing `caterpie-internal.bsky.social` account so preview-only Settings links never
appear on the public production notifications account.

MySky has three contextual top-post variants. The pre-Settings and Explore variants
are managed native-video posts; the returning-user variant is a managed text post.
All three are published and resolved through the same UX-post registry.

To change a post, edit the markdown and deploy. To add one, create the file and add
it to `MANAGED_POSTS` in `src/app/ux_posts.py`, then reference it from `feeds.py` via
`ux_post_uri()`.

#### How URIs are resolved

Bluesky requires TID record keys for `app.bsky.feed.post`, so a post's URI is
assigned by the server and cannot be derived from its content. The mapping from
filename to URI therefore lives in `src/app/ux_posts_resolved.json`, which is
**generated and gitignored**:

- A pull request contains only content and code, so concurrent branches never
  conflict over deployment state and nothing has to be published before a merge.
- The manifest is still uploaded into the Cloud Run image, so a rollback resolves
  the URIs that revision was built with. `rollback.sh` only shifts traffic, and each
  revision keeps its own image.

`deploy.sh` runs `manage_ux_posts.py check` (offline content validation) and then
resolves against the account before uploading:

- Resolution matches each content file against the account's existing posts by exact
  **signature** — the visible text, link targets, and optional video blob CID. A match
  is reused, so unchanged content never republishes. This needs no credentials,
  since it reads public records and calculates the local video's content-addressed
  CID offline.
- Anything unmatched is new or edited, and is published with the
  `bsky-app-password-notify-prod` secret. Old records are never deleted, because an
  older revision may still reference them.
- If a post is still unresolved afterwards, the deploy aborts before Cloud Run is
  changed rather than shipping a revision that would serve placeholders.
- `./scripts/deploy.sh --skip-ux-post-sync` ships the current manifest as-is.

#### Interactions are disabled

Most UX posts are one-way notices, so publishing one also writes two gate records
keyed by the post's rkey: an `app.bsky.feed.threadgate` with an empty `allow` list
(nobody can reply) and an `app.bsky.feed.postgate` with `disableRule` (no quote
posts). An empty `allow` means "nobody" -- omitting the field would mean "everybody",
so it is load-bearing.

Posts listed in `REPLIES_ALLOWED` in `src/app/ux_posts.py` keep replies open; the
survey post is there, since a reply is a reasonable way to respond to it. Quote posts
are disabled on every UX post regardless. Because gates are persistent records,
reconciliation converges in both directions -- adding a post to `REPLIES_ALLOWED`
deletes its existing threadgate rather than just declining to write one.

**Likes cannot be disabled.** atproto has no like-gating; any public post can be liked
by anyone, and that is not something we can opt out of.

Gates are separate records, so they can be applied to an already-published post
without changing its URI. Resolution reports a post whose gates don't match
policy as `MISGATED`, and the deploy treats that exactly like an unpublished post: it
syncs before shipping the revision, so a gate changed by hand heals on the next
deploy.

Locally, resolve without credentials:

```bash
pipenv run python scripts/manage_ux_posts.py resolve   # write the manifest
pipenv run python scripts/manage_ux_posts.py list      # show what resolved
```

A post that has no published record yet falls back to a **placeholder** post, so a
newly added post shows up in a local feed as a visible "something belongs here"
marker instead of silently vanishing. Deploy-time validation makes that unreachable
in production. `GE_UX_POST_URIS` overrides individual URIs as a JSON object if you
need to pin one by hand.

Superseded records accumulate on the notifications account. `manage_ux_posts.py
cleanup` lists those that no current content file resolves to and that are older than
30 days, and deletes them only with `--yes`. It is deliberately manual: a recent
record may still be referenced by a revision you would roll back to.

`scripts/manage_post.py` remains available for publishing one-off posts by hand.

Production authenticates feed-generator publishing with the stable account DID
`did:plc:wrmpulygwvuhjn2c3jbalgqj` (currently `mysky.social`); stage/dev uses
`did:plc:s4tl2ajfsnstzuxtegl7r33g` (currently `caterpie-internal.bsky.social`).
Deployments validate the required publisher credentials before changing Cloud Run.
Feed generator metadata, including production public descriptions from `feeds.py`
and stage/dev Caterpie descriptions, is synchronized later in the same deployment;
a failed post-deploy sync makes the deployment command exit nonzero.

PostSeen user classification is updated transactionally on the interaction
serving path, so there is no scheduled job. Backfill existing interactions by
reviewing the dry-run output and then explicitly executing it:

```bash
pipenv run python scripts/backfill_user_classification.py
pipenv run python scripts/backfill_user_classification.py --execute
```

#### 6. View the feed in Bluesky

Open [bsky.app](https://bsky.app), log in as the dev account, and navigate to
the Feeds tab to find and open the published feed.

### Feed Transparency API

A web-based API (`/api/feeds`) surfaces pipeline observability for all users —
every feed load writes lightweight pipeline metadata, and the detail endpoint
returns it merged with hydrated Bluesky post data (author, media, engagement)
from the public API.  This is available regardless of whether `debug_feeds` is
enabled for the account.

```bash
# List up to 100 recent feed loads for your account (within the last 24 hours)
curl http://localhost:8000/api/feeds \
  -H "Authorization: Bearer <firebase-id-token>"

# Full detail for one feed load (snapshot + hydrated posts)
curl http://localhost:8000/api/feeds/<request-id> \
  -H "Authorization: Bearer <firebase-id-token>"
```

Responses use camelCase — the frontend can consume them directly without mapping.

Authentication uses Firebase ID tokens (`Authorization: Bearer <token>`)
rather than API keys. The frontend signs in to Firebase with a custom token,
then obtains an ID token to send to this API. Token `uid` must be a `did:plc:…`
— the prefix is stripped to form the Firestore document key.

### Feed Preferences API

Preferences can be read and updated by the authenticated user or by a service
with an API key explicitly granted the `user-config` scope:

| Operation | Firebase-authenticated user | Service (`X-API-Key`) |
| --- | --- | --- |
| Read all configurable public feeds | `GET /api/feeds/preferences` | `GET /users/{user_did}/feeds/preferences` |
| Update controls for one public feed | `PATCH /api/feeds/preferences/{feed_name}` | `PATCH /users/{user_did}/feeds/preferences/{feed_name}` |
| Read preset definitions | `GET /api/feeds/presets` | — |

The user endpoints derive the target from the Firebase ID token. The service
endpoints accept a full DID, such as `did:plc:abc123`, and can access any user's
preferences. The API key's owner does not select or restrict the target user.
The `default` scope and admin status do not grant this capability: admin keys
also need `user-config` explicitly. Issue a scoped key from the `api/` directory:

```bash
pipenv run python scripts/apikeys.py generate --environment prod service@example.com --scope user-config
```

```bash
# Read the specified user's preferences.
curl http://localhost:8000/users/did:plc:abc123/feeds/preferences \
  -H "X-API-Key: <service-api-key>"

# Change one control, retaining the user's other settings.
curl -X PATCH http://localhost:8000/users/did:plc:abc123/feeds/preferences/random \
  -H "X-API-Key: <service-api-key>" \
  -H "Content-Type: application/json" \
  -d '{"freshness": 3}'
```

Both authentication paths use the same validation, persistence, and response
models. GET returns a `feeds` object keyed by feed name, for example
`{"feeds": {"random": {"freshness": 3}, ...}}`. It includes every public feed
with configured controls and resolves saved values, legacy preferences, and
defaults. Reading preferences for a user without a local user document returns
defaults without creating that document. PATCH returns the complete resolved
controls for the selected feed; the example above returns `{"freshness": 3}`.
Control names use snake_case, and unconfigured controls are omitted.

#### Presets

A preset is a named bundle of controls. The definitions live in
`src/app/feed_presets.py`, so the team can retune them without a frontend
release. Only `your-feed` has presets: `calmer`, `people`, `ideas` and
`balanced`. `balanced` is always MySky's defaults.

`GET /api/feeds/presets` (signed-in users only, `Cache-Control: private,
no-store`) returns the current definitions in display order:

```json
{"feeds": {"your-feed": [{"key": "calmer", "preferences": {"source_weights": {...}, "freshness": 2, ...}}, ...]}}
```

Preferences requests and responses carry an optional `preset` field, which is
not a control:

- PATCH stores the key as sent, with the controls. A PATCH with `"preset": null`
  or without the field clears a stored key, since any manual change ends a
  preset. A body with only `preset` still needs a control (HTTP 422).
- An unknown key, or a key on a feed without presets, returns HTTP 422.
- Preview and accept accept the field but ignore it: it never affects
  generation, the preview cache or the accept conflict checks.
- GET, the PATCH response and the accept response report the stored key only
  while the saved controls still match that preset's current definition
  (within 1e-6 per value; freshness exactly). Otherwise the field is omitted.
  The stored key is kept, so changing a definition stops reporting it for
  earlier pickers instead of leaving people on the same preset with different
  settings. Saved source weights with a prompt share never match a preset.

PATCH requires at least one non-null control supported by the selected feed.
Control ranges and nested source-weight validation match the user endpoints;
unspecified controls retain their resolved values. Invalid bodies or target
DIDs return HTTP 422. Unknown feeds, non-public feeds, and feeds without controls
return HTTP 404. Service requests with missing, invalid, or revoked API keys
return HTTP 401; valid keys without `user-config` return HTTP 403.

#### Save behavior shared by user and service requests

Every successful PATCH performs the following actions, including automated
service updates and requests whose values already match the saved preferences:

- In one transaction, it resolves the selected feed's current controls, merges
  the supplied values, and stores that feed's complete resolved preferences.
  Other feeds' preferences and unrelated user fields are retained. It updates
  `updated_at` and creates a minimal user document if one does not exist, so
  saving settings does not require a prior feed load.
- That transaction sets `created_by_load_test=False`. This protects the user
  and their saved settings from the load-test cleanup that recursively deletes
  flagged users. Service updates deliberately do this too, even though an
  automated write does not demonstrate that the user personally changed settings.
- The transaction deletes the selected feed's pending accepted-preview handoff
  (`accepted_feed_slates/{feed_name}`). An accepted preview is a saved post
  sequence designated for the next fresh feed load; removing it prevents older
  settings from determining that load and coordinates with concurrent preview
  acceptance. This does not delete all cached previews.
- After committing, it attempts to delete the user's regular `seen_posts`
  bucket for the current UTC day, allowing candidates to be reconsidered under
  the saved settings. The bucket is shared across feeds, so posts seen earlier
  that day may appear again in other feeds as well. Older daily buckets and raw
  interaction records remain. This cleanup is best-effort: failures are logged
  and the preference save still succeeds.

### Debugging Feeds (CLI)

The same per-user debug flag also captures fresh `/slate/generate` feed loads,
including BridgEU feeds. Records appear under the feed name supplied to MySky
(e.g. `beu-diverse-approval`), with supplied DA scores under the `external`
generator. Cursor pages, settings previews, and loads reusing a saved preview
do not create new debug records.

Turn on full pipeline capture for your account (stores full candidate/ranker data):

```bash
pipenv run scripts/feed_debug.py [username].bsky.social --environment stage --enable
```

To see your feed loads:

```bash
pipenv run scripts/feed_debug.py [username].bsky.social --environment stage --list
```

To look at one:

```bash
pipenv run scripts/feed_debug.py [username].bsky.social --environment stage --show [id]
```

Disable when done (full capture has storage/perf cost):

```bash
pipenv run scripts/feed_debug.py [username].bsky.social --environment stage --disable
```

For a seeded user in the local devenv, run from `internal-tools/devenv` using
the same DID for debugging and the feed request:

```bash
./devctl exec api pipenv run python scripts/feed_debug.py did:plc:YOUR_DID --enable
./devctl feed --bridgeu da --user did:plc:YOUR_DID
./devctl exec api pipenv run python scripts/feed_debug.py did:plc:YOUR_DID --list
./devctl exec api pipenv run python scripts/feed_debug.py did:plc:YOUR_DID --show REQUEST_ID
./devctl exec api pipenv run python scripts/feed_debug.py did:plc:YOUR_DID --disable
```

## Offline average user embedding

`scripts/average_user_embedding.py` selects an active-user cohort from PostHog,
counts those users' retained likes directly in Elasticsearch, and requests their
two-tower user embeddings from this API. It computes an equally weighted
coordinate-wise arithmetic mean with `math.fsum`, then L2-normalizes the mean
to unit length before saving. Normalization is applied after averaging.
Generation saves a local artifact for inspection. A separate promotion command
uploads the selected artifact and prepares an environment's default selection.
Neither command activates an artifact in a feed. The two-tower consumer below
loads the exact artifact selected for its revision. Standard deployments resolve
the promoted default automatically and pin that timestamped artifact URI.

### Endpoint and inference prerequisite

`POST /embeddings/user` accepts `{"user_did": "did:plc:..."}` and uses the existing
`X-API-Key` authentication. An `ok` response includes the embedding, dimension,
`user_model_uuid`, `post_model_uuid`, and loaded-like and usable-history counts.
A `skipped` response identifies `no_likes` or `no_embedded_history` and contains no vector.

Deploy inference-service's paired-model response support before using this
endpoint. Its user-tower prediction must return `paired_post_model_uuid` from
the **same loaded serving manifest** as its actual user-model UUID. Dimension is
derived from the returned vector. Missing pairing fails
explicitly; the producer does not infer it from a separate readiness request.
The post tower itself does not need to be loaded by inference-service.

The endpoint fetches the latest 80 likes and uses up to 64 successfully hydrated
posts and replies with `all_MiniLM_L12_v2` content embeddings. It uses the same
history loader and cache as the feed, including its best-effort handling when
one hydration index fails. Missing documents or embeddings are excluded from
the model input. The cache stores only the selected usable items, plus the raw
like count for diagnostics. No candidate search or empty-history inference is performed.

The endpoint has one overall deadline of 55 seconds. The shared history loader
and HTTP client retain their existing timeouts. Upstream failures return 502 and
timeouts return 504 with sanitized machine-readable error codes. Use the request ID in API/inference
logs to investigate failures.

### Generate locally

Run from the API checkout using its Pipenv environment. Like other API scripts,
this imports `app` helpers and loads the repository's `.env` outside Cloud Run;
existing environment variables take precedence. Supply these credentials through
the environment or `.env`:

- `POSTHOG_PERSONAL_API_KEY`: a personal key authorized to query the project.
- `GE_ELASTICSEARCH_API_KEY`: a key with read access to the `likes` index.
- `GE_API_KEY`: a key accepted by the running API's `X-API-Key` authentication.

The script assumes the API container uses the same Elasticsearch cluster.
Host URLs can differ when a tunnel is involved.

```bash
pipenv run python scripts/average_user_embedding.py --help

# Self-signed local ES tunnels work with the defaults.
pipenv run python scripts/average_user_embedding.py

# Enable Elasticsearch TLS certificate verification.
pipenv run python scripts/average_user_embedding.py --no-es-insecure

# Explicit output location and cohort thresholds.
pipenv run python scripts/average_user_embedding.py \
  --output-dir ~/embedding-results \
  --min-interaction-seen 100 \
  --min-likes 10
```

| Argument | Default |
| --- | --- |
| `--posthog-project-id` | `509275` |
| `--posthog-host` | `https://us.posthog.com` |
| `--min-interaction-seen` | `50` |
| `--es-url` | `https://localhost:9200` |
| `--es-insecure` / `--no-es-insecure` | `True` (ES certificate verification disabled) |
| `--min-likes` | `5` |
| `--api-url` | `http://localhost:8300` |
| `--output-dir` | `./outputs/average_user_embeddings/` |

`--no-es-insecure` enables TLS certificate verification for Elasticsearch.
These flags affect only Elasticsearch requests; PostHog and embedding API TLS
verification are unchanged.

The output directory is relative to the **current working directory**, expands
`~`, and is created automatically. Its absolute path is logged. Running from
the API checkout writes into its ignored `outputs/` directory. Future scheduled
commands should supply an explicit absolute `--output-dir`.

PostHog selection covers all available history and feeds, with a fixed
run-start cutoff, bound query parameters, and DID-ordered pages of 1,000.
Counts must meet the inclusive threshold. ES like counts query the fixed `likes`
index in batches of 500 and represent likes **made by the user that remain in
the index**, not a lifetime total; PostHog is not used to count likes. Missing
aggregation buckets count as zero. The API separately loads up to 80 recent
likes and supplies the most recent 64 usable entries to inference.
ES data can change during a run; the PostHog cutoff does not make ES reads a
point-in-time snapshot.

The script uses one HTTPX client per service, with 60-second network timeouts
and no automatic retries or redirects. Embedding requests run sequentially.
A failed request stops the run immediately; rerun the command after resolving
the error. The timeouts apply to network operations, not the entire command.

### Local artifact and diagnostics

Successful generation writes one file, `average_user_embedding_<run_id>.json`,
containing the deployable mean. The run ID combines a UTC microsecond timestamp
with an eight-character random suffix. The script does not create separate
reports or log files.

The artifact has `format_version: 1`. It contains the L2-normalized mean `embedding`, `dimension`,
`user_model_uuid`, `post_model_uuid`, `run_id`, `source_completed_at`,
`contributing_users`, and `cohort`. The `cohort` records the PostHog cutoff,
selection thresholds, and user counts at each selection stage.
See the [artifact schema](src/app/lib/average_user_embedding.schema.json) and
[small contract fixture](scripts/fixtures/average_user_embedding_v1.json).
Artifact validation requires an L2 magnitude within `1e-6` of 1.
The fixture is illustrative, not a model artifact to deploy.

The model UUIDs come from the first contributing user's response. The script
requires valid UUIDs but does not compare model identities across users; it assumes
the serving models stay fixed during a manual run. The two-tower generator checks
the saved user/post model pair and dimension against the actual prediction before blending.

The producer and API consumers share the
[`app.lib.average_user_embedding_artifact`](src/app/lib/average_user_embedding_artifact.py) module.
Use `parse_artifact(data)` to validate downloaded bytes or `load_artifact(path)`
to read a local file and retain its original bytes. The script adds the repository's
`src/` directory to its import path, following the other scripts' `app.lib` imports.
The module validates structure against the bundled JSON schema using `jsonschema`.
Python parses UTC timestamps and checks their ordering, vector finiteness and unit
magnitude, dimension, and cohort totals. Validation never modifies the artifact.

The artifact excludes DIDs, individual vectors, credentials, and service URLs,
and is written atomically. A final JSON summary is printed to stdout with
`status` and `artifact_path`, plus the original `run_id` once a valid artifact is
available and `error` on failure. Stage-level progress, contributor and skipped
counts, skip reasons, and request failures go to stderr. Per-user request
or outcome messages and diagnostic lists are not saved. Redirect stderr if you
want to retain the logs, for example:

```bash
pipenv run python scripts/average_user_embedding.py \
  2>average_user_embedding.log
```

Missing-history skips are summarized and may reduce coverage. Any user
request failure, incomplete collection, authentication/configuration error,
missing/invalid model UUIDs, mixed vector dimensions, zero contributors,
or invalid/zero-magnitude mean prevents saving the artifact and exits nonzero.
There is no partial-result override. A failed generation creates no artifact.
Exit zero means the local artifact was saved successfully; runtime failures exit
nonzero with details on stderr and in the final stdout summary.

### Inspect and promote an artifact

Keep generation and promotion separate. Generate locally with the command above,
then inspect the saved JSON's model pair, dimension, contributor count, and cohort.
The test bucket is an optional place to share draft artifacts;
there is no requirement to upload there before promotion.

`scripts/promote_average_user_embedding.py` takes a local file or an exact GCS
artifact URI and requires an explicit destination environment. It validates the
artifact, publishes its **original bytes** under its original timestamped filename
in that environment's bucket, then updates `average_user_embeddings/default.json`.
The command prints the previous and new selections. It does not generate a new
embedding, deploy the API, or change traffic. Its JSON stdout summary includes
the selected artifact URI and a `publication` field with the uploaded object's
URI, generation, and SHA-256. Progress and selection details go to stderr;
failures exit nonzero with an error summary.

| Destination | Default bucket |
| --- | --- |
| Stage | `greenearth-471522-engagement-prediction-model-stage` |
| Production | `greenearth-471522-engagement-prediction-model-prod` |
| Optional draft storage | `greenearth-471522-engagement-prediction-test` |

Both environment buckets use the same flat layout:

```text
average_user_embeddings/
    average_user_embedding_<run_id>.json
    average_user_embedding_<another_run_id>.json
    default.json
```

The default is a small pointer to an artifact in that **same bucket and prefix**:

```json
{
  "artifact_uri": "gs://greenearth-471522-engagement-prediction-model-stage/average_user_embeddings/average_user_embedding_<run_id>.json"
}
```

For example, after inspecting a generated file:

```bash
pipenv run python scripts/promote_average_user_embedding.py \
  ./outputs/average_user_embeddings/average_user_embedding_<run_id>.json \
  --environment stage
```

Once satisfied with the staged artifact, copy the selected immutable artifact to
production and promote it there:

```bash
pipenv run python scripts/promote_average_user_embedding.py \
  gs://greenearth-471522-engagement-prediction-model-stage/average_user_embeddings/average_user_embedding_<run_id>.json \
  --environment prod
```

Use a timestamped artifact URI as the source, not `default.json`. Promotion keeps
the model identifiers unchanged: use the same artifact across environments only
when the target model pair is compatible. Otherwise generate an artifact for the
target environment. The command validates the artifact contract but does not query
the inference service to check which models are deployed.

`--project-id` overrides `greenearth-471522` for promotion and deployment; the
destination bucket is derived as `<project-id>-engagement-prediction-model-<environment>`.
Promotion uses create-only uploads, accepting an existing artifact only if its bytes
match. It updates the default with a generation precondition so a concurrent
promotion fails instead of silently overwriting another selection. A failed upload
leaves the default unchanged. If the upload succeeds but the pointer update fails,
the uploaded artifact remains available but unselected; inspect the current default
before retrying. The local source file is retained, so retry promotion with that
same artifact without collecting data or running inference again.

Promotion uses `google-cloud-storage` with Application Default Credentials,
for example `gcloud auth application-default login` for a local operator.
The promoting identity needs source-object read access for GCS input and destination
read/create/overwrite permissions. The promotion command does not create buckets
or change IAM; arrange those permissions separately.

### Deployment selection and rollback

After promotion, deploy normally with no manually configured embedding environment
variable:

```bash
./scripts/deploy.sh                     # stage
./scripts/deploy.sh --environment prod  # production
```

`deploy.sh` reads `average_user_embeddings/default.json` in the selected environment's
model bucket, downloads and validates its referenced artifact, and logs the run ID,
model pair, dimension, and contributor count. It sets `GE_AVERAGE_USER_EMBEDDING_URI`
to the **timestamped artifact URI** on the new Cloud Run revision. The default must
point to an artifact in the same bucket and prefix, with a filename matching its run ID.

Selection is read-only and happens before feed publication or Cloud Run changes.
Missing, unreadable, or invalid defaults/artifacts stop deployment. Promote an
initial artifact before the first standard deployment. To inspect the selection
without deploying:

```bash
pipenv run python scripts/resolve_average_user_embedding.py --environment stage
```

The resolver prints only the selected URI to stdout and diagnostics to stderr.
It uses Application Default Credentials, so the deploying identity needs read access
to the default and referenced artifact. The API runtime uses its own service account;
the deployer's access does not confer runtime access. API setup grants the runtime
account read access to the standard model bucket. An override in another bucket
also needs an explicit read grant for that runtime account.

For an experiment, provide an explicit immutable GCS artifact to bypass the default:

```bash
./scripts/deploy.sh --average-user-embedding-uri \
  gs://your-bucket/average_user_embeddings/average_user_embedding_<run_id>.json

# Intentionally deploy with actual-user-only fallback and no GCS lookup:
./scripts/deploy.sh --without-average-user-embedding
```

The existing `GE_AVERAGE_USER_EMBEDDING_URI` environment override is also supported;
the explicit URI flag takes precedence. An override is validated before deployment
and does not update `default.json`. The disable flag clears an inherited URI and
cannot be combined with the explicit URI flag. Deployment overrides require GCS
URIs; local paths remain available when running the API locally.

The API loads the pinned artifact once per process startup and retains its existing
fallback if that download or validation fails. It does not follow `default.json`.
Promotion alone therefore cannot change existing revisions, including newly started
instances of those revisions. A revision rollback restores its old artifact selection
along with the code, provided that artifact still exists.
For an artifact-only change with the same git SHA, select the revision explicitly
with `scripts/rollback.sh --environment prod --to <revision>`; its automatic previous
deployment selection skips revisions with the current git SHA.

Retain timestamped artifacts for reproducibility and revision rollbacks. To restore
an earlier default for subsequent deployments, promote its immutable artifact again
and redeploy. Never overwrite or delete artifacts referenced by revisions you may
run or roll back to.

A future weekly job can generate local draft artifacts independently of promotion.
Promotion can remain manual until automatic selection is desired.

## Average-embedding prior for two-tower candidates

`two_tower` combines the normalized average artifact with the requesting user's
actual embedding. `AVG_USER_EMBEDDING_WEIGHT = 2.0` is a code constant:

```python
query_embedding = (
    AVG_USER_EMBEDDING_WEIGHT * average_embedding + num_likes * actual_embedding
) / (AVG_USER_EMBEDDING_WEIGHT + num_likes)
```

`num_likes` counts usable history embeddings passed to the user tower, up to the
64-item model-input limit; it is not the user's retained or lifetime like count.
The final blend is not normalized, since retrieval uses cosine similarity.
Blending happens only in candidate retrieval. `/embeddings/user` still returns
actual user-tower predictions, and ranker behavior is unchanged.

| Prior | Usable user history | Retrieval |
| --- | --- | --- |
| Valid and matching model pair/dimension | Yes | Blended embedding |
| Missing, invalid, or incompatible | Yes | Actual embedding only |
| Valid | No | Average embedding only |
| Unavailable | No | No candidates |

An invalid blend also falls back to the valid actual embedding. Inference and
Elasticsearch failures keep the existing generator error handling. The
`two_tower_empty_history` variant uses the average alone and never loads history
or calls inference; without a prior it returns no candidates. Source allocations
and explicit zero source weights continue to apply.

The private `cold-start` feed allocates 50% of its candidates to `popularity` and
50% to `two_tower_empty_history`, with no infill. This allocation is fixed,
independent of the requesting user's saved source weights. If the prior is
unavailable, only the popularity allocation can contribute. Deduplication,
filtering, and ranking can change the final displayed proportions.

Blended and actual-only searches use the paired post-model UUID returned with
the actual prediction. Average-only searches use the artifact's post-model UUID.
The generator makes no `/ready` request. A prior from an older model searches
only that model's indexed posts; it is never relabeled with a newer model UUID.

### Selecting and replacing the prior

Standard deployments set `GE_AVERAGE_USER_EMBEDDING_URI` to the resolved immutable
GCS artifact. For local API startup, set it to one exact GCS object or local path:

```bash
export GE_AVERAGE_USER_EMBEDDING_URI="gs://your-bucket/average_user_embeddings/average_user_embedding_<run_id>.json"
# Or a local file, with ~ expansion supported:
export GE_AVERAGE_USER_EMBEDDING_URI="./outputs/average_user_embeddings/average_user_embedding_<run_id>.json"
```

The API validates the normalized version-1 contract, then retains an immutable
copy for the process lifetime. Model-pair and dimension compatibility are checked
against the actual prediction before blending. It loads during startup,
off the event loop, with a single GCS download attempt and a 30-second request
timeout. GCS uses Application Default Credentials: on Cloud Run, this is the
`api-runner-<environment>@<project-id>.iam.gserviceaccount.com` service account.
`scripts/gcp_setup.sh` grants it bucket-scoped `roles/storage.objectViewer` on the
standard model bucket. Promotion or deployment permissions alone do not grant the
API read access, and custom-bucket overrides need an explicit read grant on that bucket.

For an existing staging environment, grant only the missing bucket permission
without rerunning the full setup script:

```bash
gcloud storage buckets add-iam-policy-binding \
  gs://greenearth-471522-engagement-prediction-model-stage \
  --member="serviceAccount:api-runner-stage@greenearth-471522.iam.gserviceaccount.com" \
  --role="roles/storage.objectViewer" \
  --condition=None
```

Use the corresponding production bucket and `api-runner-prod` account for production.

Unset configuration or load failure keeps the API available with the fallback
behavior above. There are no feed-request downloads or automatic refreshes.
To activate or roll back an artifact locally, select its URI and restart the API.
Restart also retries a failed startup load. After fixing bucket permissions, restart
the local API or redeploy Cloud Run so each process retries the load; an IAM grant
does not refresh an already running process. For Cloud Run, use the deployment
selection and rollback workflow above.

For devctl, set `GE_DEV_AVERAGE_USER_EMBEDDING_URI` in
`internal-tools/devenv/devenv.local.env` to a container-visible path such as
`/app/outputs/average_user_embeddings/average_user_embedding_<run_id>.json`, then
run `devctl restart api`. The API checkout is mounted at `/app`; local file usage
needs no cloud credentials. With a worktree, use the dev environment's repository
root override so it mounts the intended API checkout.

### Local verification

After restarting with an artifact matching the inference model pair, call the
existing interface with a DID that has usable history:

```bash
curl --fail-with-body http://localhost:8300/candidates/generate \
  -H "X-API-Key: $GE_API_KEY" -H 'Content-Type: application/json' \
  -d '{"user_did":"did:plc:YOUR_DID","num_candidates":10,"generators":[{"name":"two_tower","weight":1}]}'
```

Repeat with a DID without usable history to exercise average-only retrieval.
Unset the artifact setting and restart to check actual-only fallback and empty
results for the same two users. Startup logs identify the artifact, model pair,
dimension, and contributor count; generator logs report retrieval mode, fallback
reason, and result counts. Existing generator-result diagnostics retain fallback
and empty-search reasons. Vectors are not logged.

Successful startup loads and retrieval counts are logged at `INFO`. Stage and
production default to `WARNING`; set `GE_LOG_LEVEL=INFO` on the API process or
Cloud Run revision to see those messages. Artifact-loading failures are warnings.

Cloud Monitoring records these retrieval metrics under `candidates.two_tower`:

- `mode_count`: counter labeled by `generator_name`, `retrieval_mode` (`blended`,
  `actual_only`, `prior_only`, or `skipped`), and `reason` (`none` or the fallback/skip reason).
- `history_size`: histogram of usable history embeddings, with boundaries 0, 1, 2, 4, 8, 16, 32, 64.
- `prior_weight_ratio`: histogram of the prior's weight (0 for actual-only, 1 for prior-only,
  otherwise `2 / (2 + num_likes)`). Skipped calls have no weight sample.

History is recorded after loading; mode and weight are recorded after vector selection,
before Elasticsearch search. These measure generator invocations, not unique users or cached
feed views. Filter by `generator_name` to separate forced empty-history runs, and use the
existing `traffic` label to exclude probes and load tests. No user IDs are metric labels.

### Diagnosing two-tower timeouts

Stage timing is recorded without enabling verbose timing logs. The
`candidates.two_tower.stage.duration_ms` histogram uses the
`custom.googleapis.com/greenearth-api/` prefix in GCP and records three stages:

- `history`: loading user history, including cache access.
- `user_tower`: the prediction call and validation of its output.
- `knn`: Elasticsearch candidate retrieval.

Samples carry `stage`, `generator_name`, `feed_name`, and `outcome` labels, and
inherit `endpoint`, `traffic`, `surface`, and `page` from the request. Stages
skipped by empty-history or prior-only retrieval emit no sample.
`feed_name` comes from the pipeline context and is empty for calls outside a feed
pipeline. Outcomes are `success`, `error`, `timeout`, and `cancelled`. A cancelled
operation contributes its elapsed time to the histogram; it is not dropped as an
incomplete sample. Cancellation can come from the generator deadline or an outer
request cancellation, so it is not by itself a count of generator timeouts.
Keep using `candidates.generate.failure_count{outcome="timeout"}` for that count.

The `user_tower` stage includes client work, network delays, and inference-service
time. It does not distinguish those components or isolate model execution.

For example, this Metrics Explorer PromQL query shows p95 milliseconds by stage
and outcome for normal `your-feed` requests. Preserve outcome when looking at the
tail, or deliberately select `outcome="success"` to measure completed work only:

```promql
histogram_quantile(0.95,
  sum by (le, stage, outcome) (
    rate({__name__="custom.googleapis.com/greenearth-api/candidates.two_tower.stage.duration_ms_bucket",
      monitored_resource="generic_task", namespace="prod",
      endpoint="get_feed_skeleton", traffic="real", surface="feed",
      page=~"first|cursor", feed_name="your-feed", generator_name="two_tower"}[1h])
  )
)
```

To locate failures and cancellations by stage, use the distribution's count:

```promql
sum by (stage, outcome) (
  increase({__name__="custom.googleapis.com/greenearth-api/candidates.two_tower.stage.duration_ms_count",
    monitored_resource="generic_task", namespace="prod",
    endpoint="get_feed_skeleton", traffic="real", surface="feed",
    page=~"first|cursor", feed_name="your-feed", generator_name="two_tower",
    outcome!="success"}[1h])
)
```

For an individual incident, API warnings include `rid`, stage, outcome, and
elapsed milliseconds. Generator timeout warnings also
include the actual `elapsed_ms`, configured `budget_ms`, and
`timeout_source=generator_budget` or `timeout_source=dependency`. An inner history
deadline is therefore distinguishable from the generator's overall deadline.
Failure warnings do not require `GE_TIMING_LOGS=1`. Request IDs and exception
details stay in logs, never metric labels.

## User-History Feature Cache

The two-tower generator and heavy ranker share a per-user Firestore document
(`user_history_cache`) containing the user's recent likes and hydrated post
features. The loader fetches up to 80 recent likes, drops entries that cannot be
hydrated, and keeps up to 64 usable entries, newest first. The cache stores those
selected entries and `raw_like_count`, the number of likes fetched before
filtering. Requests use one of three fixed, bounded stale-while-refresh policies:

- Normal feeds return cached history directly through 10 minutes. After 10 and
  before 30 minutes, they return stale history while a managed background task
  refreshes it from Elasticsearch. At 30 minutes, the entry is a hard miss.
- Explore previews return cached history directly before 14 days. From 14 days
  until 30 days, they return stale history while a background refresh runs. At
  30 days, the entry is a hard miss. Explore previews are feed requests with no
  cursor and a requested limit of 2–8 posts.
- Tracked feeds are normal feed loads by users with `precompute_artifacts`, the
  users the jetstream ingester tracks. Their history only changes when they
  like or unlike a post, and the ingester stamps `invalidated_at` on their
  document once that like is searchable (see the ingex jetstream README). They
  return cached history directly for up to 6 hours unless it has been marked
  since it was fetched. A marked or older entry is returned while a background
  task refreshes it, until 24 hours; at 24 hours the entry is a hard miss.
  The time limits only matter when a mark is lost: an ingester outage, or a
  user who started being tracked in the last hour.

A history's `fetched_at` is when its Elasticsearch fetch started, and writes
merge into the document without touching `invalidated_at`, so a mark that lands
while a refresh is running still makes the refreshed entry stale.

All policies share the stored history and a 30-second transactional Firestore
refresh lease, so API instances do not duplicate stale-refresh Elasticsearch
work. A failed refresh releases the lease and sets a 60-second retry cooldown;
the stale value remains usable until the requesting policy's serving limit or
the document's stored expiration, whichever comes first. Both policies fetch
hard cache misses synchronously, but persistence happens in the
background and is drained during shutdown. Request-path cache reads fail open
after 500 ms; background writes and lease releases have a separate 5-second
timeout.

Recent-like lookup and history hydration share a 2-second Elasticsearch deadline
on the request path, after the bounded cache read. Background refreshes use a
5-second Elasticsearch deadline within their overall 10-second refresh budget.
Hydration searches posts and replies concurrently, with each search independently
bounded by the same deadline. If one search fails or times out, the request can
use the successfully hydrated items from the other result. The shared
deadline includes time spent finding recent likes, leaving room for inference
within the default model budgets. A recent-like lookup timeout fails the fetch
because no history URIs are available yet. Request cancellation still propagates.
This partial history is shared within the request but is not persisted or reused
across requests. A partial background refresh preserves the existing cached
history and applies the same 60-second retry cooldown as a failed refresh. If
both searches fail, the fetch raises an error. Successful searches with no matches
still count as complete and may be cached.

Lookups record `user_history.cache.age_seconds` and
`user_history.cache.lookup_count`; background work records `refresh_count` and
`write_count`, each labelled by outcome. Lookup and refresh counters also carry
a `policy` label (`normal`, `explore` or `tracked`); a tracked lookup served
because of a mark has outcome `invalidated`. Firestore native TTL uses `expires_at`,
which is set to 30 days after each successful history write, regardless of the
request policy. Serving cached history does not extend its expiration. Normal
feeds still stop serving history at 30 minutes even though it remains stored for
Explore previews. Existing documents retain their previously stored expiration
until replaced by a successful history write. These policy values are
code-level constants and intentionally cannot vary by deployment environment;
changing them requires a code change and a new API deployment. See
`src/app/lib/user_history_cache.py`.

## RequestLess History in the Heavy Ranker

The `request-less-heavy-ranker` PostHog flag enables a second inference
pass in `heavy_ranker`. It uses hydrated requestLess history as the history input
to the same model, with the same candidate features. The returned heavy score is
`positive_score - 0.75 * request_less_score`; this is a similarity penalty, not a
separately trained rejection probability. The coefficient lives in code.
`heavy_ranker_empty_history` does not apply the requestLess penalty.

Keep the boolean flag disabled initially and enable it for a small cohort by
user DID. A missing or unresolved flag, or a failed flag lookup, is treated as
disabled and leaves the positive ranking path unchanged. Disabling the flag
stops requestLess reads and the second inference pass; setting
`REQUEST_LESS_COEFFICIENT` in `rankers/heavy_ranker.py` to zero also
skips flag evaluation. Logged-out traffic skips this path; probe and load-test
traffic follow the same flag gating as ordinary requests.
Feedback recording and ingestion-triggered hydration remain enabled regardless
of the ranking flag. Flag changes affect newly generated rankings, not cached
feed responses.

The history read uses saved features and schedules eligible hydration retries
without waiting for them. Empty or unhydrated history skips the second pass.
Both inference passes and their feature reads share `GE_RANK_MODEL_TIMEOUT_SEC`
(2.5 seconds by default), with no shorter deadline for requestLess work. Errors
from either heavy-ranker pass, including invalid inference responses, and the
shared ranker timeout fail the request when the model has positive weight,
instead of serving unranked results.
This applies with requestLess disabled and to `heavy_ranker_empty_history` too.
History loading also rejects partial results caused by a failed search.
A genuinely empty history or missing candidate features is not itself an error;
an invalid response for candidates actually sent to inference is an error.
All configured models run. Zero-weight models run for diagnostics: successful
scores are saved for transparency, but their errors and timeouts do not fail the
request. Only positive-weight models can make a candidate eligible for ranking
or affect its combined score. Diagnostic calls are still awaited under the same
ranker deadline, so they can add latency and contribute to exhausting the overall
feed-request deadline. Parent-request cancellation still propagates.

Every `RankerExecutionError` from a positive-weight model fails the request,
regardless of which ranker raised it; this includes `RankerTimeoutError`.
These execution failures cannot fall back to unranked results. This covers the
shared ranker deadline and dependency timeouts
that propagate out of the ranker. Perspective still retries a timed-out API call,
but exhaustion of those retries fails that ranker call rather than returning a
missing score. Quota limits, HTTP 429s, and
unsupported languages retain their missing-score behavior. Other errors handled
inside Perspective's per-post scoring also retain their existing missing-score
behavior when fail-fast is disabled; they do not become `RankerExecutionError`.

`rank.model.outcome_count` records one terminal outcome per ranker invocation,
labelled by `model_name`, `role` (`required` for positive weight, `diagnostic`
for zero weight), and `outcome`: `success`, `timeout`, `error`, or `cancelled`.
Cancellation by the caller (including the whole-feed deadline)
is separate from a ranker's own timeout. Success means the ranker returned
normally, including legitimate empty or missing scores; it does not mean every
candidate was scored. Diagnostic calls emit their actual outcomes, including
failures ignored by the ranking pipeline. The counter inherits the request's
endpoint, traffic, surface, and page labels where available.
`rank.model.duration_ms` includes all outcomes and also carries `role`. See the
[monitoring queries](monitoring/README.md#ranker-outcomes) for counts and timeout
rates by model. The existing `rank.model.failure_count` measures individual
inference HTTP failures and is not a count of ranker invocations.

`rank.request_less.outcome_count` records one outcome per heavy-ranker call:
`disabled`, `flag_off`, `missing_features`, `applied`, `timeout`, `error`,
`invalid_output`, or `cancelled`. `rank.request_less.duration_ms` measures the
requestLess path when it starts. Both use the existing metric collector and
inherited endpoint/traffic labels; inference and hydration metrics remain in
place.

Signed heavy scores combine with other rankers using the existing weights and
median fallback. Only the final weighted score is floored at zero, before the
politics multiplier. Per-model debug scores retain their signed values. The
zero floor intentionally makes all negative combined scores tie; it is not a
post-rejection rule. Existing slate cutoffs and empty-slate fallback still apply.

## Popularity Candidate Cache

Popularity candidates are identical for every user, so the API keeps one shared
pool of them in Firestore (`popularity_cache`) instead of running its ~1.5s
Elasticsearch query per request. Requests filter their own exclusions out of the
pool in memory; only a background refresh touches Elasticsearch, and only one
instance at a time (a transactional lease on the document). A user request never
waits on a refresh — a stale pool is served while the new one is built. See
`src/app/lib/candidates/popularity_cache.py`.

There is one document per (freshness window, `video_only`) combination, created
on demand — real traffic typically populates two or three of them.

| Variable | Default | What it controls |
|---|---|---|
| `GE_POPULARITY_CACHE_POOL_SIZE` | 500 | Candidates per pool. Must stay well above one feed's popularity allocation so heavily-excluded users still fill their slate. |
| `GE_POPULARITY_CACHE_TTL_SEC` | 300 | How long a pool is served before a refresh is triggered. |
| `GE_POPULARITY_CACHE_LOCAL_TTL_SEC` | 30 | How long an instance reuses its in-memory copy before re-reading Firestore. |
| `GE_POPULARITY_CACHE_LEASE_SEC` | 60 | Refresh lease. Must exceed one pool query plus its write. |

**Observability.** Every lookup records
`candidates.popularity_cache.age_seconds` (plus `lookup_count` /
`refresh_count`, labelled by outcome). A pool served at 20 minutes or older also
logs at ERROR — refreshes are failing, and that is the condition worth alerting
on.

**Firestore.** The `payload` field is exempted from indexing in the frontend
repo's `firestore.indexes.json`; without that exemption a deployed write of a
blob this size is rejected. Deploy the exemption before the API release that
starts writing it.

## Analytics (PostHog)

This service and the frontend write to the **same PostHog project**, so every
event this service emits is annotated to identify its producer. Annotations are
applied centrally in `src/app/lib/posthog_client.py` — call sites never set them.

| Property | Value here | Purpose |
|---|---|---|
| `surface` | `greenearth_api` | Which producer emitted the event. The frontend stamps `greenearth_web`. |
| `schema_version` | `1` | Version of *this surface's* event schema; scoped to `surface`, versioned independently of the frontend. |

Conventions:

- **Filter on `surface`** in any insight that should cover one producer rather
  than both. Event names are not namespaced, so a name collision between the two
  surfaces is possible and only `surface` separates them.
- `schema_version` is only meaningful alongside `surface` — the two surfaces'
  version numbers are unrelated. Bump it when an existing event's properties
  change shape in a way that would break a saved insight.
- Annotations are applied *after* caller-supplied properties, so an event
  property can never overwrite the partition key.
- `scripts/backfill_posthog.py` stamps the same annotations, so historical
  API-origin events are not a gap in the partition.

### Traffic source on `feedLoaded`

Bluesky's AppView doesn't tell a feed generator which part of the app a request
came from, but the surfaces ask for different page sizes, so `feedLoaded`
carries the request shape:

| Property | Purpose |
|---|---|
| `requested_limit` | The `limit` the client asked for. Distinct values cluster by surface, so this is the closest thing to a traffic source. |
| `has_cursor` | Whether the request was paginated. Separates a first page from scroll-through within the same surface. |

Both come straight from the `getFeedSkeleton` query parameters, not from the
number of posts actually served. Requests that never reach the session record —
logged-out callers, load-test traffic, and the AppView's one-item reachability
check — emit no `feedLoaded` at all, so the distribution reflects real loads.

### Settings adoption

`feedSettingsState` records `presumed_pinned`, `settings_opened`, and
`has_saved_settings` for real users in the presumed-pinned cohort. The API
captures it after classification, a first authenticated Settings visit, or a
preference save. A saved public-feed entry counts even when its values match
the defaults. Legacy flat preferences count when at least one value differs
from every default the API has shipped for that control. Older user documents
could have those defaults written automatically when created.

After deploying the API, run the backfill against the matching Firestore
database and PostHog project. The first command counts the cohort. The second
requires the project's capture key in `GE_POSTHOG_API_KEY` and seeds the cohort.

```bash
GE_FIRESTORE_PROJECT=greenearth-471522 GE_FIRESTORE_DATABASE=greenearth-prod \
  pipenv run python scripts/backfill_feed_settings_state.py
GE_FIRESTORE_PROJECT=greenearth-471522 GE_FIRESTORE_DATABASE=greenearth-prod \
  pipenv run python scripts/backfill_feed_settings_state.py --execute
```

Run the [Settings adoption query](monitoring/dashboards/settings-adoption.hogql)
in PostHog and reconcile its presumed-pinned count with the Firestore backfill
count, allowing for users classified after the scan. Save it as the Settings
adoption SQL insight on the [production dashboard](https://us.posthog.com/project/509275/dashboard/1942861).
The query counts each DID once across live and backfilled events, includes
historical production web Settings opens, and reports lifetime shares. Format
the `Share of cohort` column as a percentage with one decimal place in PostHog.
Saved settings uses `settings_state_version = 2` to exclude earlier snapshots
that counted automatically written legacy defaults. Backfill version 2 before
switching the insight to this query so existing users are covered.

### User identity

`distinct_id` is the user's `did:plc:…` on both surfaces (the frontend's Firebase
`uid` is that same DID), so a user is one PostHog person across both. Feature
flags are evaluated on the DID for the same reason. The DID is deliberately the
key: Bluesky handles are mutable, so keying on the handle would fork a person on
every rename and detach their history.

The handle is the identifier a *human* reads, and rides along on every event:

| Property | Purpose |
|---|---|
| `$set: {username: <handle>}` | Populates the PostHog person display name. `$set`, not `$set_once`, so a rename propagates. |
| `user_handle` | Event-level copy, so an insight can break down by handle without joining to the person. |

Both are best-effort — when the handle can't be resolved they are omitted rather
than written as null, so a transient failure never erases a handle PostHog
already has. `feedLoaded` takes the handle from the live PLC resolution;
interaction events read it from the Firestore user doc that the same request
already wrote, avoiding an extra directory round-trip on a background path.

## Querying Production Metrics

`scripts/query_metrics.py` summarizes one api metric from Cloud Monitoring over a window. It prints n, mean and
bucket-bound percentiles (or a counter's sum) per label group. It's handy after a deploy and for sizing
performance work.

```bash
pipenv run python scripts/query_metrics.py feed.request.duration_ms \
    --by surface page --where 'metric.labels.traffic="real"'
pipenv run python scripts/query_metrics.py firestore.op.duration_ms --env stage --hours 2 --by op
```

`scripts/repeat_loads.py` compares each user's back-to-back feed sessions in Firestore (read-only): the gap
between them, and how many top-30 posts they share. It scans every `feed_activity` document to find active
users (~1.4M in prod, about $0.80 of reads), so don't run it routinely.

Both need `gcloud` credentials with read access to the project.

## Elasticsearch Query Profiling

The API logs any ES query that exceeds `GE_SLOW_ES_THRESHOLD_MS` (default 500 ms) to Cloud Run as a
`slow_es_query` line. Two scripts turn those logs into actionable profiles.

### Pull slow queries from Cloud Logging

```bash
# Stage — past 3 weeks, up to 200 entries
./scripts/pull_slow_es_queries.sh --environment stage --hours 504 > /tmp/slow_queries.ndjson

# Production
./scripts/pull_slow_es_queries.sh --environment prod --hours 504 --limit 200 > /tmp/slow_queries.ndjson
```

Requires `gcloud` authenticated: `gcloud auth application-default login`

### Replay and profile

Replay each logged query against ES with `profile: true` to get per-shard, per-phase timing.
Run from the `api/` directory:

```bash
# Dry-run: inspect query shapes without hitting ES
pipenv run python scripts/profile_es_queries.py --dry-run < /tmp/slow_queries.ndjson

# Full replay — requires ES port-forward (see Testing Feeds in Development above)
export GE_ELASTICSEARCH_URL="https://localhost:9200"
export GE_ELASTICSEARCH_API_KEY="<your-key>"
export GE_ELASTICSEARCH_VERIFY_SSL="false"

pipenv run python scripts/profile_es_queries.py --top 10 < /tmp/slow_queries.ndjson
```

`--top N` limits output to the N slowest queries sorted by logged elapsed time.

### What to look for

| Profile symptom | Likely cause |
|---|---|
| `vector_ops_count` > 50 k on a kNN query | `knn.filter` clause triggering brute-force HNSW scoring |
| `max_fetch_ms` >> `max_query_ms` | Embedding arrays included in `_source` |
| One shard much slower than others | Shard hot-spot / imbalanced index |

## Project Structure

```text
greenearth/api/
├── src/
│   └── app/
│       ├── __init__.py
│       ├── conftest.py             # Shared test fixtures (auth bypasses)
│       ├── documents.py            # Firestore Pydantic document models
│       ├── feeds.py                # Feed config definitions
│       ├── main.py                 # FastAPI entry point
│       ├── models.py               # Pipeline request/response models
│       ├── models_feed_transparency.py # Feed-transparency API response views
│       ├── security.py             # X-API-Key auth
│       ├── ux_posts.py             # Managed UX post registry
│       ├── lib/
│       │   ├── candidates/         # Candidate generators
│       │   ├── rankers/            # Ranking models
│       │   ├── diversify.py        # MMR reranking
│       │   ├── feed_debug.py       # Per-request pipeline recorder
│       │   ├── firebase_auth.py    # Firebase token verification
│       │   ├── firestore.py        # Typed Firestore helpers
│       │   ├── post_hydration.py   # Bluesky post metadata + cache
│       │   └── ...                 # ES client, inference, metrics, etc.
│       └── routers/
│           ├── candidates.py       # POST /candidates/generate
│           ├── embeddings.py       # POST /embeddings/user
│           ├── rank.py             # POST /rank/predict
│           ├── diversify.py        # POST /diversify
│           ├── slate.py            # POST /slate/generate, /slate/interactions
│           ├── user_preferences.py # /users/{did}/feeds/preferences (service keys)
│           ├── skylight.py         # GET /skylight/search
│           ├── xrpc.py             # AT Protocol feed generator XRPC
│           ├── feed_transparency.py # /api/feeds: feed loads, preferences, previews
│           ├── llm_query_vectors.py # /api/feeds/llm-query-vectors
│           ├── redirect.py         # /r short links, /admin/redirects
│           └── health.py           # GET /health
├── scripts/
│   ├── deploy.sh                  # Cloud Run deployment
│   ├── rollback.sh                # Roll traffic back to a previous revision
│   ├── gcp_setup.sh               # GCP environment setup
│   ├── apikeys.py                 # API key management
│   ├── average_user_embedding.py  # Offline average generation
│   ├── promote_average_user_embedding.py # Select an artifact for stage or prod
│   ├── resolve_average_user_embedding.py # Validate and pin deployment selection
│   ├── feed_debug.py              # CLI debug tool
│   ├── manage_ux_posts.py         # UX post resolve/sync/cleanup
│   ├── managed_posts.py           # Shared Bluesky post construction and matching
│   ├── update_feed_descriptions.py # Sync descriptions using each environment's publishing rules
│   ├── publish_feed.py            # Publish/update feed generator records
│   └── ...                        # Profiling, backfills, load tests, etc.
├── .gcloudignore                  # Files to exclude from deployment
├── .python-version
├── Pipfile                        # pipenv dependencies
├── Procfile                       # Process definition for buildpacks (prod)
└── README.md
```
