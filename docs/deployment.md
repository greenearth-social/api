# Deployment

The API is deployed to Google Cloud Run using buildpacks.

## Prerequisites for Deployment

- [gcloud CLI](https://cloud.google.com/sdk/docs/install) installed and authenticated
- kubectl installed (for accessing Elasticsearch internal load balancer)
- Appropriate GCP project permissions

## First-Time Setup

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

# With your own Elasticsearch API key instead of the one already in Secret Manager
./scripts/gcp_setup.sh --elasticsearch-api-key "your-api-key"
```

Settings are command-line flags; `--help` lists them. The script overwrites
variables of the same name from the environment.

In a new environment, run the setup script again after the first `deploy.sh`. Its
Cloud Scheduler jobs need the deployed service, so until then the script stops at
"Setting up Cloud Scheduler feed probes" with exit status 1 and no error message.
Everything before that step is done by then.

This script will:

- Enable required GCP APIs (Cloud Run, Secret Manager, etc.)
- Create a service account with appropriate IAM roles
- Grant `api-runner-<environment>@<project-id>.iam.gserviceaccount.com` bucket-scoped
  `roles/storage.objectViewer` on that environment's existing model bucket
- Grant the frontend's deployment service account its roles
- Give the service account access to the readonly Elasticsearch key and to `inference-api-key-<environment>`, which the inference setup creates. Without the second, setup stops
- Generate the Secret Manager secrets for `GE_FIRESTORE_API_KEY`, `GE_FEED_CONTEXT_SECRET`, `GE_PROBE_SECRET` and `GE_LOAD_TEST_SECRET`
- Store the secrets you pass as flags: `GE_DID_API_KEY`, `GE_ANTHROPIC_API_KEY`, `GE_POSTHOG_API_KEY`, `GE_POSTHOG_SECRET_KEY`, and the Bluesky app passwords for the MySky account (`--bsky-app-password`) and the notifications account (`--notify-bsky-app-password`)
- Store the API key that `scripts/e2e-rank-test.sh` uses (`--api-key`)
- Verify VPC connector for internal network access
- Ensure the environment's Firestore database exists
- Schedule a probe of each public feed every minute, and the hourly followed-users refresh job

`deploy.sh` also reads `bsky-app-password-caterpie` (stage) and
`bsky-app-password-caterpie-prod` (prod), the app passwords of the internal feeds'
account. The setup script does not create these; add them to Secret Manager by hand.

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

## Deploying the Service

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
- Generate `requirements.txt` from `Pipfile.lock`
- Auto-detect the Elasticsearch internal load balancer IP
- Build the container using Google Cloud buildpacks
- Deploy to Cloud Run with proper environment variables and secrets
- Update the hourly followed-users refresh job to run the same image
- Stamp the deployed git sha onto the revision and the debug feed records
- Synchronize production public descriptions verbatim from `src/app/feeds.py`
- Stamp stage/dev descriptions with `Built by Caterpie` and the deployed git sha

It also posts the start and end of each deploy to the team's Discord `#oncall`
channel. Set `GE_DEPLOY_NOTIFY=false` to turn that off; `rollback.sh` honors it too.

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

### Deployments must be from a clean tree (git sha traceability)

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

### Rolling back a deployment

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
  revisions keep working (see [How URIs are resolved](ux-posts.md#how-uris-are-resolved)).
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
[ingex index README](https://github.com/greenearth-social/ingex/blob/main/index/README.md).

### Inference endpoint

`deploy.sh` always points the API at the environment's own inference service:

- stage: `https://inference-stage.greenearth.social`
- prod: `https://inference.greenearth.social`

## Configuration Options

Override deployment defaults with command-line flags:

```bash
./scripts/deploy.sh \
  --project-id your-project \
  --region us-west1 \
  --environment prod \
  --min-instances 4 \
  --max-instances 12
```

> **Warning**: `deploy.sh` ignores `ENVIRONMENT`, `PROJECT_ID`, `REGION` and
> `GE_ELASTICSEARCH_URL` from the environment. `ENVIRONMENT=prod ./scripts/deploy.sh`
> deploys to **stage**.

Deployment selects the promoted average user embedding from the environment's
model bucket. [Promote an artifact](average-user-embedding.md#inspect-and-promote-an-artifact) before the
first standard deployment, or explicitly pass `--without-average-user-embedding`.
Use `--average-user-embedding-uri` to select an exact artifact for one deployment.

Flags of `deploy.sh`; the first three also work with `gcp_setup.sh`:

- `--project-id` - GCP project ID (default: greenearth-471522)
- `--region` - GCP region (default: us-east1)
- `--environment` - Environment name (default: stage)
- `--elasticsearch-url` - Elasticsearch endpoint (auto-detected if not set)
- `--min-instances` / `--max-instances` - Service-level instance limits for one deploy (defaults: prod 2–8, stage 1–20, set in `deploy.sh`)
- `--timeout` - Cloud Run request timeout in seconds (default: 60)
- `--two-tower-knn-index` - Index that two-tower kNN searches (default: `posts_recent_quality`)
- `--average-user-embedding-uri` / `--without-average-user-embedding` - See above
- `--skip-ux-post-sync` - Ship the current UX post manifest as it is

Environment variables that `deploy.sh` reads. The matching flag wins:

- `GE_TWO_TOWER_KNN_INDEX` - Same as `--two-tower-knn-index`
- `GE_AVERAGE_USER_EMBEDDING_URI` - Optional exact timestamped GCS artifact override; otherwise deploy resolves the environment's promoted default
- `GE_DEPLOY_NOTIFY` - `false` turns off the Discord messages; it has no flag

Settings of the running service. In stage and prod the keys and secrets come from
Secret Manager:

- `GE_ELASTICSEARCH_API_KEY` - Elasticsearch readonly API key (pass to `gcp_setup.sh` via `--elasticsearch-api-key` to replace the stored one)
- `GE_FEED_CONTEXT_SECRET` - HMAC secret for feed context tokens (auto-generated by `gcp_setup.sh`, stored in Secret Manager)
- `GE_POSTHOG_API_KEY` - PostHog project API key (required in stage/prod; pass to `gcp_setup.sh` via `--posthog-api-key`)
- `GE_POSTHOG_SECRET_KEY` - PostHog project secret API key with read access to feature flags (required in stage/prod). Feature flags are evaluated in process from definitions polled every 30 s instead of a PostHog `/flags` call per feed request. Flags whose targeting the SDK cannot evaluate locally still fall back to that call. Pass it to `gcp_setup.sh` via `--posthog-secret-key`; it is stored as `posthog-secret-key-<env>`. Every evaluation sends the person property `is_internal`, true for the team accounts listed in `src/app/internal_users.json`; flags meant for the team should target `is_internal` equals `true` rather than a cohort, so they stay locally evaluable
- `GE_LLM_CG_OPEN` - Set to `true` to open the prompt source (`llm-cg` PostHog flag) to every user of the instance. Local development only; unset in stage/prod
- `GE_DID_API_KEY` - Dignity in Difference (DiD) API key, for scoring posts that ingest has not scored (required at startup; pass to `gcp_setup.sh` via `--did-api-key`, which stores it as `did-api-key-<env>`). `ingex` reads the same secret
- `GE_DID_TPM` - Serving's share of the DiD rate limit, in **texts** per minute (default: `1800`). The limit is per account, shared with `ingex` (prod and stage) and with backfills; the full split is in the comment on `quota` in `src/app/lib/did.py`. Ingest scores nearly every post, so serving's slice is small. This limiter is per process and the api runs several, so the true ceiling is a multiple of this number.
- `GE_DID_HOST` - DiD host override (default: `https://models.dignityindifference.org`), used by the local dev stub
- `GE_ANTHROPIC_API_KEY` - Anthropic API key for LLM query-vector fitting, `POST /api/feeds/llm-query-vectors/fit` (pass to `gcp_setup.sh` via `--anthropic-api-key`)
- `GE_BSKY_APP_PASSWORD` - Bluesky app password, read only by the publishing scripts when run by hand. `deploy.sh` uses the Secret Manager passwords instead
- `GE_INFERENCE_BASE_URL` - Inference service URL. Set by `deploy.sh`, which ignores yours. To use another inference service, set it for an API you run locally:

```bash
GE_INFERENCE_BASE_URL="http://127.0.0.1:8001" pipenv run uvicorn src.app.main:app --reload
```

## Accessing the Deployed Service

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
