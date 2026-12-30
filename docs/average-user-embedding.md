# Average user embedding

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
See the [artifact schema](../src/app/lib/average_user_embedding.schema.json) and
[small contract fixture](../scripts/fixtures/average_user_embedding_v1.json).
Artifact validation requires an L2 magnitude within `1e-6` of 1.
The fixture is illustrative, not a model artifact to deploy.

The model UUIDs come from the first contributing user's response. The script
requires valid UUIDs but does not compare model identities across users; it assumes
the serving models stay fixed during a manual run. The two-tower generator checks
the saved user/post model pair and dimension against the actual prediction before blending.

The producer and API consumers share the
[`app.lib.average_user_embedding_artifact`](../src/app/lib/average_user_embedding_artifact.py) module.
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
