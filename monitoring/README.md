# API performance dashboard

The standing view of how the API is performing, and — when it is performing
badly — which layer owns the latency. It is laid out to be read top to bottom
against the attribution playbook below: user experience first, then the stage
that owns the time, then whether the cause is the api process, Elasticsearch,
or something downstream.

It is not a load-test-only tool. Load tests are simply the case where you know
in advance which window to look at; the same rows answer "why was the feed slow
at 09:00" on an ordinary day.

- Template: [`dashboards/bottleneck.json.tmpl`](dashboards/bottleneck.json.tmpl)
- Deploy: [`deploy.sh`](deploy.sh)
- Deployed dashboard ids (written by `deploy.sh`): `dashboards/ids.env`

## Deploying

```bash
./monitoring/deploy.sh stage --dry-run    # render + validate JSON, no gcloud calls
./monitoring/deploy.sh stage              # create or update the stage dashboard
./monitoring/deploy.sh prod               # create or update the prod dashboard
```

`deploy.sh` renders the template with `sed`, validates it with
`python3 -m json.tool`, then looks the dashboard up by `displayName` and either
`gcloud monitoring dashboards update`s or `create`s it. On success it prints the
console URL and writes the resource id to `dashboards/ids.env`:

```
DASHBOARD_ID_PROD=projects/<project-number>/dashboards/<uid>
DASHBOARD_ID_STAGE=projects/<project-number>/dashboards/<uid>
```

That file is committed so the load-test tooling can build a deep link into the
exact burst window without another API round trip.

### Template tokens

| Token | stage | prod | Used by |
|---|---|---|---|
| `${ENV}` | `stage` | `prod` | dashboard title, Cloud Run `service_name` (`greenearth-api-${ENV}`) |
| `${NAMESPACE}` | `stage` | `prod` | api/inference custom metrics — `generic_task` resource label `namespace` |
| `${CLUSTER}` | `greenearth-stage-cluster` | `greenearth-prod-cluster` | Elasticsearch Prometheus exporter queries |
| `${K8S_NAMESPACE}` | `greenearth-stage` | `greenearth-prod` | GKE page-cache PromQL (major faults, evictable memory) |

Only those four exact tokens are substituted, so Cloud Monitoring's own legend
syntax (`${metric.labels.traffic}`, `${resource.labels.task_id}`) passes through
untouched.

### One dashboard per environment

`deploy.sh` deploys a separate dashboard for stage and prod rather than one
dashboard with an environment picker. A Cloud Monitoring dashboard filter binds
a single label key to a single value, and the four families of series here
identify their environment four different ways:

| Series | Label | stage value |
|---|---|---|
| api / inference custom metrics | `namespace` (resource) | `stage` |
| Cloud Run built-ins | `service_name` (resource) | `greenearth-api-stage` |
| Elasticsearch exporter | `cluster` (metric) | `greenearth-stage-cluster` |
| GKE container metrics | `namespace_name` (metric) | `greenearth-stage` |

No single filter value drives all four, and a dashboard filter cannot rewrite a
value into another format, so the environment is resolved at deploy time by
template substitution instead. Every row is per-environment, including ingest.

### Percentile aggregation

All `custom.googleapis.com/*` metrics (greenearth-api, greenearth-inference,
ingex) are `metricKind=CUMULATIVE, valueType=DISTRIBUTION`. The Monitoring
API rejects a `perSeriesAligner` of `ALIGN_PERCENTILE_*` on that combination
("The aligner cannot be applied to metrics with kind CUMULATIVE and value
type DISTRIBUTION"), so every percentile chart on those metrics uses
`perSeriesAligner: ALIGN_DELTA` with `crossSeriesReducer:
REDUCE_PERCENTILE_95` / `REDUCE_PERCENTILE_50` instead — the reducer
computes the percentile across the (possibly grouped) series. Cloud Run's
`cpu/utilizations` and `memory/utilizations` are the exception: they are
`DELTA DISTRIBUTION`, which the `ALIGN_PERCENTILE_95` per-series aligner
accepts directly, so those two charts are left as-is.

A percentile is also only as precise as the histogram's buckets — a value
inside a bucket is interpolated across that bucket's full width. The api and
inference services therefore set explicit boundaries per metric family
(`src/app/lib/metrics.py`, `histogram_boundaries`) rather than taking the
OTel defaults, which leave just four buckets above 1s. Every baseline
threshold below is an exact bucket edge in the relevant set, so the estimate
is precise at the value it is being compared against. Changing a threshold to
a value that is *not* a boundary reintroduces interpolation error at exactly
the point that matters; add the boundary alongside the threshold.

## Attribution playbook

Read a regression off the dashboard as a decision table.

| Pattern | Diagnosis | Where on the dashboard |
| --- | --- | --- |
| All stage p95s spike together, incl. external calls; `eventloop.lag_ms` ↑; ES `took` ≈ flat; instance count rising during burst | **api instance saturation / scale-up lag** | rows 1+2+3 |
| `es.query.took_ms` ↑ + major faults/s ↑ + device read MB/s ↑ | **ES page-cache churn (cold reads)** | rows 4+5 |
| `es.query.took_ms` ↑ + search thread-pool queue/rejected ↑, faults flat | **ES CPU/concurrency ceiling** | row 4 |
| `rank.model.duration_ms` ↑ with `inference.predict.duration_ms` ↑ | **inference-service capacity** | row 2 gap chart |
| `rank.model.duration_ms` ↑ with `inference.predict.duration_ms` flat | **api-side queuing to inference** | row 2 gap chart + row 3 client charts |
| `perspective` duration ↑ with 429s | **external rate limit** | row 2 |
| `feed.render.degraded_count` ↑ | Group by `stage` and `component` to identify the primary soft-failed dependency without changing the degraded-render total | row 1 |
| `es.query.duration − took` gap ↑ on every `op`, `took` flat, `eventloop.lag_ms` flat, CPU well below 100%; `es.client.in_flight` pinned at the pool cap | **ES client connection-pool starvation** (client-side queuing per dependency, not loop-wide) | row 4 gap chart + row 3 lag/CPU + row 3 in-flight chart |
| Any dependency's client-side duration ↑ with its server-side signal flat; that client's `in_flight` pinned at its cap | **client-side queuing for that dependency** (any pooled client or capped parallel workflow) | row 3 in-flight chart, paired with the matching row-2/row-4 backend series |
| Connection-class failures (`status_code=connection` / `error=connection`) spike on ≥2 dependencies at once; backend `took` / server latencies flat | **process-wide client/transport pathology** (event-loop or fd bookkeeping, e.g. uvloop fd race) | row 3 dependency-failure chart |
| `freshness_sec` ↑ during serving load test | **serving load starving ingest (shared ES)** | row 6 |

The last two rows are deliberately separable: one dependency queuing
client-side against a flat backend is a pool problem for that dependency;
several dependencies failing on `connection` at the same instant, with every
backend flat, is a process-wide transport problem.
## Baseline threshold lines

These are **chart annotations, not alert policies** — reference lines that let
a reader tell "normal" from "this is the regression" at a glance. Re-review
them after any capacity change (instance sizing, ES cluster shape, pool caps).

| Row / chart | Threshold | Source measurement |
|---|---|---|
| 0 — `feed.request` p50/p95/p99, getFeedSkeleton and slate API | **350 ms** | The mysky share of BridgEU's 500 ms p95 (api#601): 150 ms is reserved for the EU–US round trip and BridgEU's own work. 350 is an exact bucket edge of `FEED_REQUEST_MS_BOUNDARIES`. |
| 1 — `feed.render` p50/p95 by traffic | **2500 ms** | Healthy steady-state probe p95 is 1.6–2.2 s; a saturated instance pins at the 10 s client ceiling. 2,500 ms sits just above healthy and well below broken. |
| 1 — Failure, degradation and 5xx rate | **1%** | Expressed as a share of renders rather than a count per minute, so the goal is comparable between a quiet night and a load test. |
| 3 — `eventloop.lag_ms` p95 per instance | **100 ms** | A healthy asyncio loop lags <10 ms; a saturated instance lags into the seconds. 100 ms is an order of magnitude above healthy and an order below saturated. |
| 3 — Dependency failures/min by class | **1 / min** | Dependency failures are ≈0 in steady state; any sustained non-zero class is a finding. Same basis as the row-1 failure line. |
| 3 — `client.in_flight` / `es.client.in_flight` p95 | **100** | The pool caps: `GE_HTTP_MAX_CONNECTIONS` (default 100, `lib/http_client.py`) for the shared httpx client, and `GE_ES_CONNECTIONS_PER_NODE` (default 100, introduced in PR #346) for the ES client. Either series flattening at its cap is the client-side starvation signal. |
| 4 — ES search thread pool rejected/s | **0.001** (any rejection) | Rejections are never normal; the line exists so a non-zero series is visually unambiguous. |
| 4 — ES mean search latency | **10 ms** | ~5 ms with a warm page cache, 17–38 ms while the working set is being evicted. 10 ms separates the two regimes. |
| 6 — `ingex/freshness_sec` p95 | **600 s** | Matches the "Megastream/Jetstream P50 Lag SLA" alert policies (p50 > 600 s over 30 m). This chart plots p95, and p95 ≥ p50 always, so the p95 series crossing 600 s strictly leads the alert — an early-warning line consistent with the SLA rather than a second invented number. |

### Template constraints

Cloud Monitoring enforces these; each one fails silently or at deploy time:

- A `sectionHeader` carrying a subtitle must be **height 1** in a 12-column
  layout. The mosaic is stacked around height-1 headers, so inserting a row
  means re-stacking every `yPos` below it.
- A threshold **must not be `0`** — proto3 omits default-valued scalars, so a
  zero-valued threshold is dropped on write and the line silently disappears.
  Use a small positive value instead.
- A chart grouped by a label must name that label in its `legendTemplate`
  (`${metric.labels.<key>}`), or every group renders with the same legend.
- Updating a dashboard requires the current `etag`; `deploy.sh` reads it from
  the deployed resource and splices it into the rendered config.

## Chart inventory

Eight rows, 26 charts, one section header per row.

p50 is charted alongside p95 only where the shape of the distribution is the
question — the BridgEU latency target (with p99 as well), feed render latency
and Perspective scoring. Everywhere else the
tail is the signal (a saturation threshold, a pool cap, a slow generator) and
a median line would only add series to read past.

| Row | Chart | Series | Query |
|---|---|---|---|
| 0 | Feed request latency: getFeedSkeleton | 4 | PromQL |
| 0 | Feed request latency: slate API (BridgEU) | 4 | PromQL |
| 0 | Feed requests per minute by endpoint and shape | 1 | PromQL |
| 1 | Feed renders per minute by traffic class | 2 | PromQL |
| 1 | Feed render latency by traffic class | 2 | PromQL |
| 1 | Failure, degradation and 5xx rate (% of renders) | 3 | PromQL |
| 2 | Candidate generation latency by generator | 1 | PromQL |
| 2 | Ranking latency: api client-side vs inference server-side | 2 | PromQL |
| 2 | Perspective scoring latency and failures per minute | 3 | PromQL |
| 3 | Event-loop scheduling lag per instance | 1 | PromQL |
| 3 | Cloud Run instances, CPU and memory utilization | 3 | builder |
| 3 | Dependency failures per minute by cause | 4 | PromQL |
| 3 | Outbound connection setup time by client | 1 | PromQL |
| 3 | Concurrent outbound requests in flight vs pool cap | 2 | PromQL |
| 4 | Elasticsearch query latency: api client-side vs cluster-reported | 2 | PromQL |
| 4 | Elasticsearch search thread pool: queued and rejected | 2 | PromQL |
| 4 | Elasticsearch mean search latency, data nodes | 1 | PromQL |
| 5 | Major page faults per second per data node (cache misses) | 1 | PromQL |
| 5 | Disk read throughput per data node (cold reads) | 1 | PromQL |
| 5 | Page-cache memory per data node | 1 | PromQL |
| 6 | Ingest freshness by source | 1 | builder |
| 6 | Ingest bulk-index latency by index | 5 | builder |
| 6 | Cluster health: JVM GC, circuit breakers and disk latency | 3 | mixed |
| 7 | Firestore operation latency by op (p50 / p95) | 2 | PromQL |
| 7 | PostHog flag call and inference HTTP latency (p50 / p95) | 4 | PromQL |
| 7 | Age of the user's previous render at a first-page load | 3 | PromQL |

Row 0 reads `feed.request.duration_ms`, not `feed.render.duration_ms`. It is
recorded by the request middleware from the moment the handler finishes
authenticating the caller to the start of the response, so it also covers the
user lookup, PostHog flag evaluation and response serialization that sit
outside the render timer. It carries the request-shape labels the feed
endpoints set: `page` (`first` | `cursor` | `check`, the last being AppView's
one-item reachability check), `surface` on getFeedSkeleton (`feed` | `explore`)
and `status` (`2xx` | `4xx` | `5xx`). Its buckets are 10 ms wide from 50 to
600 ms, so a 10–20 ms shift in p50 or p95 shows. Row 0 uses longer windows
than the 5-minute ones below, because its population is small: about 73% of
getFeedSkeleton calls are Explore prefetches, leaving roughly 170 first-page
feed loads an hour in prod. p50 and p95 use 1-hour windows; p99 uses a 1-day
window, since a 1-hour p99 rests on one or two requests.

Row 7 breaks down an established user's first page (real traffic,
`surface=feed`, `page=first`) for issue #602. `firestore.op.duration_ms` is
labelled by `op`: `get_user`, `seen_posts_get`, `discarded_posts_get`,
`accepted_slate_claim`, `feed_cache_get`, `feed_cache_set`,
`feed_cache_append`, `feed_activity_get`, `snapshot_merge`, `snapshot_prune`,
`follows_cache_get` and `popularity_cache_get`. Slate API requests
(`endpoint=slate_generate`, `surface=slate`) add `slate_preview_claim` and
`slate_last_load_get`.
`auth.jwt.duration_ms{outcome}` is the AT Protocol JWT check, including any
DID-document fetch; it runs before the feed's request timing starts, so
`feed.request.duration_ms` does not include it. `auth.api_key.duration_ms`
is the same for API keys (`outcome=cached|fetched|rejected`).
`es.client.retry_count{op,error}` counts attempts the ES transport retried
(e.g. `error=ConnectionError` for a reset keep-alive connection). A retried
attempt that then succeeds never reaches `es.query.error_count`, so this is
the only place it shows.
`candidates.popularity.direct_query_count{reason}` (not charted) counts renders
that ran the popularity query inline instead of using the shared pool;
`es.query` with `op=popularity` cannot show that, because it also counts the
pool's background refreshes. `posthog.flags.duration_ms`
is the per-request feature-flag evaluation. `inference.http.duration_ms` is
the api's wall time for one inference call by `model` (`ranker` |
`user_tower`); its gap to `inference.predict.duration_ms` is transport and
serialization. `feed.ready_slate.shadow_age_seconds` is how long ago this
user's previous render of the feed was (`basis=renders`), or the newer of
that and their last AppView check (`basis=renders_or_checks`). The share of
loads under a threshold is the hit rate a ready slate with that freshness
limit would get (api#633). Loads with no earlier render are counted in
`feed.ready_slate.shadow_no_prior_count` instead. Its buckets have exact
edges at 5, 10, 20, 30 and 60 minutes and at 2 hours, so read the hit rate
for one of those thresholds from the bucket counts:

```promql
sum by (basis)(rate({__name__="custom.googleapis.com/greenearth-api/feed.ready_slate.shadow_age_seconds_bucket", namespace="prod", le="1800"}[1d]))
/ sum by (basis)(rate({__name__="custom.googleapis.com/greenearth-api/feed.ready_slate.shadow_age_seconds_count", namespace="prod"}[1d]))
```

Row 2's ranking gap chart pairs series across repos by `model_name`: api's
`rank.model.duration_ms` value `heavy_ranker` corresponds to inference-service's
`inference.predict.duration_ms` value `ranker`. Match that pair by this mapping
rather than by literal label equality. The `user-tower` inference call belongs
to two-tower candidate generation, not the ranking stage.

### Ranker outcomes

`rank.model.outcome_count` records one outcome per executed ranker:
`success`, `timeout`, `error`, or `cancelled`. Both this counter and
`rank.model.duration_ms` carry `model_name` and `role`: `required` for a
positive-weight model or `diagnostic` for a zero-weight model. Diagnostic calls
run and record their actual outcomes, but their errors and timeouts do not fail
the ranking request. They are still awaited under the same ranker deadline and
can add latency or contribute to the overall feed-request deadline.
A timeout is the ranker's own deadline or
an exhausted dependency timeout; caller cancellation
(for example, the whole-feed deadline) is recorded separately. A normal return
with missing scores is a success. These are invocation counts, not HTTP request
counts: one request can execute multiple rankers, while cached feed pages do not
run them. The metrics become available after deploying this instrumentation.

Counts by model, role, and outcome over a day, excluding probes and previews:

```promql
sum by (model_name, role, outcome) (
  increase({__name__="custom.googleapis.com/greenearth-api/rank.model.outcome_count",
    monitored_resource="generic_task", namespace="prod", traffic="real"}[1d])
)
```

Timeout percentage for required calls by model, including cancelled required
invocations in the denominator. Diagnostic calls are excluded from both sides.
The zero-valued alternative includes models with no recorded timeouts:

```promql
100 * (
  sum by (model_name) (
    increase({__name__="custom.googleapis.com/greenearth-api/rank.model.outcome_count",
      monitored_resource="generic_task", namespace="prod", traffic="real", role="required", outcome="timeout"}[1d])
  )
  or
  0 * sum by (model_name) (
    increase({__name__="custom.googleapis.com/greenearth-api/rank.model.outcome_count",
      monitored_resource="generic_task", namespace="prod", traffic="real", role="required"}[1d])
  )
) / sum by (model_name) (
  increase({__name__="custom.googleapis.com/greenearth-api/rank.model.outcome_count",
    monitored_resource="generic_task", namespace="prod", traffic="real", role="required"}[1d])
)
```

Use `rank.model.duration_ms` for latency percentiles and proximity to the
configured deadline. It includes all outcomes and time spent cancelling work;
filter or group by `role` to distinguish required scoring from diagnostic work.
The older `rank.model.failure_count` counts inference HTTP failures, including
user-tower calls, so it is not the numerator for these per-ranker timeout rates.

### Smoothing

Most latency and rate charts are PromQL with a **5-minute sliding window**
(`rate(...[5m])`). A sliding window averages five minutes of samples behind
every point while the points themselves stay at the chart's own step, so the
line smooths without losing temporal resolution — which simply widening the
alignment period cannot do. Five minutes is the compromise that keeps a
ten-minute load test legible: it shows a ramp and a plateau rather than one
blended average.

Percentiles are computed with `histogram_quantile` over the exported histogram
buckets, so the percentile is taken across merged buckets rather than by
averaging per-instance percentiles.

The charts still on the query builder (Cloud Run built-ins, ingest) align over
120s; distributions there are noisier at 60s, which is one export per bucket.

A percentile is only as stable as the number of samples behind it. At low
traffic a p95 is estimated from few requests and stays jumpy no matter the
window — widen the time range rather than reading minute-to-minute movement.

### Deliberate omissions

Cloud Run request concurrency and disk queue depth are not charted. Add them if
a regression raises an instance-level saturation or disk-queue question the
existing charts can't answer.

## Window comparison

Two mechanisms, no custom tooling:

- The `feed.render` p95 chart carries `timeshiftDuration: 86400s`, so it renders
  yesterday's same-hour curve alongside today's.
- For every other chart, use the Cloud Monitoring console's **compare to past**
  toggle in the time-range picker, or edit the PromQL charts to add `offset 1d`
  for a fixed window-vs-window read (pre/post-deploy, pre/post-migration).

## Granularity note

The api exports metrics every 60 s (`GE_METRICS_EXPORT_INTERVAL_SEC`), and every
chart aligns at 60 s. A burst shorter than ~3 minutes yields only 2–3 points —
prefer ≥3-minute bursts, or lower the export interval for a test session.
