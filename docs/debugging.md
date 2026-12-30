# Debugging and profiling

## Debugging Feeds (CLI)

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

# Full replay — requires ES port-forward (see Testing Feeds in Development in docs/feeds.md)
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
