# Shared caches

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
the document's stored expiration, whichever comes first. All policies fetch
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

## Followed-Users Cache

The `followed_users` and `network_likes` generators need the accounts a user
follows. Each user has one Firestore document (`followed_users_cache`) with that
list, so feed requests do not have to fetch it from Bluesky. Only a user without a
document yet waits for that.

- For users with `precompute_artifacts`, the ingex jetstream ingester appends each
  follow and unfollow to the document, and the next read applies them. An hourly
  Cloud Run Job (`src/app/jobs/refresh_followed_users.py`) refreshes old entries.
- For everyone else, a request serves the stored list and refreshes an old one in
  the background.

The `GE_FOLLOWS_*` settings are described in [`.env.example`](../.env.example). See
`src/app/lib/followed_users_cache.py`.
