# LLM Query-Vector Fit Limits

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
