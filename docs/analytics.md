# Analytics (PostHog)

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

## Traffic source on `feedLoaded`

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

## Settings adoption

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

Run the [Settings adoption query](../monitoring/dashboards/settings-adoption.hogql)
in PostHog and reconcile its presumed-pinned count with the Firestore backfill
count, allowing for users classified after the scan. Save it as the Settings
adoption SQL insight on the [production dashboard](https://us.posthog.com/project/509275/dashboard/1942861).
The query counts each DID once across live and backfilled events, includes
historical production web Settings opens, and reports lifetime shares. Format
the `Share of cohort` column as a percentage with one decimal place in PostHog.
Saved settings uses `settings_state_version = 2` to exclude earlier snapshots
that counted automatically written legacy defaults. Backfill version 2 before
switching the insight to this query so existing users are covered.

## User identity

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

## User classification backfill

PostSeen user classification is updated transactionally on the interaction
serving path, so there is no scheduled job. Backfill existing interactions by
reviewing the dry-run output and then explicitly executing it:

```bash
pipenv run python scripts/backfill_user_classification.py
pipenv run python scripts/backfill_user_classification.py --execute
```
