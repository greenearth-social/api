# Feed settings and transparency APIs

## Feed Transparency API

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

Response keys use snake_case.

Authentication uses Firebase ID tokens (`Authorization: Bearer <token>`)
rather than API keys. The frontend signs in to Firebase with a custom token,
then obtains an ID token to send to this API. Token `uid` must be a `did:plc:…`
— the prefix is stripped to form the Firestore document key.

### Settings previews

`POST /api/feeds/{feed_name}/preview` (or the scoped
`/users/{user_did}/feeds/{feed_name}/preview`) builds a feed from unsaved
settings. It takes one of two paths:

- **Full**: a change to source weights, freshness or the LLM prompt runs the
  whole pipeline. If the rank models ordered the result, the run also stores
  its candidates, raw model scores and embeddings as the user's *preview pile*
  for that feed (`users/{did}/preview_piles/{feed_name}`).
- **Re-rank**: a change to only purpose, politics, author penalty or topic
  penalty re-ranks that pile with the same blend and cutoffs, without
  Elasticsearch or inference calls. The result is what a full run would give
  on those candidates.

A pile lives for 10 minutes from its full run; re-ranks neither rewrite nor
extend it. The full pipeline runs instead when the pile is missing or expired,
was made by another API release, lacks scores from a model the new settings
use, came from a run in which a generator failed or timed out (so it is tried
again), or from one with an infill stage or an empty slate, or when the re-rank
fails or drops every candidate. It also always runs when the LLM source is on
for a user without a stored prompt state, because the pile can't tell when
their prompt changed.

Both paths write the same preview cache entry, which records the path, so
accepting a preview works the same way. `feed.preview.duration_ms` is labeled
with the path (`full` or `rerank`). The "Generated settings preview" and "Hydrated
settings preview" logs also pass it, but the log format drops such extra fields
([api#706](https://github.com/greenearth-social/api/issues/706)).

Reading a preview back (`GET /api/feeds/previews/{request_id}`) leaves out posts
by authors the user blocks or is blocked by. A full preview checks every author
live. After a full run stores its pile, a background task also checks all the
pile's authors and stores the `clear` and `blocked` results in
`users/{did}/preview_block_statuses/{feed_name}`, which expires with the pile.
A re-ranked preview reuses them and checks only the remaining authors live, so
a block or unblock can take up to 10 minutes to show in re-ranked previews.

## Feed Preferences API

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

### Presets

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

### Save behavior shared by user and service requests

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
