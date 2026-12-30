# Slate API (the pipeline in one call)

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
