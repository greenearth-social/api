# UX posts

"UX posts" are the posts we insert into feeds for product reasons rather than because
they were ranked: the SETTINGS pin at the top of each public feed, the "you must be
logged in" explainer, the user-interview survey post, and the video on how to
favorite the feed. Their content is versioned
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

## How URIs are resolved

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

## Interactions are disabled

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
