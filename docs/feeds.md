# Feed Generator (AT Protocol)

The API serves as an AT Protocol feed generator. It implements the
`app.bsky.feed.describeFeedGenerator`, `app.bsky.feed.getFeedSkeleton` and
`app.bsky.feed.sendInteractions` XRPC endpoints, and serves the DID document at
`/.well-known/did.json`.

## Available Feeds

See `src/app/feeds.py`

Feeds with a politics control default to `0.5` when no saved preference overrides
it. Existing explicit preferences are retained.

## Testing Feeds in Development

Bluesky's AppView needs to reach your feed generator over the public internet.
Use [Tailscale Funnel](https://tailscale.com/kb/1223/funnel) or
[NGrok](https://ngrok.com/docs/guides/share-localhost/quickstart#4-put-your-app-online) 
to expose the local server at a stable public URL.

### 1. Pull secrets and configure `.env`

```bash
PROJECT_ID="greenearth-471522"

# NOTE: Get these secrets from GCP.
cp .env.example .env

cat >> .env <<EOF
export GE_ELASTICSEARCH_API_KEY="$GE_ELASTICSEARCH_API_KEY"
export GE_INFERENCE_API_KEY="$GE_INFERENCE_API_KEY"
export GE_FEED_CONTEXT_SECRET="$GE_FEED_CONTEXT_SECRET"
export GE_DID_API_KEY="$GE_DID_API_KEY"
export GE_ANTHROPIC_API_KEY="$GE_ANTHROPIC_API_KEY"
EOF
source .env

cat >> .env <<EOF
export GE_ELASTICSEARCH_URL="https://localhost:9200"
export GE_ELASTICSEARCH_VERIFY_SSL="false"
export GE_INFERENCE_BASE_URL="https://inference.greenearth.social"
export GE_FIRESTORE_EMULATOR_HOST="127.0.0.1:8080"
export GE_FIRESTORE_PROJECT="greenearth-471522"
export GE_BSKY_APP_PASSWORD="<your-dev-account-app-password>"
EOF
source .env
```

### 2. Start supporting services (separate terminals)

**Firestore emulator** (requires Java — install with `brew install --cask temurin`):

```bash
cd ../frontend
npm run emulators:firestore
```

**Elasticsearch port-forward** (prod ES runs on a private VPC):

```bash
gcloud container clusters get-credentials greenearth-prod-cluster \
  --region=us-east1 --project=greenearth-471522
kubectl port-forward svc/greenearth-es-internal-lb 9200:9200 -n greenearth-prod
```

### 3. Expose the API via Tailscale Funnel (or ngrok)

```bash
# If you see a "shields-up" error, run this first:
sudo tailscale set --shields-up=false

tailscale funnel 8000
# prints your stable URL, e.g. https://your-machine.tail1234.ts.net
```

Alternatively, use [ngrok](https://ngrok.com/) — paid accounts get a stable
URL, free accounts get a random URL that changes on each restart (requiring a
re-run of `publish_feed.py`):

```bash
ngrok http --url your-subdomain.ngrok.dev 8000  # paid, stable
ngrok http 8000                                  # free, random URL
```

### 4. Start the API

```bash
export GE_FEED_GENERATOR_DID="did:web:your-machine.tail1234.ts.net"
pipenv run uvicorn src.app.main:app --reload --port 8000
```

Verify it's reachable:

```bash
curl https://your-machine.tail1234.ts.net/.well-known/did.json
```

### 5. Publish feeds to your dev Bluesky account

Use a dedicated dev Bluesky account (e.g. `caterpie-internal.bsky.social`).
Get an [App Password](https://bsky.app/settings/app-passwords) for it and set
`GE_BSKY_APP_PASSWORD` in `.env`. The `--handle` option accepts a DID or a handle
including the full domain; use the account's stable DID to avoid handle changes.

```bash
# Publish a single feed
pipenv run python scripts/publish_feed.py \
  --handle did:plc:s4tl2ajfsnstzuxtegl7r33g \
  --feed-name unranked-your-feed \
  --environment dev \
  --app-password $GE_BSKY_APP_PASSWORD

# Or publish all feeds at once
pipenv run python scripts/publish_feed.py \
  --handle did:plc:s4tl2ajfsnstzuxtegl7r33g \
  --all \
  --environment dev \
  --app-password $GE_BSKY_APP_PASSWORD
```

Because Tailscale Funnel gives you a stable hostname, you only need to publish
once — the URL doesn't change between sessions.

Other useful `publish_feed.py` flags:

- `--delete` / `--delete-all` — remove feed records
- `--list` — list all published feeds under the handle
- `--generator-did` — override `GE_FEED_GENERATOR_DID`
- `--pds` — use a different PDS (default: `https://bsky.social`)

### 6. View the feed in Bluesky

Open [bsky.app](https://bsky.app), log in as the dev account, and navigate to
the Feeds tab to find and open the published feed.

### Updating public feed descriptions

`src/app/feeds.py` is the source of truth for production public feed descriptions.
Edit the feed's `description` there; the next production deployment's feed sync
publishes that exact text, replacing any existing copy. Include any desired
attribution in the configured text: the publisher does not append a footer.

All stage/dev feeds, including copies of public feeds, use
`Built by Caterpie · <git_sha>` instead. This also applies to feeds published by
`internal-tools/devenv`, which runs the publisher with `--sync --environment dev`.
Production internal feeds use the same Caterpie description. If no git sha is
available, the fallback is `Built by Caterpie`.

To update only descriptions **without deploying the API**, run the dedicated
script from `api/`. It uses the same environment-specific description rules and
preserves other record fields, including the display name, avatar, service DID,
and creation date:

```bash
# Preview and apply the stage diagnostic description using the deployed short SHA.
# Replace <deployed-sha> with the stage revision's git SHA.
pipenv run python scripts/update_feed_descriptions.py \
  --environment stage --feed-name your-feed --git-sha '<deployed-sha>' --dry-run
pipenv run python scripts/update_feed_descriptions.py \
  --environment stage --feed-name your-feed --git-sha '<deployed-sha>'

# Preview and apply the configured public copy to production.
pipenv run python scripts/update_feed_descriptions.py \
  --environment prod --feed-name your-feed --dry-run
pipenv run python scripts/update_feed_descriptions.py \
  --environment prod --feed-name your-feed
```

The dry run prints the existing and proposed text without writing records. Omit
`--feed-name` to update all public feeds. Stage maps canonical names from
`feeds.py` to Caterpie rkeys (`your-feed` becomes `a0-yf`); production uses the
canonical rkeys on the MySky account. The script leaves already matching records
unchanged and exits nonzero if a target is missing or invalid. It reads the
appropriate Bluesky app password from GCP Secret Manager unless
`GE_BSKY_APP_PASSWORD` or `--app-password` is supplied.

For stage, `--git-sha` overrides `GE_GIT_SHA` and then the local API checkout's
HEAD. When changing descriptions without deploying, use the deployed revision's
short SHA so the diagnostic description identifies the code actually serving it.

Both deployment sync and the description updater retain existing
`descriptionFacets` only when the description is unchanged. When text changes,
they remove the old facets because their byte offsets no longer apply. Warnings
about a missing local UX post manifest do not prevent description updates.

Production authenticates feed-generator publishing with the stable account DID
`did:plc:wrmpulygwvuhjn2c3jbalgqj` (currently `mysky.social`); stage/dev uses
`did:plc:s4tl2ajfsnstzuxtegl7r33g` (currently `caterpie-internal.bsky.social`).
Deployments validate the required publisher credentials before changing Cloud Run.
Feed generator metadata, including production public descriptions from `feeds.py`
and stage/dev Caterpie descriptions, is synchronized later in the same deployment;
a failed post-deploy sync makes the deployment command exit nonzero.
