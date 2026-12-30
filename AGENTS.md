# AGENTS.md: `api`

FastAPI service that builds personalized Bluesky feeds. It runs on Cloud Run. Callers: Bluesky's AppView
(`/xrpc/...`), the `frontend` web app (`/api/feeds/...`), and partners with an API key such as BridgEU
(`/slate/...`, `/users/{did}/...`).

**A feed load:** `routers/xrpc.py` identifies the user and reads their settings and history from Firestore.
`lib/slate_pipeline.py` then gets candidate posts from Elasticsearch (`lib/candidates/`), ranks them with
inference-service and a text quality score (`lib/rankers/`), diversifies them (MMR) and cuts weak ones.
Snapshots, analytics and seen-post writes run after the response (`lib/background_tasks.py`). Later pages
come from a cached batch (`lib/cursor_session.py`). The slate API and settings previews share the pipeline.

## Where things live

Under `src/app/`:

- `main.py`: startup checks, process-wide clients and caches, middleware
- `feeds.py`: every published feed and its pipeline settings
- `models*.py`: request and response models. `documents.py`, `feed_debug_documents.py`: Firestore schemas, named `*Document`
- `lib/firestore.py`: the client, users and small collections. `lib/firestore_*.py`: settings, snapshots,
  post history, stored slates. Caches: `lib/*_cache.py`, `lib/candidates/*_cache.py`
- `routers/`: HTTP only; shared logic goes in `lib/`
- `jobs/`: the hourly followed-users refresh, run as a Cloud Run Job on the same image

`scripts/` has deploys, publishing and tools. The [README](README.md#more-documentation) lists the guides in `docs/`.

## Commands

```bash
./devctl test api          # from internal-tools/devenv; needs no local Python setup
./devctl restart api       # same place; the running api does not reload code
pipenv run pytest src/app/feeds_test.py
pipenv run pyright         # CI runs pip check, pyright and pytest, but not ruff
```

## Things that break easily

- Production imports the package as `src.app`; tests and scripts import it as `app`. Use relative imports
  inside `src/app`: `from app...` fails in production, and tests don't show it.
- In tests, patch a name in the module that uses it, not where it is defined. A patch in the wrong module
  can pass while testing nothing. To change `FEEDS`, use `patch.dict(FEEDS, ...)`.
- `lib/firestore_*.py` import `lib/firestore.py`, never the reverse, and `feed_presets.py` must not import
  `lib/firestore_feed_settings.py`. Imports inside functions are often there to avoid a cycle.
- Tests bypass API key and Firebase auth by default (`src/app/conftest.py`).
- `scripts/feed_view.py` swallows errors from its late `app` imports, and pyright does not cover
  `scripts/`. Search there by hand when you rename something.
- The metric name decides its type: `_count` is a counter, `_rate` and `_gauge` are gauges, anything else
  is a histogram. Give a new histogram bucket boundaries in `lib/metrics.py`.
- Stage and prod log at WARNING, and values passed as `extra=` are not printed (api#706).
- The AppView gives up after 10 s, so a feed request stops at 9 s. Generators, rank models and hydration
  have shorter limits, set in `scripts/deploy.sh`.
- Keep `--loop asyncio` in the `Procfile`: uvloop broke connections under load (api#344).
- Social radius 3 in `feeds.py` must match `DEFAULT_SOURCE_WEIGHTS` in `lib/feed_preferences.py` and in the
  frontend's `src/models/feed-preferences.ts`.
- A new public feed also needs a probe in `scripts/gcp_setup.sh`.

## Couplings with other repos

- **frontend** owns the Firestore rules, indexes and TTL policies, and calls `/api/feeds`. Deploy its
  Firestore config before an api release that needs it.
- **ingex** writes the Elasticsearch indexes. It also reads `users.precompute_artifacts` and writes to
  `followed_users_cache` and `user_history_cache`, so document ids and those fields must match its
  `ingest/internal/common/firestore.go`.
- **inference-service**: `/embeddings/user` and two-tower retrieval need the `paired_post_model_uuid` it returns.
- **internal-tools** imports `app.main`, `FEEDS`, `ApiKeyDocument`, `lib/api_keys.py`, and
  `init_firestore_client`, `upsert_user` and `user_doc_id` from `lib/firestore.py`. It also runs some scripts.
- **bridg-eu** depends on the slate API's request and response shapes.

## Deploys

Only `scripts/deploy.sh`, from a clean tree, and only when asked. Without `--environment prod` it deploys to
stage; it ignores an `ENVIRONMENT` variable. See [docs/deployment.md](docs/deployment.md).
