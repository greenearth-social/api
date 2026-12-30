"""Tests for the followed-users cache."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, cast

import pytest

from ..documents import FollowedUsersCacheDocument
from . import followed_users_cache as cache_module
from .bsky import FollowedUsersLookupError, FollowsFetch
from .followed_users_cache import (
    FOLLOWED_USERS_CACHE_COLLECTION,
    FollowedUsersCache,
    get_followed_dids_cached,
    set_followed_users_cache,
)
from .request_cache import request_cache_scope


# ---------------------------------------------------------------------------
# A small stateful Firestore fake.  The cache reads, writes and runs a
# transaction against the same document, so an in-memory store reads more
# clearly here than a stack of mocks.
# ---------------------------------------------------------------------------

class FakeSnapshot:
    def __init__(self, data: dict | None):
        self._data = data

    @property
    def exists(self) -> bool:
        return self._data is not None

    def to_dict(self) -> dict | None:
        return dict(self._data) if self._data is not None else None


class FakeDocRef:
    def __init__(self, store: dict, doc_id: str):
        self._store = store
        self._id = doc_id
        self.read_count = 0

    async def get(self, transaction=None) -> FakeSnapshot:
        self.read_count += 1
        if self._store.get("read_error"):
            raise RuntimeError("firestore unavailable")
        return FakeSnapshot(self._store["docs"].get(self._id))

    async def set(self, data: dict, merge: bool = False) -> None:
        if self._store.get("write_error"):
            raise RuntimeError("firestore unavailable")
        if merge and self._id in self._store["docs"]:
            self._store["docs"][self._id].update(data)
        else:
            self._store["docs"][self._id] = dict(data)


class FakeAggregation:
    """Stands in for a Firestore count() aggregation query."""

    def __init__(self, store: dict, predicate=None):
        self._store = store
        self._predicate = predicate

    async def get(self):
        docs = self._store["docs"].values()
        if self._predicate is not None:
            docs = [d for d in docs if self._predicate(d)]
        return [[SimpleNamespace(value=len(list(docs)))]]


class FakeQuery:
    def __init__(self, store: dict, predicate):
        self._store = store
        self._predicate = predicate

    def count(self) -> FakeAggregation:
        return FakeAggregation(self._store, self._predicate)


def _predicate_for(field_filter):
    """Evaluate a real FieldFilter against a stored document dict."""
    field, op, value = field_filter.field_path, field_filter.op_string, field_filter.value

    def check(doc: dict) -> bool:
        actual = doc.get(field)
        if op == "==":
            return actual == value
        if op == "<":
            return actual is not None and actual < value
        raise AssertionError(f"unsupported op in fake: {op}")

    return check


class FakeCollection:
    def __init__(self, store: dict):
        self._store = store

    def document(self, doc_id: str) -> FakeDocRef:
        return self._store["refs"].setdefault(doc_id, FakeDocRef(self._store, doc_id))

    def count(self) -> FakeAggregation:
        return FakeAggregation(self._store)

    def where(self, filter=None) -> FakeQuery:  # noqa: A002 - matches the SDK's kwarg
        return FakeQuery(self._store, _predicate_for(filter))


class FakeDb:
    def __init__(self):
        self.store: dict = {"docs": {}, "refs": {}}
        self.collections: list[str] = []

    def collection(self, name: str) -> FakeCollection:
        self.collections.append(name)
        return FakeCollection(self.store)

    def transaction(self):
        return object()


class FakeTransaction:
    """Applies writes straight through; the seam under test is the claim logic."""

    def __init__(self, store: dict):
        self._store = store

    def set(self, ref: FakeDocRef, data: dict, merge: bool = False) -> None:
        doc_id = ref._id
        if merge and doc_id in self._store["docs"]:
            self._store["docs"][doc_id].update(data)
        else:
            self._store["docs"][doc_id] = dict(data)


def make_cache(db: FakeDb) -> FollowedUsersCache:
    """A cache whose transaction seam runs the claim body inline."""
    cache = FollowedUsersCache(cast(Any, db))

    async def run_transaction(body):
        return await body(FakeTransaction(db.store))

    cache._run_transaction = run_transaction  # type: ignore[method-assign]
    return cache


def now() -> datetime:
    return datetime.now(timezone.utc)


def put(db: FakeDb, user_did: str, **fields) -> None:
    from .firestore import user_doc_id

    doc = FollowedUsersCacheDocument(**fields)
    db.store["docs"][user_doc_id(user_did)] = doc.model_dump()


def stored(db: FakeDb, user_did: str) -> FollowedUsersCacheDocument:
    from .firestore import user_doc_id

    return FollowedUsersCacheDocument.model_validate(db.store["docs"][user_doc_id(user_did)])


class RecordingOrigin:
    """Stands in for the Bluesky walk."""

    def __init__(self, *results):
        self.results = list(results)
        self.calls: list[tuple[str, float | None]] = []

    async def __call__(self, user_did, limit, timeout_seconds=None):
        self.calls.append((user_did, timeout_seconds))
        result = self.results.pop(0) if len(self.results) > 1 else self.results[0]
        if isinstance(result, Exception):
            raise result
        return result


@pytest.fixture
def origin(monkeypatch):
    fetcher = RecordingOrigin(FollowsFetch(dids=["did:plc:a"], complete=True))
    monkeypatch.setattr(cache_module, "fetch_followed_user_dids", fetcher)
    return fetcher


@pytest.fixture
def records(monkeypatch):
    """Stands in for the follow-records walk, which carries rkeys."""
    fetcher = RecordingOrigin(
        FollowsFetch(dids=["did:plc:a"], complete=True, rkeys=["ra"])
    )
    monkeypatch.setattr(cache_module, "fetch_visible_follow_records", fetcher)
    return fetcher


@pytest.fixture
def precompute_user():
    """Run the test as a precompute_artifacts user's request."""
    token = cache_module._precompute_user.set(True)
    yield
    cache_module._precompute_user.reset(token)


class RecordingCollector:
    def __init__(self):
        self.records: list[tuple[str, float, dict]] = []

    def record(self, name, value, **attrs):
        self.records.append((name, value, attrs))

    def values(self, name: str) -> list[float]:
        return [v for n, v, _ in self.records if n == name]

    def labelled(self, name: str) -> dict[str, float]:
        """Values for *name* keyed by their ``state`` label."""
        return {a["state"]: v for n, v, a in self.records if n == name}


@pytest.fixture
def metrics(monkeypatch):
    collector = RecordingCollector()
    monkeypatch.setattr(cache_module, "get_metric_collector", lambda: collector)
    return collector


@pytest.fixture(autouse=True)
def _reset_sweep_clock():
    # The sweep is rate-limited per process; tests must not inherit each
    # other's last-sweep timestamp.
    cache_module.reset_sweep_clock()
    yield
    cache_module.reset_sweep_clock()


@pytest.fixture(autouse=True)
def _clear_process_cache():
    set_followed_users_cache(None)
    yield
    set_followed_users_cache(None)


USER = "did:plc:user1"


# ---------------------------------------------------------------------------
# Read path
# ---------------------------------------------------------------------------

class TestReadPath:
    @pytest.mark.asyncio
    async def test_fresh_complete_entry_is_served_without_touching_bluesky(self, origin):
        db = FakeDb()
        put(db, USER, follows=["did:plc:a", "did:plc:b"], complete=True, generated_at=now())
        cache = make_cache(db)

        assert await cache.get_followed_dids(USER) == ["did:plc:a", "did:plc:b"]
        assert origin.calls == []
        assert db.collections == [FOLLOWED_USERS_CACHE_COLLECTION]

    @pytest.mark.asyncio
    async def test_pending_adds_are_merged_in_read_order_without_duplicates(self, origin):
        db = FakeDb()
        put(
            db,
            USER,
            follows=["did:plc:a", "did:plc:b"],
            follow_rkeys=["ra", "rb"],
            pending_add_records=["rc:did:plc:c", "ra2:did:plc:a"],
            complete=True,
            generated_at=now(),
        )
        cache = make_cache(db)

        # A jetstream follow shows up immediately, before any refresh runs.
        assert await cache.get_followed_dids(USER) == [
            "did:plc:a",
            "did:plc:b",
            "did:plc:c",
        ]

    @pytest.mark.asyncio
    async def test_unfollow_is_dropped_on_the_next_read_without_a_refresh(self, origin):
        db = FakeDb()
        put(
            db,
            USER,
            follows=["did:plc:a", "did:plc:b"],
            follow_rkeys=["ra", "rb"],
            pending_add_records=["rc:did:plc:c"],
            pending_removes=["rb", "rc"],
            complete=True,
            generated_at=now(),
        )
        cache = make_cache(db)

        # Both a stored follow and one jetstream added since are dropped.
        assert await cache.get_followed_dids(USER) == ["did:plc:a"]
        await cache.drain()
        assert origin.calls == []

    @pytest.mark.asyncio
    async def test_refollow_after_unfollow_is_kept(self, origin):
        db = FakeDb()
        put(
            db,
            USER,
            follows=["did:plc:a"],
            follow_rkeys=["ra"],
            pending_removes=["ra"],
            pending_add_records=["ra2:did:plc:a"],
            complete=True,
            generated_at=now(),
        )
        cache = make_cache(db)

        assert await cache.get_followed_dids(USER) == ["did:plc:a"]

    @pytest.mark.asyncio
    async def test_stale_entry_is_served_immediately_and_refreshed_in_background(self, origin):
        db = FakeDb()
        old = now() - timedelta(seconds=cache_module.ttl_seconds() + 60)
        put(db, USER, follows=["did:plc:stale"], complete=True, generated_at=old)
        cache = make_cache(db)

        # The caller is never made to wait on the refresh.
        assert await cache.get_followed_dids(USER) == ["did:plc:stale"]
        await cache.drain()

        assert origin.calls == [(USER, cache_module.refresh_timeout_seconds())]
        assert stored(db, USER).follows == ["did:plc:a"]

    @pytest.mark.asyncio
    async def test_incomplete_entry_refreshes_however_young_it_is(self, origin):
        db = FakeDb()
        put(db, USER, follows=["did:plc:partial"], complete=False, generated_at=now())
        cache = make_cache(db)

        assert await cache.get_followed_dids(USER) == ["did:plc:partial"]
        await cache.drain()

        assert len(origin.calls) == 1
        assert stored(db, USER).complete is True

    @pytest.mark.asyncio
    async def test_unfollow_on_an_entry_without_rkeys_refreshes(self, origin):
        # A getFollows entry cannot map the rkey to a DID; only a walk can.
        db = FakeDb()
        put(
            db,
            USER,
            follows=["did:plc:x"],
            complete=True,
            generated_at=now(),
            pending_removes=["rx"],
        )
        cache = make_cache(db)

        assert await cache.get_followed_dids(USER) == ["did:plc:x"]
        await cache.drain()

        assert len(origin.calls) == 1
        assert stored(db, USER).pending_removes == []

    @pytest.mark.asyncio
    async def test_unknown_rkey_below_the_cap_refreshes(self, origin):
        db = FakeDb()
        put(
            db,
            USER,
            follows=["did:plc:x"],
            follow_rkeys=["rx"],
            complete=True,
            generated_at=now(),
            pending_removes=["unknown"],
        )
        cache = make_cache(db)

        await cache.get_followed_dids(USER)
        await cache.drain()

        assert len(origin.calls) == 1

    @pytest.mark.asyncio
    async def test_unknown_rkey_on_a_capped_list_is_a_follow_beyond_the_cap(self, origin):
        # Capped is the walk's own flag, not the list length: filtering out
        # follows getFollows hides can leave a capped list short of the cap.
        db = FakeDb()
        n = cache_module.MAX_FOLLOWED_USERS - 50
        put(
            db,
            USER,
            follows=[f"did:plc:f{i}" for i in range(n)],
            follow_rkeys=[f"r{i}" for i in range(n)],
            complete=True,
            capped=True,
            generated_at=now(),
            pending_removes=["beyond-the-cap"],
        )
        cache = make_cache(db)

        assert len(await cache.get_followed_dids(USER)) == n
        await cache.drain()

        assert origin.calls == []

    @pytest.mark.asyncio
    async def test_overfull_pending_deltas_force_a_refresh(self, origin):
        db = FakeDb()
        half = cache_module.MAX_PENDING_DELTAS // 2 + 1
        put(
            db,
            USER,
            follows=[],
            complete=True,
            generated_at=now(),
            pending_add_records=[f"r{i}:did:plc:p{i}" for i in range(half)],
            pending_removes=[f"r{i}" for i in range(half)],
        )
        cache = make_cache(db)

        await cache.get_followed_dids(USER)
        await cache.drain()

        assert len(origin.calls) == 1
        assert stored(db, USER).pending_add_records == []


class TestExplorePreviews:
    """Explore previews refresh a stale follow list daily, not every 6 hours."""

    @pytest.fixture(autouse=True)
    def explore_request(self):
        from .request_context import _request_shape

        token = _request_shape.set({"page": "first", "surface": "explore"})
        yield
        _request_shape.reset(token)

    @pytest.mark.asyncio
    async def test_stale_entry_younger_than_a_day_is_served_without_refreshing(
        self, origin, metrics
    ):
        db = FakeDb()
        old = now() - timedelta(seconds=cache_module.ttl_seconds() + 60)
        put(db, USER, follows=["did:plc:stale"], complete=True, generated_at=old)
        cache = make_cache(db)

        assert await cache.get_followed_dids(USER) == ["did:plc:stale"]
        await cache.drain()

        assert origin.calls == []
        assert [
            attrs["outcome"]
            for name, _value, attrs in metrics.records
            if name == "follows_cache.lookup_count"
        ] == ["explore_deferred"]

    @pytest.mark.asyncio
    async def test_entry_older_than_a_day_is_refreshed(self, origin):
        db = FakeDb()
        old = now() - timedelta(seconds=cache_module.explore_ttl_seconds() + 60)
        put(db, USER, follows=["did:plc:stale"], complete=True, generated_at=old)
        cache = make_cache(db)

        assert await cache.get_followed_dids(USER) == ["did:plc:stale"]
        await cache.drain()

        assert len(origin.calls) == 1

    @pytest.mark.asyncio
    async def test_incomplete_entry_is_still_refreshed(self, origin):
        db = FakeDb()
        put(db, USER, follows=["did:plc:partial"], complete=False, generated_at=now())
        cache = make_cache(db)

        await cache.get_followed_dids(USER)
        await cache.drain()

        assert len(origin.calls) == 1


class TestPrecomputeUsers:
    """The refresh job owns TTL refreshes for precompute_artifacts users."""

    @pytest.mark.asyncio
    async def test_stale_entry_is_served_without_a_request_path_refresh(
        self, origin, records, precompute_user, metrics
    ):
        db = FakeDb()
        old = now() - timedelta(seconds=cache_module.ttl_seconds() + 60)
        put(db, USER, follows=["did:plc:stale"], follow_rkeys=["rs"], complete=True,
            generated_at=old)
        cache = make_cache(db)

        assert await cache.get_followed_dids(USER) == ["did:plc:stale"]
        await cache.drain()

        assert origin.calls == [] and records.calls == []
        lookups = [a["outcome"] for n, _, a in metrics.records
                   if n == "follows_cache.lookup_count"]
        assert lookups == ["stale"]

    @pytest.mark.asyncio
    async def test_overdue_entry_falls_back_to_a_records_refresh(
        self, origin, records, precompute_user, metrics
    ):
        # The job looks dead; don't let the follow list freeze.
        db = FakeDb()
        old = now() - timedelta(seconds=cache_module.job_grace_seconds() + 60)
        put(db, USER, follows=["did:plc:old"], follow_rkeys=["ro"], complete=True,
            generated_at=old)
        cache = make_cache(db)

        await cache.get_followed_dids(USER)
        await cache.drain()

        assert origin.calls == []
        assert records.calls == [(USER, cache_module.refresh_timeout_seconds())]
        assert stored(db, USER).follow_rkeys == ["ra"]
        lookups = [a["outcome"] for n, _, a in metrics.records
                   if n == "follows_cache.lookup_count"]
        assert lookups == ["job_overdue"]

    @pytest.mark.asyncio
    async def test_unresolvable_unfollow_still_refreshes_from_the_request_path(
        self, origin, records, precompute_user
    ):
        db = FakeDb()
        put(db, USER, follows=["did:plc:x"], complete=True, generated_at=now(),
            pending_removes=["rx"])
        cache = make_cache(db)

        await cache.get_followed_dids(USER)
        await cache.drain()

        assert origin.calls == []
        assert len(records.calls) == 1
        assert stored(db, USER).follows == ["did:plc:a"]


    @pytest.mark.asyncio
    async def test_unresolvable_unfollow_on_an_incomplete_entry_is_not_left_to_the_job(
        self, origin, records, precompute_user, metrics
    ):
        # Incomplete alone waits for the job; an unfollow must not wait with it.
        db = FakeDb()
        put(db, USER, follows=["did:plc:x"], complete=False, generated_at=now(),
            pending_removes=["rx"])
        cache = make_cache(db)

        await cache.get_followed_dids(USER)
        await cache.drain()

        assert len(records.calls) == 1
        lookups = [a["outcome"] for n, _, a in metrics.records
                   if n == "follows_cache.lookup_count"]
        assert lookups == ["unresolved_remove"]

    @pytest.mark.asyncio
    async def test_refresh_stores_whether_the_walk_was_capped(
        self, origin, records, precompute_user
    ):
        records.results = [FollowsFetch(dids=["did:plc:a"], rkeys=["ra"], capped=True)]
        db = FakeDb()
        put(db, USER, follows=["did:plc:x"], complete=True, generated_at=now(),
            pending_removes=["rx"])
        cache = make_cache(db)

        await cache.get_followed_dids(USER)
        await cache.drain()

        assert stored(db, USER).capped is True


    @pytest.mark.asyncio
    async def test_a_gone_account_is_reported_as_such_not_as_a_failure(
        self, origin, records, precompute_user, metrics
    ):
        from .bsky import AccountGoneError

        records.results = [AccountGoneError("gone")]
        db = FakeDb()
        cache = make_cache(db)

        assert await cache.refresh("user1", USER, records=True) == "account_gone"
        outcomes = [a["outcome"] for n, _, a in metrics.records
                    if n == "follows_cache.refresh_count"]
        assert outcomes == ["account_gone"]


class TestRefreshReason:
    """What the refresh job re-walks."""

    def test_missing_entry(self):
        assert make_cache(FakeDb()).refresh_reason(None) == "missing"

    def test_fresh_entry_without_rkeys_needs_a_records_walk(self):
        entry = FollowedUsersCacheDocument(follows=["did:plc:a"], complete=True,
                                           generated_at=now())
        assert make_cache(FakeDb()).refresh_reason(entry) == "no_rkeys"

    def test_fresh_entry_with_rkeys_is_left_alone(self):
        entry = FollowedUsersCacheDocument(follows=["did:plc:a"], follow_rkeys=["ra"],
                                           complete=True, generated_at=now())
        assert make_cache(FakeDb()).refresh_reason(entry) is None

    def test_staleness_takes_precedence(self):
        old = now() - timedelta(seconds=cache_module.ttl_seconds() + 60)
        entry = FollowedUsersCacheDocument(follows=["did:plc:a"], complete=True,
                                           generated_at=old)
        assert make_cache(FakeDb()).refresh_reason(entry) == "stale"


class TestColdStart:
    @pytest.mark.asyncio
    async def test_missing_document_fetches_on_the_request_path_and_stores(self, origin):
        db = FakeDb()
        cache = make_cache(db)

        # No entry: behave exactly as the pre-cache code did, under the tight
        # request-path budget rather than the refresh budget.
        assert await cache.get_followed_dids(USER) == ["did:plc:a"]
        assert origin.calls == [(USER, None)]

        await cache.drain()
        entry = stored(db, USER)
        assert entry.follows == ["did:plc:a"]
        assert entry.complete is True
        assert entry.expires_at is not None

    @pytest.mark.asyncio
    async def test_partial_cold_fetch_is_stored_as_incomplete(self, origin):
        origin.results = [FollowsFetch(dids=["did:plc:a"], complete=False)]
        db = FakeDb()
        cache = make_cache(db)

        assert await cache.get_followed_dids(USER) == ["did:plc:a"]
        await cache.drain()

        # Serving it is fine; trusting it is not.
        assert stored(db, USER).complete is False

    @pytest.mark.asyncio
    async def test_lease_only_document_is_treated_as_a_miss(self, origin):
        # A refresh can stamp the lease onto a document that holds no follows
        # yet (TTL reaped it, or a refresh died before writing). Validating
        # that as an entry would serve an empty follow list — indistinguishable
        # from "follows nobody" — and silently drop the generator's allocation.
        db = FakeDb()
        db.store["docs"][cache_module.user_doc_id(USER)] = {
            "refresh_started_at": now(),
        }
        cache = make_cache(db)

        assert await cache.get_followed_dids(USER) == ["did:plc:a"]
        assert origin.calls == [(USER, None)]

    @pytest.mark.asyncio
    async def test_raises_when_nothing_cached_and_bluesky_fails(self, origin):
        origin.results = [FollowedUsersLookupError("boom")]
        db = FakeDb()
        cache = make_cache(db)

        with pytest.raises(FollowedUsersLookupError):
            await cache.get_followed_dids(USER)

    @pytest.mark.asyncio
    async def test_firestore_read_failure_degrades_to_a_live_fetch(self, origin):
        db = FakeDb()
        db.store["read_error"] = True
        cache = make_cache(db)

        # A cache that is down must not break feed serving.
        assert await cache.get_followed_dids(USER) == ["did:plc:a"]


# ---------------------------------------------------------------------------
# Refresh
# ---------------------------------------------------------------------------

class TestRefresh:
    @pytest.mark.asyncio
    async def test_partial_refresh_never_shrinks_a_complete_entry(self, origin):
        origin.results = [FollowsFetch(dids=["did:plc:a"], complete=False)]
        db = FakeDb()
        old = now() - timedelta(seconds=cache_module.ttl_seconds() + 60)
        full = [f"did:plc:f{i}" for i in range(50)]
        put(db, USER, follows=full, complete=True, generated_at=old)
        cache = make_cache(db)

        await cache.get_followed_dids(USER)
        await cache.drain()

        entry = stored(db, USER)
        assert entry.follows == full
        assert entry.complete is True

    @pytest.mark.asyncio
    async def test_partial_refresh_replaces_an_incomplete_entry(self, origin):
        origin.results = [FollowsFetch(dids=["did:plc:a", "did:plc:b"], complete=False)]
        db = FakeDb()
        put(db, USER, follows=["did:plc:old"], complete=False, generated_at=now())
        cache = make_cache(db)

        await cache.get_followed_dids(USER)
        await cache.drain()

        assert stored(db, USER).follows == ["did:plc:a", "did:plc:b"]

    @pytest.mark.asyncio
    async def test_failed_refresh_clears_the_lease_and_stamps_the_cooldown(self, origin):
        origin.results = [FollowedUsersLookupError("boom")]
        db = FakeDb()
        old = now() - timedelta(seconds=cache_module.ttl_seconds() + 60)
        put(db, USER, follows=["did:plc:x"], complete=True, generated_at=old)
        cache = make_cache(db)

        await cache.get_followed_dids(USER)
        await cache.drain()

        entry = stored(db, USER)
        # The lease is for excluding concurrent refreshes, not a penalty box:
        # the next request must be free to retry at once.
        assert entry.refresh_started_at is None
        assert entry.refresh_failed_at is not None
        assert entry.follows == ["did:plc:x"]

    @pytest.mark.asyncio
    async def test_recent_failure_suppresses_another_refresh(self, origin):
        db = FakeDb()
        old = now() - timedelta(seconds=cache_module.ttl_seconds() + 60)
        put(
            db,
            USER,
            follows=["did:plc:x"],
            complete=True,
            generated_at=old,
            refresh_failed_at=now(),
        )
        cache = make_cache(db)

        assert await cache.get_followed_dids(USER) == ["did:plc:x"]
        await cache.drain()

        assert origin.calls == []

    @pytest.mark.asyncio
    async def test_expired_cooldown_allows_a_retry(self, origin):
        db = FakeDb()
        old = now() - timedelta(seconds=cache_module.ttl_seconds() + 60)
        put(
            db,
            USER,
            follows=["did:plc:x"],
            complete=True,
            generated_at=old,
            refresh_failed_at=now()
            - timedelta(seconds=cache_module.retry_cooldown_seconds() + 5),
        )
        cache = make_cache(db)

        await cache.get_followed_dids(USER)
        await cache.drain()

        assert len(origin.calls) == 1


class TestLease:
    @pytest.mark.asyncio
    async def test_unexpired_lease_from_another_instance_blocks_the_claim(self, origin):
        db = FakeDb()
        old = now() - timedelta(seconds=cache_module.ttl_seconds() + 60)
        put(
            db,
            USER,
            follows=["did:plc:x"],
            complete=True,
            generated_at=old,
            refresh_started_at=now(),
        )
        cache = make_cache(db)

        await cache.get_followed_dids(USER)
        await cache.drain()

        assert origin.calls == []

    @pytest.mark.asyncio
    async def test_expired_lease_is_reclaimed(self, origin):
        db = FakeDb()
        old = now() - timedelta(seconds=cache_module.ttl_seconds() + 60)
        put(
            db,
            USER,
            follows=["did:plc:x"],
            complete=True,
            generated_at=old,
            refresh_started_at=now() - timedelta(seconds=cache_module.lease_seconds() + 5),
        )
        cache = make_cache(db)

        await cache.get_followed_dids(USER)
        await cache.drain()

        assert len(origin.calls) == 1

    @pytest.mark.asyncio
    async def test_entry_refreshed_by_another_instance_is_not_refreshed_again(self, origin):
        db = FakeDb()
        old = now() - timedelta(seconds=cache_module.ttl_seconds() + 60)
        put(db, USER, follows=["did:plc:x"], complete=True, generated_at=old)
        cache = make_cache(db)

        async def refreshed_meanwhile(body):
            put(db, USER, follows=["did:plc:new"], complete=True, generated_at=now())
            return await body(FakeTransaction(db.store))

        cache._run_transaction = refreshed_meanwhile  # type: ignore[method-assign]

        await cache.get_followed_dids(USER)
        await cache.drain()

        assert origin.calls == []


# ---------------------------------------------------------------------------
# Module-level accessor used by the candidate generators
# ---------------------------------------------------------------------------

class TestGetFollowedDidsCached:
    @pytest.mark.asyncio
    async def test_falls_back_to_a_direct_fetch_when_no_cache_is_installed(self, origin):
        # Unit tests and scripts run without a Firestore client.
        assert await get_followed_dids_cached(USER) == ["did:plc:a"]
        assert origin.calls == [(USER, None)]

    @pytest.mark.asyncio
    async def test_uses_the_installed_cache(self, origin):
        db = FakeDb()
        put(db, USER, follows=["did:plc:cached"], complete=True, generated_at=now())
        set_followed_users_cache(make_cache(db))

        assert await get_followed_dids_cached(USER) == ["did:plc:cached"]
        assert origin.calls == []

    @pytest.mark.asyncio
    async def test_both_generators_in_one_request_share_a_single_lookup(self, origin):
        db = FakeDb()
        put(db, USER, follows=["did:plc:cached"], complete=True, generated_at=now())
        set_followed_users_cache(make_cache(db))

        async with request_cache_scope():
            first = await get_followed_dids_cached(USER)
            second = await get_followed_dids_cached(USER)

        assert first == second == ["did:plc:cached"]
        # followed_users and network_likes must not each pay for a read.
        from .firestore import user_doc_id

        assert db.store["refs"][user_doc_id(USER)].read_count == 1


# ---------------------------------------------------------------------------
# Telemetry
# ---------------------------------------------------------------------------

class TestTelemetry:
    @pytest.mark.asyncio
    async def test_age_is_recorded_on_a_fresh_hit_too(self, origin, metrics):
        # Recording age only when an entry is already stale makes the series
        # structurally alarming: it would contain nothing but overdue entries,
        # so the freshness of a healthy population is invisible.
        db = FakeDb()
        put(
            db,
            USER,
            follows=["did:plc:a"],
            complete=True,
            generated_at=now() - timedelta(seconds=60),
        )
        cache = make_cache(db)

        await cache.get_followed_dids(USER)

        ages = metrics.values("follows_cache.age_seconds")
        assert len(ages) == 1
        assert 55 <= ages[0] <= 120

    @pytest.mark.asyncio
    async def test_refresh_records_how_much_the_follow_set_moved(self, origin, metrics):
        # Churn per refresh is the only signal that distinguishes a cache that
        # is confidently complete-but-wrong (jetstream deltas going missing)
        # from one that is genuinely tracking Bluesky.
        origin.results = [
            FollowsFetch(dids=["did:plc:keep", "did:plc:added"], complete=True)
        ]
        db = FakeDb()
        old = now() - timedelta(seconds=cache_module.ttl_seconds() + 60)
        put(db, USER, follows=["did:plc:keep", "did:plc:gone"], complete=True, generated_at=old)
        cache = make_cache(db)

        await cache.get_followed_dids(USER)
        await cache.drain()

        assert metrics.values("follows_cache.refresh_added") == [1]
        assert metrics.values("follows_cache.refresh_removed") == [1]
        drift = [a for n, _, a in metrics.records if n == "follows_cache.refresh_added"]
        assert drift == [{"age_band": "6h_24h"}]

    @pytest.mark.asyncio
    async def test_steady_state_refresh_reports_no_churn(self, origin, metrics):
        origin.results = [FollowsFetch(dids=["did:plc:a"], complete=True)]
        db = FakeDb()
        old = now() - timedelta(seconds=cache_module.ttl_seconds() + 60)
        put(db, USER, follows=["did:plc:a"], complete=True, generated_at=old)
        cache = make_cache(db)

        await cache.get_followed_dids(USER)
        await cache.drain()

        assert metrics.values("follows_cache.refresh_added") == [0]
        assert metrics.values("follows_cache.refresh_removed") == [0]

    @pytest.mark.asyncio
    async def test_population_sweep_counts_users_by_health(self, origin, metrics):
        # Lookup metrics are request-weighted, so one heavy user stuck
        # incomplete looks like many users briefly incomplete. This is the
        # per-user view.
        db = FakeDb()
        old = now() - timedelta(seconds=cache_module.ttl_seconds() + 60)
        put(db, "did:plc:healthy1", follows=["a"], complete=True, generated_at=now())
        put(db, "did:plc:healthy2", follows=["a"], complete=True, generated_at=now())
        put(db, "did:plc:broken", follows=["a"], complete=False, generated_at=now())
        put(db, "did:plc:overdue", follows=["a"], complete=True, generated_at=old)
        cache = make_cache(db)

        await cache.get_followed_dids("did:plc:healthy1")
        await cache.drain()

        assert metrics.labelled("follows_cache.users_rate") == {
            "total": 4,
            "incomplete": 1,
            "stale": 1,
        }

    @pytest.mark.asyncio
    async def test_sweep_is_deferred_not_awaited_by_the_caller(self, origin, metrics):
        db = FakeDb()
        put(db, USER, follows=["did:plc:a"], complete=True, generated_at=now())
        cache = make_cache(db)

        await cache.get_followed_dids(USER)

        # Nothing counted yet: the sweep must run after the response, not
        # inside the request that triggered it.
        assert metrics.labelled("follows_cache.users_rate") == {}
        await cache.drain()
        assert metrics.labelled("follows_cache.users_rate") != {}

    @pytest.mark.asyncio
    async def test_sweep_is_rate_limited_across_lookups(self, origin, metrics):
        db = FakeDb()
        put(db, USER, follows=["did:plc:a"], complete=True, generated_at=now())
        cache = make_cache(db)

        for _ in range(5):
            await cache.get_followed_dids(USER)
            await cache.drain()

        # One aggregation pass per interval, not one per feed request.
        assert metrics.values("follows_cache.users_rate").count(1.0) <= 3
        assert len([v for n, v, a in metrics.records
                    if n == "follows_cache.users_rate" and a["state"] == "total"]) == 1

    @pytest.mark.asyncio
    async def test_sweep_failure_never_breaks_a_lookup(self, origin, metrics):
        db = FakeDb()
        put(db, USER, follows=["did:plc:a"], complete=True, generated_at=now())
        cache = make_cache(db)

        async def boom():
            raise RuntimeError("aggregation unavailable")

        monkey = FakeCollection(db.store)
        monkey.count = lambda: SimpleNamespace(get=boom)  # type: ignore[assignment]
        db.collection = lambda name: monkey  # type: ignore[assignment]

        assert await cache.get_followed_dids(USER) == ["did:plc:a"]
        await cache.drain()


@pytest.mark.parametrize(
    ("age_seconds", "band"),
    [
        (None, "unknown"),
        (0, "under_6h"),
        (6 * 3600 - 1, "under_6h"),
        (6 * 3600, "6h_24h"),
        (86_400 - 1, "6h_24h"),
        (86_400, "1d_7d"),
        (7 * 86_400, "over_7d"),
    ],
)
def test_drift_age_band_edges_are_the_ttls(age_seconds, band):
    assert cache_module.drift_age_band(age_seconds) == band
