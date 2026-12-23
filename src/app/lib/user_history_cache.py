"""Shared cached user-history features for recommendation models.

The two-tower user side and heavy ranker consume the same recent-like
history.  This module assembles that history once, stores it in Firestore in
the background for reuse across API instances, and uses the existing request
cache to collapse duplicate work inside a feed render.

Normal and Explore requests share the stored history, fetch/write paths, and
refresh leases. The request policy only selects freshness and serving ages.
Firestore retention is independent of those per-policy ages.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import math
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable, Generator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Literal

from elastic_transport import ConnectionTimeout
from google.cloud.firestore import (  # type: ignore[import-untyped]
    AsyncClient,
    async_transactional,
)
from pydantic import BaseModel, Field, ValidationError, field_validator

from .elasticsearch import (
    DEFAULT_LIKED_POSTS_LIMIT,
    fetch_post_embeddings_and_metadata,
    fetch_recent_liked_post_uris_and_times,
)
from .embeddings import (
    MINILM_L12_EMBEDDING_DIM,
    MINILM_L12_EMBEDDING_KEY,
    decode_float32_b64,
    encode_float32_b64,
)
from .followed_users_cache import is_precompute_user
from .metrics import get_metric_collector
from .release import api_release_sha
from .request_cache import get_request_cache
from .request_context import get_traffic
from .telemetry import timed

logger = logging.getLogger(__name__)

USER_HISTORY_CACHE_COLLECTION = "user_history_cache"
USER_HISTORY_CACHE_VERSION = 2
# Model inputs use the most recent usable entries from the larger raw history.
USER_HISTORY_MODEL_LIMIT = 64
# Cache reads are an optimization inside model calls whose total budgets are
# only a few seconds. Bound the entire Firestore operation (including SDK
# retries) so a slow read fails open with enough time left for
# Elasticsearch/model work. Background operations get a larger budget so
# normal Firestore tail latency does not turn successful work into a cache miss,
# while still preventing a stuck SDK call from delaying shutdown indefinitely.
USER_HISTORY_CACHE_READ_TIMEOUT_SECONDS = 0.5
USER_HISTORY_CACHE_BACKGROUND_TIMEOUT_SECONDS = 5.0
# One shared budget for recent likes plus both hydration searches. Together
# with the cache-read bound, this leaves roughly 500ms for inference
# inside the default 2.5-second ranker budget (generators have 4 seconds).
# Background refreshes use the larger background-operation budget above.
USER_HISTORY_ES_FETCH_TIMEOUT_SECONDS = 2.0

# This cache policy is intentionally fixed in code so every API revision uses
# one consistent set of freshness and retry guarantees across environments.
# Normal feeds serve history without refreshing through 10 minutes, then
# serve it stale while refreshing in the background until 30 minutes.
USER_HISTORY_NORMAL_REFRESH_SEC = 600

# Normal feeds rebuild history after this age, even when Firestore retains it
# longer for Explore previews. Must be at least USER_HISTORY_NORMAL_REFRESH_SEC.
USER_HISTORY_NORMAL_MAX_SERVING_AGE_SEC = 1800

# Users the jetstream ingester tracks (precompute_artifacts) get their cached
# history marked stale (``invalidated_at``) when they like or unlike a post,
# once that like is searchable. Their history is therefore current until it is
# marked, and is kept much longer: served without a refresh for 6 hours unless
# marked, and served stale while refreshing until 24 hours. The time bounds
# only matter if a mark is lost (an ingester outage, a user tracked within the
# last hour).
USER_HISTORY_TRACKED_REFRESH_SEC = 6 * 60 * 60
USER_HISTORY_TRACKED_MAX_SERVING_AGE_SEC = 24 * 60 * 60

# Explore previews tolerate older history, but fetch it before rendering on a
# cache miss. From the refresh threshold until the serving limit, previews
# use cached history while a background refresh runs.
USER_HISTORY_EXPLORE_REFRESH_SEC = 14 * 24 * 60 * 60
USER_HISTORY_EXPLORE_MAX_SERVING_AGE_SEC = 30 * 24 * 60 * 60

# Shared Firestore retention, regardless of which request policy fetched the
# history. Serving an entry never extends its stored expiration.
USER_HISTORY_CACHE_RETENTION_SEC = 30 * 24 * 60 * 60

# How long one instance may hold a stale-refresh lease before another retries.
USER_HISTORY_CACHE_LEASE_SEC = 30

# Budget for rebuilding stale history from Elasticsearch in the background.
USER_HISTORY_REFRESH_TIMEOUT_SEC = 10

# Quiet period after a failed refresh, preventing a retry on every request.
USER_HISTORY_CACHE_RETRY_COOLDOWN_SEC = 60

UserHistoryPolicy = Literal["normal", "explore", "tracked"]
_user_history_policy: ContextVar[UserHistoryPolicy] = ContextVar(
    "ge_user_history_policy", default="normal"
)


def get_user_history_policy() -> UserHistoryPolicy:
    """Return the current request's cache policy; ordinary feeds use normal."""
    return _user_history_policy.get()


@contextmanager
def user_history_policy_scope(policy: UserHistoryPolicy) -> Generator[None]:
    """Select cache ages for this request and its background refresh tasks."""
    token = _user_history_policy.set(policy)
    try:
        yield
    finally:
        _user_history_policy.reset(token)


def _effective_policy() -> UserHistoryPolicy:
    """The request's policy, upgraded to ``tracked`` for ingester-tracked users.

    Only normal feed loads are upgraded; Explore previews keep their own,
    longer policy.
    """
    policy = get_user_history_policy()
    if policy == "normal" and is_precompute_user():
        return "tracked"
    return policy


def _history_is_fresh_for_policy(
    age_seconds: float, policy: UserHistoryPolicy, *, invalidated: bool = False
) -> bool:
    """Whether this policy can serve history without scheduling a refresh."""
    if policy == "explore":
        return age_seconds < USER_HISTORY_EXPLORE_REFRESH_SEC
    if policy == "tracked":
        return not invalidated and age_seconds <= USER_HISTORY_TRACKED_REFRESH_SEC
    return age_seconds <= USER_HISTORY_NORMAL_REFRESH_SEC


def _max_serving_age_for_policy(policy: UserHistoryPolicy) -> float:
    if policy == "explore":
        return USER_HISTORY_EXPLORE_MAX_SERVING_AGE_SEC
    if policy == "tracked":
        return USER_HISTORY_TRACKED_MAX_SERVING_AGE_SEC
    return USER_HISTORY_NORMAL_MAX_SERVING_AGE_SEC


@dataclass(frozen=True)
class UserHistoryItem:
    """One recent like and its optional hydrated post features."""

    at_uri: str
    liked_at: str
    embedding: list[float] | None
    author_did: str = ""
    like_count: int = 0


@dataclass(frozen=True)
class UserHistory:
    """Ordered usable likes, with the fetched count retained before filtering."""

    items: list[UserHistoryItem]
    # Preserve diagnostics without retaining posts excluded from model inputs.
    raw_like_count: int
    # When the Elasticsearch fetch that produced this history started. Stored
    # as the cache entry's fetched_at, so a staleness mark written while the
    # fetch was running still counts against it. None for histories built
    # elsewhere; the write time is used then.
    fetched_at: datetime | None = field(default=None, compare=False)

    @property
    def liked_uris(self) -> list[str]:
        return [item.at_uri for item in self.items]

    @property
    def items_with_embeddings(self) -> list[UserHistoryItem]:
        """Return the newest usable model inputs."""
        return [item for item in self.items if item.embedding is not None]


@dataclass(frozen=True)
class _UserHistoryFetchResult:
    """Fetched history and whether every hydration search succeeded.

    Missing documents or embeddings do not make a successful search incomplete.
    Only complete results may replace the shared cached history.
    Partial results retain their failure so required readers can propagate its
    original type even after another caller has used the available history.
    """

    history: UserHistory
    complete: bool
    error: Exception | None = None


@dataclass(frozen=True)
class UserHistoryCacheEntry:
    """A valid cached history and when its source data was fetched."""

    history: UserHistory
    fetched_at: datetime
    # Set by the jetstream ingester when the user liked or unliked a post.
    invalidated_at: datetime | None = None

    @property
    def invalidated(self) -> bool:
        """Whether a like or unlike landed after this history was fetched."""
        return self.invalidated_at is not None and _as_utc(self.invalidated_at) > _as_utc(
            self.fetched_at
        )

    def age_seconds(self, *, now: datetime | None = None) -> float:
        current = now or datetime.now(UTC)
        return max(0.0, (current - _as_utc(self.fetched_at)).total_seconds())


class _CachedUserHistoryItem(BaseModel):
    at_uri: str = Field(min_length=1)
    liked_at: str = Field(min_length=1)
    embedding_b64: str | None
    author_did: str
    like_count: int = Field(ge=0)

    @field_validator("liked_at")
    @classmethod
    def validate_liked_at(cls, value: str) -> str:
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError("liked_at must be an ISO-8601 datetime") from exc
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            raise ValueError("liked_at must include a timezone")
        return value


class _CachedUserHistoryDocument(BaseModel):
    schema_version: int
    user_did: str
    history_limit: int
    fetch_limit: int
    raw_like_count: int = Field(ge=0)
    embedding_key: str
    fetched_at: datetime
    expires_at: datetime
    refresh_started_at: datetime | None = None
    refresh_failed_at: datetime | None = None
    # Written only by the jetstream ingester (never by store()), see
    # USER_HISTORY_TRACKED_REFRESH_SEC.
    invalidated_at: datetime | None = None
    api_release_sha: str | None = None
    items: list[_CachedUserHistoryItem] = Field(max_length=USER_HISTORY_MODEL_LIMIT)


class UserHistoryCache(ABC):
    """Cache backend and background-work owner shared by both feed policies."""

    def __init__(self) -> None:
        # Keep task and pending-value state on the installed cache instance so
        # its lifecycle can be managed like the other application caches.
        self._tasks: dict[str, asyncio.Task[None]] = {}
        self._pending_histories: dict[str, UserHistory] = {}

    @abstractmethod
    async def retrieve(self, user_did: str) -> UserHistoryCacheEntry | None:
        """Return a valid cached entry or ``None`` on a hard cache miss."""
        ...

    @abstractmethod
    async def store(self, user_did: str, history: UserHistory) -> None:
        """Store a history using the cache's fixed retention window."""
        ...

    async def claim_refresh(
        self, user_did: str, *, policy: UserHistoryPolicy = "normal"
    ) -> bool:
        """Claim a shared stale-refresh lease using the requesting policy's freshness.

        Non-Firestore test and alternate backends may rely on the process-local
        task guard and permit the claim by default.
        """
        return True

    async def release_refresh(self, user_did: str, *, failed: bool) -> None:
        """Release a stale-refresh lease, recording a failure when requested."""
        return None

    async def drain(self) -> None:
        """Await in-flight writes and stale refreshes during shutdown/tests."""
        if self._tasks:
            await asyncio.gather(*list(self._tasks.values()), return_exceptions=True)


def _user_history_cache_key(user_did: str) -> str:
    """Return a deterministic Firestore-safe document ID for a user DID."""
    return hashlib.sha256(user_did.encode()).hexdigest()


def _as_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _age_seconds(value: datetime | None, now: datetime) -> float | None:
    if value is None:
        return None
    return (now - _as_utc(value)).total_seconds()


def _decode_cached_embedding(value: str) -> list[float]:
    embedding = decode_float32_b64(value)
    if len(embedding) != MINILM_L12_EMBEDDING_DIM:
        raise ValueError(f"cached embedding must contain {MINILM_L12_EMBEDDING_DIM} floats")
    if not all(math.isfinite(component) for component in embedding):
        raise ValueError("cached embedding must contain only finite floats")
    return embedding


def _decode_cache_entry(
    data: dict, user_did: str, *, now: datetime
) -> UserHistoryCacheEntry | None:
    # A background refresh can claim a lease after the stored history disappears.
    if "items" not in data and "refresh_started_at" in data:
        return None
    # Other schema versions may lack required fields; treat them as cache misses.
    if data.get("schema_version") != USER_HISTORY_CACHE_VERSION:
        return None
    document = _CachedUserHistoryDocument.model_validate(data)
    fetched_at = _as_utc(document.fetched_at)
    expires_at = _as_utc(document.expires_at)
    if (
        document.user_did != user_did
        or document.history_limit != USER_HISTORY_MODEL_LIMIT
        or document.fetch_limit != DEFAULT_LIKED_POSTS_LIMIT
        or document.embedding_key != MINILM_L12_EMBEDDING_KEY
        or expires_at <= fetched_at
        or now >= expires_at
    ):
        return None

    items = [
        UserHistoryItem(
            at_uri=item.at_uri,
            liked_at=item.liked_at,
            embedding=(
                _decode_cached_embedding(item.embedding_b64)
                if item.embedding_b64 is not None
                else None
            ),
            author_did=item.author_did,
            like_count=item.like_count,
        )
        for item in document.items
    ]
    return UserHistoryCacheEntry(
        history=UserHistory(
            items=items, raw_like_count=document.raw_like_count, fetched_at=fetched_at
        ),
        fetched_at=fetched_at,
        invalidated_at=document.invalidated_at,
    )


class FirestoreUserHistoryCache(UserHistoryCache):
    """Firestore-backed cache shared by all API instances."""

    def __init__(self, db: AsyncClient) -> None:
        super().__init__()
        self._db = db

    def _document(self, user_did: str):
        return self._db.collection(USER_HISTORY_CACHE_COLLECTION).document(
            _user_history_cache_key(user_did)
        )

    async def retrieve(self, user_did: str) -> UserHistoryCacheEntry | None:
        snapshot = await self._document(user_did).get()
        if not snapshot.exists:
            return None
        data = snapshot.to_dict()
        if data is None:
            return None

        try:
            return _decode_cache_entry(data, user_did, now=datetime.now(UTC))
        except (ValidationError, TypeError, ValueError):
            logger.warning("Invalid user-history cache document", exc_info=True)
            return None

    async def store(self, user_did: str, history: UserHistory) -> None:
        fetched_at = history.fetched_at or datetime.now(UTC)
        document = _CachedUserHistoryDocument(
            schema_version=USER_HISTORY_CACHE_VERSION,
            user_did=user_did,
            history_limit=USER_HISTORY_MODEL_LIMIT,
            fetch_limit=DEFAULT_LIKED_POSTS_LIMIT,
            raw_like_count=history.raw_like_count,
            embedding_key=MINILM_L12_EMBEDDING_KEY,
            fetched_at=fetched_at,
            expires_at=fetched_at + timedelta(seconds=USER_HISTORY_CACHE_RETENTION_SEC),
            refresh_started_at=None,
            refresh_failed_at=None,
            api_release_sha=api_release_sha(),
            items=[
                _CachedUserHistoryItem(
                    at_uri=item.at_uri,
                    liked_at=item.liked_at,
                    embedding_b64=(
                        encode_float32_b64(item.embedding) if item.embedding is not None else None
                    ),
                    author_did=item.author_did,
                    like_count=item.like_count,
                )
                for item in history.items_with_embeddings
            ],
        )
        # Merge so a staleness mark the ingester wrote while this history was
        # being fetched survives the write (invalidated_at is never written
        # here); it is later than fetched_at, so the entry stays stale. Arrays
        # such as items are replaced wholesale by a merge.
        await self._document(user_did).set(
            document.model_dump(exclude={"invalidated_at"}), merge=True
        )

    async def claim_refresh(
        self, user_did: str, *, policy: UserHistoryPolicy = "normal"
    ) -> bool:
        """Claim one refresh unless its policy is already satisfied or leased."""
        ref = self._document(user_did)
        lease_seconds = USER_HISTORY_CACHE_LEASE_SEC
        cooldown_seconds = USER_HISTORY_CACHE_RETRY_COOLDOWN_SEC

        async def claim(transaction) -> bool:
            now = datetime.now(UTC)
            snapshot = await ref.get(transaction=transaction)
            data = snapshot.to_dict() if snapshot.exists else None
            entry = None
            if data is not None:
                # Lease-only and damaged history documents still participate
                # in cross-instance coalescing and failure cooldowns.
                for field, duration in (
                    ("refresh_started_at", lease_seconds),
                    ("refresh_failed_at", cooldown_seconds),
                ):
                    timestamp = data.get(field)
                    if isinstance(timestamp, datetime):
                        elapsed_seconds = _age_seconds(timestamp, now)
                        if elapsed_seconds is not None and elapsed_seconds < duration:
                            return False
                try:
                    entry = _decode_cache_entry(data, user_did, now=now)
                except (ValidationError, TypeError, ValueError):
                    entry = None
                if entry is not None and _history_is_fresh_for_policy(
                    entry.age_seconds(now=now), policy, invalidated=entry.invalidated
                ):
                    # Only a fully readable, unexpired history can satisfy the
                    # request. Old retention policies and corrupt embeddings
                    # must not suppress a needed refresh for days.
                    return False
            update: dict = {"refresh_started_at": now}
            if entry is None:
                # Replace unusable histories with a lease-only record. In
                # particular, an expired legacy TTL must not delete the lease
                # while its replacement history is being fetched.
                update["expires_at"] = now + timedelta(seconds=USER_HISTORY_CACHE_RETENTION_SEC)
            transaction.set(ref, update, merge=entry is not None)
            return True

        return await self._run_transaction(claim)

    async def _run_transaction(self, body: Callable[..., Awaitable[bool]]) -> bool:
        """Run a lease operation transactionally; kept as a test seam."""
        return await async_transactional(body)(self._db.transaction())

    async def release_refresh(self, user_did: str, *, failed: bool) -> None:
        update: dict = {"refresh_started_at": None}
        if failed:
            update["refresh_failed_at"] = datetime.now(UTC)
        await self._document(user_did).set(update, merge=True)


_user_history_cache: UserHistoryCache | None = None


def set_user_history_cache(cache: UserHistoryCache | None) -> None:
    """Install the process-wide shared cache backend."""
    global _user_history_cache
    _user_history_cache = cache


def get_user_history_cache() -> UserHistoryCache | None:
    return _user_history_cache


def _pending_user_history(
    cache: UserHistoryCache,
    user_did: str,
) -> UserHistory | None:
    return cache._pending_histories.get(user_did)


def _record_cache_count(
    metric: str, outcome: str, *, policy: UserHistoryPolicy | None = None
) -> None:
    collector = get_metric_collector()
    if collector is not None:
        labels = {"outcome": outcome}
        if metric in ("user_history.cache.lookup_count", "user_history.cache.refresh_count"):
            labels["policy"] = policy or get_user_history_policy()
        collector.record(metric, 1, **labels)


def _record_cache_age(age_seconds: float) -> None:
    collector = get_metric_collector()
    if collector is not None:
        collector.record("user_history.cache.age_seconds", age_seconds)


async def _store_user_history(
    cache: UserHistoryCache,
    user_did: str,
    history: UserHistory,
) -> bool:
    try:
        async with timed(
            logger,
            "user_history.cache.write.duration_ms",
            record_metric=True,
        ):
            async with asyncio.timeout(USER_HISTORY_CACHE_BACKGROUND_TIMEOUT_SECONDS):
                await cache.store(user_did, history)
    except Exception:
        _record_cache_count("user_history.cache.write_count", "error")
        logger.warning(
            "User-history cache background write failed; continuing with fresh data",
            exc_info=True,
        )
        return False
    else:
        _record_cache_count("user_history.cache.write_count", "success")
        return True


async def _write_user_history(
    cache: UserHistoryCache,
    user_did: str,
    history: UserHistory,
) -> None:
    await _store_user_history(cache, user_did, history)


def _register_user_history_task(
    cache: UserHistoryCache,
    user_did: str,
    task: asyncio.Task[None],
    *,
    clears_pending: bool,
) -> None:
    cache._tasks[user_did] = task

    def _finished(completed: asyncio.Task[None]) -> None:
        if cache._tasks.get(user_did) is completed:
            cache._tasks.pop(user_did, None)
            if clears_pending:
                cache._pending_histories.pop(user_did, None)
        # Retrieve any unexpected exception so the event loop does not emit a
        # "Task exception was never retrieved" warning. Background cache
        # failures are normally contained by their task body.
        if not completed.cancelled():
            completed.exception()

    task.add_done_callback(_finished)


def _schedule_user_history_write(
    cache: UserHistoryCache,
    user_did: str,
    history: UserHistory,
) -> None:
    """Start one managed background write per cache/user pair.

    The pending value is also available to later requests in this process, so
    they do not repeat Elasticsearch work while Firestore persistence is still
    in flight.
    """
    if user_did in cache._tasks:
        return

    cache._pending_histories[user_did] = history
    task = asyncio.create_task(_write_user_history(cache, user_did, history))
    _register_user_history_task(cache, user_did, task, clears_pending=True)


async def _release_user_history_refresh(
    cache: UserHistoryCache,
    user_did: str,
) -> None:
    try:
        async with asyncio.timeout(USER_HISTORY_CACHE_BACKGROUND_TIMEOUT_SECONDS):
            await cache.release_refresh(user_did, failed=True)
    except Exception:
        # A lease is self-expiring, so failure here only delays the next retry.
        logger.warning(
            "Failed to release user-history refresh lease for %s",
            user_did,
            exc_info=True,
        )


async def _refresh_user_history(
    cache: UserHistoryCache,
    es,
    user_did: str,
    *,
    policy: UserHistoryPolicy,
) -> None:
    """Refresh stale history for either policy after claiming the shared lease."""
    claimed = False
    outcome = "error"
    try:
        async with asyncio.timeout(USER_HISTORY_REFRESH_TIMEOUT_SEC):
            claimed = await cache.claim_refresh(user_did, policy=policy)
            if not claimed:
                outcome = "skipped"
                return
            result = await _fetch_user_history_from_es(
                es,
                user_did,
                timeout_seconds=USER_HISTORY_CACHE_BACKGROUND_TIMEOUT_SECONDS,
            )

        if not result.complete:
            # Keep the existing history and apply the same retry cooldown as
            # a failed refresh rather than persisting a degraded replacement.
            outcome = "partial"
            return
        if await _store_user_history(cache, user_did, result.history):
            outcome = "success"
            return
        outcome = "write_error"
    except TimeoutError:
        outcome = "timeout"
        logger.warning("User-history refresh timed out for %s", user_did)
    except Exception:
        logger.warning(
            "User-history refresh failed for %s; continuing with stale data",
            user_did,
            exc_info=True,
        )
    finally:
        if claimed and outcome != "success":
            await _release_user_history_refresh(cache, user_did)
        _record_cache_count("user_history.cache.refresh_count", outcome, policy=policy)


def _schedule_user_history_refresh(
    cache: UserHistoryCache, es, user_did: str, *, policy: UserHistoryPolicy
) -> None:
    """Start one background refresh per cache/user pair, shared across policies."""
    if user_did in cache._tasks:
        return
    task = asyncio.create_task(
        _refresh_user_history(cache, es, user_did, policy=policy)
    )
    _register_user_history_task(cache, user_did, task, clears_pending=False)


async def _fetch_user_history_from_es(
    es,
    user_did: str,
    *,
    timeout_seconds: float,
) -> _UserHistoryFetchResult:
    started_at = datetime.now(UTC)
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_seconds
    async with asyncio.timeout_at(deadline):
        liked_uris, liked_at_times = await fetch_recent_liked_post_uris_and_times(
            es,
            user_did,
            limit=DEFAULT_LIKED_POSTS_LIMIT,
        )

    hydrated_by_uri: dict[str, tuple[list[float], str, int]] = {}
    errors: list[Exception] = []
    error: Exception | None = None
    if liked_uris:
        if loop.time() >= deadline:
            raise TimeoutError("User-history fetch deadline expired")

        async def hydrate(index: str) -> list[tuple[str, list[float], str, int]]:
            # Bound each search independently so a stalled index becomes a
            # TimeoutError result without discarding a successful sibling.
            # Reuse the likes deadline rather than starting a fresh budget.
            async with asyncio.timeout_at(deadline):
                return await fetch_post_embeddings_and_metadata(es, liked_uris, index=index)

        results = await asyncio.gather(
            hydrate("posts"),
            hydrate("replies"),
            return_exceptions=True,
        )
        for index, result in zip(("posts", "replies"), results, strict=True):
            if isinstance(result, BaseException):
                if not isinstance(result, Exception):
                    # Cancellation must still propagate, not become a partial
                    # success that could outlive the requesting task.
                    raise result
                errors.append(result)
                logger.warning(
                    "User-history hydration from %s failed for %s",
                    index,
                    user_did,
                    exc_info=(type(result), result, result.__traceback__),
                )
                continue
            for at_uri, embedding, author_did, like_count in result:
                hydrated_by_uri[at_uri] = (embedding, author_did, like_count)
        if errors:
            # Preserve the original failure for required readers of a shared
            # partial result. A sibling error must not hide a timeout.
            error = next(
                (exc for exc in errors if isinstance(exc, (TimeoutError, ConnectionTimeout))),
                errors[0],
            )
            if len(errors) == len(results):
                raise error

    items: list[UserHistoryItem] = []
    for at_uri, liked_at in zip(liked_uris, liked_at_times, strict=True):
        features = hydrated_by_uri.get(at_uri)
        if features is None:
            continue
        embedding, author_did, like_count = features
        items.append(
            UserHistoryItem(
                at_uri=at_uri,
                liked_at=liked_at,
                embedding=embedding,
                author_did=author_did,
                like_count=like_count,
            )
        )
        # Keep model inputs compact before they enter any shared or request cache.
        if len(items) == USER_HISTORY_MODEL_LIMIT:
            break
    return _UserHistoryFetchResult(
        history=UserHistory(
            items=items, raw_like_count=len(liked_uris), fetched_at=started_at
        ),
        complete=not errors,
        error=error,
    )


async def fetch_user_history_features(
    es, user_did: str, *, require_complete: bool = False
) -> UserHistory:
    """Return history using the request's normal or Explore cache-age policy.

    Both policies await Elasticsearch when no usable cached history exists;
    stale-but-servable history uses the shared background refresh path.
    Required ranking reads reject a failed hydration search rather than using
    only the history available from its successful sibling.
    """
    policy = _effective_policy()
    load_test = get_traffic() == "load_test"

    async def _fetch() -> _UserHistoryFetchResult:
        cache = get_user_history_cache()
        if cache is not None:
            pending_history = _pending_user_history(cache, user_did)
            if pending_history is not None:
                _record_cache_count("user_history.cache.lookup_count", "pending_hit", policy=policy)
                return _UserHistoryFetchResult(history=pending_history, complete=True)

            try:
                async with timed(
                    logger,
                    "user_history.cache.lookup.duration_ms",
                    record_metric=True,
                ):
                    async with asyncio.timeout(USER_HISTORY_CACHE_READ_TIMEOUT_SECONDS):
                        cached_entry = await cache.retrieve(user_did)
            except Exception:
                _record_cache_count("user_history.cache.lookup_count", "error", policy=policy)
                logger.warning(
                    "User-history cache lookup failed for %s policy; fetching from Elasticsearch",
                    policy,
                    exc_info=True,
                )
            else:
                if cached_entry is not None:
                    history_age_seconds = cached_entry.age_seconds()
                    _record_cache_age(history_age_seconds)
                    if _history_is_fresh_for_policy(
                        history_age_seconds, policy, invalidated=cached_entry.invalidated
                    ):
                        _record_cache_count(
                            "user_history.cache.lookup_count", "hit", policy=policy
                        )
                        return _UserHistoryFetchResult(history=cached_entry.history, complete=True)
                    if history_age_seconds < _max_serving_age_for_policy(policy):
                        _record_cache_count(
                            "user_history.cache.lookup_count",
                            "invalidated"
                            if policy == "tracked" and cached_entry.invalidated
                            else "stale",
                            policy=policy,
                        )
                        if not load_test:
                            _schedule_user_history_refresh(cache, es, user_did, policy=policy)
                        return _UserHistoryFetchResult(history=cached_entry.history, complete=True)
                _record_cache_count("user_history.cache.lookup_count", "miss", policy=policy)

        result = await _fetch_user_history_from_es(
            es,
            user_did,
            timeout_seconds=USER_HISTORY_ES_FETCH_TIMEOUT_SECONDS,
        )

        if cache is not None and result.complete and not load_test:
            _schedule_user_history_write(cache, user_did, result.history)

        return result

    request_cache = get_request_cache()
    if request_cache is None:
        result = await _fetch()
    else:
        key = (
            "fetch_user_history_features",
            user_did,
            USER_HISTORY_CACHE_VERSION,
            DEFAULT_LIKED_POSTS_LIMIT,
            USER_HISTORY_MODEL_LIMIT,
            policy,
        )
        result = await request_cache.get_or_compute(key, _fetch)
    # Share the fetch and its completeness across consumers; each caller decides
    # whether partial history is acceptable without repeating the source reads.
    if require_complete and not result.complete:
        assert result.error is not None
        raise result.error
    return result.history
