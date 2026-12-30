"""Coalesces simultaneous identical first-page requests onto one generation.

The state is per process, so two instances can still generate the same page.
"""

from __future__ import annotations

from concurrent.futures import Future
from threading import Lock

from ..models_xrpc import FeedSkeletonResponse

_initial_request_lock = Lock()
_initial_requests: dict[tuple[str, str, int, bool], Future[FeedSkeletonResponse]] = {}


def _claim_initial_request(
    user_did: str,
    feed_name: str,
    limit: int,
    is_load_test: bool,
) -> tuple[bool, Future[FeedSkeletonResponse]]:
    """Elect one generator for identical initial requests already in flight.

    ``is_load_test`` is part of the key so real and load-test requests for the
    same (user, feed, limit) never share a response: the shared response carries
    the leader's signed feedContext (with its ``lt`` claim), and a follower of
    the other traffic class would otherwise inherit the wrong provenance.
    """
    key = (user_did, feed_name, limit, is_load_test)
    with _initial_request_lock:
        existing = _initial_requests.get(key)
        if existing is not None:
            return False, existing

        future: Future[FeedSkeletonResponse] = Future()
        _initial_requests[key] = future
        return True, future


def _complete_initial_request(
    user_did: str,
    feed_name: str,
    limit: int,
    is_load_test: bool,
    future: Future[FeedSkeletonResponse],
    *,
    response: FeedSkeletonResponse | None = None,
    error: BaseException | None = None,
) -> None:
    key = (user_did, feed_name, limit, is_load_test)
    # Followers that already claimed this future still receive its result. By
    # releasing the key before resolving it, any request that begins after the
    # leader completes becomes a new leader and performs a real refresh.
    with _initial_request_lock:
        if _initial_requests.get(key) is future:
            _initial_requests.pop(key, None)

    if error is not None:
        if not future.done():
            future.set_exception(error)
            # Mark the exception observed for the no-follower case. Awaiting
            # followers still receive the same exception from wrap_future.
            future.exception()
        return
    assert response is not None
    if not future.done():
        future.set_result(response)


def _clear_initial_request_cache() -> None:
    """Test helper for isolating process-local request reuse state."""
    with _initial_request_lock:
        _initial_requests.clear()
