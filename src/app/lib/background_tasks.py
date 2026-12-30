"""Fire-and-forget tasks for work that runs after the response is sent."""

from __future__ import annotations

import asyncio
import logging

logger = logging.getLogger(__name__)

# Fire-and-forget background tasks (Firestore session writes, …). Keeping a
# strong reference here prevents the event loop from garbage-collecting them
# mid-flight; the done callback removes them once they complete.
_background_tasks: set[asyncio.Task] = set()


def _spawn_background(coro) -> asyncio.Task:
    task = asyncio.create_task(coro)
    _background_tasks.add(task)
    task.add_done_callback(_background_tasks.discard)
    return task


async def drain_background_tasks(timeout: float) -> None:
    """Wait up to *timeout* seconds for in-flight background writes at shutdown.

    Snapshot, session and discard writes run after the response is sent, so a
    scale-down would otherwise cancel them mid-transaction.
    """
    pending = list(_background_tasks)
    if not pending:
        return
    _done, still_pending = await asyncio.wait(pending, timeout=timeout)
    if still_pending:
        logger.warning("Abandoning %d background tasks at shutdown", len(still_pending))
