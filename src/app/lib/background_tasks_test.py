"""Tests for draining background tasks at shutdown."""

import asyncio

import pytest

from ..lib.background_tasks import _spawn_background, drain_background_tasks


class TestDrainBackgroundTasks:
    @pytest.mark.asyncio
    async def test_waits_for_in_flight_writes(self):
        finished = []

        async def write():
            await asyncio.sleep(0.01)
            finished.append(True)

        _spawn_background(write())
        await drain_background_tasks(timeout=1)

        assert finished == [True]

    @pytest.mark.asyncio
    async def test_gives_up_after_the_timeout(self, caplog):
        blocker = asyncio.Event()
        task = _spawn_background(blocker.wait())

        await drain_background_tasks(timeout=0.01)

        assert not task.done()
        assert "Abandoning 1 background tasks" in caplog.text
        blocker.set()
        await task
