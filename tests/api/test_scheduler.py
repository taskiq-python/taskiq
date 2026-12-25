import asyncio
import contextlib
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock

import pytest

from taskiq import AsyncBroker, ScheduleSource, TaskiqScheduler
from taskiq.api import run_scheduler_task
from taskiq.schedule_sources import LabelScheduleSource
from tests.utils import AsyncQueueBroker


async def test_successful() -> None:
    broker = AsyncQueueBroker()
    scheduler = TaskiqScheduler(broker, sources=[LabelScheduleSource(broker)])
    scheduler_task = asyncio.create_task(run_scheduler_task(scheduler))

    @broker.task(schedule=[{"time": datetime.now(timezone.utc) - timedelta(seconds=1)}])
    def _() -> None: ...

    msg = await asyncio.wait_for(broker.queue.get(), 2)
    assert msg

    scheduler_task.cancel()


async def test_cancelation() -> None:
    broker = AsyncQueueBroker()
    scheduler = TaskiqScheduler(broker, sources=[LabelScheduleSource(broker)])

    @broker.task(schedule=[{"time": datetime.now(timezone.utc)}])
    def _() -> None: ...

    scheduler_task = asyncio.create_task(run_scheduler_task(scheduler))

    msg = await asyncio.wait_for(broker.queue.get(), 2)
    assert msg

    scheduler_task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await scheduler_task

    assert scheduler_task.cancelled()


@pytest.mark.parametrize("fail_broker", [False, True])
async def test_startup_failure_shuts_down_started_sources(
    fail_broker: bool,
) -> None:
    broker = AsyncMock(spec=AsyncBroker)
    first = AsyncMock(spec=ScheduleSource)
    second = AsyncMock(spec=ScheduleSource)
    startup_error = RuntimeError("cannot start scheduler")
    if fail_broker:
        broker.startup.side_effect = startup_error
    else:
        second.startup.side_effect = startup_error

    scheduler = TaskiqScheduler(broker, sources=[first, second])

    with pytest.raises(RuntimeError) as exc_info:
        await run_scheduler_task(scheduler, run_startup=fail_broker)

    assert exc_info.value is startup_error
    first.shutdown.assert_awaited_once_with()
    if fail_broker:
        broker.startup.assert_awaited_once_with()
        second.shutdown.assert_awaited_once_with()
    else:
        broker.startup.assert_not_awaited()
        second.shutdown.assert_not_awaited()
    broker.shutdown.assert_not_awaited()
