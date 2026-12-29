import asyncio
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone

import pytest

from taskiq import BrokerMessage, InMemoryBroker, ScheduleSource, TaskiqScheduler
from taskiq.cli.scheduler import run as scheduler_run
from taskiq.cli.scheduler.run import SchedulerLoop
from taskiq.exceptions import SendTaskError
from taskiq.scheduler.scheduled_task import ScheduledTask

PAST = datetime(2020, 1, 1, tzinfo=timezone.utc)


class FlakyBroker(InMemoryBroker):
    """Broker that is unavailable for the first `failures` sends."""

    def __init__(self, failures: int) -> None:
        super().__init__()
        self.failures = failures
        self.attempts = 0
        self.sent = 0

    async def kick(self, message: BrokerMessage) -> None:
        self.attempts += 1
        if self.attempts <= self.failures:
            raise ConnectionError("broker unavailable")
        self.sent += 1


class StaticSource(ScheduleSource):
    """Source that keeps returning a schedule even after it was sent."""

    def __init__(
        self,
        task: ScheduledTask,
        post_send_error: Exception | None = None,
    ) -> None:
        self.task = task
        self.post_send_error = post_send_error
        self.post_sends = 0

    async def get_schedules(self) -> list[ScheduledTask]:
        return [self.task]

    async def post_send(self, task: ScheduledTask) -> None:
        self.post_sends += 1
        if self.post_send_error is not None:
            raise self.post_send_error


def make_task(cron: str | None = None) -> ScheduledTask:
    return ScheduledTask(
        task_name="task",
        labels={},
        args=[],
        kwargs={},
        time=PAST,
        cron=cron,
    )


@pytest.fixture(autouse=True)
def no_initial_sleep(monkeypatch: pytest.MonkeyPatch) -> None:
    async def no_sleep() -> None:
        return None

    monkeypatch.setattr(scheduler_run, "_sleep_until_next_second", no_sleep)


@asynccontextmanager
async def running(
    scheduler_loop: SchedulerLoop,
    send_timeout: float | None = None,
) -> AsyncGenerator[None, None]:
    run = asyncio.create_task(
        # Zero interval makes the loop tick without waiting.
        scheduler_loop.run(loop_interval=timedelta(0), send_timeout=send_timeout),
    )
    try:
        yield
    finally:
        run.cancel()
        await asyncio.gather(run, return_exceptions=True)


async def wait_for(condition: Callable[[], bool]) -> None:
    async def poll() -> None:
        while not condition():
            await asyncio.sleep(0)

    await asyncio.wait_for(poll(), timeout=5)


async def skip_ticks() -> None:
    for _ in range(50):
        await asyncio.sleep(0)


@pytest.mark.parametrize("send_timeout", [None, 5.0])
async def test_time_task_is_retried_until_sent(send_timeout: float | None) -> None:
    broker = FlakyBroker(failures=2)
    source = StaticSource(make_task())
    scheduler_loop = SchedulerLoop(TaskiqScheduler(broker, [source]))

    async with running(scheduler_loop, send_timeout):
        await wait_for(lambda: source.post_sends == 1)
        await skip_ticks()

    assert broker.attempts == 3
    assert broker.sent == 1
    assert source.post_sends == 1


async def test_time_run_is_kept_if_error_comes_after_send() -> None:
    task = make_task()
    broker = FlakyBroker(failures=0)
    source = StaticSource(task, post_send_error=ConnectionError("source unavailable"))
    scheduler_loop = SchedulerLoop(TaskiqScheduler(broker, [source]))
    now = datetime.now(tz=timezone.utc)
    assert scheduler_loop._is_schedule_ready_to_send(task, now)

    with pytest.raises(ConnectionError, match="source unavailable"):
        await scheduler_loop._send(source, task, now, send_timeout=None)

    assert broker.sent == 1
    assert not scheduler_loop._is_schedule_ready_to_send(task, now)


async def test_failed_cron_run_does_not_repeat_time_run() -> None:
    task = make_task(cron="* * * * *")
    source = StaticSource(task)
    scheduler_loop = SchedulerLoop(TaskiqScheduler(FlakyBroker(failures=1), [source]))
    now = datetime.now(tz=timezone.utc)
    time_run = now - timedelta(minutes=5)
    scheduler_loop.time_tasks_last_run[task.schedule_id] = time_run

    with pytest.raises(SendTaskError):
        await scheduler_loop._send(source, task, now, send_timeout=None)

    assert scheduler_loop.time_tasks_last_run == {task.schedule_id: time_run}
