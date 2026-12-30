from taskiq.abc.schedule_source import ScheduleSource
from taskiq.brokers.inmemory_broker import InMemoryBroker
from taskiq.scheduler.scheduled_task import ScheduledTask


class RecordingScheduleSource(ScheduleSource):
    """Store schedules in memory and record deletions."""

    def __init__(self) -> None:
        self.schedules: list[ScheduledTask] = []
        self.deleted_schedule_ids: list[str] = []

    async def get_schedules(self) -> list[ScheduledTask]:
        return self.schedules

    async def add_schedule(self, schedule: ScheduledTask) -> None:
        self.schedules.append(schedule)

    async def delete_schedule(self, schedule_id: str) -> None:
        self.deleted_schedule_ids.append(schedule_id)
        self.schedules = [
            schedule
            for schedule in self.schedules
            if schedule.schedule_id != schedule_id
        ]


async def test_created_schedule_kiq_runs_with_scheduled_arguments() -> None:
    broker = InMemoryBroker()
    source = RecordingScheduleSource()

    @broker.task
    async def add(first: int, second: int = 0) -> int:
        return first + second

    created = await add.kicker().schedule_by_interval(source, 60, 2, second=3)

    kicked = await created.kiq()
    result = await kicked.wait_result()

    assert not result.is_err
    assert result.return_value == 5


async def test_created_schedule_unschedule_deletes_by_schedule_id() -> None:
    broker = InMemoryBroker()
    source = RecordingScheduleSource()

    @broker.task
    async def noop() -> None:
        pass

    created = await noop.kicker().schedule_by_interval(source, 60)
    assert source.schedules == [created.task]

    await created.unschedule()

    assert source.deleted_schedule_ids == [created.schedule_id]
    assert source.schedules == []


async def test_created_schedule_str_describes_the_schedule() -> None:
    broker = InMemoryBroker()
    source = RecordingScheduleSource()

    @broker.task(task_name="demo.add")
    async def add(first: int, second: int = 0) -> int:
        return first + second

    created = await (
        add.kicker()
        .with_schedule_id("schedule-1")
        .schedule_by_cron(source, "0 * * * *", 2, second=3)
    )

    assert str(created) == (
        "CreatedSchedule<id=schedule-1, time=None, interval=None, "
        "cron=0 * * * *, cron_offset=UTC, task_name=demo.add, "
        "args=[2], kwargs={'second': 3}>"
    )
