import asyncio
import uuid

import pytest

from taskiq import InMemoryBroker
from taskiq.abc.middleware import TaskiqMiddleware
from taskiq.events import TaskiqEvents
from taskiq.brokers.inmemory_broker import InmemoryResultBackend
from taskiq.depends.progress_tracker import TaskProgress
from taskiq.result import TaskiqResult
from taskiq.state import TaskiqState


async def test_inmemory_success() -> None:
    broker = InMemoryBroker()
    test_val = uuid.uuid4().hex

    @broker.task
    async def task() -> str:
        return test_val

    kicked = await task.kiq()
    result = await kicked.wait_result()
    assert result.return_value == test_val
    assert not broker._running_tasks


async def test_cannot_listen() -> None:
    broker = InMemoryBroker()

    with pytest.raises(RuntimeError):
        async for _ in broker.listen():
            pass


async def test_startup() -> None:
    broker = InMemoryBroker()
    test_value = uuid.uuid4().hex

    @broker.on_event(TaskiqEvents.WORKER_STARTUP)
    async def _w_startup(state: TaskiqState) -> None:
        state.from_worker = test_value

    @broker.on_event(TaskiqEvents.CLIENT_STARTUP)
    async def _c_startup(state: TaskiqState) -> None:
        state.from_client = test_value

    await broker.startup()

    assert broker.state.from_worker == test_value
    assert broker.state.from_client == test_value


async def test_shutdown() -> None:
    broker = InMemoryBroker()
    test_value = uuid.uuid4().hex

    @broker.on_event(TaskiqEvents.WORKER_SHUTDOWN)
    async def _w_startup(state: TaskiqState) -> None:
        state.from_worker = test_value

    @broker.on_event(TaskiqEvents.CLIENT_SHUTDOWN)
    async def _c_startup(state: TaskiqState) -> None:
        state.from_client = test_value

    await broker.shutdown()

    assert broker.state.from_worker == test_value
    assert broker.state.from_client == test_value


async def test_middleware_startup_and_shutdown_fire() -> None:
    calls = []

    class RecordingMiddleware(TaskiqMiddleware):
        async def startup(self) -> None:
            calls.append("startup")

        async def shutdown(self) -> None:
            calls.append("shutdown")

    broker = InMemoryBroker().with_middlewares(RecordingMiddleware())

    await broker.startup()
    await broker.shutdown()

    assert calls == ["startup", "shutdown"]


async def test_execution() -> None:
    broker = InMemoryBroker()
    test_value = uuid.uuid4().hex

    @broker.task
    async def test_task() -> str:
        await asyncio.sleep(0.5)
        return test_value

    task = await test_task.kiq()
    assert not await task.is_ready()

    result = await task.wait_result()
    assert result.return_value == test_value


async def test_inline_awaits() -> None:
    broker = InMemoryBroker(await_inplace=True)
    slept = False

    @broker.task
    async def test_task() -> None:
        nonlocal slept
        await asyncio.sleep(0.2)
        slept = True

    task = await test_task.kiq()
    assert slept
    assert await task.is_ready()
    assert not broker._running_tasks


async def test_wait_all() -> None:
    broker = InMemoryBroker()
    slept = False

    @broker.task
    async def test_task() -> None:
        nonlocal slept
        await asyncio.sleep(0.2)
        slept = True

    task = await test_task.kiq()
    assert not slept
    await broker.wait_all()
    assert slept
    assert await task.is_ready()
    assert not broker._running_tasks


async def test_updating_existing_progress_does_not_evict_other_tasks() -> None:
    from taskiq.depends.progress_tracker import TaskProgress

    backend = InmemoryResultBackend(max_stored_results=2)
    await backend.set_progress("first", TaskProgress(state="STARTED", meta=0))
    await backend.set_progress("second", TaskProgress(state="STARTED", meta=0))
    await backend.set_progress("second", TaskProgress(state="STARTED", meta=50))

    first = await backend.get_progress("first")
    assert first is not None
    second = await backend.get_progress("second")
    assert second is not None
    assert second.meta == 50


async def test_updating_existing_result_does_not_evict_other_tasks() -> None:
    from taskiq.result import TaskiqResult

    def make_result(value: int) -> TaskiqResult[int]:
        return TaskiqResult(
            is_err=False,
            log=None,
            return_value=value,
            execution_time=0,
        )

    backend = InmemoryResultBackend(max_stored_results=2)
    await backend.set_result("first", make_result(1))
    await backend.set_result("second", make_result(2))
    await backend.set_result("second", make_result(22))

    assert (await backend.get_result("first")).return_value == 1
    assert (await backend.get_result("second")).return_value == 22


async def test_zero_max_stored_results_stores_nothing() -> None:
    from taskiq.depends.progress_tracker import TaskProgress

    backend = InmemoryResultBackend(max_stored_results=0)
    await backend.set_progress("task", TaskProgress(state="STARTED", meta=0))
    await backend.set_result(
        "task",
        TaskiqResult(is_err=False, log=None, return_value=1, execution_time=0),
    )

    assert await backend.get_progress("task") is None
    assert not await backend.is_result_ready("task")
