import asyncio
import uuid

import pytest

from taskiq import InMemoryBroker
from taskiq.abc.middleware import TaskiqMiddleware
from taskiq.events import TaskiqEvents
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


async def test_inline_kiq_timeout() -> None:
    broker = InMemoryBroker(await_inplace=True)

    @broker.task
    async def test_task() -> None:
        await asyncio.Event().wait()

    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(test_task.kiq(), timeout=0.1)


async def test_wait_all_skips_cancelled_tasks() -> None:
    broker = InMemoryBroker()
    started = asyncio.Event()

    @broker.task
    async def test_task() -> None:
        started.set()
        await asyncio.Event().wait()

    await test_task.kiq()
    await started.wait()
    for task in broker._running_tasks:
        task.cancel()

    await broker.wait_all()
    assert not broker._running_tasks


async def test_wait_all_timeout_keeps_tasks_running() -> None:
    broker = InMemoryBroker()
    release = asyncio.Event()

    @broker.task
    async def test_task() -> None:
        await release.wait()

    task = await test_task.kiq()

    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(broker.wait_all(), timeout=0.1)
    assert broker._running_tasks
    release.set()
    await broker.wait_all()
    assert await task.is_ready()
