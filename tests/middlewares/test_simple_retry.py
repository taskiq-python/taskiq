import asyncio

import pytest

from taskiq import (
    InMemoryBroker,
    SimpleRetryMiddleware,
    SmartRetryMiddleware,
    TaskiqEvents,
    TaskiqState,
)
from taskiq.message import TaskiqMessage
from taskiq.result import TaskiqResult
from tests.utils import AsyncQueueBroker


async def test_successful_retry() -> None:
    broker = AsyncQueueBroker()
    middleware = SimpleRetryMiddleware()
    middleware.set_broker(broker)
    await middleware.on_error(
        TaskiqMessage(
            task_id="test_id",
            task_name="meme",
            labels={
                "retry_on_error": "True",
            },
            args=[],
            kwargs={},
        ),
        TaskiqResult(is_err=True, return_value=None, execution_time=0.0),
        Exception(),
    )
    resend = broker.formatter.loads(broker.queue.get_nowait())
    assert resend.task_name == "meme"
    assert resend.labels["_retries"] == "1"


@pytest.mark.parametrize("middleware", [SimpleRetryMiddleware, SmartRetryMiddleware])
@pytest.mark.parametrize("await_inplace", [False, True], ids=["background", "inline"])
@pytest.mark.parametrize("wait_first", [False, True], ids=["shutdown", "wait_all"])
async def test_inmemory_drains_retries_before_shutdown(
    middleware: type[SimpleRetryMiddleware | SmartRetryMiddleware],
    await_inplace: bool,
    wait_first: bool,
) -> None:
    broker = InMemoryBroker(
        await_inplace=await_inplace,
        propagate_exceptions=False,
    ).with_middlewares(middleware(default_retry_count=3))
    attempts = 0
    result_at_shutdown: str | None = None
    started, allow_failure = asyncio.Event(), asyncio.Event()

    @broker.task(retry_on_error=True)
    async def flaky() -> str:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            started.set()
            await allow_failure.wait()
        if attempts < 3:
            raise RuntimeError("retry me")
        return "ok"

    @broker.on_event(TaskiqEvents.CLIENT_SHUTDOWN)
    async def record_result(state: TaskiqState) -> None:
        nonlocal result_at_shutdown
        task = sender.result()
        if await task.is_ready():
            result_at_shutdown = (await task.get_result()).return_value

    async with broker:
        sender = asyncio.create_task(flaky.kiq())
        await asyncio.wait_for(started.wait(), timeout=1)
        # The first attempt fails only after wait_all() or shutdown() starts.
        asyncio.get_running_loop().call_soon(allow_failure.set)
        if wait_first:
            await broker.wait_all()
            assert attempts == 3
            assert await sender.result().is_ready()

    assert attempts == 3
    assert result_at_shutdown == "ok"


async def test_no_retry() -> None:
    broker = AsyncQueueBroker()
    middleware = SimpleRetryMiddleware()
    middleware.set_broker(broker)
    await middleware.on_error(
        TaskiqMessage(
            task_id="test_id",
            task_name="meme",
            labels={},
            args=[],
            kwargs={},
        ),
        TaskiqResult(is_err=True, return_value=None, execution_time=0.0),
        Exception(),
    )
    assert broker.queue.empty()


async def test_max_retries() -> None:
    broker = AsyncQueueBroker()
    middleware = SimpleRetryMiddleware(default_retry_count=3)
    middleware.set_broker(broker)
    await middleware.on_error(
        TaskiqMessage(
            task_id="test_id",
            task_name="meme",
            labels={
                "retry_on_error": "True",
                "_retries": "2",
            },
            args=[],
            kwargs={},
        ),
        TaskiqResult(is_err=True, return_value=None, execution_time=0.0),
        Exception(),
    )
    assert broker.queue.empty()
