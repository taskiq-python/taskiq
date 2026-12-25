import asyncio
from collections.abc import AsyncGenerator, Generator
from typing import Any

import pytest

from taskiq import InMemoryBroker, TaskiqDepends
from taskiq.abc.middleware import TaskiqMiddleware
from taskiq.message import TaskiqMessage
from taskiq.result import TaskiqResult


class ErrorRecorder(TaskiqMiddleware):
    def __init__(self) -> None:
        super().__init__()
        self.errors: list[tuple[str, TaskiqResult[Any], BaseException]] = []

    def on_error(
        self,
        message: TaskiqMessage,
        result: TaskiqResult[Any],
        exception: BaseException,
    ) -> None:
        self.errors.append((message.task_id, result, exception))


@pytest.mark.parametrize("is_async", [False, True])
async def test_dependency_teardown_error_is_saved(is_async: bool) -> None:
    failure = RuntimeError("dependency teardown failed")
    recorder = ErrorRecorder()
    broker = InMemoryBroker().with_middlewares(recorder)
    executed: list[str] = []

    def sync_resource() -> Generator[str, None, None]:
        yield "resource"
        raise failure

    async def async_resource() -> AsyncGenerator[str, None]:
        yield "resource"
        raise failure

    dependency = (
        TaskiqDepends(async_resource) if is_async else TaskiqDepends(sync_resource)
    )

    @broker.task
    async def work(value: str = dependency) -> str:
        executed.append(value)
        return "task result"

    await broker.startup()
    try:
        task = await work.kiq()
        await broker.wait_all()
        result = await task.wait_result(timeout=1)

        assert executed == ["resource"]
        assert result.is_err
        assert result.error is failure
        assert str(result.error) == "dependency teardown failed"
        assert result.return_value is None
        assert recorder.errors == [(task.task_id, result, failure)]
    finally:
        await broker.shutdown()


@pytest.mark.parametrize("phase", ["success", "setup", "body", "both"])
async def test_existing_dependency_error_results(phase: str) -> None:
    broker = InMemoryBroker()
    setup_error = RuntimeError("dependency setup failed")
    body_error = ValueError("task body failed")
    teardown_error = RuntimeError("dependency teardown failed")
    executed: list[str] = []

    async def resource() -> AsyncGenerator[str, None]:
        if phase == "setup":
            raise setup_error
        try:
            yield "resource"
        finally:
            if phase == "both":
                raise teardown_error

    @broker.task
    async def work(value: str = TaskiqDepends(resource)) -> str:
        executed.append(value)
        if phase in ("body", "both"):
            raise body_error
        return value

    await broker.startup()
    try:
        task = await work.kiq()
        await broker.wait_all()
        result = await task.wait_result(timeout=1)

        if phase == "success":
            assert not result.is_err
            assert result.return_value == "resource"
        else:
            assert result.is_err
            assert result.error is (setup_error if phase == "setup" else body_error)
            assert result.return_value is None
        assert executed == ([] if phase == "setup" else ["resource"])
    finally:
        await broker.shutdown()


async def test_dependency_teardown_cancellation_propagates() -> None:
    broker = InMemoryBroker(await_inplace=True)
    closing = asyncio.Event()
    never_finished = asyncio.Event()

    async def resource() -> AsyncGenerator[None, None]:
        yield
        closing.set()
        await never_finished.wait()

    @broker.task
    async def work(_: None = TaskiqDepends(resource)) -> None:
        return None

    await broker.startup()
    pending = asyncio.create_task(work.kiq())
    try:
        await asyncio.wait_for(closing.wait(), timeout=1)
        pending.cancel()
        with pytest.raises(asyncio.CancelledError):
            await pending
        assert pending.cancelled()
    finally:
        pending.cancel()
        await broker.shutdown()
