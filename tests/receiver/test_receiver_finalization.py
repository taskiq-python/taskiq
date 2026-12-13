import asyncio
import multiprocessing
import os
from collections.abc import AsyncGenerator, Awaitable
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from io import StringIO
from pathlib import Path
from typing import get_args

import pytest
from taskiq_dependencies import Depends

from taskiq.acks import AcknowledgeType
from taskiq.brokers.inmemory_broker import InmemoryResultBackend
from taskiq.exceptions import SendTaskError
from taskiq.message import BrokerMessage, TaskiqMessage
from taskiq.middlewares import SimpleRetryMiddleware
from taskiq.receiver import Receiver
from taskiq.result import TaskiqResult
from tests.receiver.receiver_lifecycle_support import (
    DependencyCleanupProbe,
    ProcessResourceProbe,
    RunningListener,
    StopMode,
    SyncResourceProbe,
    assert_exact_capacity,
    process_resource_broker,
    read_process_resource,
)
from tests.receiver.receiver_listener_support import (
    ReceiverLifecycleError,
    encoded_message,
)
from tests.utils import AsyncQueueBroker


@pytest.mark.parametrize("stop", get_args(StopMode))
async def test_shutdown_waits_for_process_resource_owner(
    stop: StopMode,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    context = multiprocessing.get_context("spawn")
    with (
        context.Manager() as manager,
        ProcessPoolExecutor(max_workers=1, mp_context=context) as executor,
    ):
        probe = ProcessResourceProbe(
            resource=tmp_path / "task-resource.txt",
            started=manager.Event(),
            release=manager.Event(),
        )
        probe.resource.write_text("completed")
        backend = InmemoryResultBackend[tuple[int, str]]()
        broker = process_resource_broker
        monkeypatch.setattr(broker, "queue", asyncio.Queue())
        monkeypatch.setattr(broker, "result_backend", backend)
        monkeypatch.setitem(broker.state, "process_resource", probe)
        task = await read_process_resource.kiq()
        receiver = Receiver(
            broker,
            executor=executor,
            max_async_tasks=1,
            run_startup=False,
            wait_tasks_timeout=0.01,
        )
        listener = RunningListener(receiver, stop)
        try:
            assert await asyncio.to_thread(probe.started.wait, 15)
            listener.request_stop()
            done, _ = await asyncio.wait({listener.task}, timeout=0.05)
            assert not done
            assert probe.resource.exists()
            assert not await backend.is_result_ready(task.task_id)
            probe.release.set()
            await listener.wait_stopped(timeout=5)
            result = await backend.get_result(task.task_id)
            assert not result.is_err
            child_pid, value = result.return_value
            assert child_pid != os.getpid()
            assert value == "completed"
            assert not probe.resource.exists()
            await asyncio.wait_for(broker.wait_tasks(), timeout=1)
            await assert_exact_capacity(receiver)
        finally:
            probe.release.set()
            await listener.close()


@pytest.mark.parametrize("stop", get_args(StopMode))
@pytest.mark.parametrize("returns_awaitable", [False, True])
async def test_shutdown_waits_for_sync_resource_owner(
    stop: StopMode,
    returns_awaitable: bool,
) -> None:
    backend = InmemoryResultBackend[str]()
    broker = AsyncQueueBroker().with_result_backend(backend)
    probe = SyncResourceProbe()

    @broker.task
    def target(resource: StringIO = Depends(probe.dependency)) -> str | Awaitable[str]:
        value = probe.run(resource)
        return probe.continuation() if returns_awaitable else value

    task = await target.kiq()
    receiver = Receiver(
        broker,
        max_async_tasks=1,
        run_startup=False,
        wait_tasks_timeout=0.01,
    )
    listener = RunningListener(receiver, stop)
    try:
        await asyncio.wait_for(probe.started.wait(), timeout=1)
        listener.request_stop()
        done, _ = await asyncio.wait({listener.task}, timeout=0.05)
        assert not done
        assert not probe.resource.closed
        assert not await backend.is_result_ready(task.task_id)
        probe.release.set()
        await listener.wait_stopped()
        assert probe.finished.is_set()
        assert probe.resource.closed
        result = await backend.get_result(task.task_id)
        if returns_awaitable:
            assert probe.continuation_started.is_set()
            assert probe.continuation_finished.is_set()
            assert isinstance(result.error, asyncio.CancelledError)
        else:
            assert not result.is_err
            assert result.return_value == "completed"
        await asyncio.wait_for(broker.wait_tasks(), timeout=1)
        await assert_exact_capacity(receiver)
    finally:
        probe.release.set()
        probe.release_continuation.set()
        await listener.close()
        if probe.started.is_set():
            await asyncio.wait_for(probe.finished.wait(), timeout=1)


@pytest.mark.parametrize("depth", [1, 2, 3])
async def test_shutdown_cancels_every_running_nested_call(depth: int) -> None:
    backend = InmemoryResultBackend[None]()
    broker = AsyncQueueBroker().with_result_backend(backend)
    started, release = asyncio.Event(), asyncio.Event()
    resumed: list[int] = []

    @broker.task
    async def target(level: int) -> None:
        if level:
            await receiver.run_task(
                target.original_func,
                TaskiqMessage(
                    task_id=f"nested-{level}",
                    task_name=target.task_name,
                    args=[level - 1],
                    kwargs={},
                    labels={},
                ),
            )
            resumed.append(level)
        else:
            started.set()
        await release.wait()

    task = await target.kiq(depth)
    receiver = Receiver(
        broker,
        max_async_tasks=1,
        run_startup=False,
        wait_tasks_timeout=0.01,
    )
    listener = RunningListener(receiver)
    try:
        await asyncio.wait_for(started.wait(), timeout=1)
        listener.request_stop()
        await listener.wait_stopped()
        assert not resumed
        result = await backend.get_result(task.task_id)
        assert isinstance(result.error, asyncio.CancelledError)
        await asyncio.wait_for(broker.wait_tasks(), timeout=1)
        await assert_exact_capacity(receiver)
    finally:
        release.set()
        await listener.close()


@pytest.mark.parametrize("stop", get_args(StopMode))
async def test_shutdown_preserves_nested_call_inside_target_cleanup(
    stop: StopMode,
) -> None:
    backend = InmemoryResultBackend[None]()
    broker = AsyncQueueBroker().with_result_backend(backend)
    started, release = asyncio.Event(), asyncio.Event()
    cleanup_resumed, cleanup_finished = asyncio.Event(), asyncio.Event()

    @broker.task
    async def cleanup_step() -> None:
        await asyncio.sleep(0)

    @broker.task
    async def target() -> None:
        started.set()
        try:
            await release.wait()
        finally:
            await receiver.run_task(
                cleanup_step.original_func,
                TaskiqMessage(
                    task_id="target-cleanup",
                    task_name=cleanup_step.task_name,
                    args=[],
                    kwargs={},
                    labels={},
                ),
            )
            cleanup_resumed.set()
            await release.wait()
            cleanup_finished.set()

    task = await target.kiq()
    receiver = Receiver(
        broker,
        max_async_tasks=1,
        run_startup=False,
        wait_tasks_timeout=0.01,
    )
    listener = RunningListener(receiver, stop)
    try:
        await asyncio.wait_for(started.wait(), timeout=1)
        listener.request_stop()
        await asyncio.wait_for(cleanup_resumed.wait(), timeout=1)
        assert not listener.task.done()
        assert not cleanup_finished.is_set()
        release.set()
        await listener.wait_stopped()
        assert cleanup_finished.is_set()
        result = await backend.get_result(task.task_id)
        assert isinstance(result.error, asyncio.CancelledError)
        await asyncio.wait_for(broker.wait_tasks(), timeout=1)
        await assert_exact_capacity(receiver)
    finally:
        release.set()
        await listener.close()


@pytest.mark.parametrize("stop", get_args(StopMode))
@pytest.mark.parametrize("error_type", [TimeoutError, ReceiverLifecycleError])
async def test_shutdown_survives_replaced_nested_cancellation(
    stop: StopMode,
    error_type: type[Exception],
    caplog: pytest.LogCaptureFixture,
) -> None:
    backend = InmemoryResultBackend[None]()
    broker = AsyncQueueBroker().with_result_backend(backend)
    started, release, resumed = asyncio.Event(), asyncio.Event(), asyncio.Event()

    @broker.task
    async def child() -> None:
        started.set()
        try:
            await release.wait()
        finally:
            if error_type is TimeoutError:
                await release.wait()
            else:
                raise ReceiverLifecycleError("target cleanup failed")

    @broker.task
    async def parent() -> None:
        await receiver.run_task(
            child.original_func,
            TaskiqMessage(
                task_id="replaced-cancellation",
                task_name=child.task_name,
                args=[],
                kwargs={},
                labels={"timeout": 0.2} if error_type is TimeoutError else {},
            ),
        )
        resumed.set()
        await release.wait()

    task = await parent.kiq()
    receiver = Receiver(
        broker,
        max_async_tasks=1,
        run_startup=False,
        wait_tasks_timeout=0.01,
    )
    listener = RunningListener(receiver, stop)
    try:
        await asyncio.wait_for(started.wait(), timeout=1)
        listener.request_stop()
        await listener.wait_stopped()
        assert not resumed.is_set()
        result = await backend.get_result(task.task_id)
        assert isinstance(result.error, asyncio.CancelledError)
        assert any(
            record.exc_info and isinstance(record.exc_info[1], error_type)
            for record in caplog.records
        )
        await asyncio.wait_for(broker.wait_tasks(), timeout=1)
        await assert_exact_capacity(receiver)
    finally:
        release.set()
        await listener.close()


@pytest.mark.parametrize("stop", get_args(StopMode))
@pytest.mark.parametrize("nested", [False, True])
async def test_shutdown_preserves_started_dependency_teardown(
    stop: StopMode,
    nested: bool,
) -> None:
    backend = InmemoryResultBackend[str]()
    broker = AsyncQueueBroker().with_result_backend(backend)
    probe = DependencyCleanupProbe()
    resumed, release_parent = asyncio.Event(), asyncio.Event()

    @broker.task
    async def child(resource: None = Depends(probe.dependency)) -> str:
        return "completed"

    @broker.task
    async def parent() -> None:
        await receiver.run_task(
            child.original_func,
            TaskiqMessage(
                task_id="nested-cleanup",
                task_name=child.task_name,
                args=[],
                kwargs={},
                labels={},
            ),
        )
        resumed.set()
        await release_parent.wait()

    task = await (parent if nested else child).kiq()
    receiver = Receiver(
        broker,
        max_async_tasks=1,
        run_startup=False,
        wait_tasks_timeout=0.01,
    )
    listener = RunningListener(receiver, stop)
    try:
        await asyncio.wait_for(probe.started.wait(), timeout=1)
        listener.request_stop()
        done, _ = await asyncio.wait({listener.task}, timeout=0.05)
        assert not done
        assert not probe.finished.is_set()
        if stop == "cancel":
            listener.task.cancel()
        probe.release.set()
        await listener.wait_stopped()
        assert probe.finished.is_set()
        assert not resumed.is_set()
        result = await backend.get_result(task.task_id)
        if nested:
            assert isinstance(result.error, asyncio.CancelledError)
        else:
            assert not result.is_err
            assert result.return_value == "completed"
        await asyncio.wait_for(broker.wait_tasks(), timeout=1)
        await assert_exact_capacity(receiver)
    finally:
        probe.release.set()
        release_parent.set()
        await listener.close()


async def test_shutdown_preserves_reentrant_dependency_teardown() -> None:
    backend = InmemoryResultBackend[str]()
    broker = AsyncQueueBroker().with_result_backend(backend)
    probe = DependencyCleanupProbe()
    outer_started, release_outer, outer_finished = (
        asyncio.Event(),
        asyncio.Event(),
        asyncio.Event(),
    )

    @broker.task
    async def child(resource: None = Depends(probe.dependency)) -> None:
        pass

    async def outer_dependency() -> AsyncGenerator[None, None]:
        try:
            yield
        finally:
            await receiver.run_task(
                child.original_func,
                TaskiqMessage(
                    task_id="nested-close",
                    task_name=child.task_name,
                    args=[],
                    kwargs={},
                    labels={},
                ),
            )
            outer_started.set()
            await release_outer.wait()
            outer_finished.set()

    @broker.task
    async def parent(resource: None = Depends(outer_dependency)) -> str:
        return "completed"

    task = await parent.kiq()
    receiver = Receiver(broker, run_startup=False, wait_tasks_timeout=0.01)
    listener = RunningListener(receiver)
    try:
        await asyncio.wait_for(probe.started.wait(), timeout=1)
        listener.request_stop()
        done, _ = await asyncio.wait({listener.task}, timeout=0.05)
        assert not done
        probe.release.set()
        await asyncio.wait_for(outer_started.wait(), timeout=1)
        assert probe.finished.is_set()
        assert not listener.task.done()
        release_outer.set()
        await listener.wait_stopped()
        assert outer_finished.is_set()
        assert not (await backend.get_result(task.task_id)).is_err
        await asyncio.wait_for(broker.wait_tasks(), timeout=1)
    finally:
        probe.release.set()
        release_outer.set()
        await listener.close()


async def test_shutdown_finishes_nested_retry_before_cancelling_parent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    broker = AsyncQueueBroker().with_middlewares(SimpleRetryMiddleware())
    probe = DependencyCleanupProbe()
    send_started, release_send = asyncio.Event(), asyncio.Event()
    original_kick = broker.kick

    async def blocked_kick(message: BrokerMessage) -> None:
        send_started.set()
        await release_send.wait()
        await original_kick(message)

    @broker.task(retry_on_error=True)
    async def child(resource: None = Depends(probe.dependency)) -> None:
        raise ValueError("retry this task")

    @broker.task
    async def parent() -> None:
        await receiver.run_task(
            child.original_func,
            TaskiqMessage(
                task_id="nested-retry",
                task_name=child.task_name,
                args=[],
                kwargs={},
                labels={"retry_on_error": True},
            ),
        )

    await parent.kiq()
    monkeypatch.setattr(broker, "kick", blocked_kick)
    receiver = Receiver(broker, run_startup=False, wait_tasks_timeout=0.01)
    listener = RunningListener(receiver)
    try:
        await asyncio.wait_for(probe.started.wait(), timeout=1)
        listener.request_stop()
        done, _ = await asyncio.wait({listener.task}, timeout=0.05)
        assert not done
        probe.release.set()
        await asyncio.wait_for(send_started.wait(), timeout=1)
        assert not listener.task.done()
        release_send.set()
        await listener.wait_stopped()
        retry = broker.formatter.loads(await asyncio.wait_for(broker.queue.get(), 1))
        retry.parse_labels()
        assert retry.task_name == child.task_name
        assert retry.task_id == "nested-retry"
        assert retry.labels["_retries"] == 1
        broker.queue.task_done()
        await asyncio.wait_for(broker.wait_tasks(), timeout=1)
    finally:
        probe.release.set()
        release_send.set()
        await listener.close()


async def test_shutdown_delivers_cancellation_after_retry_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    broker = AsyncQueueBroker().with_middlewares(SimpleRetryMiddleware())
    send_started, release_send, release_parent = (
        asyncio.Event(),
        asyncio.Event(),
        asyncio.Event(),
    )
    failures: list[SendTaskError] = []

    async def failing_kick(message: BrokerMessage) -> None:
        send_started.set()
        await release_send.wait()
        raise ReceiverLifecycleError("retry send failed")

    @broker.task(retry_on_error=True)
    async def child() -> None:
        raise ValueError("retry this task")

    @broker.task
    async def parent() -> None:
        try:
            await receiver.run_task(
                child.original_func,
                TaskiqMessage(
                    task_id="nested-retry-failure",
                    task_name=child.task_name,
                    args=[],
                    kwargs={},
                    labels={"retry_on_error": True},
                ),
            )
        except SendTaskError as error:
            failures.append(error)
            await release_parent.wait()

    await parent.kiq()
    monkeypatch.setattr(broker, "kick", failing_kick)
    receiver = Receiver(broker, run_startup=False, wait_tasks_timeout=0.01)
    listener = RunningListener(receiver)
    try:
        await asyncio.wait_for(send_started.wait(), timeout=1)
        listener.request_stop()
        done, _ = await asyncio.wait({listener.task}, timeout=0.05)
        assert not done
        release_send.set()
        await listener.wait_stopped()
        assert len(failures) == 1
        assert isinstance(failures[0].__cause__, ReceiverLifecycleError)
        await asyncio.wait_for(broker.wait_tasks(), timeout=1)
    finally:
        release_send.set()
        release_parent.set()
        await listener.close()


@pytest.mark.parametrize("stop", get_args(StopMode))
@pytest.mark.parametrize(
    "ack_type",
    [AcknowledgeType.WHEN_EXECUTED, AcknowledgeType.WHEN_SAVED],
)
async def test_shutdown_completes_pending_result_write(
    ack_type: AcknowledgeType,
    stop: StopMode,
) -> None:
    saving, release = asyncio.Event(), asyncio.Event()
    running, cancelled = asyncio.Event(), asyncio.Event()
    release_blocked = asyncio.Event()

    class SlowBackend(InmemoryResultBackend[str]):
        async def set_result(self, task_id: str, result: TaskiqResult[str]) -> None:
            if task_id == completed.task_id:
                saving.set()
                await release.wait()
            await super().set_result(task_id, result)

    backend = SlowBackend()
    broker = AsyncQueueBroker().with_result_backend(backend)

    @broker.task
    async def fast() -> str:
        return "completed"

    @broker.task
    async def blocked() -> None:
        running.set()
        try:
            await release_blocked.wait()
        finally:
            cancelled.set()

    completed = await fast.kiq()
    await blocked.kiq()
    receiver = Receiver(
        broker,
        ack_type=ack_type,
        max_async_tasks=2,
        wait_tasks_timeout=0,
        run_startup=False,
    )
    listener = RunningListener(receiver, stop)
    try:
        await asyncio.wait_for(saving.wait(), timeout=1)
        await asyncio.wait_for(running.wait(), timeout=1)
        listener.request_stop()
        await asyncio.wait_for(cancelled.wait(), timeout=1)
        assert not listener.task.done()
        release.set()
        await listener.wait_stopped()
        assert (await backend.get_result(completed.task_id)).return_value == "completed"
        await asyncio.wait_for(broker.wait_tasks(), timeout=1)
        await assert_exact_capacity(receiver, slots=2)
    finally:
        release.set()
        release_blocked.set()
        await listener.close()


async def test_invalid_timeout_does_not_start_executor_work() -> None:
    executed = False

    def target() -> None:
        nonlocal executed
        executed = True

    message = TaskiqMessage(
        task_id="invalid-timeout",
        task_name="target",
        labels={"timeout": "bad"},
        args=[],
        kwargs={},
    )
    with ThreadPoolExecutor(max_workers=1) as executor:
        receiver = Receiver(AsyncQueueBroker(), executor=executor)
        result = await receiver.run_task(target, message)

    assert isinstance(result.error, ValueError)
    assert not executed


@pytest.mark.parametrize("raise_err", [False, True])
async def test_callback_reports_result_write_failure(
    raise_err: bool,
    caplog: pytest.LogCaptureFixture,
) -> None:
    failure = ReceiverLifecycleError("write failed")

    class FailingBackend(InmemoryResultBackend[str]):
        async def set_result(self, task_id: str, result: TaskiqResult[str]) -> None:
            raise failure

    broker = AsyncQueueBroker().with_result_backend(FailingBackend())

    @broker.task
    async def target() -> str:
        return "completed"

    receiver = Receiver(broker)
    message = encoded_message(broker, target.task_name)
    if raise_err:
        with pytest.raises(ReceiverLifecycleError) as caught:
            await receiver.callback(message, raise_err=True)
        assert caught.value is failure
    else:
        await receiver.callback(message)
    assert any(
        record.exc_info and record.exc_info[1] is failure for record in caplog.records
    )
