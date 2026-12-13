import asyncio
import logging
import threading

import anyio
import pytest

from taskiq import InMemoryBroker, TaskiqMessage
from taskiq.abc.middleware import TaskiqMiddleware
from taskiq.events import TaskiqEvents
from taskiq.exceptions import SendTaskError
from taskiq.kicker import AsyncKicker
from taskiq.state import TaskiqState
from tests.brokers.inmemory_contract_support import (
    BlockingPreSendMiddleware,
    BlockingShutdownMiddleware,
    BlockingShutdownResultBackend,
    DrainSignallingInMemoryBroker,
    FailingExecutionMiddleware,
    LifecycleError,
    RecordingLifecycleMiddleware,
    RecordingResultBackend,
)


async def test_each_lifecycle_runs_sync_work_and_closes_resources_once() -> None:
    events: list[str] = []
    broker = InMemoryBroker()
    broker.with_middlewares(RecordingLifecycleMiddleware(events))
    broker.with_result_backend(RecordingResultBackend(events))

    @broker.on_event(TaskiqEvents.CLIENT_STARTUP)
    def record_client_startup(state: TaskiqState) -> None:
        events.append("client.startup")

    @broker.on_event(TaskiqEvents.WORKER_STARTUP)
    def record_worker_startup(state: TaskiqState) -> None:
        events.append("worker.startup")

    @broker.on_event(TaskiqEvents.CLIENT_SHUTDOWN)
    def record_client_shutdown(state: TaskiqState) -> None:
        events.append("client.shutdown")

    @broker.on_event(TaskiqEvents.WORKER_SHUTDOWN)
    def record_worker_shutdown(state: TaskiqState) -> None:
        events.append("worker.shutdown")

    @broker.task
    def sync_task(value: int) -> int:
        return value

    for value in (1, 2):
        events.clear()
        async with broker:
            await broker.startup()
            task = await sync_task.kiq(value)
            await broker.wait_all()
            assert (await task.get_result()).return_value == value
        await broker.shutdown()

        assert events == [
            "client.startup",
            "worker.startup",
            "middleware.startup",
            "backend.startup",
            "client.shutdown",
            "worker.shutdown",
            "middleware.shutdown",
            "backend.shutdown",
        ]


@pytest.mark.parametrize("cancel_shutdown", [False, True])
async def test_shutdown_waits_for_startup_before_closing(cancel_shutdown: bool) -> None:
    events: list[str] = []
    broker = InMemoryBroker().with_middlewares(RecordingLifecycleMiddleware(events))
    startup_started = asyncio.Event()
    release_startup = asyncio.Event()
    shutdown_requested = asyncio.Event()

    @broker.on_event(TaskiqEvents.CLIENT_STARTUP)
    async def block_startup(state: TaskiqState) -> None:
        startup_started.set()
        await release_startup.wait()

    @broker.task
    async def task() -> None:
        events.append("task")

    async def request_shutdown() -> None:
        shutdown_requested.set()
        await broker.shutdown()

    startup = asyncio.create_task(broker.startup())
    try:
        await asyncio.wait_for(startup_started.wait(), timeout=1)
        shutdown = asyncio.create_task(request_shutdown())
        await asyncio.wait_for(shutdown_requested.wait(), timeout=1)
        assert not shutdown.done()
        assert not events
        if cancel_shutdown:
            shutdown.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(shutdown, timeout=1)
    finally:
        release_startup.set()
        await asyncio.wait_for(startup, timeout=1)

    if cancel_shutdown:
        try:
            await task.kiq()
        finally:
            await broker.shutdown()
        assert events == ["middleware.startup", "task", "middleware.shutdown"]
    else:
        await asyncio.wait_for(shutdown, timeout=1)
        assert events == ["middleware.startup", "middleware.shutdown"]


async def test_startup_hook_can_wait_for_its_tasks() -> None:
    broker = InMemoryBroker()

    @broker.task
    async def seed() -> int:
        return 42

    @broker.on_event(TaskiqEvents.CLIENT_STARTUP)
    async def preload(state: TaskiqState) -> None:
        task = await seed.kiq()
        await broker.wait_all()
        state.value = (await task.get_result()).return_value

    async with broker:
        assert broker.state.value == 42


@pytest.mark.parametrize("cancel", [False, True])
async def test_middleware_can_exit_its_startup_cancel_scope(cancel: bool) -> None:
    class ScopedMiddleware(TaskiqMiddleware):
        closed = False

        def startup(self) -> None:
            self.scope = anyio.CancelScope()
            self.scope.__enter__()

        def shutdown(self) -> None:
            self.scope.__exit__(None, None, None)
            self.closed = True

    middleware = ScopedMiddleware()
    broker = InMemoryBroker().with_middlewares(middleware)

    @broker.task
    async def task() -> None:
        await asyncio.sleep(0)

    async def run() -> None:
        async with broker:
            if cancel:
                await task.kiq()
                current = asyncio.current_task()
                assert current is not None
                current.cancel()

    if cancel:
        with pytest.raises(asyncio.CancelledError):
            await asyncio.create_task(run())
    else:
        await run()
    assert middleware.closed


async def test_shutdown_cleans_resources_after_startup_failure() -> None:
    events: list[str] = []
    startup_error = LifecycleError("backend startup failed")
    broker = InMemoryBroker()
    broker.with_middlewares(RecordingLifecycleMiddleware(events))
    broker.with_result_backend(RecordingResultBackend(events, startup_error))

    with pytest.raises(LifecycleError) as exc_info:
        await broker.startup()
    assert exc_info.value is startup_error

    await broker.shutdown()

    assert events == [
        "middleware.startup",
        "backend.startup",
        "middleware.shutdown",
        "backend.shutdown",
    ]


async def test_failed_context_entry_closes_resources_and_allows_restart() -> None:
    events: list[str] = []
    startup_error = LifecycleError("startup failed")
    backend = RecordingResultBackend(events, startup_error, LifecycleError("cleanup"))
    broker = InMemoryBroker().with_middlewares(RecordingLifecycleMiddleware(events))
    broker.with_result_backend(backend)

    @broker.task
    async def task() -> int:
        return 42

    with pytest.raises(LifecycleError) as error:
        async with broker:
            pytest.fail("Failed startup entered the broker context")

    assert error.value is startup_error
    assert events == [
        "middleware.startup",
        "backend.startup",
        "middleware.shutdown",
        "backend.shutdown",
    ]
    with pytest.raises(SendTaskError):
        await task.kiq()
    with pytest.raises(RuntimeError, match="cannot schedule new futures"):
        broker.executor.submit(int)

    backend.startup_error = backend.shutdown_error = None
    async with broker:
        handle = await task.kiq()
    assert (await handle.get_result()).return_value == 42


async def test_shutdown_keeps_first_failure_and_closes_every_resource(
    caplog: pytest.LogCaptureFixture,
) -> None:
    events: list[str] = []
    event_error = LifecycleError("event shutdown failed")
    middleware_error = LifecycleError("middleware shutdown failed")
    backend_error = LifecycleError("backend shutdown failed")
    broker = InMemoryBroker()
    broker.with_middlewares(
        RecordingLifecycleMiddleware(events, shutdown_error=middleware_error),
    )
    broker.with_result_backend(
        RecordingResultBackend(events, shutdown_error=backend_error),
    )

    @broker.on_event(TaskiqEvents.CLIENT_SHUTDOWN)
    def fail_client_shutdown(state: TaskiqState) -> None:
        events.append("client.shutdown")
        raise event_error

    @broker.on_event(TaskiqEvents.WORKER_SHUTDOWN)
    def record_worker_shutdown(state: TaskiqState) -> None:
        events.append("worker.shutdown")

    caplog.set_level(logging.ERROR, logger="taskiq")
    await broker.startup()

    with pytest.raises(LifecycleError) as exc_info:
        await broker.shutdown()

    assert exc_info.value is event_error
    assert events == [
        "middleware.startup",
        "backend.startup",
        "client.shutdown",
        "worker.shutdown",
        "middleware.shutdown",
        "backend.shutdown",
    ]
    assert caplog.text.count("Additional error while shutting down") == 2
    with pytest.raises(RuntimeError, match="cannot schedule new futures"):
        broker.executor.submit(int)

    events.clear()
    await broker.shutdown()
    assert not events


@pytest.mark.parametrize("fail_before_close", [False, True])
async def test_executor_failure_does_not_skip_shutdown_hooks(
    monkeypatch: pytest.MonkeyPatch,
    fail_before_close: bool,
) -> None:
    events: list[str] = []
    broker = InMemoryBroker().with_middlewares(RecordingLifecycleMiddleware(events))
    error = LifecycleError("executor failed")
    close = broker.executor.shutdown

    def fail_close() -> None:
        if not fail_before_close:
            close()
        raise error

    with monkeypatch.context() as patch:
        patch.setattr(broker.executor, "shutdown", fail_close)
        with pytest.raises(LifecycleError) as exc_info:
            await broker.shutdown()

    assert exc_info.value is error
    assert events == ["middleware.shutdown"]
    with pytest.raises(RuntimeError, match="shutdown"):
        await broker.startup()
    await broker.shutdown()
    assert events == ["middleware.shutdown"]
    with pytest.raises(RuntimeError, match="cannot schedule new futures"):
        broker.executor.submit(int)


@pytest.mark.parametrize("shared_pool", [False, True], ids=["closed", "shared"])
def test_shutdown_is_independent_of_loop_executor(shared_pool: bool) -> None:
    async def run() -> None:
        events: list[str] = []
        broker = InMemoryBroker().with_middlewares(RecordingLifecycleMiddleware(events))
        loop = asyncio.get_running_loop()
        if shared_pool:
            loop.set_default_executor(broker.executor)
        else:
            await loop.shutdown_default_executor()

        await broker.shutdown()

        assert events == ["middleware.shutdown"]
        with pytest.raises(RuntimeError, match="cannot schedule new futures"):
            broker.executor.submit(int)

    asyncio.run(run())


async def test_failed_pool_close_submission_blocks_restart_until_retry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[str] = []
    broker = InMemoryBroker().with_middlewares(RecordingLifecycleMiddleware(events))
    pool = broker.executor

    def reject(*args: object, **kwargs: object) -> None:
        raise RuntimeError("cannot start thread")

    with monkeypatch.context() as patch:
        patch.setattr(asyncio.get_running_loop(), "run_in_executor", reject)
        with pytest.raises(RuntimeError, match="cannot start thread"):
            await broker.shutdown()

    with pytest.raises(RuntimeError, match="shutdown"):
        await broker.startup()
    assert not events
    await broker.shutdown()
    assert events == ["middleware.shutdown"]
    with pytest.raises(RuntimeError, match="cannot schedule new futures"):
        pool.submit(int)


async def test_shutdown_cancellation_during_event_is_retryable() -> None:
    events: list[str] = []
    shutdown_started = asyncio.Event()
    keep_shutdown_blocked = asyncio.Event()
    broker = InMemoryBroker()
    broker.with_middlewares(RecordingLifecycleMiddleware(events))
    broker.with_result_backend(RecordingResultBackend(events))

    @broker.on_event(TaskiqEvents.CLIENT_SHUTDOWN)
    async def block_client_shutdown(state: TaskiqState) -> None:
        events.append("client.shutdown")
        shutdown_started.set()
        await keep_shutdown_blocked.wait()

    await broker.startup()
    shutdown_task = asyncio.create_task(broker.shutdown())
    await asyncio.wait_for(shutdown_started.wait(), timeout=1)
    shutdown_task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(shutdown_task, timeout=1)

    assert events == [
        "middleware.startup",
        "backend.startup",
        "client.shutdown",
    ]
    with pytest.raises(RuntimeError, match="cannot schedule new futures"):
        broker.executor.submit(int)

    with pytest.raises(RuntimeError, match="shutdown"):
        await broker.startup()

    keep_shutdown_blocked.set()
    await broker.shutdown()

    assert events == [
        "middleware.startup",
        "backend.startup",
        "client.shutdown",
        "client.shutdown",
        "middleware.shutdown",
        "backend.shutdown",
    ]
    with pytest.raises(RuntimeError, match="cannot schedule new futures"):
        broker.executor.submit(int)


@pytest.mark.parametrize("resource_kind", ["middleware", "backend"])
async def test_shutdown_cancellation_during_resource_is_retryable(
    resource_kind: str,
) -> None:
    shutdown_started = asyncio.Event()
    release_shutdown = asyncio.Event()
    shutdown_finished = asyncio.Event()
    broker = InMemoryBroker()

    if resource_kind == "middleware":
        broker.with_middlewares(
            BlockingShutdownMiddleware(
                shutdown_started,
                release_shutdown,
                shutdown_finished,
            ),
        )
    else:
        broker.with_result_backend(
            BlockingShutdownResultBackend(
                shutdown_started,
                release_shutdown,
                shutdown_finished,
            ),
        )

    await broker.startup()
    shutdown_task = asyncio.create_task(broker.shutdown())
    await asyncio.wait_for(shutdown_started.wait(), timeout=1)
    shutdown_task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(shutdown_task, timeout=1)

    assert not shutdown_finished.is_set()
    with pytest.raises(RuntimeError, match="cannot schedule new futures"):
        broker.executor.submit(int)

    release_shutdown.set()
    await broker.shutdown()

    assert shutdown_finished.is_set()
    with pytest.raises(RuntimeError, match="cannot schedule new futures"):
        broker.executor.submit(int)


async def test_shutdown_preserves_failure_that_precedes_cancellation(
    caplog: pytest.LogCaptureFixture,
) -> None:
    shutdown_started = asyncio.Event()
    release_shutdown = asyncio.Event()
    shutdown_finished = asyncio.Event()
    lifecycle_error = LifecycleError("shutdown handler failed")
    shutdown_event_calls = 0
    broker = InMemoryBroker().with_middlewares(
        BlockingShutdownMiddleware(
            shutdown_started,
            release_shutdown,
            shutdown_finished,
        ),
    )

    @broker.on_event(TaskiqEvents.CLIENT_SHUTDOWN)
    def fail_shutdown(state: TaskiqState) -> None:
        nonlocal shutdown_event_calls
        shutdown_event_calls += 1
        raise lifecycle_error

    caplog.set_level(logging.ERROR, logger="taskiq")
    shutdown_task = asyncio.create_task(broker.shutdown())
    await asyncio.wait_for(shutdown_started.wait(), timeout=1)
    shutdown_task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(shutdown_task, timeout=1)

    assert not shutdown_finished.is_set()
    assert caplog.text.count("Additional error while shutting down") == 0
    with pytest.raises(RuntimeError, match="cannot schedule new futures"):
        broker.executor.submit(int)

    release_shutdown.set()
    with pytest.raises(LifecycleError) as retry_exc_info:
        await broker.shutdown()

    assert retry_exc_info.value is lifecycle_error
    assert shutdown_finished.is_set()
    assert shutdown_event_calls == 1
    assert caplog.text.count("Additional error while shutting down") == 0
    with pytest.raises(RuntimeError, match="cannot schedule new futures"):
        broker.executor.submit(int)


@pytest.mark.parametrize("via_child", [False, True])
async def test_shutdown_hook_cannot_reenter_shutdown(via_child: bool) -> None:
    events: list[str] = []
    broker = InMemoryBroker().with_middlewares(RecordingLifecycleMiddleware(events))

    @broker.on_event(TaskiqEvents.CLIENT_SHUTDOWN)
    async def reenter_shutdown(state: TaskiqState) -> None:
        if via_child:
            await asyncio.create_task(broker.shutdown())
        else:
            await broker.shutdown()

    with pytest.raises(RuntimeError, match="shutdown"):
        await asyncio.wait_for(broker.shutdown(), timeout=1)
    assert events == ["middleware.shutdown"]


async def test_concurrent_shutdown_closes_resources_once() -> None:
    shutdown_started = asyncio.Event()
    release_shutdown = asyncio.Event()
    shutdown_finished = asyncio.Event()
    middleware = BlockingShutdownMiddleware(
        shutdown_started,
        release_shutdown,
        shutdown_finished,
    )
    broker = InMemoryBroker().with_middlewares(middleware)

    first_shutdown = asyncio.create_task(broker.shutdown())
    await asyncio.wait_for(shutdown_started.wait(), timeout=1)
    second_shutdown = asyncio.create_task(broker.shutdown())
    await asyncio.sleep(0)

    assert not second_shutdown.done()
    release_shutdown.set()
    await asyncio.wait_for(
        asyncio.gather(first_shutdown, second_shutdown),
        timeout=1,
    )

    assert middleware.shutdown_calls == 1
    assert shutdown_finished.is_set()
    with pytest.raises(RuntimeError, match="cannot schedule new futures"):
        broker.executor.submit(int)


async def test_shutdown_retry_skips_completed_resources() -> None:
    events: list[str] = []
    shutdown_started = asyncio.Event()
    release_shutdown = asyncio.Event()
    shutdown_finished = asyncio.Event()
    completed_middleware = RecordingLifecycleMiddleware(events)
    blocking_middleware = BlockingShutdownMiddleware(
        shutdown_started,
        release_shutdown,
        shutdown_finished,
    )
    broker = InMemoryBroker().with_middlewares(
        completed_middleware,
        blocking_middleware,
    )

    first_attempt = asyncio.create_task(broker.shutdown())
    await asyncio.wait_for(shutdown_started.wait(), timeout=1)
    first_attempt.cancel()

    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(first_attempt, timeout=1)

    assert events == ["middleware.shutdown"]
    assert blocking_middleware.shutdown_calls == 1

    release_shutdown.set()
    await broker.shutdown()

    assert events == ["middleware.shutdown"]
    assert blocking_middleware.shutdown_calls == 2
    assert shutdown_finished.is_set()


@pytest.mark.parametrize("error_type", [LifecycleError, asyncio.CancelledError])
async def test_task_failure_does_not_shield_resource_cancellation(
    error_type: type[BaseException],
) -> None:
    shutdown_started = asyncio.Event()
    release_shutdown = asyncio.Event()
    shutdown_finished = asyncio.Event()
    task_error = error_type("in-memory task failed")
    broker = InMemoryBroker()
    broker.with_middlewares(FailingExecutionMiddleware(task_error))
    broker.with_middlewares(
        BlockingShutdownMiddleware(
            shutdown_started,
            release_shutdown,
            shutdown_finished,
        ),
    )

    @broker.task
    async def failing_task() -> None:
        return None

    await failing_task.kiq()
    await asyncio.wait(broker._running_tasks, timeout=1)
    assert not broker._running_tasks

    cancel_scope = anyio.CancelScope()

    async def run_shutdown() -> None:
        with cancel_scope:
            await broker.shutdown()

    shutdown_task = asyncio.create_task(run_shutdown())
    try:
        await asyncio.wait_for(shutdown_started.wait(), timeout=1)
        cancel_scope.cancel()
        done, _ = await asyncio.wait({shutdown_task}, timeout=1)
        assert done, "A background failure shielded the shutdown hook"
        await shutdown_task
        assert not shutdown_finished.is_set()
    finally:
        release_shutdown.set()
        if not shutdown_task.done():
            await asyncio.gather(shutdown_task, return_exceptions=True)

    with pytest.raises(RuntimeError, match="cannot schedule new futures"):
        broker.executor.submit(int)

    with pytest.raises(error_type) as exc_info:
        await broker.shutdown()

    # Python 3.10 can replace CancelledError when retrieving a task result.
    if error_type is LifecycleError:
        assert exc_info.value is task_error
    assert shutdown_finished.is_set()
    with pytest.raises(RuntimeError, match="cannot schedule new futures"):
        broker.executor.submit(int)


async def test_cancelled_shutdown_drains_before_resource_cleanup() -> None:
    task_started = asyncio.Event()
    finish_task = asyncio.Event()
    drain_started = asyncio.Event()
    drain_restarted = asyncio.Event()
    events: list[str] = []
    broker = DrainSignallingInMemoryBroker(drain_started, drain_restarted)
    broker.with_middlewares(RecordingLifecycleMiddleware(events))
    broker.with_result_backend(RecordingResultBackend(events))

    @broker.task
    async def running_task() -> None:
        events.append("task.started")
        task_started.set()
        await finish_task.wait()
        events.append("task.finished")

    await broker.startup()
    await running_task.kiq()
    await asyncio.wait_for(task_started.wait(), timeout=1)

    shutdown_task = asyncio.create_task(broker.shutdown())
    await asyncio.wait_for(drain_started.wait(), timeout=1)
    shutdown_task.cancel()
    await asyncio.wait_for(drain_restarted.wait(), timeout=1)

    assert not shutdown_task.done()
    finish_task.set()

    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(asyncio.shield(shutdown_task), timeout=1)

    assert events == [
        "middleware.startup",
        "backend.startup",
        "task.started",
        "task.finished",
        "middleware.shutdown",
        "backend.shutdown",
    ]
    assert not broker._running_tasks
    with pytest.raises(RuntimeError, match="cannot schedule new futures"):
        broker.executor.submit(int)


async def test_anyio_cancellation_does_not_spin_while_draining() -> None:
    task_started = asyncio.Event()
    finish_task = asyncio.Event()
    drain_started = asyncio.Event()
    broker = DrainSignallingInMemoryBroker(drain_started)

    @broker.task
    async def running_task() -> None:
        task_started.set()
        await finish_task.wait()

    await running_task.kiq()
    await asyncio.wait_for(task_started.wait(), timeout=1)

    cancel_scope = anyio.CancelScope()

    async def cancel_then_release() -> None:
        await drain_started.wait()
        cancel_scope.cancel()
        await asyncio.sleep(0)
        finish_task.set()

    cancellation_driver = asyncio.create_task(cancel_then_release())
    with cancel_scope:
        await broker.shutdown()
    await asyncio.wait_for(cancellation_driver, timeout=1)

    assert broker.drain_calls == 2
    with pytest.raises(RuntimeError, match="cannot schedule new futures"):
        broker.executor.submit(int)


async def test_resumed_shutdown_does_not_replay_caller_cancellation() -> None:
    events: list[str] = []
    broker = InMemoryBroker().with_middlewares(RecordingLifecycleMiddleware(events))

    @broker.on_event(TaskiqEvents.CLIENT_SHUTDOWN)
    async def close(state: TaskiqState) -> None:
        events.append("closing")
        await asyncio.sleep(0)
        events.append("closed")

    with anyio.CancelScope() as scope:
        scope.cancel()
        await broker.shutdown()

    assert events == ["closing"]
    await broker.shutdown()
    assert events == ["closing", "closing", "closed", "middleware.shutdown"]


async def test_shutdown_waits_for_running_tasks_before_resource_cleanup() -> None:
    task_started = asyncio.Event()
    finish_task = asyncio.Event()
    drain_started = asyncio.Event()
    events: list[str] = []
    broker = DrainSignallingInMemoryBroker(drain_started)
    broker.with_middlewares(RecordingLifecycleMiddleware(events))
    broker.with_result_backend(RecordingResultBackend(events))

    @broker.on_event(TaskiqEvents.CLIENT_SHUTDOWN)
    def record_client_shutdown(state: TaskiqState) -> None:
        events.append("client.shutdown")

    @broker.task
    async def running_task() -> None:
        events.append("task.started")
        task_started.set()
        await finish_task.wait()
        events.append("task.finished")

    await broker.startup()
    await running_task.kiq()
    await asyncio.wait_for(task_started.wait(), timeout=1)

    shutdown_task = asyncio.create_task(broker.shutdown())
    await asyncio.wait_for(drain_started.wait(), timeout=1)
    assert not shutdown_task.done()

    finish_task.set()
    await asyncio.wait_for(shutdown_task, timeout=1)

    assert events == [
        "middleware.startup",
        "backend.startup",
        "task.started",
        "task.finished",
        "client.shutdown",
        "middleware.shutdown",
        "backend.shutdown",
    ]
    assert not broker._running_tasks


@pytest.mark.parametrize("cancel_shutdown", [False, True])
async def test_shutdown_joins_cancelled_sync_execution_once(
    cancel_shutdown: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    loop = asyncio.get_running_loop()
    events: list[str] = []
    task_started = asyncio.Event()
    executor_closing = asyncio.Event()
    finish_task = threading.Event()
    broker = InMemoryBroker(await_inplace=True)
    broker.with_middlewares(RecordingLifecycleMiddleware(events))

    @broker.task
    def sync_task() -> None:
        events.append("task.started")
        loop.call_soon_threadsafe(task_started.set)
        assert finish_task.wait(timeout=5)
        events.append("task.finished")

    await broker.startup()
    close_executor = broker.executor.shutdown

    def observe_shutdown() -> None:
        events.append("executor.closing")
        loop.call_soon_threadsafe(executor_closing.set)
        close_executor()

    monkeypatch.setattr(broker.executor, "shutdown", observe_shutdown)
    sender = asyncio.create_task(sync_task.kiq())
    try:
        await asyncio.wait_for(task_started.wait(), timeout=1)
        sender.cancel()
        await asyncio.wait_for(asyncio.shield(sender), timeout=1)

        shutdown_task = asyncio.create_task(broker.shutdown())
        await asyncio.wait_for(executor_closing.wait(), timeout=1)
        if cancel_shutdown:
            shutdown_task.cancel()
            await asyncio.sleep(0)
        assert not shutdown_task.done()
    finally:
        # Only the event loop can release the thread that shutdown must join.
        finish_task.set()

    if cancel_shutdown:
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(asyncio.shield(shutdown_task), timeout=1)
    else:
        await asyncio.wait_for(shutdown_task, timeout=1)

    assert events == [
        "middleware.startup",
        "task.started",
        "executor.closing",
        "task.finished",
        "middleware.shutdown",
    ]


@pytest.mark.parametrize("await_inplace", [False, True])
async def test_shutdown_waits_for_send_blocked_in_pre_send(
    await_inplace: bool,
) -> None:
    pre_send_started = asyncio.Event()
    release_pre_send = asyncio.Event()
    resource_shutdown_started = asyncio.Event()
    drain_started = asyncio.Event()
    task_executed = asyncio.Event()
    middleware = BlockingPreSendMiddleware(
        pre_send_started,
        release_pre_send,
        resource_shutdown_started,
    )
    broker = DrainSignallingInMemoryBroker(
        drain_started,
        await_inplace=await_inplace,
    ).with_middlewares(middleware)

    @broker.task
    async def task() -> None:
        task_executed.set()

    sender = asyncio.create_task(task.kiq())
    await asyncio.wait_for(pre_send_started.wait(), timeout=1)
    shutdown_task = asyncio.create_task(broker.shutdown())
    await asyncio.wait_for(drain_started.wait(), timeout=1)

    assert not shutdown_task.done()
    assert not resource_shutdown_started.is_set()

    release_pre_send.set()
    await asyncio.wait_for(sender, timeout=1)
    await asyncio.wait_for(shutdown_task, timeout=1)

    assert task_executed.is_set()
    assert resource_shutdown_started.is_set()
    assert middleware.pre_send_calls == 1
    assert not broker._inflight_sends
    assert not broker._running_tasks


async def test_shutdown_rejects_new_sends_from_running_callback() -> None:
    draining = asyncio.Event()
    broker = DrainSignallingInMemoryBroker(draining)

    class AttemptDuplicate(TaskiqMiddleware):
        def pre_send(self, message: TaskiqMessage) -> TaskiqMessage:
            if "_retries" in message.labels:
                message.task_id = "changed-by-middleware"
            return message

        async def pre_execute(self, message: TaskiqMessage) -> TaskiqMessage:
            await draining.wait()
            assert "_retries" not in message.labels
            # A matching ID and labels alone do not make a new send a retry.
            duplicate = task.kicker().with_task_id(message.task_id)
            with pytest.raises(SendTaskError):
                await duplicate.with_labels(_retries=1).kiq()

            retargeted = AsyncKicker.for_retry(broker, message, retries=1)
            with pytest.raises(SendTaskError):
                await retargeted.with_task_id("different").kiq()

            # An inherited context does not let a child act for its parent.
            retry = AsyncKicker.for_retry(broker, message, retries=1)
            with pytest.raises(SendTaskError):
                await asyncio.create_task(retry.kiq())

            # A pre_send hook cannot redirect a valid retry to a new ID.
            with pytest.raises(SendTaskError):
                await retry.kiq()
            return message

    broker.with_middlewares(AttemptDuplicate())

    @broker.task
    async def task() -> str:
        return "ok"

    handle = await task.kiq()
    await asyncio.wait_for(broker.shutdown(), timeout=1)
    assert (await handle.get_result()).return_value == "ok"


async def test_shutdown_rejects_send_before_pre_send_side_effects() -> None:
    pre_send_started = asyncio.Event()
    release_pre_send = asyncio.Event()
    release_pre_send.set()
    resource_shutdown_started = asyncio.Event()
    middleware = BlockingPreSendMiddleware(
        pre_send_started,
        release_pre_send,
        resource_shutdown_started,
    )
    broker = InMemoryBroker().with_middlewares(middleware)

    @broker.task
    async def task() -> None:
        return None

    await broker.shutdown()

    with pytest.raises(SendTaskError) as exc_info:
        await task.kiq()

    assert isinstance(exc_info.value.__cause__, RuntimeError)
    assert middleware.pre_send_calls == 0
    assert not pre_send_started.is_set()


@pytest.mark.parametrize("await_inplace", [False, True])
async def test_shutdown_rejects_work_after_drain_starts(
    await_inplace: bool,
) -> None:
    shutdown_started = asyncio.Event()
    finish_shutdown = asyncio.Event()
    task_executed = False
    broker = InMemoryBroker(await_inplace=await_inplace)

    @broker.on_event(TaskiqEvents.CLIENT_SHUTDOWN)
    async def block_client_shutdown(state: TaskiqState) -> None:
        shutdown_started.set()
        await finish_shutdown.wait()

    @broker.task
    async def task() -> None:
        nonlocal task_executed
        task_executed = True

    shutdown_task = asyncio.create_task(broker.shutdown())
    await asyncio.wait_for(shutdown_started.wait(), timeout=1)

    with pytest.raises(SendTaskError) as exc_info:
        await task.kiq()

    assert isinstance(exc_info.value.__cause__, RuntimeError)
    message = TaskiqMessage(
        task_id="late-direct-task-id",
        task_name=task.task_name,
        labels={},
        labels_types={},
        args=[],
        kwargs={},
    )
    with pytest.raises(RuntimeError, match="shutting down"):
        await broker.kick(broker.formatter.dumps(message))

    assert not task_executed
    finish_shutdown.set()
    await asyncio.wait_for(shutdown_task, timeout=1)
    assert not broker._inflight_sends
    assert not broker._running_tasks


async def test_wait_all_retains_failure_from_already_completed_task() -> None:
    task_error = LifecycleError("completed in-memory task failed")
    broker = InMemoryBroker()
    broker.with_middlewares(FailingExecutionMiddleware(task_error))

    @broker.task
    async def failing_task() -> None:
        return None

    await failing_task.kiq()
    await asyncio.wait(broker._running_tasks, timeout=1)
    assert not broker._running_tasks

    with pytest.raises(LifecycleError) as exc_info:
        await broker.wait_all()

    assert exc_info.value is task_error
    await broker.wait_all()
    await broker.shutdown()


async def test_shutdown_cleans_resources_after_task_failure() -> None:
    events: list[str] = []
    task_error = LifecycleError("in-memory task failed")
    middleware_error = LifecycleError("middleware shutdown failed")
    broker = InMemoryBroker()
    broker.with_middlewares(FailingExecutionMiddleware(task_error))
    broker.with_middlewares(
        RecordingLifecycleMiddleware(events, shutdown_error=middleware_error),
    )
    broker.with_result_backend(RecordingResultBackend(events))

    @broker.task
    async def failing_task() -> None:
        return None

    await broker.startup()
    await failing_task.kiq()

    with pytest.raises(LifecycleError) as exc_info:
        await broker.shutdown()

    assert exc_info.value is task_error
    assert events == [
        "middleware.startup",
        "backend.startup",
        "middleware.shutdown",
        "backend.shutdown",
    ]
    assert not broker._running_tasks
    with pytest.raises(RuntimeError, match="cannot schedule new futures"):
        broker.executor.submit(int)
