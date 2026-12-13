import asyncio
import inspect
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from types import CoroutineType
from typing import Any, NoReturn

import pytest

from taskiq import (
    InMemoryBroker,
    SimpleRetryMiddleware,
    SmartRetryMiddleware,
    TaskiqMessage,
)
from taskiq.exceptions import SendTaskError, UnknownTaskError
from taskiq.kicker import AsyncKicker
from taskiq.message import BrokerMessage
from tests.brokers.inmemory_contract_support import (
    BlockingPostSendMiddleware,
    BlockingPreSendMiddleware,
    CoordinatedPostSendMiddleware,
    DeferredChildDrainMiddleware,
    DrainSignallingInMemoryBroker,
    FailingExecutionMiddleware,
    FailingPostSendMiddleware,
    InterruptedKickInMemoryBroker,
    LifecycleError,
    PostSendError,
    RecordingKickInMemoryBroker,
    ReentrantDrainMiddleware,
    RejectingKickInMemoryBroker,
    ReplacingKickInMemoryBroker,
    TransformingKickInMemoryBroker,
)


async def test_direct_kick_preserves_inline_execution() -> None:
    task_executed = False
    broker = InMemoryBroker(await_inplace=True)

    @broker.task(task_name="direct.task")
    async def task() -> None:
        nonlocal task_executed
        task_executed = True

    message = TaskiqMessage(
        task_id="direct-task-id",
        task_name=task.task_name,
        labels={},
        labels_types={},
        args=[],
        kwargs={},
    )
    await broker.kick(broker.formatter.dumps(message))

    assert task_executed
    await broker.wait_all()
    await broker.shutdown()


@pytest.mark.parametrize("await_inplace", [False, True])
@pytest.mark.parametrize("cancel", [False, True], ids=["failure", "cancellation"])
async def test_interrupted_kick_preserves_accepted_execution(
    await_inplace: bool,
    cancel: bool,
) -> None:
    sending = ContextVar("sending", default=False)

    class ScopedSend(BlockingPostSendMiddleware):
        def pre_send(self, message: TaskiqMessage) -> TaskiqMessage:
            self.token = sending.set(True)
            return super().pre_send(message)

        async def post_send(self, message: TaskiqMessage) -> None:
            await super().post_send(message)
            sending.reset(self.token)

        def pre_execute(self, message: TaskiqMessage) -> TaskiqMessage:
            assert not sending.get()
            return super().pre_execute(message)

    post_send = ScopedSend()
    kick_error = None if cancel else LifecycleError("kick failed after acceptance")
    broker = InterruptedKickInMemoryBroker(
        kick_error,
        await_inplace=await_inplace,
    ).with_middlewares(post_send)

    @broker.task
    async def task() -> None:
        post_send.events.append("task")

    async def send() -> None:
        expected = asyncio.CancelledError if cancel else SendTaskError
        with pytest.raises(expected) as error:
            await task.kiq()
        if not cancel:
            assert error.value.__cause__ is kick_error
        assert not sending.get()

    sender = asyncio.create_task(send())
    if cancel:
        await asyncio.wait_for(broker.accepted.wait(), timeout=1)
        sender.cancel()

    await asyncio.wait_for(post_send.started.wait(), timeout=1)
    assert post_send.events == ["pre_send", "post_send.started"]
    post_send.release.set()
    await asyncio.wait_for(sender, timeout=1)
    await asyncio.wait_for(broker.wait_all(), timeout=1)

    assert post_send.events == [
        "pre_send",
        "post_send.started",
        "post_send.finished",
        "pre_execute",
        "task",
        "post_execute",
    ]
    await broker.shutdown()


async def test_failed_kick_preserves_first_background_failure() -> None:
    kick_error = LifecycleError("kick failed after acceptance")
    post_send_error = PostSendError("post-send failed")
    broker = InterruptedKickInMemoryBroker(kick_error, await_inplace=False, copies=2)
    completed: list[str] = []
    broker.with_middlewares(
        FailingPostSendMiddleware(post_send_error),
        FailingExecutionMiddleware(LifecycleError("execution failed")),
    )

    @broker.task
    async def task() -> None:
        completed.append("task")

    with pytest.raises(SendTaskError) as send:
        await task.kiq()
    assert send.value.__cause__ is kick_error

    with pytest.raises(PostSendError) as background:
        await broker.wait_all()
    assert background.value is post_send_error
    assert completed == ["task"]
    await broker.shutdown()


@pytest.mark.parametrize("interrupted", [False, True], ids=["post_send", "kick"])
async def test_failed_send_keeps_background_deliveries_independent(
    interrupted: bool,
) -> None:
    if interrupted:
        broker: InMemoryBroker = InterruptedKickInMemoryBroker(
            LifecycleError("kick failed"),
            await_inplace=False,
            copies=2,
        )
    else:
        broker = RecordingKickInMemoryBroker(await_inplace=False, copies=2)
        broker.with_middlewares(FailingPostSendMiddleware(PostSendError()))

    active = ContextVar("active", default=False)
    observed: list[bool] = []
    both_started = asyncio.Event()

    @broker.task
    async def task() -> None:
        observed.append(active.get())
        active.set(True)
        if len(observed) == 2:
            both_started.set()
        await both_started.wait()

    with pytest.raises(SendTaskError if interrupted else PostSendError):
        await task.kiq()
    try:
        await asyncio.wait_for(both_started.wait(), timeout=1)
    finally:
        both_started.set()
        await broker.shutdown()
    assert observed == [False, False]


@pytest.mark.parametrize("await_inplace", [False, True])
async def test_kick_preserves_each_accepted_payload(await_inplace: bool) -> None:
    class ReusingBroker(InMemoryBroker):
        async def kick(self, message: BrokerMessage) -> None:
            await super().kick(message)
            second = self.formatter.loads(message.message)
            second.args[0] = 2
            message.message = self.formatter.dumps(second).message
            await super().kick(message)

    broker = ReusingBroker(await_inplace=await_inplace)
    values: list[int] = []

    @broker.task
    async def record(value: int) -> None:
        values.append(value)

    await record.kiq(1)
    await broker.shutdown()
    assert values == [1, 2]


@pytest.mark.parametrize("await_inplace", [False, True])
@pytest.mark.parametrize("retry", [SimpleRetryMiddleware, SmartRetryMiddleware])
async def test_kick_can_delegate_only_admitted_messages_during_shutdown(
    await_inplace: bool,
    retry: type[SimpleRetryMiddleware | SmartRetryMiddleware],
) -> None:
    class DelegatingBroker(InMemoryBroker):
        async def kick(self, message: BrokerMessage) -> None:
            other = message.model_copy(update={"task_id": "unrelated"})
            with pytest.raises(RuntimeError, match="shutting down"):
                await asyncio.create_task(super().kick(other))
            await asyncio.create_task(super().kick(message))

    started, release = asyncio.Event(), asyncio.Event()
    broker = DelegatingBroker(await_inplace=await_inplace).with_middlewares(
        BlockingPreSendMiddleware(started, release, asyncio.Event()),
        retry(default_retry_count=2),
    )
    attempts = 0

    @broker.task(retry_on_error=True)
    async def task() -> int:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RuntimeError("retry")
        return 42

    sender = asyncio.create_task(task.kiq())
    await asyncio.wait_for(started.wait(), timeout=1)
    asyncio.get_running_loop().call_soon(release.set)
    await broker.shutdown()
    handle = await sender
    assert attempts == 2
    assert (await handle.get_result()).return_value == 42


@pytest.mark.parametrize("await_inplace", [False, True])
@pytest.mark.parametrize("shutdown_during_send", [False, True])
async def test_public_kick_dispatches_the_message_accepted_by_base(
    await_inplace: bool,
    shutdown_during_send: bool,
) -> None:
    executed_tasks: list[str] = []
    broker = TransformingKickInMemoryBroker(
        "replacement",
        await_inplace=await_inplace,
    )

    @broker.task(task_name="original")
    async def original() -> None:
        executed_tasks.append("original")

    @broker.task(task_name="replacement")
    async def replacement() -> None:
        executed_tasks.append("replacement")

    if shutdown_during_send:
        started, release = asyncio.Event(), asyncio.Event()
        broker.with_middlewares(
            BlockingPreSendMiddleware(started, release, asyncio.Event()),
        )
        sender = asyncio.create_task(original.kiq())
        await asyncio.wait_for(started.wait(), timeout=1)
        asyncio.get_running_loop().call_soon(release.set)
        await broker.shutdown()
        await sender
    else:
        await original.kiq()
        await broker.wait_all()

    assert executed_tasks == ["replacement"]
    await broker.shutdown()


@pytest.mark.parametrize("await_inplace", [False, True])
@pytest.mark.parametrize("copies", [1, 2])
async def test_async_post_send_finishes_before_execution(
    await_inplace: bool,
    copies: int,
) -> None:
    post_send = BlockingPostSendMiddleware()
    broker = RecordingKickInMemoryBroker(await_inplace=await_inplace, copies=copies)
    broker.with_middlewares(post_send)

    @broker.task
    async def task() -> None:
        post_send.events.append("task")

    kiq_task = asyncio.create_task(task.kiq())
    await asyncio.wait_for(post_send.started.wait(), timeout=1)

    assert broker.kick_calls == 1
    assert post_send.events == ["pre_send", "post_send.started"]

    post_send.release.set()
    await asyncio.wait_for(kiq_task, timeout=1)
    await broker.shutdown()

    assert (
        post_send.events
        == [
            "pre_send",
            "post_send.started",
            "post_send.finished",
        ]
        + ["pre_execute", "task", "post_execute"] * copies
    )


@pytest.mark.parametrize("await_inplace", [False, True])
async def test_rejected_public_kick_skips_post_send(
    await_inplace: bool,
) -> None:
    post_send = BlockingPostSendMiddleware()
    post_send.release.set()
    kick_error = LifecycleError("public kick rejected the send")
    broker = RejectingKickInMemoryBroker(
        kick_error,
        await_inplace=await_inplace,
    ).with_middlewares(post_send)

    @broker.task
    async def task() -> None:
        post_send.events.append("task")

    with pytest.raises(SendTaskError) as exc_info:
        await task.kiq()

    assert exc_info.value.__cause__ is kick_error
    await broker.shutdown()
    assert broker.kick_calls == 1
    assert post_send.events == ["pre_send"]


@pytest.mark.parametrize("await_inplace", [False, True])
async def test_replaced_public_kick_skips_local_execution(
    await_inplace: bool,
) -> None:
    post_send = BlockingPostSendMiddleware()
    post_send.release.set()
    broker = ReplacingKickInMemoryBroker(
        await_inplace=await_inplace,
    ).with_middlewares(post_send)

    @broker.task
    async def task() -> None:
        post_send.events.append("task")

    await task.kiq()

    await broker.shutdown()
    assert broker.kick_calls == 1
    assert post_send.events == [
        "pre_send",
        "post_send.started",
        "post_send.finished",
    ]


async def test_concurrent_inline_sends_keep_per_invocation_ownership() -> None:
    first_task_finished = asyncio.Event()
    second_task_started = asyncio.Event()
    finish_second_task = asyncio.Event()
    second_task_finished = asyncio.Event()
    broker = InMemoryBroker(await_inplace=True)

    @broker.task(task_name="first.task")
    async def first_task() -> None:
        first_task_finished.set()

    @broker.task(task_name="second.task")
    async def second_task() -> None:
        second_task_started.set()
        await finish_second_task.wait()
        second_task_finished.set()

    post_send = CoordinatedPostSendMiddleware(
        first_task.task_name,
        second_task.task_name,
    )
    broker.with_middlewares(post_send)

    first_sender = asyncio.create_task(first_task.kiq())
    await asyncio.wait_for(post_send.first_started.wait(), timeout=1)
    second_sender = asyncio.create_task(second_task.kiq())
    await asyncio.wait_for(post_send.second_started.wait(), timeout=1)

    await asyncio.wait_for(first_sender, timeout=1)
    assert first_task_finished.is_set()
    assert not second_task_started.is_set()
    assert not second_sender.done()

    post_send.release_second.set()
    await asyncio.wait_for(second_task_started.wait(), timeout=1)
    assert not second_sender.done()

    finish_second_task.set()
    await asyncio.wait_for(second_sender, timeout=1)

    assert second_task_finished.is_set()
    await broker.shutdown()


async def test_inline_send_preserves_caller_task_context() -> None:
    context_value: ContextVar[str] = ContextVar(
        "inmemory_inline_context",
        default="caller",
    )
    caller_task = asyncio.current_task()
    execution_task: asyncio.Task[Any] | None = None
    broker = InMemoryBroker(await_inplace=True)

    @broker.task
    async def task() -> None:
        nonlocal execution_task
        execution_task = asyncio.current_task()
        context_value.set("execution")

    await task.kiq()

    assert execution_task is caller_task
    assert context_value.get() == "execution"
    await broker.shutdown()


async def test_post_send_failure_does_not_retract_accepted_inline_task() -> None:
    post_send_error = PostSendError("post-send failed")
    task_executed = False
    broker = InMemoryBroker(await_inplace=True)
    broker.with_middlewares(FailingPostSendMiddleware(post_send_error))

    @broker.task
    async def task() -> None:
        nonlocal task_executed
        task_executed = True

    with pytest.raises(PostSendError) as exc_info:
        await task.kiq()

    assert exc_info.value is post_send_error
    assert task_executed
    await broker.shutdown()


async def test_sender_cancellation_after_post_send_failure_keeps_execution() -> None:
    post_send_error = PostSendError("post-send failed")
    task_started = asyncio.Event()
    finish_task = asyncio.Event()
    task_cancelled = False
    task_finished = False
    broker = InMemoryBroker(await_inplace=True)
    broker.with_middlewares(FailingPostSendMiddleware(post_send_error))

    @broker.task
    async def task() -> None:
        nonlocal task_cancelled, task_finished
        task_started.set()
        try:
            await finish_task.wait()
        except asyncio.CancelledError:
            task_cancelled = True
            raise
        task_finished = True

    sender = asyncio.create_task(task.kiq())
    await asyncio.wait_for(task_started.wait(), timeout=1)
    sender.cancel()

    with pytest.raises(asyncio.CancelledError):
        await sender

    assert not task_cancelled
    finish_task.set()
    await asyncio.wait_for(broker.wait_all(), timeout=1)
    assert task_finished
    await broker.shutdown()


@pytest.mark.parametrize("copies", [1, 2])
async def test_inline_execution_failure_preserves_other_deliveries(copies: int) -> None:
    execution_error = LifecycleError("execution failed")
    broker = RecordingKickInMemoryBroker(await_inplace=True, copies=copies)
    broker.with_middlewares(FailingExecutionMiddleware(execution_error))
    completed: list[str] = []

    @broker.task
    async def task() -> None:
        completed.append("task")

    with pytest.raises(SendTaskError) as exc_info:
        await task.kiq()

    assert exc_info.value.__cause__ is execution_error
    assert completed == ["task"] * (copies - 1)
    await broker.wait_all()
    await broker.shutdown()


async def test_kicker_wraps_unknown_inmemory_task() -> None:
    broker = InMemoryBroker()
    kicker: AsyncKicker[Any, Any] = AsyncKicker("missing.task", broker, {})

    with pytest.raises(SendTaskError) as exc_info:
        await kicker.kiq()

    assert isinstance(exc_info.value.__cause__, UnknownTaskError)
    await broker.shutdown()


@pytest.mark.parametrize("await_inplace", [False, True])
async def test_post_send_failure_preserves_execution_error_ownership(
    await_inplace: bool,
) -> None:
    post_send_error = PostSendError("post-send failed")
    execution_error = LifecycleError("execution failed")
    broker = InMemoryBroker(await_inplace=await_inplace)
    broker.with_middlewares(
        FailingPostSendMiddleware(post_send_error),
        FailingExecutionMiddleware(execution_error),
    )

    @broker.task
    async def task() -> None:
        return None

    with pytest.raises(PostSendError) as exc_info:
        await task.kiq()

    assert exc_info.value is post_send_error
    if await_inplace:
        assert exc_info.value.__cause__ is execution_error
        await broker.wait_all()
    else:
        with pytest.raises(LifecycleError) as execution_exc_info:
            await broker.wait_all()
        assert execution_exc_info.value is execution_error

    await broker.shutdown()


async def test_post_send_failure_remains_primary_when_execution_is_cancelled() -> None:
    post_send_error = PostSendError("post-send failed")
    execution_cancel = asyncio.CancelledError("execution cancelled")
    broker = InMemoryBroker(await_inplace=True)
    broker.with_middlewares(
        FailingPostSendMiddleware(post_send_error),
        FailingExecutionMiddleware(execution_cancel),
    )

    @broker.task
    async def task() -> None:
        return None

    with pytest.raises(PostSendError) as exc_info:
        await task.kiq()

    assert exc_info.value is post_send_error
    assert isinstance(exc_info.value.__cause__, asyncio.CancelledError)
    await broker.wait_all()
    await broker.shutdown()


async def test_post_send_cancellation_does_not_retract_accepted_inline_task() -> None:
    post_send = BlockingPostSendMiddleware()
    task_executed = asyncio.Event()
    broker = InMemoryBroker(await_inplace=True)
    broker.with_middlewares(post_send)

    @broker.task
    async def task() -> None:
        task_executed.set()

    kiq_task = asyncio.create_task(task.kiq())
    await asyncio.wait_for(post_send.started.wait(), timeout=1)
    kiq_task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await kiq_task

    await asyncio.wait_for(task_executed.wait(), timeout=1)
    await asyncio.wait_for(broker.wait_all(), timeout=1)
    await broker.shutdown()


async def test_sender_cancellation_preserves_inline_execution_cancellation() -> None:
    task_started = asyncio.Event()
    task_cancelled = asyncio.Event()
    keep_running = asyncio.Event()
    broker = InMemoryBroker(await_inplace=True)

    @broker.task
    async def task() -> None:
        task_started.set()
        try:
            await keep_running.wait()
        except asyncio.CancelledError:
            task_cancelled.set()
            raise

    kiq_task = asyncio.create_task(task.kiq())
    await asyncio.wait_for(task_started.wait(), timeout=1)
    kiq_task.cancel()

    await asyncio.wait_for(asyncio.shield(kiq_task), timeout=1)

    assert not kiq_task.cancelled()
    assert task_cancelled.is_set()
    await broker.wait_all()
    await broker.shutdown()


async def test_shutdown_waits_for_send_blocked_in_post_send() -> None:
    post_send = BlockingPostSendMiddleware()
    task_executed = asyncio.Event()
    drain_started = asyncio.Event()
    broker = DrainSignallingInMemoryBroker(drain_started)
    broker.with_middlewares(post_send)

    @broker.task
    async def task() -> None:
        task_executed.set()

    kiq_task = asyncio.create_task(task.kiq())
    await asyncio.wait_for(post_send.started.wait(), timeout=1)
    shutdown_task = asyncio.create_task(broker.shutdown())
    await asyncio.wait_for(drain_started.wait(), timeout=1)

    assert not shutdown_task.done()
    assert not task_executed.is_set()

    post_send.release.set()
    await kiq_task
    await asyncio.wait_for(shutdown_task, timeout=1)

    assert task_executed.is_set()


@pytest.mark.parametrize("await_inplace", [False, True])
async def test_cancelled_wait_all_does_not_cancel_accepted_send(
    await_inplace: bool,
) -> None:
    post_send = BlockingPostSendMiddleware()
    task_executed = asyncio.Event()
    drain_started = asyncio.Event()
    broker = DrainSignallingInMemoryBroker(
        drain_started,
        await_inplace=await_inplace,
    )
    broker.with_middlewares(post_send)

    @broker.task
    async def task() -> None:
        task_executed.set()

    sender = asyncio.create_task(task.kiq())
    await asyncio.wait_for(post_send.started.wait(), timeout=1)
    drain = asyncio.create_task(broker.wait_all())
    await asyncio.wait_for(drain_started.wait(), timeout=1)
    drain.cancel()

    with pytest.raises(asyncio.CancelledError):
        await drain

    assert not sender.done()
    assert not task_executed.is_set()

    post_send.release.set()
    await asyncio.wait_for(sender, timeout=1)
    await asyncio.wait_for(task_executed.wait(), timeout=1)
    await asyncio.wait_for(broker.wait_all(), timeout=1)
    await broker.shutdown()


@pytest.mark.parametrize("operation", ["wait_all", "startup", "shutdown"])
@pytest.mark.parametrize("await_inplace", [False, True])
async def test_execution_cannot_reenter_broker_lifecycle(
    operation: str,
    await_inplace: bool,
) -> None:
    broker = InMemoryBroker(await_inplace=await_inplace)
    drain_error: RuntimeError | None = None

    @broker.task
    async def task() -> None:
        nonlocal drain_error
        try:
            await getattr(broker, operation)()
        except RuntimeError as exc:
            drain_error = exc

    await asyncio.wait_for(task.kiq(), timeout=1)
    await asyncio.wait_for(broker.wait_all(), timeout=1)

    assert drain_error is not None
    assert str(drain_error).startswith(f"InMemoryBroker.{operation}()")
    assert broker.executor.submit(int).result() == 0
    await broker.shutdown()


@pytest.mark.parametrize("operation", ["wait_all", "shutdown"])
@pytest.mark.parametrize("await_inplace", [False, True])
@pytest.mark.parametrize("via_child", [False, True], ids=["direct", "child"])
async def test_post_send_cannot_reenter_broker_drain(
    operation: str,
    await_inplace: bool,
    via_child: bool,
) -> None:
    task_executed = False
    broker = InMemoryBroker(await_inplace=await_inplace)
    broker.with_middlewares(ReentrantDrainMiddleware(operation, via_child=via_child))

    @broker.task
    async def task() -> None:
        nonlocal task_executed
        task_executed = True

    with pytest.raises(RuntimeError) as exc_info:
        await asyncio.wait_for(task.kiq(), timeout=1)

    await asyncio.wait_for(broker.wait_all(), timeout=1)
    assert str(exc_info.value).startswith(f"InMemoryBroker.{operation}()")
    assert task_executed
    assert broker.executor.submit(int).result() == 0
    await broker.shutdown()


@pytest.mark.parametrize("await_inplace", [False, True])
async def test_post_send_child_can_drain_after_send_lifecycle(
    await_inplace: bool,
) -> None:
    broker = InMemoryBroker(await_inplace=await_inplace)

    @broker.task
    async def task() -> None:
        pass

    middleware = DeferredChildDrainMiddleware(task.task_name)
    broker.with_middlewares(middleware)
    await task.kiq()
    await broker.wait_all()
    middleware.release.set()

    assert middleware.drain_task is not None
    await asyncio.wait_for(middleware.drain_task, timeout=1)
    await broker.shutdown()


@pytest.mark.parametrize("operation", ["wait_all", "shutdown"])
@pytest.mark.parametrize("await_inplace", [False, True])
async def test_child_of_completed_send_cannot_drain_active_parent(
    operation: str,
    await_inplace: bool,
) -> None:
    broker = InMemoryBroker(await_inplace=await_inplace)
    release_parent = asyncio.Event()

    @broker.task
    async def inner() -> None:
        pass

    middleware = DeferredChildDrainMiddleware(inner.task_name, operation)
    broker.with_middlewares(middleware)

    @broker.task
    async def parent() -> None:
        await inner.kiq()
        middleware.release.set()
        await release_parent.wait()

    sender = asyncio.create_task(parent.kiq())
    try:
        await asyncio.wait_for(middleware.release.wait(), timeout=1)
        child = middleware.drain_task
        assert child is not None
        done, _ = await asyncio.wait({child}, timeout=1)
        assert child in done
        with pytest.raises(RuntimeError, match=rf"InMemoryBroker\.{operation}"):
            await child
    finally:
        release_parent.set()
        await sender
        await broker.shutdown()


@contextmanager
def _reject_task_creation() -> Iterator[LifecycleError]:
    error = LifecycleError("task factory failed")
    rejected: list[CoroutineType[Any, Any, Any]] = []

    def reject(loop: asyncio.AbstractEventLoop, coro: Any, **kwargs: Any) -> NoReturn:
        rejected.append(coro)
        raise error

    loop = asyncio.get_running_loop()
    factory = loop.get_task_factory()
    loop.set_task_factory(reject)
    try:
        yield error
    finally:
        loop.set_task_factory(factory)

    assert len(rejected) == 1
    assert inspect.getcoroutinestate(rejected[0]) == inspect.CORO_CLOSED


@pytest.mark.parametrize("interrupted", [False, True])
async def test_task_factory_failure_closes_rejected_coroutine(
    interrupted: bool,
) -> None:
    kick_error = LifecycleError("kick failed after acceptance")
    broker = (
        InterruptedKickInMemoryBroker(kick_error, await_inplace=False)
        if interrupted
        else InMemoryBroker()
    )

    @broker.task
    async def task() -> None:
        pass

    with _reject_task_creation() as error, pytest.raises(SendTaskError) as send:
        await task.kiq()

    assert send.value.__cause__ is (kick_error if interrupted else error)
    if interrupted:
        with pytest.raises(LifecycleError) as background:
            await broker.wait_all()
        assert background.value is error
    await broker.shutdown()


@pytest.mark.parametrize("await_inplace", [False, True])
async def test_task_factory_failure_preserves_post_send_error(
    await_inplace: bool,
) -> None:
    post_send_error = PostSendError("post-send failed")
    broker = InMemoryBroker(await_inplace=await_inplace).with_middlewares(
        FailingPostSendMiddleware(post_send_error),
    )

    @broker.task
    async def task() -> None:
        pass

    with _reject_task_creation() as error, pytest.raises(PostSendError) as send:
        await task.kiq()

    assert send.value is post_send_error
    if await_inplace:
        assert send.value.__cause__ is error
    else:
        with pytest.raises(LifecycleError) as background:
            await broker.wait_all()
        assert background.value is error
    await broker.shutdown()
