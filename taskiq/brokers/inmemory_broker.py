import asyncio
from collections import OrderedDict, deque
from collections.abc import AsyncGenerator, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import AbstractContextManager, contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from logging import getLogger
from typing import Any, Literal, TypeVar

import anyio

from taskiq.abc.broker import AsyncBroker, PostSend, ShutdownHook
from taskiq.abc.result_backend import AsyncResultBackend, TaskiqResult
from taskiq.depends.progress_tracker import TaskProgress
from taskiq.events import TaskiqEvents
from taskiq.exceptions import SendTaskError, UnknownTaskError
from taskiq.message import BrokerMessage, TaskiqMessage
from taskiq.receiver import Receiver
from taskiq.utils import maybe_awaitable

_ReturnType = TypeVar("_ReturnType")
logger = getLogger("taskiq")


class InmemoryResultBackend(AsyncResultBackend[_ReturnType]):
    """
    Inmemory result backend.

    This resultbackend is intended to be used only
    with inmemory broker.

    It stores all results in a dict in memory.
    """

    def __init__(self, max_stored_results: int = 100) -> None:
        self.max_stored_results = max_stored_results
        self.results: OrderedDict[str, TaskiqResult[_ReturnType]] = OrderedDict()
        self.progress: OrderedDict[str, TaskProgress[Any]] = OrderedDict()

    async def set_result(self, task_id: str, result: TaskiqResult[_ReturnType]) -> None:
        """
        Sets result.

        This method is used to store result of an execution in a
        results dict. But also it removes previous results
        to keep memory footprint as low as possible.

        :param task_id: id of a task.
        :param result: result of an execution.
        """
        if (
            self.max_stored_results != -1
            and len(self.results) >= self.max_stored_results
        ):
            self.results.popitem(last=False)
        self.results[task_id] = result

    async def is_result_ready(self, task_id: str) -> bool:
        """
        Checks whether result is ready.

        Readiness means that result with this task_id is
        present in results dict.

        :param task_id: id of a task to check.
        :return: True if ready.
        """
        return task_id in self.results

    async def get_result(
        self,
        task_id: str,
        with_logs: bool = False,
    ) -> TaskiqResult[_ReturnType]:
        """
        Get result of a task.

        This method is used to get result
        from result dict.

        It throws exception in case if
        result dict doesn't have a value
        for task_id.

        :param task_id: id of a task.
        :param with_logs: this option is ignored.
        :return: result of a task execution.
        """
        return self.results[task_id]

    async def set_progress(
        self,
        task_id: str,
        progress: TaskProgress[Any],
    ) -> None:
        """
        Set progress of task execution.

        :param task_id: task id
        :param progress: task execution progress
        """
        if (
            self.max_stored_results != -1
            and len(self.progress) >= self.max_stored_results
        ):
            self.progress.popitem(last=False)

        self.progress[task_id] = progress

    async def get_progress(
        self,
        task_id: str,
    ) -> TaskProgress[Any] | None:
        """
        Get progress of task execution.

        :param task_id: task id
        :return: progress or None
        """
        return self.progress.get(task_id)


@dataclass(slots=True)
class _BrokerOperation:
    """Track a send, callback or lifecycle hook across child tasks."""

    completion: asyncio.Future[None]
    lifecycle: bool = False
    accepted: list[BrokerMessage] | None = None
    owner: asyncio.Task[Any] | None = None
    message: BrokerMessage | None = None
    retry_identity: tuple[str, str] | None = None

    def matches(self, message: TaskiqMessage) -> bool:
        """A child task can inherit this context but cannot act for its parent."""
        return (
            self.message is not None
            and self.owner is asyncio.current_task()
            and self.message.task_name == message.task_name
            and self.message.task_id == message.task_id
        )

    def accepts_during_shutdown(self, message: BrokerMessage) -> bool:
        """Allow the original send to delegate or transform its delivery."""
        if self.accepted is None:
            return False
        if self.owner is not asyncio.current_task() and self.message is not message:
            return False
        # A retry must keep its identity through pre_send and kick overrides.
        return self.retry_identity is None or self.retry_identity == (
            message.task_name,
            message.task_id,
        )


class InMemoryBroker(AsyncBroker):
    """Run tasks locally, inline or in the background, for development and tests."""

    def __init__(
        self,
        sync_tasks_pool_size: int = 4,
        max_stored_results: int = 100,
        cast_types: bool = True,
        max_async_tasks: int = 30,
        max_async_tasks_jitter: int = 0,
        propagate_exceptions: bool = True,
        await_inplace: bool = False,
    ) -> None:
        super().__init__()
        self.result_backend: InmemoryResultBackend[Any] = InmemoryResultBackend(
            max_stored_results=max_stored_results,
        )
        self._sync_tasks_pool_size = sync_tasks_pool_size
        self.executor = ThreadPoolExecutor(sync_tasks_pool_size)
        self.receiver = Receiver(
            broker=self,
            executor=self.executor,
            validate_params=cast_types,
            max_async_tasks=max_async_tasks,
            max_async_tasks_jitter=max_async_tasks_jitter,
            propagate_exceptions=propagate_exceptions,
        )
        self.await_inplace = await_inplace
        self._inflight_sends: set[asyncio.Future[None]] = set()
        self._running_tasks: set[asyncio.Task[None]] = set()
        self._background_error: BaseException | None = None
        self._operations: ContextVar[tuple[_BrokerOperation, ...]] = ContextVar(
            "taskiq_inmemory_operations",
            default=(),
        )
        self._lifecycle_lock = asyncio.Lock()
        self._lifecycle: Literal["new", "started", "closing", "closed"] = "new"
        self._shutdown_hooks: deque[ShutdownHook] | None = None
        self._pending_shutdown_error: BaseException | None = None

    @property
    def _accepting_tasks(self) -> bool:
        """Local tasks can run before the first explicit startup."""
        return self._lifecycle in {"new", "started"}

    @contextmanager
    def _managed_work(
        self,
        *,
        lifecycle: bool = False,
    ) -> Iterator[_BrokerOperation]:
        """Keep active ancestors visible to child tasks across nested sends."""
        parents = tuple(op for op in self._operations.get() if not op.completion.done())
        done = asyncio.get_running_loop().create_future()
        operation = _BrokerOperation(done, lifecycle=lifecycle)
        token = self._operations.set((*parents, operation))
        try:
            yield operation
        finally:
            self._operations.reset(token)
            done.set_result(None)

    @contextmanager
    def _track_send(self, retry_of: TaskiqMessage | None = None) -> Iterator[None]:
        """Include send middleware and inline execution in wait_all()."""
        with self._managed_work() as operation:
            if retry_of is not None:
                operation.retry_identity = (retry_of.task_name, retry_of.task_id)
            self._inflight_sends.add(operation.completion)
            try:
                yield
            finally:
                self._inflight_sends.remove(operation.completion)

    def _send_lifecycle(
        self,
        retry_of: TaskiqMessage | None,
    ) -> AbstractContextManager[None]:
        """During shutdown only the executing callback can retry its own task."""
        if self._accepting_tasks:
            return self._track_send()

        active = self._current_operation()
        if (
            retry_of is not None
            and active is not None
            and active.accepted is None
            and active.matches(retry_of)
        ):
            return self._track_send(retry_of)
        raise SendTaskError from RuntimeError("InMemoryBroker is shutting down.")

    def _current_operation(self) -> _BrokerOperation | None:
        operations = self._operations.get()
        return operations[-1] if operations else None

    async def kick(self, message: BrokerMessage) -> None:
        """Defer messages from .kiq() until post_send. Dispatch direct calls now."""
        active = self._current_operation()
        if not self._accepting_tasks and (
            active is None or not active.accepts_during_shutdown(message)
        ):
            raise RuntimeError("InMemoryBroker is shutting down.")
        if self.find_task(message.task_name) is None:
            raise UnknownTaskError(task_name=message.task_name)
        # A kick override can reuse the same envelope for another delivery.
        delivery = message.model_copy()
        if active is not None and active.accepted is not None:
            active.accepted.append(delivery)
            return
        with self._track_send():
            await self._dispatch_messages([delivery])

    @contextmanager
    def _delivery(
        self,
        message: BrokerMessage,
        accepted: list[BrokerMessage] | None = None,
    ) -> Iterator[None]:
        """Limit acceptance and retries to the active delivery."""
        operation = self._operations.get()[-1]
        operation.owner = asyncio.current_task()
        operation.message = message
        operation.accepted = accepted
        try:
            yield
        finally:
            operation.accepted = None
            operation.message = None
            operation.owner = None

    async def _kick_with_post_send(
        self,
        message: BrokerMessage,
        post_send: PostSend,
    ) -> None:
        """Let kick choose the local messages, then finish the send before execution."""
        accepted: list[BrokerMessage] = []
        try:
            with self._delivery(message, accepted):
                await self.kick(message)
        except BaseException as exc:
            if accepted:
                await self._finish_interrupted_send(accepted, post_send)
            if isinstance(exc, Exception):
                raise SendTaskError from exc
            raise

        if not accepted:
            await post_send()
            return

        try:
            await post_send()
        except BaseException as exc:
            await self._finish_after_send_error(accepted, exc)
            raise

        try:
            await self._dispatch_messages(accepted)
        except Exception as exc:
            raise SendTaskError from exc

    async def _finish_interrupted_send(
        self,
        messages: list[BrokerMessage],
        post_send: PostSend,
    ) -> None:
        """Pair post_send with pre_send in the sender even if kick failed."""
        try:
            await post_send()
        except Exception as exc:
            self._record_background_error(exc)
        finally:
            await self._finish_after_send_error(messages)

    async def _finish_after_send_error(
        self,
        messages: list[BrokerMessage],
        post_send_error: BaseException | None = None,
    ) -> None:
        """Preserve the send error even if starting accepted work fails."""
        if not self.await_inplace or not isinstance(post_send_error, Exception):
            try:
                self._start_background_tasks(messages)
            except Exception as exc:
                self._record_background_error(exc)
            return

        try:
            task = self._create_managed_task(messages)
        except Exception as exc:
            raise post_send_error from exc
        try:
            await asyncio.wait((task,))
        except asyncio.CancelledError:
            self._track_running_task(task)
            raise
        try:
            task.result()
        except BaseException as execution_error:
            raise post_send_error from execution_error

    async def _dispatch_messages(self, messages: list[BrokerMessage]) -> None:
        """Keep inline tasks in the caller's asyncio task and context."""
        if self.await_inplace:
            await self._execute_messages(messages)
        else:
            self._start_background_tasks(messages)

    def _start_background_tasks(self, messages: list[BrokerMessage]) -> None:
        """Give each delivery its own task, even after a send error."""
        first_error = None
        for message in messages:
            try:
                self._track_running_task(self._create_managed_task([message]))
            except Exception as exc:
                if first_error is None:
                    first_error = exc
        if first_error is not None:
            raise first_error

    def _create_managed_task(
        self,
        messages: list[BrokerMessage],
    ) -> asyncio.Task[None]:
        callback = self._run_accepted(messages)
        try:
            return asyncio.create_task(callback)
        except BaseException:
            callback.close()
            raise

    async def _run_accepted(self, messages: list[BrokerMessage]) -> None:
        with self._managed_work():
            await self._execute_messages(messages)

    async def _execute_messages(self, messages: list[BrokerMessage]) -> None:
        """One failure must not discard other accepted messages."""
        first_error: BaseException | None = None
        for message in messages:
            try:
                with self._delivery(message):
                    await self.receiver.callback(message=message.message)
            except (Exception, asyncio.CancelledError) as exc:
                if first_error is None:
                    first_error = exc
        if first_error is not None:
            raise first_error

    def _track_running_task(self, task: asyncio.Task[None]) -> None:
        self._running_tasks.add(task)
        task.add_done_callback(self._on_task_done)

    def listen(self) -> AsyncGenerator[bytes, None]:
        """Local tasks go straight to the receiver without a transport."""
        raise RuntimeError("Inmemory brokers cannot listen.")

    async def wait_all(self) -> None:
        """Wait for sends and retries, then raise the first callback failure."""
        self._ensure_external_drain("wait_all")
        await self._wait_for_idle()
        if self._background_error is not None:
            error, self._background_error = self._background_error, None
            raise error

    async def _wait_for_idle(self) -> None:
        # A callback may enqueue retries while the current snapshot runs.
        while self._inflight_sends or self._running_tasks:
            await asyncio.wait((*self._inflight_sends, *self._running_tasks))

    def _on_task_done(self, task: asyncio.Task[None]) -> None:
        self._running_tasks.remove(task)
        try:
            task.result()
        except BaseException as exc:
            self._record_background_error(exc)

    def _record_background_error(self, error: BaseException) -> None:
        if self._background_error is None:
            self._background_error = error

    def _ensure_external_drain(
        self,
        operation: Literal["wait_all", "startup", "shutdown"],
    ) -> None:
        """Reject waits on the caller's own send, execution or lifecycle hook."""
        for op in self._operations.get():
            if op.completion.done() or (op.lifecycle and operation == "wait_all"):
                continue
            raise RuntimeError(
                f"InMemoryBroker.{operation}() cannot be called from "
                "a task managed by this broker.",
            )

    def _get_startup_events(self) -> tuple[TaskiqEvents, ...]:
        """Run both sides because tasks execute in the client process."""
        return (TaskiqEvents.CLIENT_STARTUP, TaskiqEvents.WORKER_STARTUP)

    def _get_shutdown_events(self) -> tuple[TaskiqEvents, ...]:
        """Shut down both event phases in their legacy order."""
        return (TaskiqEvents.CLIENT_SHUTDOWN, TaskiqEvents.WORKER_SHUTDOWN)

    async def startup(self) -> None:
        """Reopen the thread pool only after the previous shutdown finished."""
        if (
            self._lifecycle_lock.locked()
            or self._lifecycle == "closing"
            or self._shutdown_hooks
        ):
            raise RuntimeError(
                "Cannot start InMemoryBroker during startup or shutdown.",
            )
        async with self._lifecycle_lock:
            if self._lifecycle == "started":
                return
            self._ensure_external_drain("startup")
            if self._lifecycle == "closed":
                self.executor = ThreadPoolExecutor(self._sync_tasks_pool_size)
                self.receiver.executor = self.executor
                self._lifecycle = "new"
                self._shutdown_hooks = None
            with self._managed_work(lifecycle=True):
                try:
                    await super().startup()
                except BaseException:
                    # A failed __aenter__ is never paired with __aexit__.
                    try:
                        await self._close()
                    except (Exception, asyncio.CancelledError):
                        logger.exception("Failed to clean up after broker startup.")
                    raise
            self._lifecycle = "started"

    async def shutdown(self) -> None:
        """Stop accepting sends and close the pool before shutting down resources."""
        self._ensure_external_drain("shutdown")
        async with self._lifecycle_lock:
            with self._managed_work(lifecycle=True):
                await self._close()

    async def _close(self) -> None:
        """Retry an unfinished pool close without repeating completed hooks."""
        deferred_cancel = None
        if self._lifecycle != "closed":
            self._lifecycle = "closing"
            with anyio.CancelScope() as scope:
                deferred_cancel = await self._drain_and_close_executor(scope)

        await self._run_shutdown_hooks(deferred_cancel)
        if self._pending_shutdown_error is not None:
            error = self._pending_shutdown_error
            self._pending_shutdown_error = None
            raise error

    async def _run_shutdown_hooks(
        self,
        deferred_cancel: asyncio.CancelledError | None,
    ) -> None:
        """Resume interrupted hooks without repeating completed cleanup."""
        if self._shutdown_hooks is None:
            self._shutdown_hooks = deque(self._iter_shutdown_hooks())

        # Hooks must run in the same cancel scope as startup.
        while self._shutdown_hooks:
            hook = self._shutdown_hooks[0]
            try:
                await maybe_awaitable(hook())
            except asyncio.CancelledError:
                # The caller has seen cancellation. Keep only independent failures.
                if self._pending_shutdown_error is deferred_cancel:
                    self._pending_shutdown_error = None
                raise
            except Exception as exc:
                self._record_shutdown_error(exc)
            # A cancelled hook stays at the front for the next shutdown().
            self._shutdown_hooks.popleft()

    async def _drain_and_close_executor(
        self,
        scope: anyio.CancelScope,
    ) -> asyncio.CancelledError | None:
        """Defer cancellation while accepted work can still use broker resources."""
        deferred_cancel = None
        while True:
            try:
                await self._wait_for_idle()
                break
            except asyncio.CancelledError as exc:
                deferred_cancel = deferred_cancel or exc
                self._record_shutdown_error(exc)
                scope.shield = True

        if self._background_error is not None:
            self._record_shutdown_error(self._background_error)
            self._background_error = None

        # The loop's default executor may be closed or be the pool we must join.
        with ThreadPoolExecutor(max_workers=1) as closer:
            closing = asyncio.get_running_loop().run_in_executor(
                closer,
                self.executor.shutdown,
            )
            while not closing.done():
                try:
                    await asyncio.wait((closing,))
                except asyncio.CancelledError as exc:
                    deferred_cancel = deferred_cancel or exc
                    self._record_shutdown_error(exc)
                    scope.shield = True
        try:
            closing.result()
        except Exception as exc:
            self._record_shutdown_error(exc)
        else:
            self._lifecycle = "closed"
        return deferred_cancel

    def _record_shutdown_error(self, error: BaseException) -> None:
        if self._pending_shutdown_error is None:
            self._pending_shutdown_error = error
        else:
            logger.error(
                "Additional error while shutting down broker resources.",
                exc_info=error,
            )
