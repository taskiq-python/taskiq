import asyncio
import contextlib
import contextvars
import functools
import inspect
import random
import sys
from collections.abc import AsyncGenerator, Callable, Iterator
from concurrent.futures import Executor, ProcessPoolExecutor
from dataclasses import dataclass
from enum import Enum, auto
from logging import getLogger
from time import time
from typing import Any, get_type_hints

import anyio
from taskiq_dependencies import DependencyGraph

from taskiq.abc.broker import AckableMessage, AsyncBroker
from taskiq.abc.middleware import TaskiqMiddleware
from taskiq.acks import AckController, AcknowledgeType, parse_acknowledge_type
from taskiq.context import Context
from taskiq.exceptions import NoResultError
from taskiq.message import TaskiqMessage
from taskiq.receiver.params_parser import parse_params
from taskiq.result import TaskiqResult
from taskiq.state import TaskiqState
from taskiq.utils import maybe_awaitable

if sys.version_info < (3, 13):
    from asyncio import iscoroutinefunction
else:
    from inspect import iscoroutinefunction

logger = getLogger(__name__)


class _QueueSignal(Enum):
    """Control signals exchanged by the Receiver queue."""

    DONE = auto()


@dataclass(frozen=True, slots=True)
class _PrefetchedMessage:
    """A delivery and its admission-capacity ownership."""

    data: bytes | AckableMessage
    owns_delivery_slot: bool


@dataclass(slots=True)
class _PrefetchState:
    """State owned by one broker listener."""

    iterator: AsyncGenerator[bytes | AckableMessage, None]
    current_message: asyncio.Task[bytes | AckableMessage] | None = None
    owns_delivery_slot: bool = False


@dataclass(slots=True)
class _CallbackState:
    """Track shutdown across nested run_task calls in one asyncio task."""

    execution_depth: int = 0
    protected: bool = False
    cancel_target: asyncio.Task[None] | None = None
    cancelled_depth: int | None = None

    def request_shutdown(self, task: asyncio.Task[None]) -> None:
        """Cancel once, unless the callback is using or releasing resources."""
        self.cancel_target = task
        self._cancel_if_pending()

    def _cancel_if_pending(self) -> bool:
        """Do not interrupt a finally block entered by an earlier cancellation."""
        if (
            self.cancel_target is None
            or self.protected
            or self.cancelled_depth is not None
        ):
            return False
        self.cancelled_depth = self.execution_depth
        return self.cancel_target.cancel()

    @contextlib.contextmanager
    def executing(self) -> Iterator[None]:
        """Allow shutdown to reach the parent once the cancelled call unwinds."""
        self.execution_depth += 1
        try:
            yield
        finally:
            if self.cancelled_depth == self.execution_depth:
                self.cancelled_depth = None
            self.execution_depth -= 1

    @contextlib.contextmanager
    def protect(self) -> Iterator[None]:
        """Keep executor calls and finalization in their original task and context."""
        was_protected = self.protected
        self.protected = True
        try:
            yield
        finally:
            self.protected = was_protected
            if (
                self.cancel_target is not None
                and not was_protected
                and self.execution_depth
            ):
                # Let a returned awaitable start or a cleanup error reach its caller.
                asyncio.get_running_loop().call_soon(self._cancel_running_call)

    def _cancel_running_call(self) -> bool:
        return self.execution_depth > 0 and self._cancel_if_pending()

    async def cancel_parent_if_pending(self) -> None:
        """Deliver deferred cancellation before the calling task resumes."""
        if self._cancel_running_call():
            await asyncio.sleep(0)


class Receiver:
    """Receive broker messages and manage task execution and acknowledgement."""

    def __init__(
        self,
        broker: AsyncBroker,
        executor: Executor | None = None,
        validate_params: bool = True,
        max_async_tasks: "int | None" = None,
        max_async_tasks_jitter: int = 0,
        max_prefetch: int = 0,
        propagate_exceptions: bool = True,
        run_startup: bool = True,
        ack_type: AcknowledgeType | None = None,
        on_exit: Callable[["Receiver"], None] | None = None,
        max_tasks_to_execute: int | None = None,
        wait_tasks_timeout: float | None = None,
    ) -> None:
        self.broker = broker
        self.executor = executor
        self.run_startup = run_startup
        self.validate_params = validate_params
        self.task_signatures: dict[str, inspect.Signature] = {}
        self.task_hints: dict[str, dict[str, Any]] = {}
        self.dependency_graphs: dict[str, DependencyGraph] = {}
        self.propagate_exceptions = propagate_exceptions
        self.on_exit = on_exit
        self.ack_time = ack_type or AcknowledgeType.WHEN_SAVED
        self.known_tasks: set[str] = set()
        self.max_tasks_to_execute = max_tasks_to_execute
        self.wait_tasks_timeout = wait_tasks_timeout
        self._callbacks: dict[asyncio.Task[Any], _CallbackState] = {}
        self._listen_error: BaseException | None = None
        if max_prefetch < 0:
            raise ValueError("max_prefetch cannot be negative.")
        for task in self.broker.get_all_tasks().values():
            self._prepare_task(task.task_name, task.original_func)

        self.sem: asyncio.Semaphore | None = None
        delivery_capacity = max_prefetch + 1
        if max_async_tasks is not None and max_async_tasks > 0:
            # Apply jitter to prevent all workers from hitting the limit simultaneously
            actual_limit = max_async_tasks
            if max_async_tasks_jitter > 0:
                # Using standard random for load distribution, not cryptography
                actual_limit = max_async_tasks + random.randint(  # noqa: S311
                    0,
                    max_async_tasks_jitter,
                )
            self.sem = asyncio.Semaphore(actual_limit)
            delivery_capacity = actual_limit + max_prefetch
        else:
            logger.warning(
                "Setting unlimited number of async tasks "
                "can result in undefined behavior",
            )
        self.sem_prefetch = asyncio.Semaphore(delivery_capacity)
        self.is_process_pool = isinstance(executor, ProcessPoolExecutor)

    def _current_callback(self) -> _CallbackState:
        """Direct calls outside the runner have no pending worker shutdown."""
        task = asyncio.current_task()
        if task is not None and task in self._callbacks:
            return self._callbacks[task]
        return _CallbackState()

    async def callback(
        self,
        message: bytes | AckableMessage,
        raise_err: bool = False,
    ) -> None:
        """Execute a delivery, optionally propagating result backend errors."""
        ack_controller = AckController(
            message.ack if isinstance(message, AckableMessage) else None,
        )
        message_data = message.data if isinstance(message, AckableMessage) else message
        try:
            taskiq_msg = self.broker.formatter.loads(message=message_data)
            taskiq_msg.parse_labels()
        except Exception as exc:
            logger.warning(
                "Cannot parse message: %s. Skipping execution.\n %s",
                message_data,
                exc,
                exc_info=True,
            )
            if ack_controller.is_ackable:
                await ack_controller.ack()
            return
        logger.debug("Received message: %s", taskiq_msg)
        task = self.broker.find_task(taskiq_msg.task_name)
        if task is None:
            logger.warning(
                'task "%s" is not found. Maybe you forgot to import it?',
                taskiq_msg.task_name,
            )
            if ack_controller.is_ackable:
                await ack_controller.ack()
            return
        logger.debug(
            "Function for task %s is resolved. Executing...",
            taskiq_msg.task_name,
        )
        for middleware in self.broker.middlewares:
            if middleware.__class__.pre_execute != TaskiqMiddleware.pre_execute:
                taskiq_msg = await maybe_awaitable(middleware.pre_execute(taskiq_msg))

        ack_time = self._get_ack_time(taskiq_msg)
        logger.info(
            "Executing task %s with ID: %s",
            taskiq_msg.task_name,
            taskiq_msg.task_id,
        )

        if ack_time == AcknowledgeType.WHEN_RECEIVED and ack_controller.is_ackable:
            await ack_controller.ack()

        result = await self.run_task(
            target=task.original_func,
            message=taskiq_msg,
            ack_controller=ack_controller,
        )

        with self._current_callback().protect():
            await self._finish_callback(
                taskiq_msg,
                result,
                ack_controller,
                ack_time,
                raise_err,
            )

    async def _finish_callback(
        self,
        message: TaskiqMessage,
        result: TaskiqResult[Any],
        ack_controller: AckController,
        ack_time: AcknowledgeType,
        raise_err: bool,
    ) -> None:
        """Acknowledge at the configured point around middleware and result storage."""
        if ack_time == AcknowledgeType.WHEN_EXECUTED and ack_controller.is_ackable:
            await ack_controller.ack()

        for middleware in reversed(self.broker.middlewares):
            if middleware.__class__.post_execute != TaskiqMiddleware.post_execute:
                await maybe_awaitable(middleware.post_execute(message, result))

        if not isinstance(result.error, NoResultError):
            try:
                await self._save_result(message, result)
            except Exception:
                logger.exception("Can't set result in result backend.")
                if raise_err:
                    raise

        if ack_time == AcknowledgeType.WHEN_SAVED and ack_controller.is_ackable:
            await ack_controller.ack()

    async def _save_result(
        self,
        message: TaskiqMessage,
        result: TaskiqResult[Any],
    ) -> None:
        """Run post-save hooks only after a successful write."""
        await self.broker.result_backend.set_result(message.task_id, result)
        for middleware in reversed(self.broker.middlewares):
            if middleware.__class__.post_save != TaskiqMiddleware.post_save:
                await maybe_awaitable(middleware.post_save(message, result))

    def _get_ack_time(self, message: TaskiqMessage) -> AcknowledgeType:
        """
        Get acknowledge time for a task.

        Task-level `ack_type` label overrides worker-level configuration.
        """
        ack_type = message.labels.get("ack_type")
        if ack_type is None:
            return self.ack_time
        try:
            return parse_acknowledge_type(ack_type)
        except ValueError as exc:
            raise ValueError(
                f"Invalid ack_type label {ack_type!r} for task {message.task_name}.",
            ) from exc

    async def run_task(
        self,
        target: Callable[..., Any],
        message: TaskiqMessage,
        ack_controller: AckController | None = None,
    ) -> TaskiqResult[Any]:
        """Resolve dependencies, execute the target and finalize its result."""
        if message.task_name not in self.known_tasks:
            self._prepare_task(message.task_name, target)
        signature = (
            self.task_signatures.get(message.task_name)
            if self.validate_params
            else None
        )
        parse_params(signature, self.task_hints.get(message.task_name) or {}, message)

        graph = self.dependency_graphs.get(message.task_name)
        dependencies = None
        if graph:
            self.broker.add_dependency_context(
                {
                    Context: Context(message, self.broker, ack_controller),
                    TaskiqState: self.broker.state,
                },
            )
            dependencies = graph.async_ctx(
                self.broker.custom_dependency_context,
                self.broker.dependency_overrides or None,
            )

        state = self._current_callback()
        error: BaseException | None = None
        returned = None
        start_time = time()
        with state.executing():
            try:
                kwargs = await dependencies.resolve_kwargs() if dependencies else {}
                kwargs.update(message.kwargs)
                returned = await self._invoke_target(target, message, kwargs, state)
            except NoResultError as skipped:
                error = skipped
                logger.warning(
                    "Task %s with id %s skipped setting result.",
                    message.task_name,
                    message.task_id,
                )
            except BaseException as exc:
                error = exc
                logger.exception("Exception found while executing function.")

        execution_time = time() - start_time
        with state.protect():
            if dependencies:
                if error is not None and self.propagate_exceptions:
                    await dependencies.close(type(error), error, error.__traceback__)
                else:
                    await dependencies.close(None, None, None)

            result: TaskiqResult[Any] = TaskiqResult(
                is_err=error is not None,
                log=None,
                return_value=returned,
                execution_time=round(execution_time, 2),
                error=error,
                labels=message.labels,
            )
            if error is not None:
                for middleware in reversed(self.broker.middlewares):
                    if middleware.__class__.on_error != TaskiqMiddleware.on_error:
                        await maybe_awaitable(
                            middleware.on_error(message, result, error),
                        )

        await state.cancel_parent_if_pending()
        return result

    async def _invoke_target(
        self,
        target: Callable[..., Any],
        message: TaskiqMessage,
        kwargs: dict[str, Any],
        state: _CallbackState,
    ) -> Any:
        """Apply one timeout to the call and any awaitable it returns."""
        timeout = message.labels.get("timeout")
        deadline = (
            anyio.fail_after(float(timeout))
            if timeout is not None
            else contextlib.nullcontext()
        )
        with deadline:
            if iscoroutinefunction(target):
                value = await target(*message.args, **kwargs)
            else:
                if timeout is not None:
                    logger.warning("A timeout cannot stop a running synchronous task.")
                loop = asyncio.get_running_loop()
                call = functools.partial(target, *message.args, **kwargs)
                # A context can be copied to another thread but cannot be pickled.
                with state.protect():
                    if self.is_process_pool:
                        value = await loop.run_in_executor(self.executor, call)
                    else:
                        context = contextvars.copy_context()
                        value = await loop.run_in_executor(
                            self.executor,
                            context.run,
                            call,
                        )
            return await maybe_awaitable(value)

    async def listen(self, finish_event: asyncio.Event) -> None:  # pragma: no cover
        """
        This function iterates over tasks asynchronously.

        It uses listen() method of an AsyncBroker
        to get new messages from queues.

        Also it has a finish_event, that indicates that
        we need to stop listening for new tasks and shutdown.
        """
        if self.run_startup:
            await self.broker.startup()
        self._listen_error = None
        logger.info("Listening started.")
        queue: asyncio.Queue[_PrefetchedMessage | _QueueSignal] = asyncio.Queue()

        try:
            try:
                async with anyio.create_task_group() as gr:
                    gr.start_soon(self.prefetcher, queue, finish_event)
                    gr.start_soon(self.runner, queue)
            finally:
                with anyio.CancelScope(shield=True):
                    await self._discard_queued_messages(queue)
        except BaseException:
            if self._listen_error is not None:
                error = self._listen_error
                logger.error(
                    "A Receiver listener lifecycle error was recorded before "
                    "the task group failed.",
                    exc_info=error,
                )
            raise

        if self._listen_error is not None:
            raise self._listen_error

        if self.on_exit is not None:
            self.on_exit(self)

    async def prefetcher(
        self,
        queue: "asyncio.Queue[_PrefetchedMessage | _QueueSignal]",
        finish_event: asyncio.Event,
    ) -> None:
        """
        Prefetch tasks data.

        :param queue: queue for prefetched data.
        :param finish_event: event to indicate that we need to stop prefetching.
        """
        state = _PrefetchState(iterator=self.broker.listen())

        fetched_tasks = 0
        finish_waiter = asyncio.create_task(finish_event.wait())
        try:
            while not self._should_stop_prefetch(finish_event, fetched_tasks):
                try:
                    message = await self._get_prefetched_message(
                        state,
                        finish_event,
                        finish_waiter,
                    )
                except StopAsyncIteration:
                    break

                if message is None:
                    continue

                fetched_tasks += 1
                queue.put_nowait(
                    _PrefetchedMessage(
                        data=message,
                        owns_delivery_slot=True,
                    ),
                )
                state.owns_delivery_slot = False
        finally:
            logger.info("Stopping prefetching messages...")
            with anyio.CancelScope(shield=True):
                try:
                    await self._enqueue_late_prefetched_message(queue, state)
                finally:
                    queue.put_nowait(_QueueSignal.DONE)
                    finish_waiter.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await finish_waiter

    def _should_stop_prefetch(
        self,
        finish_event: asyncio.Event,
        fetched_tasks: int,
    ) -> bool:
        """Return whether this Receiver should stop requesting deliveries."""
        if finish_event.is_set():
            return True
        if self.max_tasks_to_execute and fetched_tasks >= self.max_tasks_to_execute:
            logger.info("Max number of tasks executed.")
            return True
        return False

    async def _get_prefetched_message(
        self,
        state: _PrefetchState,
        finish_event: asyncio.Event,
        finish_waiter: asyncio.Task[bool],
    ) -> bytes | AckableMessage | None:
        """Acquire capacity and wait for one delivery or the finish signal."""
        if not await self._acquire_delivery_slot(
            state,
            finish_event,
            finish_waiter,
        ):
            return None

        try:
            state.current_message = asyncio.create_task(anext(state.iterator))
            current_message = state.current_message
            done, _ = await asyncio.wait(
                {current_message, finish_waiter},
                return_when=asyncio.FIRST_COMPLETED,
            )
            if current_message in done:
                state.current_message = None
                return current_message.result()

            return None
        except BaseException:
            self._release_delivery_slot(state)
            raise

    async def _acquire_delivery_slot(
        self,
        state: _PrefetchState,
        finish_event: asyncio.Event,
        finish_waiter: asyncio.Task[bool],
    ) -> bool:
        """Acquire one delivery-admission slot unless shutdown wins the race."""
        acquire_task = asyncio.create_task(self.sem_prefetch.acquire())
        try:
            await asyncio.wait(
                {acquire_task, finish_waiter},
                return_when=asyncio.FIRST_COMPLETED,
            )
        except BaseException:
            await self._settle_delivery_acquire(acquire_task)
            raise

        if finish_waiter.done() or finish_event.is_set():
            await self._settle_delivery_acquire(acquire_task)
            return False

        acquire_task.result()
        state.owns_delivery_slot = True
        return True

    async def _settle_delivery_acquire(self, acquire_task: asyncio.Task[bool]) -> None:
        """Cancel a capacity waiter and return a concurrently acquired slot."""
        acquire_task.cancel()
        with anyio.CancelScope(shield=True):
            result = await asyncio.gather(acquire_task, return_exceptions=True)
        if result and result[0] is True:
            self.sem_prefetch.release()

    def _release_delivery_slot(self, state: _PrefetchState) -> None:
        """Release the slot currently owned by the prefetch state."""
        if not state.owns_delivery_slot:
            return
        state.owns_delivery_slot = False
        self.sem_prefetch.release()

    async def _enqueue_late_prefetched_message(
        self,
        queue: "asyncio.Queue[_PrefetchedMessage | _QueueSignal]",
        state: _PrefetchState,
    ) -> None:
        """Close listener state and retain a delivery completed during stop."""
        late_delivery = await self._close_prefetch_state(state)
        if late_delivery is None:
            return

        queue.put_nowait(late_delivery)

    async def _close_prefetch_state(
        self,
        state: _PrefetchState,
    ) -> _PrefetchedMessage | None:
        """Close the pending read and iterator, retaining their first error."""
        late_message: bytes | AckableMessage | None = None
        current_message = state.current_message
        state.current_message = None
        if current_message is not None:
            current_message.cancel()
            try:
                late_message = await current_message
            except (asyncio.CancelledError, StopAsyncIteration):
                pass
            except BaseException as exc:
                self._record_listen_error(exc)

        try:
            await state.iterator.aclose()
        except (asyncio.CancelledError, StopAsyncIteration):
            pass
        except BaseException as exc:
            self._record_listen_error(exc)

        if late_message is None:
            self._release_delivery_slot(state)
            return None

        late_delivery = _PrefetchedMessage(
            data=late_message,
            owns_delivery_slot=state.owns_delivery_slot,
        )
        state.owns_delivery_slot = False
        return late_delivery

    async def _discard_queued_messages(
        self,
        queue: "asyncio.Queue[_PrefetchedMessage | _QueueSignal]",
    ) -> None:
        """Release capacity for abandoned queue entries."""
        discarded_messages = 0
        while not queue.empty():
            queued_message = queue.get_nowait()
            if isinstance(queued_message, _PrefetchedMessage):
                discarded_messages += 1
                if queued_message.owns_delivery_slot:
                    self.sem_prefetch.release()

        if discarded_messages:
            logger.warning(
                "Discarding %d prefetched deliveries during Receiver cleanup.",
                discarded_messages,
            )

    async def runner(
        self,
        queue: "asyncio.Queue[_PrefetchedMessage | _QueueSignal]",
    ) -> None:
        """Dispatch queued messages and wait for every callback to release its slots."""
        tasks: set[asyncio.Task[None]] = set()
        try:
            while True:
                message = await queue.get()
                if message is _QueueSignal.DONE:
                    if tasks:
                        logger.info(
                            "Waiting for %d running tasks to complete...",
                            len(tasks),
                        )
                        await asyncio.wait(tasks, timeout=self.wait_tasks_timeout)
                    break
                if self.sem is not None:
                    try:
                        await self.sem.acquire()
                    except BaseException:
                        queue.put_nowait(message)
                        raise
                self._start_callback(message, tasks)
        except asyncio.CancelledError:
            # The runner handles cancellation locally. The listener owns propagation.
            pass
        finally:
            if tasks:
                await self._cancel_callbacks(tasks)
            logger.info("The runner is stopped.")

    async def _run_owned_callback(self, message: bytes | AckableMessage) -> None:
        """Isolate a callback from repeated cancellation of the listener."""
        task = asyncio.current_task()
        if task is not None:
            self._callbacks[task] = _CallbackState()
        with anyio.CancelScope(shield=True):
            await self.callback(message=message, raise_err=False)

    async def _cancel_callbacks(self, tasks: set[asyncio.Task[None]]) -> None:
        """Request cancellation once and wait for all completion handlers."""
        for task in tasks:
            state = self._callbacks.get(task)
            if state is None:
                task.cancel()  # The coroutine has not started yet.
            else:
                state.request_shutdown(task)

        # AnyIO cancels at every checkpoint. Direct Task.cancel() can still
        # interrupt wait(), but never propagates to the callbacks it observes.
        with anyio.CancelScope(shield=True):
            while tasks:
                with contextlib.suppress(asyncio.CancelledError):
                    await asyncio.wait(tasks)

    def _start_callback(
        self,
        message: _PrefetchedMessage,
        tasks: set[asyncio.Task[None]],
    ) -> None:
        """Transfer both slots to the completion handler without yielding."""
        owns_delivery_slot = message.owns_delivery_slot
        if self.sem is None and owns_delivery_slot:
            self.sem_prefetch.release()
            owns_delivery_slot = False

        callback = None
        try:
            callback = self._run_owned_callback(message=message.data)
            task = asyncio.create_task(callback)
        except BaseException:
            if callback is not None:
                callback.close()
            logger.warning("Discarding 1 prefetched delivery during Receiver cleanup.")
            self._release_callback_slots(owns_delivery_slot)
            raise

        tasks.add(task)
        task.add_done_callback(
            functools.partial(
                self._on_callback_done,
                active_tasks=tasks,
                owns_delivery_slot=owns_delivery_slot,
            ),
        )

    def _release_callback_slots(self, owns_delivery_slot: bool) -> None:
        """Return capacity on both failed handoff and completed execution."""
        if self.sem is not None:
            self.sem.release()
        if owns_delivery_slot:
            self.sem_prefetch.release()

    def _on_callback_done(
        self,
        task: asyncio.Task[None],
        *,
        active_tasks: set[asyncio.Task[None]],
        owns_delivery_slot: bool,
    ) -> None:
        """Release callback capacity and retrieve unexpected failures."""
        active_tasks.discard(task)
        self._callbacks.pop(task, None)
        self._release_callback_slots(owns_delivery_slot)
        if task.cancelled():
            return
        error = task.exception()
        if error is not None:
            logger.error(
                "Receiver callback failed outside task execution handling.",
                exc_info=error,
            )

    def _record_listen_error(self, error: BaseException) -> None:
        """Preserve the first listener error and report cleanup failures."""
        if self._listen_error is None:
            self._listen_error = error
            return
        logger.error(
            "Additional Receiver listener lifecycle error.",
            exc_info=(type(error), error, error.__traceback__),
        )

    def _prepare_task(self, name: str, handler: Callable[..., Any]) -> None:
        """
        Prepare task for execution.

        This function gets function's signature,
        type hints and builds dependency graph.

        It's useful for dynamic dependency resolution,
        because sometimes the receiver can get
        function that is defined in runtime. We need
        to be aware of that.

        :param name: task name.
        :param handler: task handler.
        """
        self.known_tasks.add(name)
        self.task_signatures[name] = inspect.signature(handler)
        self.task_hints[name] = get_type_hints(handler)
        self.dependency_graphs[name] = DependencyGraph(handler)
