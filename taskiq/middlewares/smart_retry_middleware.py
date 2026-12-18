import datetime
import random
from collections.abc import Iterable
from collections.abc import Set as AbstractSet
from logging import getLogger
from typing import Any

from taskiq import ScheduleSource
from taskiq.abc.middleware import TaskiqMiddleware
from taskiq.exceptions import NoResultError
from taskiq.kicker import AsyncKicker
from taskiq.message import TaskiqMessage
from taskiq.result import TaskiqResult

__all__ = ("SmartRetryMiddleware",)

_logger = getLogger("taskiq.smart_retry_middleware")


class SmartRetryMiddleware(TaskiqMiddleware):
    """Middleware to retry tasks delays.

    This middleware retries failed tasks with support for:
    - max retries
    - delay
    - jitter
    - exponential backoff
    """

    def __init__(
        self,
        default_retry_count: int = 3,
        default_retry_label: bool = False,
        no_result_on_retry: bool = True,
        default_delay: float = 5,
        use_jitter: bool = False,
        use_delay_exponent: bool = False,
        max_delay_exponent: float = 60,
        schedule_source: ScheduleSource | None = None,
        types_of_exceptions: Iterable[type[BaseException]] | None = None,
    ) -> None:
        """
        Initialize retry middleware.

        :param default_retry_count: Default max retries if not specified.
        :param default_retry_label: Whether to retry tasks by default.
        :param no_result_on_retry: Replace result with NoResultError on retry.
        :param default_delay: Delay in seconds before retrying.
        :param use_jitter: Add random jitter to retry delay.
        :param use_delay_exponent: Apply exponential backoff to delay.
        :param max_delay_exponent: Maximum allowed delay when using backoff.
        :param schedule_source: Schedule source to use for scheduling.
            If None, the default broker will be used.
        :param types_of_exceptions: Types of exceptions to retry from.
        """
        super().__init__()
        self.default_retry_count = default_retry_count
        self.default_retry_label = default_retry_label
        self.no_result_on_retry = no_result_on_retry
        self.default_delay = default_delay
        self.use_jitter = use_jitter
        self.use_delay_exponent = use_delay_exponent
        self.max_delay_exponent = max_delay_exponent
        self.schedule_source = schedule_source
        self.types_of_exceptions = (
            tuple(types_of_exceptions) if types_of_exceptions is not None else None
        )

        if not isinstance(schedule_source, (ScheduleSource, type(None))):
            raise TypeError(
                "schedule_source must be an instance of ScheduleSource or None",
            )

    def _get_types_of_exceptions(
        self,
        message: TaskiqMessage,
    ) -> Iterable[type[BaseException]] | None:
        """
        Resolve retryable exception types for a task.

        Per-task ``types_of_exceptions`` set via the task decorator take
        precedence over the broker-wide value. Types are read from the
        registered task object, since label values are stringified when a
        message is serialized and cannot carry real exception types.

        :param message: Original task message.
        :return: Effective exception types or None.
        """
        task = self.broker.find_task(message.task_name)
        if task is not None:
            task_types = task.labels.get("types_of_exceptions")
            if task_types is not None:
                if not isinstance(task_types, tuple):
                    task_types = tuple(task_types)
                    task.labels["types_of_exceptions"] = task_types
                return task_types
        return self.types_of_exceptions

    def is_retry_on_error(self, message: TaskiqMessage) -> bool:
        """
        Check if retry is enabled for this task.

        Looks for `retry_on_error` label, falls back to default.

        :param message: Original task message.
        :return: True if should retry on error.
        """
        retry_on_error = message.labels.get("retry_on_error")
        if isinstance(retry_on_error, str):
            retry_on_error = retry_on_error.lower() == "true"
        if retry_on_error is None:
            retry_on_error = self.default_retry_label
        return retry_on_error

    def _get_initial_delay(self, message: TaskiqMessage) -> float:
        """
        Resolve the initial base delay for a task.

        If a private `_initial_delay` label was recorded on a previous retry,
        it is reused to prevent compounding delays. Otherwise, it falls back
        to the task's `delay` label or the middleware's `default_delay`.

        :param message: Task message.
        :return: Initial delay in seconds.
        """
        initial_delay = message.labels.get("_initial_delay")
        if initial_delay is None:
            initial_delay = message.labels.get("delay")
        if initial_delay is None:
            initial_delay = self.default_delay
        return float(initial_delay)

    def make_delay(self, message: TaskiqMessage, retries: int) -> float:
        """
        Calculate retry delay.

        Includes jitter and exponential backoff if enabled.

        :param message: Task message.
        :param retries: Current retry count.
        :return: Delay in seconds.
        """
        delay = self._get_initial_delay(message)
        if self.use_delay_exponent:
            delay = min(delay * retries, self.max_delay_exponent)

        if self.use_jitter:
            delay += random.random()  # noqa: S311

        return delay

    async def on_send(
        self,
        kicker: AsyncKicker[Any, Any],
        message: TaskiqMessage,
        delay: float,
    ) -> None:
        """Execute the task with a delay."""
        if self.schedule_source is None:
            await kicker.with_labels(delay=delay).kiq(*message.args, **message.kwargs)
        else:
            target_time = datetime.datetime.now(
                datetime.timezone.utc,
            ) + datetime.timedelta(
                seconds=delay,
            )
            await kicker.schedule_by_time(
                self.schedule_source,
                target_time,
                *message.args,
                **message.kwargs,
            )

    async def on_error(
        self,
        message: TaskiqMessage,
        result: TaskiqResult[Any],
        exception: BaseException,
    ) -> None:
        """
        Retry on error.

        If an error is raised during task execution,
        this middleware schedules the task to be retried
        after a calculated delay.

        :param message: Message that caused the error.
        :param result: Execution result.
        :param exception: Caught exception.
        """
        types_of_exceptions = self._get_types_of_exceptions(message)
        if types_of_exceptions is not None and not isinstance(
            exception,
            tuple(types_of_exceptions),
        ):
            return

        if isinstance(exception, NoResultError):
            return

        retry_on_error = self.is_retry_on_error(message)

        if not retry_on_error:
            return

        retries = int(message.labels.get("_retries", 0)) + 1
        max_retries = int(message.labels.get("max_retries", self.default_retry_count))

        if retries < max_retries:
            delay = self.make_delay(message, retries)

            _logger.info(
                "Task %s failed. Retrying %d/%d in %.2f seconds.",
                message.task_name,
                retries,
                max_retries,
                delay,
            )

            kicker: AsyncKicker[Any, Any] = (
                AsyncKicker(
                    task_name=message.task_name,
                    broker=self.broker,
                    labels=message.labels,
                )
                .with_task_id(message.task_id)
                .with_labels(
                    _retries=retries,
                    _initial_delay=self._get_initial_delay(message),
                )
            )

            await self.on_send(kicker, message, delay)

            if self.no_result_on_retry:
                result.error = NoResultError()

        else:
            _logger.warning(
                "Task '%s' invocation failed. Maximum retries count is reached.",
                message.task_name,
            )

    @classmethod
    def task_only_labels(cls) -> AbstractSet[str]:
        """
        Adds ``types_of_exceptions`` to the set of task-only labels.

        Per-task ``types_of_exceptions`` set via the task decorator is read
        from the registered task object and cannot be properly serialized.
        """
        return super().task_only_labels() | {"types_of_exceptions"}
