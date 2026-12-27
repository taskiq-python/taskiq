import asyncio
from typing import Any
from unittest.mock import AsyncMock

import pytest

from taskiq.exceptions import ResultIsReadyError, TaskiqResultTimeoutError
from taskiq.funcs import gather
from taskiq.task import AsyncTaskiqTask


async def test_gather() -> None:
    """Test successful task gathering."""
    rb_mock = AsyncMock()
    rb_mock.is_result_ready.return_value = True
    rb_mock.get_result.return_value = 1

    task1: AsyncTaskiqTask[Any] = AsyncTaskiqTask(task_id="1", result_backend=rb_mock)
    task2: AsyncTaskiqTask[Any] = AsyncTaskiqTask(task_id="2", result_backend=rb_mock)

    assert await gather(task1, task2) == (1, 1)  # type: ignore


async def test_gather_timeout() -> None:
    """Tests how gather works if timeout is reached."""
    rb_mock = AsyncMock()
    rb_mock.is_result_ready.return_value = False

    task1: AsyncTaskiqTask[Any] = AsyncTaskiqTask(task_id="1", result_backend=rb_mock)
    task2: AsyncTaskiqTask[Any] = AsyncTaskiqTask(task_id="2", result_backend=rb_mock)

    with pytest.raises(TaskiqResultTimeoutError):
        await gather(task1, task2, timeout=0.4)


async def test_gather_result_backend_error() -> None:
    """Test how gather works if result backend doesn't work."""
    rb_mock = AsyncMock()
    rb_mock.is_result_ready.side_effect = Exception

    task1: AsyncTaskiqTask[Any] = AsyncTaskiqTask(task_id="1", result_backend=rb_mock)
    task2: AsyncTaskiqTask[Any] = AsyncTaskiqTask(task_id="2", result_backend=rb_mock)

    with pytest.raises(ResultIsReadyError):
        await gather(task1, task2)


async def test_gather_does_not_sleep_after_final_result() -> None:
    """Test that gather returns immediately once all results are ready."""
    rb_mock = AsyncMock()
    rb_mock.is_result_ready.return_value = True
    rb_mock.get_result.return_value = 1

    task: AsyncTaskiqTask[Any] = AsyncTaskiqTask(task_id="1", result_backend=rb_mock)

    result = await asyncio.wait_for(gather(task, periodicity=5), timeout=0.5)
    assert result == (1,)  # type: ignore
