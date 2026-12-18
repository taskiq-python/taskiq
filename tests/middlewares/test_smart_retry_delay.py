from taskiq import SmartRetryMiddleware
from taskiq.message import TaskiqMessage


def test_smart_retry_delay_exponent_doubles_and_caps() -> None:
    """Backoff doubles on every retry and stops at max_delay_exponent."""
    middleware = SmartRetryMiddleware(
        default_delay=10,
        use_delay_exponent=True,
        max_delay_exponent=120,
    )
    message = TaskiqMessage(
        task_id="test",
        task_name="test",
        labels={},
        args=[],
        kwargs={},
    )

    delays = [middleware.make_delay(message, retries) for retries in range(1, 8)]

    assert delays == [10, 20, 40, 80, 120, 120, 120]


def test_smart_retry_delay_without_exponent_is_flat() -> None:
    """Without exponential backoff every retry waits the same delay."""
    middleware = SmartRetryMiddleware(default_delay=10, max_delay_exponent=120)
    message = TaskiqMessage(
        task_id="test",
        task_name="test",
        labels={},
        args=[],
        kwargs={},
    )

    delays = [middleware.make_delay(message, retries) for retries in range(1, 5)]

    assert delays == [10, 10, 10, 10]
