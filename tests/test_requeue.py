import pytest

from taskiq import Context, InMemoryBroker, TaskiqDepends


async def test_requeue() -> None:
    broker = InMemoryBroker()

    runs_count = 0

    @broker.task
    async def task(context: Context = TaskiqDepends()) -> None:
        nonlocal runs_count
        runs_count += 1
        if runs_count < 2:
            await context.requeue()

    kicked = await task.kiq()
    await kicked.wait_result()
    assert (
        broker.custom_dependency_context[Context].message.labels["X-Taskiq-requeue"]
        == "1"
    )

    assert runs_count == 2


@pytest.mark.parametrize("payload", [b"YWJj", b"\xff\x00"])
async def test_requeue_preserves_byte_labels(payload: bytes) -> None:
    broker = InMemoryBroker(await_inplace=True)
    deliveries: list[dict[str, object]] = []

    @broker.task(payload=payload, priority=3, enabled=False)
    async def task(context: Context = TaskiqDepends()) -> None:
        # Keep the original mapping to catch in-place re-encoding during requeue.
        deliveries.append(context.message.labels)
        if len(deliveries) == 1:
            await context.requeue()

    kicked = await task.kiq()
    result = await kicked.get_result()

    assert not result.is_err, result.error
    assert len(deliveries) == 2
    for labels in deliveries:
        assert labels["payload"] == payload
        assert labels["priority"] == 3
        assert labels["enabled"] is False
    assert deliveries[1]["X-Taskiq-requeue"] == "1"


async def test_requeue_from_dependency() -> None:
    broker = InMemoryBroker()

    runs_count = 0

    async def dep_func(context: Context = TaskiqDepends()) -> None:
        nonlocal runs_count
        runs_count += 1
        if runs_count < 2:
            await context.requeue()

    @broker.task
    async def task(_: None = TaskiqDepends(dep_func)) -> None:
        return None

    kicked = await task.kiq()
    await kicked.wait_result()
    assert (
        broker.custom_dependency_context[Context].message.labels["X-Taskiq-requeue"]
        == "1"
    )

    assert runs_count == 2
