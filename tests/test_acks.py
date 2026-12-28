import asyncio

import pytest

from taskiq.acks import AckController, AcknowledgeType, parse_acknowledge_type


def test_parse_acknowledge_type_from_enum() -> None:
    assert (
        parse_acknowledge_type(AcknowledgeType.WHEN_RECEIVED)
        == AcknowledgeType.WHEN_RECEIVED
    )


def test_parse_acknowledge_type_from_string() -> None:
    assert parse_acknowledge_type("when_executed") == AcknowledgeType.WHEN_EXECUTED


def test_parse_manual_acknowledge_type_from_string() -> None:
    assert parse_acknowledge_type("manual") == AcknowledgeType.MANUAL


def test_parse_acknowledge_type_unknown_string() -> None:
    with pytest.raises(ValueError, match="Unknown acknowledge type value"):
        parse_acknowledge_type("when_save")


def test_parse_acknowledge_type_unsupported_value() -> None:
    with pytest.raises(ValueError, match="Unsupported acknowledge type"):
        parse_acknowledge_type(1)


async def test_ack_controller_acks_once_under_concurrent_calls() -> None:
    calls = 0

    async def ack() -> None:
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.01)

    controller = AckController(ack)
    await asyncio.gather(controller.ack(), controller.ack())

    assert calls == 1
    assert controller.is_acked


async def test_ack_controller_retries_after_failed_ack() -> None:
    calls = 0

    async def ack() -> None:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("ack failed")

    controller = AckController(ack)
    with pytest.raises(RuntimeError, match="ack failed"):
        await controller.ack()
    assert not controller.is_acked

    await controller.ack()
    assert calls == 2
    assert controller.is_acked
