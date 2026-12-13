import enum
from typing import Any

import pytest

from taskiq.acks import AcknowledgeType
from taskiq.labels import parse_label, prepare_label


class _Color(enum.Enum):
    RED = "red"


class _Priority(enum.IntEnum):
    HIGH = 2


@pytest.mark.parametrize(
    ("label", "expected"),
    [
        pytest.param(AcknowledgeType.WHEN_RECEIVED, "when_received", id="str_mixin"),
        pytest.param(_Color.RED, "red", id="plain"),
        pytest.param(_Priority.HIGH, 2, id="int_enum"),
    ],
)
def test_enum_label_is_sent_as_its_value(label: enum.Enum, expected: Any) -> None:
    value = parse_label(*prepare_label(label))

    assert value == expected
    assert type(value) is type(expected)
