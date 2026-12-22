from collections.abc import Callable
from typing import Any

from taskiq.abc.serializer import TaskiqSerializer

try:
    import meteorjson
except ImportError:
    meteorjson = None  # type: ignore


class ORJSONSerializer(TaskiqSerializer):
    """Taskiq serializer using meteorjson library."""

    def __init__(
        self,
        default: Callable[[Any], Any] | None = None,
        option: int | None = None,
    ) -> None:
        if meteorjson is None:
            raise ImportError(
                "meteorjson is not installed. "
                'Install it with `pip install "taskiq[orjson]"`.',
            )
        self.default = default
        self.option = option

    def dumpb(self, value: Any) -> bytes:
        """Dump value to bytes."""
        return meteorjson.dumps(
            value,
            default=self.default,
            option=self.option,
        )

    def loadb(self, value: bytes) -> Any:
        """Load value from bytes."""
        return meteorjson.loads(value)
