import unittest

from taskiq import InMemoryBroker
from taskiq.instrumentation import TaskiqInstrumentor
from taskiq.middlewares.opentelemetry_middleware import OpenTelemetryMiddleware

from .taskiq_test_tasks import broker


class TestUtils(unittest.TestCase):
    @staticmethod
    def test_duplicate_instrumentation() -> None:
        first = TaskiqInstrumentor()
        first.instrument_broker(broker)
        second = TaskiqInstrumentor()
        second.instrument_broker(broker)
        otel_middlewares = [
            middleware
            for middleware in broker.middlewares
            if isinstance(middleware, OpenTelemetryMiddleware)
        ]
        assert len(otel_middlewares) == 1
        TaskiqInstrumentor().uninstrument()

    @staticmethod
    def test_reinstrument_after_uninstrument() -> None:
        local_broker = InMemoryBroker()
        instrumentor = TaskiqInstrumentor()
        instrumentor.instrument_broker(local_broker)
        instrumentor.uninstrument_broker(local_broker)
        instrumentor.instrument_broker(local_broker)
        otel_middlewares = [
            middleware
            for middleware in local_broker.middlewares
            if isinstance(middleware, OpenTelemetryMiddleware)
        ]
        assert len(otel_middlewares) == 1
        instrumentor.uninstrument_broker(local_broker)
