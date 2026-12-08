from pathlib import Path
from typing import Any

import pytest

from taskiq.middlewares.prometheus_middleware import PrometheusMiddleware


def test_metrics_path_created_by_another_process(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Test that the metrics directory may be created concurrently.

    Several processes (e.g. ``taskiq worker --workers N``) construct
    the middleware at the same time, so the directory may appear
    right after the existence check.
    """
    metrics_path = tmp_path / "metrics"
    metrics_path.mkdir()
    original_exists = Path.exists

    def exists(self: Path, *args: Any, **kwargs: Any) -> bool:
        if self == metrics_path:
            return False
        return original_exists(self, *args, **kwargs)

    monkeypatch.setattr(Path, "exists", exists)
    monkeypatch.delenv("PROMETHEUS_MULTIPROC_DIR", raising=False)

    PrometheusMiddleware(metrics_path=metrics_path)
