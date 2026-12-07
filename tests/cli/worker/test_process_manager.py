import signal
import sys
import threading
import time
from multiprocessing import Event, Process
from multiprocessing.synchronize import Event as EventType

import pytest

from taskiq.cli.worker.args import WorkerArgs
from taskiq.cli.worker.process_manager import ReloadOneAction


def _ignore_sigterm(ready: EventType) -> None:
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    ready.set()
    time.sleep(60)


def _must_not_start(args: WorkerArgs) -> None:
    raise AssertionError("A worker was started after shutdown was requested.")


@pytest.mark.skipif(
    sys.platform == "win32",
    reason="terminate() can't be ignored on Windows.",
)
def test_reload_stops_waiting_on_shutdown() -> None:
    """Reloading a worker that ignores terminate() doesn't block shutdown."""
    ready = Event()
    worker = Process(
        target=_ignore_sigterm,
        args=(ready,),
        name="worker-0",
        daemon=True,
    )
    worker.start()
    assert ready.wait(10)
    workers = [worker]
    shutdown_requested = threading.Event()
    reload_thread = threading.Thread(
        target=ReloadOneAction(worker_num=0, is_reload_all=True).handle,
        kwargs={
            "workers": workers,
            "args": WorkerArgs(broker="broker:broker", modules=[]),
            "worker_func": _must_not_start,
            "shutdown_requested": shutdown_requested,
        },
        daemon=True,
    )
    try:
        reload_thread.start()
        time.sleep(0.5)
        assert reload_thread.is_alive()

        shutdown_requested.set()
        reload_thread.join(5)

        assert not reload_thread.is_alive()
        assert workers == [worker]
    finally:
        worker.kill()
        worker.join()
