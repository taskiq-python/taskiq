import logging
import os
import signal
import sys
import threading
from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass
from multiprocessing import Event, Process, Queue, current_process
from multiprocessing.synchronize import Event as EventType
from pathlib import Path
from time import sleep
from typing import Any

try:
    from watchdog.observers import Observer

    from taskiq.cli.watcher import FileWatcher
except ImportError:
    Observer = None  # type: ignore
    FileWatcher = None  # type: ignore

from taskiq.cli.worker.args import WorkerArgs

logger = logging.getLogger("taskiq.process-manager")


class ProcessActionBase:
    """Base for all process actions. Used for types."""


@dataclass
class ReloadAllAction(ProcessActionBase):
    """This action triggers reload of all workers."""

    def handle(
        self,
        workers_num: int,
        action_queue: "Queue[ProcessActionBase]",
    ) -> None:
        """
        Handle reload all action.

        This action sends N reloadOne actions in a queue,
        where N is a number of worker processes.

        :param workers_num: number of currently active workers.
        :param action_queue: queue to send events to.
        """
        for worker_id in range(workers_num):
            action_queue.put(ReloadOneAction(worker_num=worker_id, is_reload_all=True))


@dataclass
class ReloadOneAction(ProcessActionBase):
    """This action reloads single worker with particular id."""

    worker_num: int
    is_reload_all: bool

    def handle(
        self,
        workers: list[Process],
        args: WorkerArgs,
        worker_func: Callable[[WorkerArgs], None],
        shutdown_requested: threading.Event,
    ) -> None:
        """
        This action reloads a single process.

        :param workers: known children processes.
        :param args: args for new process.
        :param worker_func: function that is used to start worker processes.
        :param shutdown_requested: set when the manager got a shutdown signal.
        """
        if self.worker_num < 0 or self.worker_num >= len(workers):
            logger.warning("Unknown worker id.")
            return
        worker = workers[self.worker_num]
        try:
            worker.terminate()
        except ValueError:
            logger.debug("Process %s is already terminated.", worker.name)
        # Waiting worker shutdown. Stop waiting if the manager is asked
        # to shut down, so the queued ShutdownAction can be handled.
        while worker.is_alive():
            if shutdown_requested.is_set():
                return
            worker.join(0.1)
        event: EventType = Event()
        new_process = Process(
            target=worker_func,
            kwargs={"args": args},
            name=f"worker-{self.worker_num}",
            daemon=False,
        )
        new_process.start()
        logger.info(
            "Process %s restarted with pid %s",
            new_process.name,
            new_process.pid,
        )
        workers[self.worker_num] = new_process
        _wait_for_worker_startup(new_process, event)


@dataclass
class ShutdownAction(ProcessActionBase):
    """This action shuts down process manager loop."""


def _wait_for_worker_startup(process: Process, event: EventType) -> None:
    while process.is_alive():
        with suppress(TimeoutError):
            event.wait(0.1)
            return


def schedule_workers_reload(
    action_queue: "Queue[ProcessActionBase]",
) -> None:
    """
    Function to schedule workers to restart.

    It simply send FULL_RELOAD event, which is handled
    in the mainloop.

    :param action_queue: queue to send events to.
    """
    action_queue.put(ReloadAllAction())
    logger.info("Scheduled workers reload.")


def get_signal_handler(
    action_queue: "Queue[ProcessActionBase]",
    action_to_send: ProcessActionBase,
) -> Callable[[int, Any], None]:
    """
    Generate signal handler for main process.

    The signal handler will just put the SHUTDOWN event in
    the action queue.

    :param action_queue: event queue.
    :param action_to_send: action that will be sent to the queue on signal.
    :returns: actual signal handler.
    """

    def _signal_handler(signum: int, _frame: Any) -> None:
        if current_process().name.startswith("worker"):
            raise KeyboardInterrupt

        logger.debug("Got signal %s.", signum)
        action_queue.put(action_to_send)
        logger.info("Workers are scheduled for shutdown.")

    return _signal_handler


class ProcessManager:
    """
    Process manager for taskiq.

    This class spawns multiple processes,
    and maintains their states. If process
    is down, it tries to restart it.
    """

    def __init__(
        self,
        args: WorkerArgs,
        worker_function: Callable[[WorkerArgs], None],
        observer: "Observer | None" = None,  # type: ignore[valid-type]
    ) -> None:
        self.worker_function = worker_function
        self.action_queue: Queue[ProcessActionBase] = Queue(-1)
        self.args = args
        if args.reload and observer is not None:
            watch_paths = args.reload_dirs if args.reload_dirs else ["."]
            for path_to_watch in watch_paths:
                logger.debug("Watching directory: %s", path_to_watch)
                observer.schedule(
                    FileWatcher(
                        callback=schedule_workers_reload,
                        path=Path(path_to_watch),
                        use_gitignore=not args.no_gitignore,
                        action_queue=self.action_queue,
                    ),
                    path=path_to_watch,
                    recursive=True,
                )

        self.shutdown_requested = threading.Event()
        queue_shutdown = get_signal_handler(self.action_queue, ShutdownAction())

        def shutdown_handler(signum: int, frame: Any) -> None:
            self.shutdown_requested.set()
            queue_shutdown(signum, frame)

        signal.signal(signal.SIGINT, shutdown_handler)
        signal.signal(signal.SIGTERM, shutdown_handler)
        if sys.platform != "win32":
            signal.signal(
                signal.SIGHUP,
                get_signal_handler(self.action_queue, ReloadAllAction()),
            )

        self.workers: list[Process] = []

    def prepare_workers(self) -> None:
        """Spawn multiple processes."""
        events: list[EventType] = []
        for process in range(self.args.workers):
            event = Event()
            work_proc = Process(
                target=self.worker_function,
                kwargs={"args": self.args},
                name=f"worker-{process}",
                daemon=False,
            )
            work_proc.start()
            logger.info(
                "Started process worker-%d with pid %s ",
                process,
                work_proc.pid,
            )
            self.workers.append(work_proc)
            events.append(event)

        # Wait for workers startup
        for worker, event in zip(self.workers, events, strict=True):
            _wait_for_worker_startup(worker, event)

    def _shutdown_workers(self) -> None:
        for worker in self.workers:
            if worker.pid:
                try:
                    os.kill(worker.pid, signal.SIGINT)
                    logger.info(
                        "Stopped process %s with pid %s",
                        worker.name,
                        worker.pid,
                    )
                except ProcessLookupError:
                    logger.info(
                        "Process %s (pid %s) already terminated",
                        worker.name,
                        worker.pid,
                    )

    def start(self) -> int | None:  # noqa: C901
        """
        Start managing child processes.

        This function is an endless loop,
        which listens to new events from different sources.

        Every second it checks for new events and
        current states of child processes.

        If there are new events it handles them.
        Manager can handle 3 types of events:

        1. `ReloadAllAction` - when we want to restart all child processes.
            It checks for running processes and generates RELOAD_ONE event for
            any process.

        2. `ReloadOneAction` - this event restarts one single child process.

        3. `ShutdownAction` - exits the loop. Since all child processes are
            daemons, they will be automatically terminated using signals.

        After all events are handled, it iterates over all child processes and
        checks that all processes are healthy. If process was terminated for
        some reason, it schedules a restart for dead process.

        :returns: status code or None.
        """
        restarts = 0
        self.prepare_workers()
        while True:
            sleep(1)
            reloaded_workers = set()
            # We bulk_process all pending events.
            while not self.action_queue.empty():
                action = self.action_queue.get()
                logging.debug("Got event: %s", action)
                if isinstance(action, ReloadAllAction):
                    action.handle(
                        workers_num=len(self.workers),
                        action_queue=self.action_queue,
                    )
                elif isinstance(action, ReloadOneAction):
                    # We check if max_fails is set.
                    # If it's true, we check how many times
                    # worker was reloaded.
                    if not action.is_reload_all and self.args.max_fails >= 1:
                        restarts += 1
                        if restarts >= self.args.max_fails:
                            logger.warning("Max restarts reached. Exiting.")
                            # Returning error status.
                            return -1
                    # If we just reloaded this worker or are shutting down,
                    # skip handling.
                    if (
                        action.worker_num in reloaded_workers
                        or self.shutdown_requested.is_set()
                    ):
                        continue
                    action.handle(
                        self.workers,
                        self.args,
                        self.worker_function,
                        self.shutdown_requested,
                    )
                    reloaded_workers.add(action.worker_num)
                elif isinstance(action, ShutdownAction):
                    logger.debug("Process manager closed, killing workers.")
                    self._shutdown_workers()
                    return None

            for worker_num, worker in enumerate(self.workers):
                if not worker.is_alive():
                    logger.info("%s is dead. Scheduling reload.", worker.name)
                    self.action_queue.put(
                        ReloadOneAction(
                            worker_num=worker_num,
                            is_reload_all=False,
                        ),
                    )
