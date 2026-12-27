"""Processes that compute the parts of an integral, and the ways to combine their results (lab 2)."""

import math
import multiprocessing as mp
from collections.abc import Callable, Iterable
from typing import Any

from ..domain.integration import IntegrationTask, local_sum, split

SHARED_UPDATES = 200_000  # how many times the processes touch the shared sum in total


def compute_sum(task: IntegrationTask) -> float:
    context = mp.get_context(task.start_method)
    if task.start_method == "forkserver":
        # The server imports the module once and its forks are ready at once; `spawn` starts a new
        # interpreter for every process.
        context.set_forkserver_preload([__name__])
    parts = split(task.n, task.workers)

    if task.mode == "local":
        results = context.SimpleQueue()
        processes = _start(context, _send_local_sum, [(task, part, results) for part in parts])
        partial = sorted(_receive(results, processes, len(parts)))
        _join(processes)
        # fsum over parts sorted by position: the result does not depend on who finished first
        return math.fsum(value for _, value in partial)

    total, lock = context.Value("d", 0.0, lock=False), context.Lock()
    target = _add_with_lock if task.mode == "lock" else _add_without_lock
    _join(_start(context, target, [(task, part, total, lock) for part in parts]))
    return total.value


def _batches(task: IntegrationTask, steps: range) -> Iterable[float]:
    size = max(1, task.n // SHARED_UPDATES)
    for start in range(steps.start, steps.stop, size):
        yield local_sum(task, range(start, min(start + size, steps.stop)))


def _add_without_lock(task: IntegrationTask, steps: range, total: Any, _lock: Any) -> None:
    for part in _batches(task, steps):
        total.value += part  # read, add, write: another process may write in between


def _add_with_lock(task: IntegrationTask, steps: range, total: Any, lock: Any) -> None:
    for part in _batches(task, steps):
        with lock:
            total.value += part


def _send_local_sum(task: IntegrationTask, steps: range, results: Any) -> None:
    results.put((steps.start, local_sum(task, steps)))


def _start(context: Any, target: Callable[..., None], arguments: list[tuple]) -> list[Any]:
    processes = [context.Process(target=target, args=args, daemon=True) for args in arguments]
    for process in processes:
        process.start()
    return processes


def _receive(results: Any, processes: list[Any], count: int) -> list[tuple[int, float]]:
    """Wait for the results, but not for a process that has died."""
    received = []
    while len(received) < count:
        if not results._reader.poll(1.0):
            if any(process.exitcode for process in processes):
                raise RuntimeError("a computing process has failed")
            continue
        received.append(results.get())
    return received


def _join(processes: list[Any]) -> None:
    for process in processes:
        process.join()
        if process.exitcode:
            raise RuntimeError(f"a computing process exited with code {process.exitcode}")
