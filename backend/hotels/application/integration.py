"""Parallel numerical integration (lab 2).

split [0, n) into p ranges ──► p processes: local sums ──► merge ──► value = h · sum
     sequential part                parallel part         sequential part
"""

import math
import multiprocessing as mp
import threading
from collections.abc import Callable, Iterable
from dataclasses import asdict, dataclass
from time import perf_counter
from typing import Any

from ..domain import occupancy

SHARED_UPDATES = 200_000  # how many times the processes touch the shared sum in total

_one_at_a_time = threading.Lock()  # parallel experiments would compete for the same cores
# One task computes and three wait. Each holds a thread of the pool that serves the other routes too.
_places = threading.BoundedSemaphore(4)


class ComputeIsBusy(Exception):
    pass


@dataclass(frozen=True)
class IntegrationTask:
    a: float
    b: float
    n: int
    workers: int
    method: str = "midpoint"  # midpoint | trapezoid | simpson
    order: str = "forward"  # forward | backward: order of summation inside a part
    mode: str = "local"  # local | lock | none: how partial results are combined
    start_method: str = "forkserver"  # forkserver | spawn


def split(n: int, parts: int) -> list[range]:
    """Ranges without gaps and overlaps; their lengths differ by at most one."""
    return [range(n * i // parts, n * (i + 1) // parts) for i in range(parts)]


def _terms(task: IntegrationTask, steps: range) -> Iterable[float]:
    """Contribution of every step [x_i, x_i + h], to be multiplied by h."""
    f, a, h = occupancy.occupied_rooms, task.a, (task.b - task.a) / task.n
    if task.order == "backward":
        steps = reversed(steps)
    if task.method == "midpoint":
        return (f(a + (i + 0.5) * h) for i in steps)
    if task.method == "trapezoid":
        return ((f(a + i * h) + f(a + (i + 1) * h)) / 2 for i in steps)
    return ((f(a + i * h) + 4 * f(a + (i + 0.5) * h) + f(a + (i + 1) * h)) / 6 for i in steps)


def local_sum(task: IntegrationTask, steps: range) -> float:
    return sum(_terms(task, steps))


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


def integrate(task: IntegrationTask) -> dict[str, Any]:
    """`wall_s` covers starting the processes, computing and passing the results back."""
    if not _places.acquire(blocking=False):
        raise ComputeIsBusy
    try:
        with _one_at_a_time:
            started = perf_counter()
            total = _run_processes(task)
            wall_s = perf_counter() - started
    finally:
        _places.release()

    value = total * (task.b - task.a) / task.n
    reference = occupancy.room_nights(task.a, task.b)
    error = abs(value - reference)
    return {
        **asdict(task),
        "value": value,
        "reference": reference,
        "error": error,
        "relative_error": error / abs(reference) if reference else error,
        "error_bound": occupancy.error_bound(task.method, task.a, task.b, task.n),
        "wall_s": round(wall_s, 4),
    }


def _run_processes(task: IntegrationTask) -> float:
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
