"""Parallel numerical integration (lab 2).

split [0, n) into p ranges ──► p processes: local sums ──► merge ──► value = h · sum
     sequential part                parallel part         sequential part
"""

import threading
from dataclasses import asdict
from time import perf_counter
from typing import Any

from ...domain import occupancy
from ...domain.integration import IntegrationTask
from ...infrastructure import compute_processes

_one_at_a_time = threading.Lock()  # parallel experiments would compete for the same cores
# One task computes and three wait. Each holds a thread of the pool that serves the other routes too.
_places = threading.BoundedSemaphore(4)


class ComputeIsBusy(Exception):
    pass


def integrate(task: IntegrationTask) -> dict[str, Any]:
    """`wall_s` covers starting the processes, computing and passing the results back."""
    if not _places.acquire(blocking=False):
        raise ComputeIsBusy
    try:
        with _one_at_a_time:
            started = perf_counter()
            total = compute_processes.compute_sum(task)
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
