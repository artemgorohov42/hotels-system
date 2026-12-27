"""Numerical integration of the occupancy model, divided into independent parts (lab 2)."""

from collections.abc import Iterable
from dataclasses import dataclass

from . import occupancy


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
