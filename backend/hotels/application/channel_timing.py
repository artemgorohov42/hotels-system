"""Time marks of channel bookings, taken with a monotonic clock of this process."""

import statistics
from collections import OrderedDict, deque
from dataclasses import dataclass
from time import perf_counter

KEEP = 10_000


@dataclass
class Marks:
    arrived: float
    started: float | None = None
    finished: float | None = None
    delivered: float | None = None

    def intervals_ms(self) -> dict[str, float | None]:
        """arrived → started → finished → first GET with the final state."""

        def between(first: float | None, second: float | None) -> float | None:
            return None if first is None or second is None else round((second - first) * 1000, 1)

        return {
            "queue_wait_ms": between(self.arrived, self.started),
            "processing_ms": between(self.started, self.finished),
            "delivery_wait_ms": between(self.finished, self.delivered),
        }


class Timing:
    """Marks of the last KEEP requests and samples of every interval."""

    def __init__(self) -> None:
        self._marks: OrderedDict[str, Marks] = OrderedDict()
        self._samples: dict[str, deque[float]] = {
            name: deque(maxlen=KEEP)
            for name in ("queue_wait_ms", "processing_ms", "delivery_wait_ms", "total_ms")
        }

    def arrived(self, request_id: str) -> None:
        self._marks[request_id] = Marks(perf_counter())
        if len(self._marks) > KEEP:
            self._marks.popitem(last=False)

    def started(self, request_id: str) -> None:
        if marks := self._marks.get(request_id):
            marks.started = perf_counter()
            self._samples["queue_wait_ms"].append((marks.started - marks.arrived) * 1000)

    def finished(self, request_id: str) -> None:
        marks = self._marks.get(request_id)
        if marks and marks.started is not None:
            marks.finished = perf_counter()
            self._samples["processing_ms"].append((marks.finished - marks.started) * 1000)
            self._samples["total_ms"].append((marks.finished - marks.arrived) * 1000)

    def delivered(self, request_id: str) -> None:
        """Only the first reading of the final state counts."""
        marks = self._marks.get(request_id)
        if marks and marks.finished is not None and marks.delivered is None:
            marks.delivered = perf_counter()
            self._samples["delivery_wait_ms"].append((marks.delivered - marks.finished) * 1000)

    def of(self, request_id: str) -> dict[str, float | None] | None:
        marks = self._marks.get(request_id)
        return marks.intervals_ms() if marks else None

    def percentiles(self) -> dict[str, dict[str, float | int | None]]:
        return {name: percentiles(list(values)) for name, values in self._samples.items()}


def percentiles(values: list[float]) -> dict[str, float | int | None]:
    if len(values) < 2:
        only = round(values[0], 1) if values else None
        return {"count": len(values), "p50": only, "p95": only, "p99": only}
    cuts = statistics.quantiles(values, n=100, method="inclusive")
    return {"count": len(values), **{f"p{q}": round(cuts[q - 1], 1) for q in (50, 95, 99)}}
