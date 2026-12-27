"""HTTP metrics of the process and values registered by the use cases."""

import threading
import time
from collections import Counter, deque
from collections.abc import Callable
from typing import Any

from ...application.shared.percentiles import percentiles

_WINDOW = 2000  # percentiles describe the current load, not the whole life of the process

_lock = threading.Lock()
_latencies_ms: deque[float] = deque(maxlen=_WINDOW)
_statuses: Counter[int] = Counter()
_gauges: dict[str, Callable[[], Any]] = {}
_started = time.monotonic()


def gauge(name: str, read: Callable[[], Any]) -> None:
    _gauges[name] = read


def observe(status: int, duration_ms: float) -> None:
    with _lock:
        _statuses[status] += 1
        _latencies_ms.append(duration_ms)


def snapshot() -> dict[str, Any]:
    with _lock:
        latencies, statuses = list(_latencies_ms), dict(sorted(_statuses.items()))
    return {
        "uptime_s": round(time.monotonic() - _started, 1),
        "http_latency_ms": percentiles(latencies),
        "responses": {str(status): count for status, count in statuses.items()},
        **{name: read() for name, read in _gauges.items()},
    }


def render_prometheus() -> str:
    values = snapshot()
    lines = [f'http_responses_total{{status="{s}"}} {count}' for s, count in values.pop("responses").items()]
    for name, value in values.items():
        if isinstance(value, dict):  # an interval or a group of intervals
            groups = value.items() if any(isinstance(v, dict) for v in value.values()) else [("", value)]
            for label, quantiles in groups:
                for quantile, number in quantiles.items():
                    if number is not None:
                        lines.append(f'{name}{{interval="{label}",stat="{quantile}"}} {number}')
        elif isinstance(value, int | float):
            lines.append(f"{name} {value}")
    return "\n".join(lines) + "\n"
