"""Columns of the reports datasets that the generator does not have."""

import random
from typing import Any


def _rooms(n: int, hot: int, low: int, high: int, rnd: random.Random) -> int:
    """Row 0 is the hot hotel: it is big, otherwise its occupancy would exceed 100 %."""
    return hot if n == 0 else rnd.randint(low, high)


def rooms_small(n: int, rnd: random.Random, _row: dict[str, Any]) -> int:
    return _rooms(n, 150, 50, 70, rnd)


def rooms_large(n: int, rnd: random.Random, _row: dict[str, Any]) -> int:
    return _rooms(n, 2500, 30, 60, rnd)
