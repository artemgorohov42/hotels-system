"""Model of lab 2: n(d) occupied rooms on day d; its integral is the room nights of a period.

n(d) = N·(0.6 + 0.3·cos(2π(d − 196)/365)), the antiderivative gives the reference value.
"""

import math

ROOMS = 1000  # N, rooms of the chain
PERIOD = 365.0
PEAK_DAY = 196.0
_OMEGA = 2 * math.pi / PERIOD

# max |n''(d)|, needed for the error bounds of the midpoint and trapezoid rules
MAX_SECOND_DERIVATIVE = ROOMS * 0.3 * _OMEGA**2
MAX_FOURTH_DERIVATIVE = ROOMS * 0.3 * _OMEGA**4


def occupied_rooms(day: float) -> float:
    return ROOMS * (0.6 + 0.3 * math.cos(_OMEGA * (day - PEAK_DAY)))


def antiderivative(day: float) -> float:
    return ROOMS * (0.6 * day + 0.3 / _OMEGA * math.sin(_OMEGA * (day - PEAK_DAY)))


def room_nights(a: float, b: float) -> float:
    return antiderivative(b) - antiderivative(a)


def error_bound(method: str, a: float, b: float, n: int) -> float:
    """A priori bound of the method error (rounding is not included)."""
    length = b - a
    h = length / n
    if method == "simpson":
        return length * h**4 / 180 * MAX_FOURTH_DERIVATIVE
    return length * h**2 / (24 if method == "midpoint" else 12) * MAX_SECOND_DERIVATIVE
