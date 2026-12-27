import statistics


def percentiles(values: list[float]) -> dict[str, float | int | None]:
    if len(values) < 2:
        only = round(values[0], 1) if values else None
        return {"count": len(values), "p50": only, "p95": only, "p99": only}
    cuts = statistics.quantiles(values, n=100, method="inclusive")
    return {"count": len(values), **{f"p{q}": round(cuts[q - 1], 1) for q in (50, 95, 99)}}
