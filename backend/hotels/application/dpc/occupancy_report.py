"""Batch report by Spark and its independent reference."""

import json
from pathlib import Path
from typing import Any

import pyarrow.dataset as ds

from ...config import settings
from ...domain.errors import NotFound
from ...domain.occupancy_report import Booking, compute_report
from ...infrastructure import spark_runner

SCRIPT = "occupancy_report.py"
_POINTER = "reports/current.json"


def _dataset(name: str) -> Path:
    folder = Path(settings.data_dir) / "datasets" / name
    if not (folder / "bookings").is_dir():
        raise NotFound("dataset-not-found", f"No dataset {name!r}: generate it first")
    return folder


async def refresh(dataset: str, *, broadcast: bool, skew_join: bool) -> dict[str, Any]:
    return await spark_runner.submit(
        SCRIPT,
        [
            "--dataset", str(_dataset(dataset)),
            "--reports", str(Path(settings.data_dir) / "reports"),
            "--run", "{run}",
            "--broadcast", "on" if broadcast else "off",
            "--skew-join", "on" if skew_join else "off",
        ],
    )  # fmt: skip


async def get_current() -> dict[str, Any]:
    """The state of the last job and the last published rows (a failed job does not remove them)."""
    job = await spark_runner.last_job(SCRIPT)
    pointer = Path(settings.data_dir) / _POINTER
    published = json.loads(pointer.read_text(encoding="utf-8")) if pointer.exists() else None
    if job is None and published is None:
        raise NotFound("report-not-found", "The report has not been built yet")
    return {"job": job, **(published or {"dataset": None, "run": None, "rows": []})}


def compute_reference(dataset: str) -> list[dict[str, Any]]:
    """Read the same Parquet files and aggregate them in plain Python."""
    folder = _dataset(dataset)
    hotels = ds.dataset(folder / "hotels").to_table(columns=["hotel_id", "rooms"]).to_pylist()
    columns = ["hotel_id", "check_in", "nights", "price_minor"]
    bookings = (
        Booking(*row)
        for batch in ds.dataset(folder / "bookings").to_batches(columns=columns)
        for row in zip(*(column.to_pylist() for column in batch.columns), strict=True)
    )
    return compute_report(bookings, {hotel["hotel_id"]: hotel["rooms"] for hotel in hotels})
