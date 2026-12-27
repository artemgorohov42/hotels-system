"""Lab 4: occupancy and average price by hotel and month.

bookings ⋈ hotels ─► one row per night ─► partial sums ─► Exchange ─► totals ─► report.json
"""

import argparse
import json
import os
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

SHUFFLE_PARTITIONS = 16


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--dataset", type=Path, required=True)
    parser.add_argument("--reports", type=Path, required=True)
    parser.add_argument("--run", required=True)
    parser.add_argument("--broadcast", choices=["on", "off"], default="on")
    parser.add_argument("--skew-join", choices=["on", "off"], default="on")
    return parser.parse_args()


def create_session(args: argparse.Namespace) -> SparkSession:
    builder = (
        SparkSession.builder.appName(f"occupancy {args.dataset.name} {args.run}")
        .config("spark.sql.shuffle.partitions", SHUFFLE_PARTITIONS)
        .config("spark.sql.adaptive.skewJoin.enabled", str(args.skew_join == "on").lower())
        # The dataset is small, so the thresholds of a "skewed" partition are lowered from 256 MB.
        .config("spark.sql.adaptive.skewJoin.skewedPartitionFactor", 2)
        .config("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "512k")
        .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "512k")
        # The aggregation reuses the partitioning of the join by hotel; splitting a partition breaks
        # it and needs one more Exchange. By default AQE then gives up the split.
        .config("spark.sql.adaptive.forceOptimizeSkewedJoin", str(args.skew_join == "on").lower())
    )
    if args.broadcast == "off":
        builder = builder.config("spark.sql.autoBroadcastJoinThreshold", -1)
        builder = builder.config("spark.sql.adaptive.autoBroadcastJoinThreshold", -1)
    return builder.getOrCreate()


def build_report(bookings: DataFrame, hotels: DataFrame) -> DataFrame:
    """Only sums and counts are aggregated: an average of partial averages would be wrong."""
    last_night = F.date_add("check_in", F.col("nights").cast("int") - 1)
    return (
        bookings.join(hotels, "hotel_id")
        .select(
            "hotel_id", "rooms", "price_minor", F.explode(F.sequence("check_in", last_night)).alias("night")
        )
        .groupBy("hotel_id", "rooms", F.trunc("night", "month").alias("first_day"))
        .agg(F.count("*").alias("room_nights"), F.sum("price_minor").alias("revenue_minor"))
        .select(
            "hotel_id",
            F.date_format("first_day", "yyyy-MM").alias("month"),
            "room_nights",
            "revenue_minor",
            (F.col("revenue_minor") / F.col("room_nights")).alias("avg_price_minor"),
            (F.col("room_nights") / (F.col("rooms") * F.day(F.last_day("first_day")))).alias("occupancy"),
        )
    )


def publish(reports: Path, run: str, dataset: str, rows: list[dict], plan: str) -> None:
    """Readers follow current.json, which is replaced at once: they never see a half-written report."""
    folder = reports / run
    folder.mkdir(parents=True)
    (folder / "plan.txt").write_text(plan, encoding="utf-8")
    report = folder / "report.json"
    report.write_text(json.dumps({"dataset": dataset, "run": run, "rows": rows}), encoding="utf-8")

    pointer = reports / f".{run}.json"
    os.link(report, pointer)
    pointer.replace(reports / "current.json")


def main() -> None:
    args = parse_args()
    spark = create_session(args)
    report = build_report(
        spark.read.parquet(str(args.dataset / "bookings")), spark.read.parquet(str(args.dataset / "hotels"))
    )
    # The result is small, one row per hotel and month, so the driver may collect it.
    rows = sorted((row.asDict() for row in report.collect()), key=lambda row: (row["hotel_id"], row["month"]))
    plan = report._jdf.queryExecution().executedPlan().toString()  # after the action: the final AQE plan
    publish(args.reports, args.run, args.dataset.name, rows, plan)
    print(f"published {len(rows)} rows of run {args.run}")
    spark.stop()


if __name__ == "__main__":
    main()
