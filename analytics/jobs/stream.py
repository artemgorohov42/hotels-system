"""Lab 5: check-ins per hotel in one-hour windows of event time.

Kafka ─► incomplete events dropped ─► watermark ─► repeated event_id dropped ─► windows
      ─► closed windows only ─► panel_window
"""

import os

import psycopg
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming.listener import StreamingQueryListener

EVENT = "event_id string, event_time timestamp, hotel_id string, kind string"

DATABASE_URL = os.environ["DATABASE_URL"]
TOPIC = os.environ.get("EVENTS_TOPIC", "stay-events")
PANEL = os.environ.get("PANEL", "main")
CHECKPOINT = os.environ.get("CHECKPOINT", f"/data/checkpoints/{PANEL}")
WATERMARK = f"{os.environ.get('WATERMARK_MINUTES', '20')} minutes"
MAX_OFFSETS = os.environ.get("MAX_OFFSETS_PER_TRIGGER")
TRIGGER = os.environ.get("TRIGGER", "2 seconds")


def read_events(spark: SparkSession) -> DataFrame:
    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP"])
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
    )
    if MAX_OFFSETS:
        reader = reader.option("maxOffsetsPerTrigger", MAX_OFFSETS)
    return reader.load().select(F.from_json(F.col("value").cast("string"), EVENT).alias("e")).select("e.*")


def drop_incomplete(events: DataFrame) -> DataFrame:
    """A null hotel would break the key of `panel_window`, and Spark would repeat that batch forever."""
    complete = F.col("event_id").isNotNull() & F.col("event_time").isNotNull() & F.col("hotel_id").isNotNull()
    return events.observe("events", F.count_if(~complete).alias("incomplete")).where(complete)


class DropLog(StreamingQueryListener):
    def onQueryStarted(self, event) -> None: ...

    def onQueryIdle(self, event) -> None: ...

    def onQueryTerminated(self, event) -> None: ...

    def onQueryProgress(self, event) -> None:
        observed = event.progress.observedMetrics.get("events")
        if observed and observed["incomplete"]:
            batch, count = event.progress.batchId, observed["incomplete"]
            print(f"batch {batch}: {count} incomplete events dropped", flush=True)


def count_check_ins(events: DataFrame) -> DataFrame:
    """Conditional sum instead of a filter: Spark would move the filter under the watermark, and events
    of other kinds (the final tick among them) would stop moving event time."""
    return (
        events.withWatermark("event_time", WATERMARK)
        .dropDuplicatesWithinWatermark(["event_id"])
        .groupBy(F.window("event_time", "1 hour"), "hotel_id")
        .agg(F.sum(F.when(F.col("kind") == "check_in", 1).otherwise(0)).alias("check_ins"))
        .select("hotel_id", "window.start", "window.end", "check_ins")
    )


def save(windows: DataFrame, batch_id: int) -> None:
    """After a failure Spark repeats the last batch, so the write is an upsert by the window key."""
    rows = [
        (PANEL, row.hotel_id, row.start_ms, row.end_ms, row.check_ins, batch_id)
        for row in windows.where("check_ins > 0")
        .select(
            "hotel_id",
            "check_ins",
            F.unix_millis("start").alias("start_ms"),
            F.unix_millis("end").alias("end_ms"),
        )
        .collect()
    ]
    if not rows:
        return
    with psycopg.connect(DATABASE_URL) as conn:
        conn.cursor().executemany(
            """
            INSERT INTO panel_window (panel, hotel_id, window_start, window_end, check_ins, batch_id)
            VALUES (%s, %s, to_timestamp(%s / 1000.0), to_timestamp(%s / 1000.0), %s, %s)
            ON CONFLICT (panel, hotel_id, window_start) DO UPDATE
            SET check_ins = excluded.check_ins, batch_id = excluded.batch_id, written_at = now()
            """,
            rows,
        )
    print(f"batch {batch_id}: {len(rows)} closed windows", flush=True)


def main() -> None:
    spark = (
        SparkSession.builder.appName(f"stay panel {PANEL}")
        .config("spark.sql.shuffle.partitions", 4)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(DropLog())
    (
        count_check_ins(drop_incomplete(read_events(spark)))
        .writeStream.outputMode("append")  # a window appears once, when the watermark has passed its end
        .option("checkpointLocation", CHECKPOINT)
        .trigger(processingTime=TRIGGER)
        .foreachBatch(save)
        .start()
        .awaitTermination()
    )


if __name__ == "__main__":
    main()
