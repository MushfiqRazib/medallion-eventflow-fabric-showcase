"""Bronze: an append-only, idempotent log of raw events, one Delta table per topic.

* One row per broker message (`event_id` = the Service Bus message id); the landed document is kept verbatim.
* Re-reading a file (cursor skew, a re-run, a broker redelivery) never creates a second row.
* Anything that cannot be trusted goes to `bronze_<topic>_quarantine` with a reason; nothing is dropped silently.
* The arrival cursor moves only after the whole topic has been written.
"""

from __future__ import annotations

import argparse
import uuid
from collections.abc import Callable
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from eventflow import TOPICS
from eventflow.bronze.discovery import DEFAULT_SKEW_US, LandedFile, discover_new, now_us
from eventflow.common.storage import BRONZE_CONTROL, Lake, bronze_table, quarantine_table, table_path

CONTROL = BRONZE_CONTROL
# only the fields Bronze needs are typed here; the whole document stays in `payload`
ENVELOPE_SCHEMA = (
    "source_metadata STRUCT<"
    "service_bus: STRUCT<message_id: STRING, sequence_number: LONG, enqueued_time_utc: STRING, delivery_count: INT>, "
    "event_envelope: STRUCT<type: STRING, time: STRING, source: STRING, onlineMarketable: BOOLEAN>>, "
    "ingestion_metadata STRUCT<ingested_at_utc: STRING>, _corrupt STRING"
)


def _path(lake: Lake, table: str) -> str:
    return table_path(lake, table)


def _exists(spark: SparkSession, lake: Lake, table: str) -> bool:
    from delta.tables import DeltaTable

    return DeltaTable.isDeltaTable(spark, _path(lake, table))


# ----------------------------------------------------------------------------------- cursor

def read_cursor(spark: SparkSession, lake: Lake, topic: str) -> int | None:
    if not _exists(spark, lake, CONTROL):
        return None
    rows = (spark.read.format("delta").load(_path(lake, CONTROL))
            .where(F.col("topic") == topic).select("last_scan_started_us").collect())
    return rows[0][0] if rows else None


def write_cursor(spark: SparkSession, lake: Lake, topic: str, started_us: int) -> None:
    from delta.tables import DeltaTable

    row = spark.createDataFrame(
        [(topic, started_us, datetime.fromtimestamp(started_us / 1e6, tz=timezone.utc).isoformat())],
        "topic string, last_scan_started_us long, updated_at string",
    )
    target = _path(lake, CONTROL)
    if not _exists(spark, lake, CONTROL):
        row.write.format("delta").save(target)
        return
    (DeltaTable.forPath(spark, target).alias("t").merge(row.alias("s"), "t.topic = s.topic")
     .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())


# ----------------------------------------------------------------------------------- parsing

def read_raw(spark: SparkSession, files: list[LandedFile]) -> DataFrame:
    """One row per file: the whole content plus the file's arrival time (Spark's hidden `_metadata` column)."""
    paths = [str(f.path) for f in files]
    return (spark.read.format("text").option("wholetext", True).load(paths)
            .select(F.col("value").alias("raw"),
                    F.col("_metadata.file_path").alias("source_file_path"),
                    F.col("_metadata.file_modification_time").alias("blob_last_modified")))


def classify(raw: DataFrame, topic: str, run_id: str) -> DataFrame:
    """Add the parsed envelope and a `reason` that is NULL for a trustworthy event."""
    # a corrupt document comes back as a struct of NULLs plus the raw text in `_corrupt`, not as a NULL struct
    env = F.from_json("raw", ENVELOPE_SCHEMA, {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt"})
    bus = F.col("env.source_metadata.service_bus")
    header = F.col("env.source_metadata.event_envelope")
    # Hash what the sender said, not the file: a redelivery differs only in delivery count and write time,
    # so it must hash the same, while a changed business value must not.
    content = F.sha2(F.concat_ws("\u0001", F.get_json_object("raw", "$.source_metadata.event_envelope"),
                                 F.get_json_object("raw", "$.data")), 256)
    return (raw
            .withColumn("env", env)
            .withColumn("event_id", bus["message_id"])
            .withColumn("event_ts", F.to_timestamp(header["time"]))
            .withColumn("reason",
                        F.when(F.col("env._corrupt").isNotNull() | F.col("env").isNull(), F.lit("MALFORMED_JSON"))
                         .when(F.col("event_id").isNull(), F.lit("MISSING_EVENT_ID"))
                         .when(header["type"].isNull() | F.col("event_ts").isNull()
                               | bus["sequence_number"].isNull(), F.lit("MISSING_ENVELOPE_FIELD")))
            .withColumn("topic", F.lit(topic))
            .withColumn("payload_sha256",
                        F.when(F.get_json_object("raw", "$.data").isNotNull(), content).otherwise(F.sha2("raw", 256)))
            .withColumn("bronze_run_id", F.lit(run_id)))


def _bronze_rows(valid: DataFrame) -> DataFrame:
    bus = F.col("env.source_metadata.service_bus")
    header = F.col("env.source_metadata.event_envelope")
    return valid.select(
        "event_id", "topic",
        header["type"].alias("event_type"), "event_ts",
        bus["sequence_number"].alias("sequence_number"),
        header["source"].alias("source_system"),
        header["onlineMarketable"].alias("message_online_marketable"),
        F.to_timestamp(bus["enqueued_time_utc"]).alias("broker_enqueued_at"),
        bus["delivery_count"].alias("delivery_count"),
        F.to_timestamp(F.col("env.ingestion_metadata.ingested_at_utc")).alias("function_ingested_at"),
        F.col("raw").alias("payload"), "payload_sha256", "source_file_path", "blob_last_modified",
        F.current_timestamp().alias("bronze_ingested_at"), "bronze_run_id")


def _quarantine_rows(bad: DataFrame) -> DataFrame:
    return bad.select("topic", "reason", F.col("raw").alias("raw_content"), "payload_sha256",
                      "source_file_path", "blob_last_modified",
                      F.current_timestamp().alias("quarantined_at"), "bronze_run_id")


# ----------------------------------------------------------------------------------- one topic

def load_topic(spark: SparkSession, lake: Lake, topic: str, files: list[LandedFile], run_id: str) -> dict[str, int]:
    from delta.tables import DeltaTable

    bronze, quarantine = bronze_table(topic), quarantine_table(topic)
    classified = classify(read_raw(spark, files), topic, run_id).cache()
    try:
        good = classified.where(F.col("reason").isNull())

        # 1) the same event_id twice in this batch: identical payload = duplicate delivery, different = conflict
        first = Window.partitionBy("event_id").orderBy("source_file_path")
        ranked = good.withColumn("_rn", F.row_number().over(first))
        unique = ranked.where("_rn = 1")
        extra = ranked.where("_rn > 1")
        winner_sha = unique.select(F.col("event_id").alias("_wid"), F.col("payload_sha256").alias("_wsha"))
        in_batch_conflict = (extra.join(winner_sha, extra["event_id"] == winner_sha["_wid"])
                                  .where(F.col("payload_sha256") != F.col("_wsha"))
                                  .withColumn("reason", F.lit("EVENT_ID_CONFLICT")))
        n_dupes = extra.count()

        # 2) against what Bronze already holds
        if _exists(spark, lake, bronze):
            held = (spark.read.format("delta").load(_path(lake, bronze))
                    .select(F.col("event_id").alias("_hid"), F.col("payload_sha256").alias("_hsha")))
            joined = unique.join(held, unique["event_id"] == held["_hid"], "left")
            already = joined.where(F.col("_hid").isNotNull())
            db_conflict = already.where(F.col("payload_sha256") != F.col("_hsha")).withColumn(
                "reason", F.lit("EVENT_ID_CONFLICT"))
            fresh = joined.where(F.col("_hid").isNull())
            n_known = already.where(F.col("payload_sha256") == F.col("_hsha")).count()
        else:
            db_conflict = unique.limit(0).withColumn("reason", F.lit("EVENT_ID_CONFLICT"))
            fresh, n_known = unique, 0

        to_quarantine = (classified.where(F.col("reason").isNotNull())
                         .unionByName(in_batch_conflict.select(*classified.columns))
                         .unionByName(db_conflict.select(*classified.columns)))
        to_insert = _bronze_rows(fresh).cache()
        n_insert = to_insert.count()

        if not _exists(spark, lake, bronze):
            to_insert.limit(0).write.format("delta").save(_path(lake, bronze))
        # insert-if-absent: safe to re-run, safe if two runs overlap
        (DeltaTable.forPath(spark, _path(lake, bronze)).alias("t")
         .merge(to_insert.alias("s"), "t.event_id = s.event_id")
         .whenNotMatchedInsertAll().execute())
        to_insert.unpersist()

        q = _quarantine_rows(to_quarantine).cache()
        n_quarantined = q.count()
        if n_quarantined:
            if not _exists(spark, lake, quarantine):
                q.limit(0).write.format("delta").save(_path(lake, quarantine))
            (DeltaTable.forPath(spark, _path(lake, quarantine)).alias("t")
             .merge(q.alias("s"), "t.source_file_path = s.source_file_path AND t.payload_sha256 = s.payload_sha256")
             .whenNotMatchedInsertAll().execute())
        q.unpersist()
        return {"files": len(files), "inserted": n_insert, "duplicates": n_dupes + n_known,
                "quarantined": n_quarantined}
    finally:
        classified.unpersist()


# ----------------------------------------------------------------------------------- run

def run(spark: SparkSession, landing: Path, lake: Lake, topics: tuple[str, ...] = TOPICS,
        skew_us: int = DEFAULT_SKEW_US, clock: Callable[[], int] = now_us,
        discover: Callable[[str, int | None, int], list[LandedFile]] | None = None) -> dict[str, dict[str, int]]:
    """Load the given topics. `discover(topic, cursor_us, skew_us)` finds the new files; the default reads a local folder."""
    discover = discover or (lambda topic, cursor, skew: discover_new(landing / topic, cursor, skew))
    summary: dict[str, dict[str, int]] = {}
    run_id = uuid.uuid4().hex[:12]
    for topic in topics:
        started = clock()                           # taken BEFORE listing: a file landing mid-run is seen next time
        files = discover(topic, read_cursor(spark, lake, topic), skew_us)
        if files:
            summary[topic] = load_topic(spark, lake, topic, files, run_id)
        else:
            summary[topic] = {"files": 0, "inserted": 0, "duplicates": 0, "quarantined": 0}
        write_cursor(spark, lake, topic, started)   # only after the topic was written successfully
    return summary


def main() -> None:
    from eventflow.common.spark import get_spark

    ap = argparse.ArgumentParser(description="Load new raw event files into the Bronze Delta tables.")
    ap.add_argument("--landing", type=Path, required=True)
    ap.add_argument("--lake", type=Path, required=True)
    args = ap.parse_args()
    spark = get_spark("eventflow-bronze")
    spark.sparkContext.setLogLevel("ERROR")
    result: dict[str, Any] = run(spark, args.landing, args.lake)
    for topic, s in result.items():
        print(f"{topic:10s} files={s['files']:3d} inserted={s['inserted']:3d} duplicates={s['duplicates']:2d} "
              f"quarantined={s['quarantined']:2d}")


if __name__ == "__main__":
    main()
