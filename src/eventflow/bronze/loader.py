"""Bronze: an append-only, idempotent log of raw events.

* One row per (topic, event_id); the raw payload is kept verbatim.
* Re-reading a file (cursor skew, a re-run, a broker redelivery) never creates a second row.
* Anything that cannot be trusted goes to `bronze_quarantine` with a reason; nothing is dropped silently.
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

BRONZE, QUARANTINE, CONTROL = "bronze_events", "bronze_quarantine", "bronze_control"
ENVELOPE_SCHEMA = ("id STRING, type STRING, time STRING, sequence LONG, source STRING, "
                   "onlineMarketable BOOLEAN, _corrupt STRING")


def _path(lake: Path, table: str) -> str:
    return str((lake / table).resolve())


def _exists(spark: SparkSession, lake: Path, table: str) -> bool:
    from delta.tables import DeltaTable

    return DeltaTable.isDeltaTable(spark, _path(lake, table))


# ----------------------------------------------------------------------------------- cursor

def read_cursor(spark: SparkSession, lake: Path, topic: str) -> int | None:
    if not _exists(spark, lake, CONTROL):
        return None
    rows = (spark.read.format("delta").load(_path(lake, CONTROL))
            .where(F.col("topic") == topic).select("last_scan_started_us").collect())
    return rows[0][0] if rows else None


def write_cursor(spark: SparkSession, lake: Path, topic: str, started_us: int) -> None:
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
    return (raw
            .withColumn("env", env)
            .withColumn("event_ts", F.to_timestamp(F.col("env.time")))
            .withColumn("reason",
                        F.when(F.col("env._corrupt").isNotNull() | F.col("env").isNull(), F.lit("MALFORMED_JSON"))
                         .when(F.col("env.id").isNull(), F.lit("MISSING_EVENT_ID"))
                         .when(F.col("env.type").isNull() | F.col("event_ts").isNull()
                               | F.col("env.sequence").isNull(), F.lit("MISSING_ENVELOPE_FIELD")))
            .withColumn("topic", F.lit(topic))
            .withColumn("payload_sha256", F.sha2("raw", 256))
            .withColumn("bronze_run_id", F.lit(run_id)))


def _bronze_rows(valid: DataFrame) -> DataFrame:
    return valid.select(
        F.col("env.id").alias("event_id"), "topic",
        F.col("env.type").alias("event_type"), "event_ts",
        F.col("env.sequence").alias("sequence_number"),
        F.col("env.source").alias("source_system"),
        F.col("env.onlineMarketable").alias("message_online_marketable"),
        F.col("raw").alias("payload"), "payload_sha256", "source_file_path", "blob_last_modified",
        F.current_timestamp().alias("bronze_ingested_at"), "bronze_run_id")


def _quarantine_rows(bad: DataFrame) -> DataFrame:
    return bad.select("topic", "reason", F.col("raw").alias("raw_content"), "payload_sha256",
                      "source_file_path", "blob_last_modified",
                      F.current_timestamp().alias("quarantined_at"), "bronze_run_id")


# ----------------------------------------------------------------------------------- one topic

def load_topic(spark: SparkSession, lake: Path, topic: str, files: list[LandedFile], run_id: str) -> dict[str, int]:
    from delta.tables import DeltaTable

    classified = classify(read_raw(spark, files), topic, run_id).cache()
    try:
        good = classified.where(F.col("reason").isNull())

        # 1) the same event_id twice in this batch: identical payload = duplicate delivery, different = conflict
        first = Window.partitionBy("env.id").orderBy("source_file_path")
        ranked = good.withColumn("_rn", F.row_number().over(first))
        unique = ranked.where("_rn = 1")
        extra = ranked.where("_rn > 1")
        winner_sha = unique.select(F.col("env.id").alias("_wid"), F.col("payload_sha256").alias("_wsha"))
        in_batch_conflict = (extra.join(winner_sha, extra["env.id"] == winner_sha["_wid"])
                                  .where(F.col("payload_sha256") != F.col("_wsha"))
                                  .withColumn("reason", F.lit("EVENT_ID_CONFLICT")))
        n_dupes = extra.count()

        # 2) against what Bronze already holds
        if _exists(spark, lake, BRONZE):
            held = (spark.read.format("delta").load(_path(lake, BRONZE)).where(F.col("topic") == topic)
                    .select(F.col("event_id").alias("_hid"), F.col("payload_sha256").alias("_hsha")))
            joined = unique.join(held, unique["env.id"] == held["_hid"], "left")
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

        if not _exists(spark, lake, BRONZE):
            to_insert.limit(0).write.format("delta").save(_path(lake, BRONZE))
        # insert-if-absent: safe to re-run, safe if two runs overlap
        (DeltaTable.forPath(spark, _path(lake, BRONZE)).alias("t")
         .merge(to_insert.alias("s"), "t.topic = s.topic AND t.event_id = s.event_id")
         .whenNotMatchedInsertAll().execute())
        to_insert.unpersist()

        q = _quarantine_rows(to_quarantine).cache()
        n_quarantined = q.count()
        if n_quarantined:
            if not _exists(spark, lake, QUARANTINE):
                q.limit(0).write.format("delta").save(_path(lake, QUARANTINE))
            (DeltaTable.forPath(spark, _path(lake, QUARANTINE)).alias("t")
             .merge(q.alias("s"), "t.source_file_path = s.source_file_path AND t.payload_sha256 = s.payload_sha256")
             .whenNotMatchedInsertAll().execute())
        q.unpersist()
        return {"files": len(files), "inserted": n_insert, "duplicates": n_dupes + n_known,
                "quarantined": n_quarantined}
    finally:
        classified.unpersist()


# ----------------------------------------------------------------------------------- run

def run(spark: SparkSession, landing: Path, lake: Path, topics: tuple[str, ...] = TOPICS,
        skew_us: int = DEFAULT_SKEW_US, clock: Callable[[], int] = now_us) -> dict[str, dict[str, int]]:
    summary: dict[str, dict[str, int]] = {}
    run_id = uuid.uuid4().hex[:12]
    for topic in topics:
        started = clock()                           # taken BEFORE listing: a file landing mid-run is seen next time
        files = discover_new(landing / topic, read_cursor(spark, lake, topic), skew_us)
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
