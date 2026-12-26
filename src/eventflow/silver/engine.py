"""Silver: typed, event-grained tables built from Bronze, driven by `spec.SPECS`.

What makes this layer more than a parser:

* **Commit-aware incremental reads.** Silver does not ask "which rows are newer than a timestamp?" (late files and clock
  skew make that unreliable). It remembers the last *Bronze table version* it processed and reads exactly the inserts
  committed after it, through Delta's Change Data Feed, pinned to a version so one run sees one consistent snapshot.
* **A presence signal.** Every row carries `changed_columns`: the configured columns whose source key was present in
  the event, **including an explicit null**. Generic Gold needs it to tell "field omitted" from "field cleared".
* **Canonical keys at parse time** (see `spec.pad2`), so one business entity never becomes two rows downstream.
* **Rejects, not exceptions.** An event that is valid for Bronze but unusable for the business (no key) is kept in
  `silver_rejects` with a reason; one bad event never fails the batch.
* **Idempotent writes.** Every table is written with insert-if-absent MERGE, so a retry or a replay adds nothing.
"""

from __future__ import annotations

import argparse
import uuid
from pathlib import Path
from typing import Any

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from eventflow import TOPICS
from eventflow.common import delta
from eventflow.silver.spec import SPECS, Child, Col, TopicSpec

BRONZE = "bronze_events"
CONTROL, REJECTS = "silver_control", "silver_rejects"
LINEAGE = ["event_id", "event_type", "event_ts", "sequence_number", "message_online_marketable",
           "source_file_path", "bronze_run_id"]


# ----------------------------------------------------------------------------------- expressions

def _value(col: Col, m: Column) -> Column:
    v = m[col.key]
    if col.path:
        v = F.get_json_object(v, col.path)
    if col.dtype != "string":
        v = v.cast(col.dtype)
    return col.transform(v) if col.transform else v


def _changed(cols: tuple[Col, ...], m: Column) -> Column:
    """Names of the columns whose key exists in the map, even with a null value (`"buildingGroup": null`)."""
    keys = F.map_keys(m)
    return F.array_compact(F.array(*[F.when(F.array_contains(keys, c.key), F.lit(c.name)) for c in cols]))


def _rejection(spec: TopicSpec) -> Column:
    key = F.col("_m")[spec.business_key_field]
    return (F.when(F.col("_m").isNull(), F.lit("DATA_NOT_AN_OBJECT"))
             .when(key.isNull() | (F.trim(key) == ""), F.lit("MISSING_BUSINESS_KEY")))


# ----------------------------------------------------------------------------------- one topic

def _header(base: DataFrame, spec: TopicSpec, run_id: str) -> DataFrame:
    m = F.col("_m")
    return base.select(
        *LINEAGE,
        m[spec.business_key_field].alias(spec.business_key_col),
        *[_value(c, m).alias(c.name) for c in spec.header],
        _changed(spec.header, m).alias("changed_columns"),
        F.current_timestamp().alias("silver_loaded_at"), F.lit(run_id).alias("silver_run_id"))


def _child(base: DataFrame, spec: TopicSpec, child: Child, run_id: str) -> DataFrame:
    arr = F.from_json(F.get_json_object("payload", f"$.data.{child.array_key}"), "array<map<string,string>>")
    rows = base.select(*LINEAGE, F.col("_m")[spec.business_key_field].alias(spec.business_key_col),
                       F.explode(arr).alias("_e"))
    e = F.col("_e")
    return rows.select(
        *LINEAGE, spec.business_key_col,
        *[_value(c, e).alias(c.name) for c in child.cols],
        _changed(child.cols, e).alias("changed_columns"),
        F.current_timestamp().alias("silver_loaded_at"), F.lit(run_id).alias("silver_run_id"))


def process_topic(spark: SparkSession, lake: Path, spec: TopicSpec, bronze: DataFrame, run_id: str) -> dict[str, int]:
    base = (bronze.select(*LINEAGE, "payload",
                          F.from_json(F.get_json_object("payload", "$.data"), "map<string,string>").alias("_m"))
                  .withColumn("_reason", _rejection(spec)).cache())
    try:
        stats = {"bronze_rows": base.count()}
        good = base.where(F.col("_reason").isNull())

        rejects = (base.where(F.col("_reason").isNotNull())
                       .select("event_id", F.lit(spec.topic).alias("topic"), F.col("_reason").alias("reason"),
                               "payload", "source_file_path", F.current_timestamp().alias("rejected_at"),
                               F.lit(run_id).alias("silver_run_id")))
        stats["rejects"] = rejects.count()
        if stats["rejects"]:
            delta.insert_if_absent(spark, lake, REJECTS, rejects, ["event_id", "reason"])

        header = _header(good, spec, run_id)
        stats[spec.table] = header.count()
        delta.insert_if_absent(spark, lake, spec.table, header, ["event_id"])

        for child in spec.children:
            rows = _child(good, spec, child, run_id)
            stats[child.table] = rows.count()
            delta.insert_if_absent(spark, lake, child.table, rows, ["event_id", *child.key_cols])
        return stats
    finally:
        base.unpersist()


# ----------------------------------------------------------------------------------- incremental read

def read_bronze(spark: SparkSession, lake: Path, checkpoint: int | None, latest: int) -> DataFrame:
    """First run: the table as of `latest`. Later runs: only the inserts committed in (checkpoint, latest]."""
    path = delta.table_path(lake, BRONZE)
    if checkpoint is None:
        return spark.read.format("delta").option("versionAsOf", latest).load(path)
    return (spark.read.format("delta").option("readChangeFeed", "true")
            .option("startingVersion", checkpoint + 1).option("endingVersion", latest)
            .load(path).where("_change_type = 'insert'"))


def run(spark: SparkSession, lake: Path, topics: tuple[str, ...] = TOPICS) -> dict[str, dict[str, Any]]:
    if not delta.exists(spark, lake, BRONZE):
        return {}
    latest = delta.latest_version(spark, lake, BRONZE)       # pinned: this run sees one consistent Bronze snapshot
    run_id = uuid.uuid4().hex[:12]
    summary: dict[str, dict[str, Any]] = {}
    for topic in topics:
        key = f"silver_{topic}"
        checkpoint = delta.read_checkpoint(spark, lake, CONTROL, key)
        if checkpoint is not None and checkpoint >= latest:
            summary[topic] = {"bronze_rows": 0, "skipped": True}
            continue
        source = read_bronze(spark, lake, checkpoint, latest).where(F.col("topic") == topic)
        summary[topic] = process_topic(spark, lake, SPECS[topic], source, run_id)
        delta.write_checkpoint(spark, lake, CONTROL, key, latest)     # only after the topic was written
    return summary


def main() -> None:
    from eventflow.common.spark import get_spark

    ap = argparse.ArgumentParser(description="Build the Silver tables from Bronze (incremental, via Change Data Feed).")
    ap.add_argument("--lake", type=Path, required=True)
    args = ap.parse_args()
    spark = get_spark("eventflow-silver")
    spark.sparkContext.setLogLevel("ERROR")
    for topic, stats in run(spark, args.lake).items():
        print(f"{topic:10s} " + " ".join(f"{k}={v}" for k, v in stats.items()))


if __name__ == "__main__":
    main()
