"""Generic Gold: the complete current state per business key, as a deterministic fold of Silver history.

The question this layer answers is *"what do we know about this entity right now?"* The events are sparse deltas, so the
answer is never "the latest row". It is, per attribute, **the value of the latest event that actually carried it**.

Design (see ADR-0005):

* **Fold, don't patch.** For every key touched by new Silver rows, Gold re-reads that key's *whole* Silver history and
  recomputes the current row. The result depends only on the history, never on arrival order or batch boundaries, so
  late events, several events in one batch, replays and re-runs all give the same answer.
* **Presence-aware forward-fill.** A window over the key's events, in broker order, carries each attribute forward from
  the last event whose `changed_columns` contains it. Values are boxed in a struct so an explicit `null` is a value
  to carry forward, not a gap to skip.
* **Commit-aware trigger.** Which keys are touched is decided by reading only the Silver inserts committed since the
  last run (Change Data Feed), exactly like Silver reads Bronze.
* **Idempotent write.** The recomputed row replaces the Gold row by key (`MERGE`).
"""

from __future__ import annotations

import argparse
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from eventflow import TOPICS
from eventflow.common import delta
from eventflow.silver.spec import SPECS

CONTROL = "gold_control"
# broker order first: it is the order the source emitted the events; event time and id make ties deterministic
ORDER = ("sequence_number", "event_ts", "event_id")
LATEST_LINEAGE = ("event_id", "event_type", "event_ts", "sequence_number", "message_online_marketable")


@dataclass(frozen=True)
class Entity:
    source: str                 # Silver table
    target: str                 # Gold table
    keys: tuple[str, ...]
    attrs: tuple[str, ...]


def entities(topic: str) -> list[Entity]:
    spec = SPECS[topic]
    header = Entity(spec.table, spec.table.replace("silver_", "gold_", 1), (spec.business_key_col,),
                    tuple(c.name for c in spec.header))
    children = [
        Entity(ch.table, ch.table.replace("silver_", "gold_", 1), (spec.business_key_col, *ch.key_cols),
               tuple(c.name for c in ch.cols if c.name not in ch.key_cols))
        for ch in spec.children
    ]
    return [header, *children]


def _present(attr: str) -> Column:
    """Did this event carry the attribute? Rows written before `changed_columns` existed fall back to non-null."""
    return F.when(F.col("changed_columns").isNull(), F.col(attr).isNotNull()).otherwise(
        F.array_contains("changed_columns", attr))


def fold(history: DataFrame, keys: tuple[str, ...], attrs: tuple[str, ...]) -> DataFrame:
    """One row per key: each attribute = value of the latest event that carried it (an explicit null counts)."""
    ordered = Window.partitionBy(*keys).orderBy(*[F.col(c).asc() for c in ORDER])
    so_far = ordered.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    newest_first = Window.partitionBy(*keys).orderBy(*[F.col(c).desc() for c in ORDER])
    whole = Window.partitionBy(*keys)

    carried = [
        # the struct is NULL when the attribute was absent (skipped by ignorenulls) and non-NULL, holding a null,
        # when it was sent as null (kept, so it clears the old value)
        F.last(F.when(_present(a), F.struct(F.col(a).alias("v"))), ignorenulls=True).over(so_far).getField("v").alias(a)
        for a in attrs
    ]
    folded = history.select(
        *keys, *LATEST_LINEAGE, *carried,
        F.count(F.lit(1)).over(whole).alias("event_count"),
        F.min("event_ts").over(whole).alias("first_event_ts"),
        F.row_number().over(newest_first).alias("_rn"))
    return folded.where("_rn = 1").drop("_rn")


def naive_latest_wins(history: DataFrame, keys: tuple[str, ...], attrs: tuple[str, ...]) -> DataFrame:
    """The tempting alternative, kept so the failure is demonstrable: one row per key, the newest event verbatim."""
    newest_first = Window.partitionBy(*keys).orderBy(*[F.col(c).desc() for c in ORDER])
    return (history.select(*keys, *attrs, F.row_number().over(newest_first).alias("_rn"))
                   .where("_rn = 1").drop("_rn"))


# ----------------------------------------------------------------------------------- one entity

def process(spark: SparkSession, lake: Path, entity: Entity, increment: DataFrame, version: int,
            run_id: str) -> dict[str, int]:
    touched = increment.select(*entity.keys).distinct().cache()
    try:
        n_keys = touched.count()
        if n_keys == 0:
            return {"silver_rows": 0, "keys": 0}
        history = delta.read_at(spark, lake, entity.source, version).join(F.broadcast(touched), list(entity.keys))
        current = (fold(history, entity.keys, entity.attrs)
                   .withColumn("gold_loaded_at", F.current_timestamp())
                   .withColumn("gold_run_id", F.lit(run_id)))
        _upsert(spark, lake, entity, current)
        return {"silver_rows": increment.count(), "keys": n_keys}
    finally:
        touched.unpersist()


def _upsert(spark: SparkSession, lake: Path, entity: Entity, current: DataFrame) -> None:
    from delta.tables import DeltaTable

    current = current.cache()
    current.count()
    if not delta.exists(spark, lake, entity.target):
        current.limit(0).write.format("delta").save(delta.table_path(lake, entity.target))
    cond = " AND ".join(f"t.`{k}` <=> s.`{k}`" for k in entity.keys)
    (DeltaTable.forPath(spark, delta.table_path(lake, entity.target)).alias("t")
     .merge(current.alias("s"), cond)
     .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
    current.unpersist()


# ----------------------------------------------------------------------------------- run

def run(spark: SparkSession, lake: Path, topics: tuple[str, ...] = TOPICS) -> dict[str, dict[str, Any]]:
    run_id = uuid.uuid4().hex[:12]
    summary: dict[str, dict[str, Any]] = {}
    for topic in topics:
        for entity in entities(topic):
            if not delta.exists(spark, lake, entity.source):
                continue
            latest = delta.latest_version(spark, lake, entity.source)     # pinned for this entity
            key = f"gold_{entity.target}"
            checkpoint = delta.read_checkpoint(spark, lake, CONTROL, key)
            if checkpoint is not None and checkpoint >= latest:
                summary[entity.target] = {"silver_rows": 0, "skipped": True}
                continue
            increment = delta.read_increment(spark, lake, entity.source, checkpoint, latest)
            summary[entity.target] = process(spark, lake, entity, increment, latest, run_id)
            delta.write_checkpoint(spark, lake, CONTROL, key, latest)      # only after the upsert succeeded
    return summary


def main() -> None:
    from eventflow.common.spark import get_spark

    ap = argparse.ArgumentParser(description="Fold Silver history into Generic Gold current state.")
    ap.add_argument("--lake", type=Path, required=True)
    args = ap.parse_args()
    spark = get_spark("eventflow-gold")
    spark.sparkContext.setLogLevel("ERROR")
    for target, stats in run(spark, args.lake).items():
        print(f"{target:32s} " + " ".join(f"{k}={v}" for k, v in stats.items()))


if __name__ == "__main__":
    main()
