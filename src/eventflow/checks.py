"""Invariant checks: cheap questions whose answers must always be true, whatever happened in the last run.

They are the pipeline's smoke alarm. Each one is one small Spark query, and none depends on how the data got there, so they
catch bugs, partial writes and manual edits alike. A check that does not apply yet (a layer has not run) is reported as
*skipped*, not failed.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from eventflow import TOPICS
from eventflow.assembly import engine as assembly
from eventflow.common import delta
from eventflow.common.storage import Lake, bronze_table
from eventflow.gold import engine as gold
from eventflow.product import engine as product
from eventflow.silver import engine as silver
from eventflow.silver.spec import SPECS


@dataclass(frozen=True)
class Check:
    name: str
    status: str          # "pass", "fail" or "skip"
    detail: str = ""


def _distinct_equals_total(spark: SparkSession, lake: Lake, table: str, keys: list[str]) -> Check:
    df = delta.read(spark, lake, table)
    total, distinct = df.count(), df.select(*keys).distinct().count()
    return Check(f"one_row_per_key:{table}", "pass" if total == distinct else "fail", f"{total} rows, {distinct} distinct keys")


def run_checks(spark: SparkSession, lake: Lake, topics: tuple[str, ...] = TOPICS) -> list[Check]:
    out: list[Check] = []

    for topic in topics:                                                              # Bronze: one row per broker message
        if delta.exists(spark, lake, bronze_table(topic)):
            out.append(_distinct_equals_total(spark, lake, bronze_table(topic), ["event_id"]))

    for topic in topics:                                                              # Silver accounts for every Bronze row
        spec, source = SPECS[topic], bronze_table(topic)
        name = f"silver_accounts_for_bronze:{topic}"
        if not (delta.exists(spark, lake, source) and delta.exists(spark, lake, spec.table)):
            out.append(Check(name, "skip", "a layer has not run yet"))
            continue
        if delta.read_checkpoint(spark, lake, silver.CONTROL, f"silver_{topic}") != delta.latest_version(spark, lake, source):
            out.append(Check(name, "skip", "Silver is behind Bronze"))
            continue
        bronze_rows = delta.read(spark, lake, source).count()
        silver_rows = delta.read(spark, lake, spec.table).count()
        rejects = (delta.read(spark, lake, silver.REJECTS).where(F.col("topic") == topic).count()
                   if delta.exists(spark, lake, silver.REJECTS) else 0)
        out.append(Check(name, "pass" if bronze_rows == silver_rows + rejects else "fail",
                         f"bronze {bronze_rows} = silver {silver_rows} + rejects {rejects}"))

    for topic in topics:                                                              # Gold: one current row per key
        for entity in gold.entities(topic):
            if delta.exists(spark, lake, entity.target):
                out.append(_distinct_equals_total(spark, lake, entity.target, list(entity.keys)))

    if delta.exists(spark, lake, assembly.ASSEMBLED):                                 # Assembly
        assembled = delta.read(spark, lake, assembly.ASSEMBLED)
        out.append(_distinct_equals_total(spark, lake, assembly.ASSEMBLED, ["material_number"]))
        if delta.exists(spark, lake, "gold_materials"):
            n_gold = delta.read(spark, lake, "gold_materials").count()
            n = assembled.count()
            out.append(Check("assembled_matches_gold", "pass" if n == n_gold else "fail", f"assembled {n}, gold {n_gold}"))
        if delta.exists(spark, lake, assembly.UNRESOLVED):
            open_links = delta.read(spark, lake, assembly.UNRESOLVED).where("resolved_at IS NULL").count()
            expected = assembly.unresolved_now(assembled).count()
            out.append(Check("ledger_matches_assembled", "pass" if open_links == expected else "fail",
                             f"ledger {open_links}, recomputed {expected}"))

    if delta.exists(spark, lake, product.FEED_STATE) and delta.exists(spark, lake, assembly.ASSEMBLED):   # the feed
        owed = sum(n for s, n in product.reconcile(spark, lake).items() if s in product.SENDABLE)
        failed = (delta.read(spark, lake, product.FEED_PENDING).where("resolved_at IS NULL AND reasons LIKE '%UPLOAD_FAILED%'").count()
                  if delta.exists(spark, lake, product.FEED_PENDING) else 0)
        out.append(Check("feed_in_sync", "pass" if owed == failed else "fail",
                         f"{owed} materials owed a message, {failed} of them known failed deliveries"))
    return out


def summarise(checks: list[Check]) -> dict[str, object]:
    return {"passed": sum(c.status == "pass" for c in checks), "skipped": sum(c.status == "skip" for c in checks),
            "failed": [f"{c.name}: {c.detail}" for c in checks if c.status == "fail"]}
