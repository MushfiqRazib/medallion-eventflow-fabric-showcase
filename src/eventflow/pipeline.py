"""The hourly chain as code: Bronze, then a due check, then Silver, Generic Gold and Assembly.

In Fabric the same chain is a main pipeline of Invoke-pipeline activities with a "refresh SQL analytics endpoint" step,
a Lookup of a due-flags view and an If Condition per layer (see `pipelines/`). Fabric orchestrates; this module is the
local equivalent with the same stages and the same parameters, so `make demo` can prove the chain end to end.

The due check is *state-based*: a layer is due when its own checkpoint is behind its source's actual inserts, or when an
upstream layer is due, plus a forced run and a daily unconditional pass. It never trusts "something ran upstream".
"""

from __future__ import annotations

import argparse
import functools
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession

from eventflow import TOPICS, checks
from eventflow.assembly import engine as assembly
from eventflow.bronze import loader as bronze
from eventflow.bronze.discovery import LandedFile, now_us
from eventflow.common import delta, locks
from eventflow.common.storage import Lake, bronze_table
from eventflow.gold import engine as generic_gold
from eventflow.ingestion.handler import LocalFolderWriter, RawWriter
from eventflow.product import engine as data_product
from eventflow.silver import engine as silver

STAGES = ("bronze", "silver", "generic_gold", "assembly", "data_product")
DUE_TABLE = "pipeline_due"
CHAIN_LOCK = "hourly_chain"


@dataclass(frozen=True)
class Params:
    """The pipeline parameters; names mirror the base parameters of the Fabric pipelines."""
    force_run: bool = False                 # run every layer whether or not it looks due
    daily_pass_hour_utc: int = 3            # one unconditional pass per day, a safety net for any gate bug
    shuffle_partitions: int = 16            # hourly batches are small: 200 near-empty partitions only cost time
    run_quick_checks: bool = False          # run the invariant checks after the chain (off by default: they cost minutes at scale)
    lock_lease_seconds: int = 5400          # a crashed run frees the lock by itself after this long
    topics: tuple[str, ...] = TOPICS
    rules: data_product.FeedRules = field(default_factory=data_product.FeedRules)


def due_flags(spark: SparkSession, lake: Lake, params: Params, now: datetime) -> dict[str, bool]:
    """Which layers have work? The local equivalent of the `Lookup_Due` view in Fabric."""
    silver_state = any(
        delta.has_new_rows(spark, lake, bronze_table(t), delta.read_checkpoint(spark, lake, silver.CONTROL, f"silver_{t}"))
        for t in params.topics)
    gold_state = any(
        delta.has_new_rows(spark, lake, e.source, delta.read_checkpoint(spark, lake, generic_gold.CONTROL, f"gold_{e.target}"))
        for t in params.topics for e in generic_gold.entities(t))
    assembly_state = not delta.exists(spark, lake, assembly.ASSEMBLED)
    # level-triggered: the feed is due whenever anyone is owed a message, whatever happened upstream (or failed) before
    feed_state = delta.exists(spark, lake, assembly.ASSEMBLED) and (
        not delta.exists(spark, lake, data_product.FEED_STATE)
        or any(n for s, n in data_product.reconcile(spark, lake, params.rules).items() if s in data_product.SENDABLE))
    everything = params.force_run or now.hour == params.daily_pass_hour_utc
    silver_due = everything or silver_state
    gold_due = everything or gold_state or silver_due          # upstream work implies downstream work
    assembly_due = everything or assembly_state or gold_due
    return {"silver": silver_due, "generic_gold": gold_due, "assembly": assembly_due,
            "data_product": everything or feed_state or assembly_due}


def evaluate_due(spark: SparkSession, lake: Lake, params: Params, now: datetime) -> dict[str, bool]:
    """Compute the flags and keep them in a one-row Delta table, so a Lookup on the SQL analytics endpoint can read them
    (after an endpoint refresh) and the decision stays auditable."""
    flags = due_flags(spark, lake, params, now)
    row = spark.createDataFrame([(flags["silver"], flags["generic_gold"], flags["assembly"], flags["data_product"],
                                  now.isoformat())],
                                "silver_due boolean, generic_gold_due boolean, assembly_due boolean, "
                                "data_product_due boolean, evaluated_at string")
    row.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(delta.table_path(lake, DUE_TABLE))
    return flags


def run_pipeline(spark: SparkSession, landing: Path, lake: Lake, params: Params = Params(),
                 clock: Callable[[], int] = now_us,
                 discover: Callable[[str, int | None, int], list[LandedFile]] | None = None,
                 writer_factory: Callable[[], RawWriter] | None = None) -> dict[str, Any]:
    """One hourly run. Without a `writer_factory` there is nowhere to deliver, so the data product stage is reported as such.

    The whole chain runs under a lease lock: if another run holds it, this one stands down (`status: LOCKED`)."""
    owner = uuid.uuid4().hex[:12]
    now = datetime.fromtimestamp(clock() / 1_000_000, tz=timezone.utc)
    if not locks.acquire(spark, lake, CHAIN_LOCK, owner, params.lock_lease_seconds, now):
        return {"status": "LOCKED"}
    try:
        return _run_locked(spark, landing, lake, params, clock, discover, writer_factory)
    finally:
        locks.release(spark, lake, CHAIN_LOCK, owner)       # owner-checked: never frees a successor's lock


def _run_locked(spark: SparkSession, landing: Path, lake: Lake, params: Params, clock: Callable[[], int],
                discover: Callable[[str, int | None, int], list[LandedFile]] | None,
                writer_factory: Callable[[], RawWriter] | None) -> dict[str, Any]:
    spark.conf.set("spark.sql.shuffle.partitions", str(params.shuffle_partitions))
    summary: dict[str, Any] = {"bronze": bronze.run(spark, landing, lake, params.topics, clock=clock, discover=discover)}
    # in Fabric: Refresh SQL analytics endpoint -> Lookup_Due. Here the flags are read from Delta directly.
    now = datetime.fromtimestamp(clock() / 1_000_000, tz=timezone.utc)
    due = evaluate_due(spark, lake, params, now)
    summary["due"] = due
    runners = {"silver": lambda: silver.run(spark, lake, params.topics),
               "generic_gold": lambda: generic_gold.run(spark, lake, params.topics),
               "assembly": lambda: assembly.run(spark, lake),
               "data_product": lambda: (data_product.run(spark, lake, writer_factory, now, params.rules)
                                        if writer_factory else "NO_OUTPUT")}
    for stage, runner in runners.items():
        summary[stage] = runner() if due[stage] else "NOT_DUE"
    if params.run_quick_checks:
        summary["checks"] = checks.summarise(checks.run_checks(spark, lake, params.topics))
    return summary


def describe(summary: dict[str, Any]) -> str:
    if summary.get("status") == "LOCKED":
        return "another run holds the chain lock: standing down"
    lines = []
    for topic, s in summary["bronze"].items():
        lines.append(f"bronze        {topic:10s} " + " ".join(f"{k}={v}" for k, v in s.items()))
    lines.append("due           " + " ".join(f"{k}={v}" for k, v in summary["due"].items()))
    for stage in STAGES[1:]:
        result = summary[stage]
        if result == "NOT_DUE":
            lines.append(f"{stage:13s} not due: skipped")
        elif result == "NO_OUTPUT":
            lines.append(f"{stage:13s} no output configured: skipped")
        elif stage in ("assembly", "data_product"):
            lines.append(f"{stage:13s} " + " ".join(f"{k}={v}" for k, v in result.items()))
        else:
            rows = sum(v.get("bronze_rows", v.get("silver_rows", 0)) for v in result.values())
            lines.append(f"{stage:13s} {len(result)} tables processed, {rows} source rows")
    if "checks" in summary:
        c = summary["checks"]
        lines.append(f"checks        passed={c['passed']} skipped={c['skipped']} failed={len(c['failed'])}")
        lines.extend(f"  FAILED {f}" for f in c["failed"])
    return "\n".join(lines)


def main() -> None:
    from eventflow.common.spark import get_spark

    ap = argparse.ArgumentParser(description="Run the hourly chain once: Bronze, due check, Silver, Generic Gold, Assembly.")
    ap.add_argument("--landing", type=Path, required=True)
    ap.add_argument("--lake", type=Path, required=True)
    ap.add_argument("--out", type=Path, help="where the consumer feed is written (omit to skip the data product)")
    ap.add_argument("--force-run", action="store_true")
    ap.add_argument("--daily-pass-hour-utc", type=int, default=Params.daily_pass_hour_utc)
    ap.add_argument("--shuffle-partitions", type=int, default=Params.shuffle_partitions)
    ap.add_argument("--quick-checks", action="store_true", help="run the invariant checks after the chain")
    args = ap.parse_args()
    spark = get_spark("eventflow-pipeline")
    spark.sparkContext.setLogLevel("ERROR")
    params = Params(args.force_run, args.daily_pass_hour_utc, args.shuffle_partitions, args.quick_checks)
    factory = functools.partial(LocalFolderWriter, args.out) if args.out else None
    print(describe(run_pipeline(spark, args.landing, args.lake, params, writer_factory=factory)))


if __name__ == "__main__":
    main()
