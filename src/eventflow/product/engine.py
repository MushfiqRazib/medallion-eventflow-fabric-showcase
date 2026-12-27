"""The data product: one consumer's rules, applied to the generic truth.

Generic Gold and assembly answer *"what do we know about this material?"* This layer answers a different question:
*"what does the Catalog Hub need to be told, given what it was told last time?"* It does four things:

1. **Gates.** Every material gets every reason it is not deliverable (`concat_ws` of the failing gates), not just the first.
2. **A payload in blocks** (core, names, product, hierarchy, channels, units), each with its own hash.
3. **Classification against the last-emitted state**: FULL, REACTIVATION, MOVE, UPDATE (only the changed blocks),
   DEACTIVATE, UNCHANGED or BLOCKED. The comparison is level-triggered: it needs no event cursor, so a failed delivery
   is simply recomputed on the next run.
4. **Delivery that reports failures.** Files are written from the executors with `mapPartitions`, which yields the
   failures; state advances only for what was delivered, and blocked or failed materials land in a pending ledger.

Everything up to the final string is native Spark (structs, maps, higher-order functions). The only Python on the
executors is the upload itself.
"""

from __future__ import annotations

import argparse
import functools
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark.sql import Column, DataFrame, Row, SparkSession
from pyspark.sql import functions as F

from eventflow.assembly.engine import ASSEMBLED
from eventflow.common import delta
from eventflow.common.storage import Lake
from eventflow.ingestion.handler import LocalFolderWriter, RawWriter

FEED_STATE, FEED_PENDING = "feed_state", "feed_pending"
BLOCKS = ("core", "names", "product", "hierarchy", "channels", "units")
SENDABLE = ("FULL", "REACTIVATION", "MOVE", "UPDATE", "DEACTIVATE")


@dataclass(frozen=True)
class FeedRules:
    """The consumer's rules, as data. Passing them in keeps the gate logic free of magic constants."""
    allowed_types: tuple[str, ...] = ("MAT",)
    valid_sales_orgs: tuple[str, ...] = ("1000", "2000")
    designated_channel: str = "00"       # only this channel decides whether a sales org is served online


# ----------------------------------------------------------------------------------- expressions

def _holds(condition: Column) -> Column:
    return F.coalesce(condition, F.lit(False))


def _lang_map(translations: str) -> Column:
    """array<struct<lang,value>> -> map<lang,value>, sorted, so the JSON (and its hash) never depends on row order."""
    return F.map_from_entries(F.transform(F.array_sort(F.col(translations)),
                                          lambda t: F.struct(t["lang"].alias("k"), t["value"].alias("v"))))


def designated_orgs(rules: FeedRules) -> Column:
    """Sales orgs served online: the designated channel is marketable and the org is in scope.

    Channel ids were normalised in Silver (`0` and `"00"` are one channel), so this compares one canonical form."""
    ok = F.filter("channels", lambda c: _holds((c["channel_id"] == rules.designated_channel)
                                                & (c["online_marketable"] == F.lit(True))
                                                & c["sales_org"].isin(list(rules.valid_sales_orgs))))
    return F.coalesce(F.array_sort(F.array_distinct(F.transform(ok, lambda c: c["sales_org"]))),
                      F.array().cast("array<string>"))


def gate_reasons(rules: FeedRules) -> Column:
    """Every failing gate, comma separated; the empty string means deliverable."""
    gates = {
        "TYPE_NOT_IN_SCOPE": ~_holds(F.col("material_type").isin(list(rules.allowed_types))),
        "NOT_ACTIVE": _holds(F.col("is_active") == F.lit(False)),
        "OFFLINE": _holds(F.col("message_online_marketable") == F.lit(False)),
        "NO_PRODUCT_KEY": F.col("product_key").isNull() | (F.trim(F.col("product_key")) == ""),
        "PRODUCT_NOT_RESOLVED": F.col("product_key").isNotNull() & F.col("product").isNull(),
        "NO_DESIGNATED_CHANNEL": F.size(F.col("_orgs")) == 0,
    }
    return F.concat_ws(",", *[F.when(_holds(cond), F.lit(code)) for code, cond in gates.items()])


def blocks(rules: FeedRules) -> dict[str, Column]:
    h = F.col("hierarchy")
    return {
        "core": F.struct(F.col("material_type").alias("materialType"), F.col("name"),
                         F.when(F.col("building_group_code").isNotNull() | F.col("building_group_type").isNotNull(),
                                F.struct(F.col("building_group_type").alias("type"),
                                         F.col("building_group_code").alias("code"))).alias("buildingGroup")),
        "names": _lang_map("material_name_translations"),
        "product": F.struct(F.col("product_key").alias("key"), _lang_map("product_name_translations").alias("names")),
        "hierarchy": F.when(h.isNotNull(), F.struct(
            h["type_id"].alias("typeId"), h["family_id"].alias("familyId"), h["group_id"].alias("groupId"),
            _lang_map("hierarchy_type_names").alias("typeNames"), _lang_map("hierarchy_family_names").alias("familyNames"),
            _lang_map("hierarchy_group_names").alias("groupNames"))),
        "channels": F.col("_orgs"),
        "units": F.transform(F.array_sort(F.col("uoms")), lambda u: F.struct(
            u["unit"].alias("unit"), u["uom_type"].alias("type"), u["weight_value"].alias("weight"),
            u["conversion_numerator"].alias("perUnit"))),
    }


def candidates(assembled: DataFrame, rules: FeedRules) -> DataFrame:
    """One row per material: gate reasons, the payload blocks and one hash per block."""
    df = assembled.withColumn("_orgs", designated_orgs(rules))
    df = df.withColumn("gate_reasons", gate_reasons(rules)).withColumn("deliverable", F.col("gate_reasons") == "")
    for name, expr in blocks(rules).items():
        df = df.withColumn(f"b_{name}", expr).withColumn(f"h_{name}", F.sha2(F.to_json(F.struct(F.col(f"b_{name}").alias("v"))), 256))
    return df


# ----------------------------------------------------------------------------------- classification

STATE_SCHEMA = ("material_number string, status string, product_key string, "
                + ", ".join(f"h_{b} string" for b in BLOCKS) + ", emitted_at timestamp")


def classify(cand: DataFrame, state: DataFrame) -> DataFrame:
    """Compare each candidate with what the consumer was told last time. Null-safe (`<=>`): a missing block equals a missing block."""
    s = state.select(F.col("material_number").alias("s_material"), F.col("status").alias("s_status"),
                     F.col("product_key").alias("s_product"), *[F.col(f"h_{b}").alias(f"s_h_{b}") for b in BLOCKS])
    j = cand.join(s, cand["material_number"] == s["s_material"], "left")
    changed = F.array_compact(F.array(*[F.when(~(F.col(f"h_{b}").eqNullSafe(F.col(f"s_h_{b}"))), F.lit(b)) for b in BLOCKS]))
    j = j.withColumn("changed_blocks", changed)
    d = F.col("deliverable")
    scenario = (F.when(d & F.col("s_status").isNull(), "FULL")
                 .when(d & (F.col("s_status") == "INACTIVE"), "REACTIVATION")
                 .when(d & ~F.col("product_key").eqNullSafe(F.col("s_product")), "MOVE")
                 .when(d & (F.size("changed_blocks") > 0), "UPDATE")
                 .when(d, "UNCHANGED")
                 .when(F.col("s_status") == "ACTIVE", "DEACTIVATE")
                 .otherwise("BLOCKED"))
    return j.withColumn("scenario", scenario)


def messages(classified: DataFrame, hour: datetime) -> DataFrame:
    """The JSON of each message that must be sent. A delta carries only the blocks that changed; a block that is
    present replaces the consumer's copy as a whole, so a cleared field is simply absent from its block."""
    def block(name: str) -> Column:
        full = F.col("scenario").isin("FULL", "REACTIVATION", "MOVE")
        send = full | ((F.col("scenario") == "UPDATE") & F.array_contains("changed_blocks", name))
        return F.when(send, F.col(f"b_{name}"))

    body = F.struct(F.col("scenario").alias("messageType"), F.col("material_number").alias("materialNumber"),
                    F.when(F.col("scenario") == "DEACTIVATE", F.lit(False)).alias("active"),
                    *[block(b).alias(b) for b in BLOCKS])
    stamp = hour.strftime("%Y%m%d%H")
    payload = F.to_json(body)                                   # null fields are dropped: absent block = unchanged
    name = F.concat(F.lit(f"feed/{hour:%Y/%m/%d/%H}/"), F.col("material_number"), F.lit(f"_{stamp}_"),
                    F.substring(F.sha2(payload, 256), 1, 8), F.lit(".json"))   # same content, same name: a retry overwrites
    return (classified.where(F.col("scenario").isin(*SENDABLE))
                      .select("material_number", "scenario", "product_key", *[f"h_{b}" for b in BLOCKS],
                              payload.alias("payload"), name.alias("file_name")))


# ----------------------------------------------------------------------------------- delivery

def upload(msgs: DataFrame, writer_factory: Callable[[], RawWriter], on_driver: bool = False) -> list[Row]:
    """Write every message and return `(material_number, error)` for each that failed.

    By default the writes run on the executors, one writer per partition. `on_driver=True` collects the (small, hourly)
    batch and writes from the driver, for storage clients that only exist there (e.g. `notebookutils` in a Fabric notebook)."""
    def part(rows: Iterable[Row]) -> Iterable[tuple[str, str]]:
        writer = writer_factory()
        for r in rows:
            try:
                writer.write(r["file_name"], r["payload"].encode(), {})
            except Exception as exc:  # noqa: BLE001 - report, never raise: one bad file must not fail the batch
                yield r["material_number"], str(exc)[:200]

    selected = msgs.select("material_number", "file_name", "payload")
    if on_driver:
        return list(part(selected.collect()))
    return selected.rdd.mapPartitions(part).collect()


def _state_rows(spark: SparkSession, delivered: DataFrame, now: datetime) -> DataFrame:
    status = F.when(F.col("scenario") == "DEACTIVATE", "INACTIVE").otherwise("ACTIVE")
    return delivered.select("material_number", status.alias("status"), "product_key", *[f"h_{b}" for b in BLOCKS],
                            F.lit(now).cast("timestamp").alias("emitted_at"))


def sync_pending(spark: SparkSession, lake: Lake, blocked: DataFrame, now: datetime) -> int:
    """Who is owed a message but cannot get one, and why. One MERGE opens, updates and closes rows."""
    from delta.tables import DeltaTable

    if not delta.exists(spark, lake, FEED_PENDING):
        spark.createDataFrame([], "material_number string, reasons string, first_seen_at timestamp, "
                                  "last_seen_at timestamp, resolved_at timestamp") \
             .write.format("delta").save(delta.table_path(lake, FEED_PENDING))
    ts = F.lit(now).cast("timestamp")
    src = blocked.select("material_number", "reasons")
    (DeltaTable.forPath(spark, delta.table_path(lake, FEED_PENDING)).alias("t")
     .merge(src.alias("s"), "t.material_number = s.material_number")
     .whenMatchedUpdate(set={"reasons": "s.reasons", "last_seen_at": ts, "resolved_at": "NULL"})
     .whenNotMatchedInsert(values={"material_number": "s.material_number", "reasons": "s.reasons",
                                   "first_seen_at": ts, "last_seen_at": ts, "resolved_at": "NULL"})
     .whenNotMatchedBySourceUpdate(condition="t.resolved_at IS NULL", set={"resolved_at": ts})
     .execute())
    return delta.read(spark, lake, FEED_PENDING).where("resolved_at IS NULL").count()


def classified_view(spark: SparkSession, lake: Lake, rules: FeedRules = FeedRules()) -> DataFrame:
    """Today's truth classified against the last-emitted state. Used by the run and by `reconcile`, so they cannot disagree."""
    state = (delta.read(spark, lake, FEED_STATE) if delta.exists(spark, lake, FEED_STATE)
             else spark.createDataFrame([], STATE_SCHEMA))
    return classify(candidates(delta.read(spark, lake, ASSEMBLED), rules), state)


def reconcile(spark: SparkSession, lake: Lake, rules: FeedRules = FeedRules()) -> dict[str, int]:
    """Who is owed a message right now? A dry run: counts per scenario, nothing is sent and no state changes.

    Level-triggered: the answer depends only on today's data and the last-emitted state, never on an event cursor."""
    return {r["scenario"]: r["n"] for r in classified_view(spark, lake, rules).groupBy("scenario").agg(F.count("*").alias("n")).collect()}


def run(spark: SparkSession, lake: Lake, writer_factory: Callable[[], RawWriter], now: datetime | None = None,
        rules: FeedRules = FeedRules(), on_driver: bool = False) -> dict[str, Any]:
    now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    hour = now.replace(minute=0, second=0, microsecond=0)
    classified = classified_view(spark, lake, rules).cache()
    try:
        counts = {r["scenario"]: r["n"] for r in classified.groupBy("scenario").agg(F.count("*").alias("n")).collect()}
        msgs = messages(classified, hour).cache()
        failures = upload(msgs, writer_factory, on_driver)
        failed_keys = [f[0] for f in failures]
        delivered = msgs.where(~F.col("material_number").isin(failed_keys)) if failed_keys else msgs
        if not delivered.isEmpty():
            delta.upsert(spark, lake, FEED_STATE, _state_rows(spark, delivered, now), ["material_number"])
        # owed but undeliverable: gated out, or delivery failed (state was not advanced, so the next run retries it)
        blocked = (classified.where(F.col("scenario") == "BLOCKED").select("material_number", F.col("gate_reasons").alias("reasons")))
        if failed_keys:
            blocked = blocked.unionByName(spark.createDataFrame([(k, "UPLOAD_FAILED") for k in failed_keys],
                                                                "material_number string, reasons string"))
        pending = sync_pending(spark, lake, blocked, now)
        msgs.unpersist()
        return {"scenarios": counts, "sent": sum(counts.get(s, 0) for s in SENDABLE) - len(failures),
                "failed": len(failures), "open_pending": pending}
    finally:
        classified.unpersist()


def main() -> None:
    from eventflow.common.spark import get_spark

    ap = argparse.ArgumentParser(description="Build the consumer feed from assembled materials (local folder as the 'blob').")
    ap.add_argument("--lake", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    args = ap.parse_args()
    spark = get_spark("eventflow-data-product")
    spark.sparkContext.setLogLevel("ERROR")
    print("data product " + " ".join(f"{k}={v}" for k, v in run(spark, args.lake, functools.partial(LocalFolderWriter, args.out)).items()))


if __name__ == "__main__":
    main()
