"""Assembly: one row per material with its product, hierarchy, children and translations woven in.

Four topics never arrive together, so the join is *eventually consistent by design*: it runs on business keys against
whatever Generic Gold holds right now, and anything that does not resolve yet is **recorded, not hidden** in
`gold_unresolved_links` and picked up automatically on a later run.

Spark points worth reading:

* the translation lookups are computed **once**, cached, and joined many times (see `build_lookups`);
* language handling is data-driven (versioned reference tables), with explicit translations beating broadcasts;
* the unresolved-link ledger is maintained with a single `MERGE ... WHEN NOT MATCHED BY SOURCE`.
"""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from eventflow.common import delta

ASSEMBLED, UNRESOLVED = "assembled_materials", "gold_unresolved_links"
LANGUAGE_MAPPING_VERSION = "2026_01"

# Material-level content is broadcast root -> dialect. Product and hierarchy names are not: the source only ever sends
# EN/DE for them, and broadcasting would invent values it never sent.
BROADCAST_TYPES = ("Material Name",)
NO_BROADCAST_LOCALES = ("eng_GLO", "deu_DEU")
HIERARCHY_LEVELS = (("Hierarchy Type", 1, "hierarchy_type_names"),
                    ("Hierarchy Family", 2, "hierarchy_family_names"),
                    ("Hierarchy Group", 3, "hierarchy_group_names"))
DROP = ["event_id", "event_type", "event_ts", "sequence_number", "message_online_marketable",
        "event_count", "first_event_ts", "gold_loaded_at", "gold_run_id"]


# ----------------------------------------------------------------------------------- language rules

def active(ref: DataFrame, version: str) -> DataFrame:
    return ref.where((F.col("mapping_version") == version) & F.col("is_active"))


def canonical_translations(desc: DataFrame, code_map: DataFrame) -> DataFrame:
    """(content_id, lang, value): one winner per (content, EPIM locale).

    The inner join drops a language that has no mapping, so an unknown code never leaks downstream as a raw string.
    Two SAP codes can map to one locale (EN and GB): the newest event wins, with `event_id` as a stable tie-break."""
    joined = desc.join(F.broadcast(code_map), desc["language"] == code_map["sap_code"], "inner")
    newest = Window.partitionBy("content_id", "epim_locale").orderBy(F.col("sequence_number").desc(),
                                                                       F.col("event_id").desc())
    return (joined.withColumn("_rn", F.row_number().over(newest)).where("_rn = 1")
                  .select("content_id", F.col("epim_locale").alias("lang"), F.col("description_value").alias("value")))


def with_broadcast(explicit: DataFrame, bmap: DataFrame) -> DataFrame:
    """Add root -> dialect copies. An explicit translation always beats a broadcast one (priority 0 vs 1)."""
    copies = (explicit.join(F.broadcast(bmap), explicit["lang"] == bmap["root_locale"])
                      .select("content_id", F.col("target_locale").alias("lang"), "value")
                      .withColumn("priority", F.lit(1)))
    both = explicit.withColumn("priority", F.lit(0)).unionByName(copies)
    best = Window.partitionBy("content_id", "lang").orderBy("priority")
    return both.withColumn("_rn", F.row_number().over(best)).where("_rn = 1").select("content_id", "lang", "value")


def translation_arrays(translations: DataFrame) -> DataFrame:
    """array<struct<lang,value>> per content id, sorted so the output is repeatable."""
    return (translations.groupBy("content_id")
                        .agg(F.sort_array(F.collect_list(F.struct("lang", "value"))).alias("translations")))


# ----------------------------------------------------------------------------------- lookups, read once

def build_lookups(spark: SparkSession, lake: Path, version: str = LANGUAGE_MAPPING_VERSION) -> DataFrame:
    """(content_type, content_value, translations) for every content id, cached.

    This used to be a function called once per join, each call re-reading the content tables and the reference
    tables (dozens of Delta scans). Building it once and caching it is the single biggest saving in this layer."""
    hdr = delta.read(spark, lake, "gold_content").select("content_id", "content_type", "content_value")
    explicit = canonical_translations(
        delta.read(spark, lake, "gold_content_descriptions"),
        active(delta.read(spark, lake, "ref_language_code_mapping"), version))
    bmap = active(delta.read(spark, lake, "ref_language_broadcast"), version)

    typed = explicit.join(hdr.select("content_id", "content_type"), "content_id")
    broadcast_part = with_broadcast(typed.where(F.col("content_type").isin(*BROADCAST_TYPES))
                                         .select("content_id", "lang", "value"), bmap)
    plain_part = (typed.where(~F.col("content_type").isin(*BROADCAST_TYPES))
                       .where(F.col("lang").isin(*NO_BROADCAST_LOCALES)).select("content_id", "lang", "value"))
    arrays = translation_arrays(broadcast_part.unionByName(plain_part))

    lookups = hdr.join(arrays, "content_id", "left").select("content_type", "content_value", "translations").cache()
    lookups.write.format("noop").mode("overwrite").save()          # materialise the cache with one pass
    return lookups


def weave(df: DataFrame, lookups: DataFrame, content_type: str, join_key: Any, out_col: str) -> DataFrame:
    # a fresh projection per call gives new column ids, so the same cached frame can be joined many times in one plan
    lk = (lookups.where(F.col("content_type") == content_type)
                 .select(F.col("content_value").alias("_jk"), F.col("translations").alias(out_col)))
    return df.join(lk, join_key == lk["_jk"], "left").drop("_jk")


# ----------------------------------------------------------------------------------- assembly

def _child_array(df: DataFrame, name: str, sort_keys: list[str]) -> DataFrame:
    cols = [c for c in df.columns if c not in DROP and c != "material_number"]
    ordered = sort_keys + [c for c in cols if c not in sort_keys]       # sort keys first: sort_array orders by them
    return df.groupBy("material_number").agg(F.sort_array(F.collect_list(F.struct(*ordered))).alias(name))


def _entity(df: DataFrame, key: str, name: str) -> DataFrame:
    cols = [c for c in df.columns if c not in DROP]
    return df.select(F.col(key).alias("_k"), F.struct(*cols).alias(name))


def assemble(spark: SparkSession, lake: Path, lookups: DataFrame) -> DataFrame:
    mat = delta.read(spark, lake, "gold_materials")
    mat = mat.join(_child_array(delta.read(spark, lake, "gold_materials_channels"), "channels",
                                ["sales_org", "channel_id"]), "material_number", "left")
    mat = mat.join(_child_array(delta.read(spark, lake, "gold_materials_uoms"), "uoms", ["uom_type", "unit"]),
                   "material_number", "left")

    product = _entity(delta.read(spark, lake, "gold_products"), "product_key", "product")
    mat = mat.join(product, mat["product_key"] == product["_k"], "left").drop("_k")
    mat = mat.withColumn("_hid", F.col("product.marketing_hierarchy_id"))
    hierarchy = _entity(delta.read(spark, lake, "gold_hierarchy"), "hierarchy_id", "hierarchy")
    mat = mat.join(hierarchy, mat["_hid"] == hierarchy["_k"], "left").drop("_k")

    mat = weave(mat, lookups, "Material Name", F.col("material_number"), "material_name_translations")
    mat = weave(mat, lookups, "Product Name", F.col("product_key"), "product_name_translations")
    segments = F.split(F.col("_hid"), "-")
    for content_type, depth, out in HIERARCHY_LEVELS:                       # content is keyed by hierarchy *prefix*
        mat = weave(mat, lookups, content_type, F.concat_ws("-", F.slice(segments, 1, depth)), out)
    return mat.drop("_hid").withColumn("assembled_at", F.current_timestamp())


# ----------------------------------------------------------------------------------- unresolved links

def unresolved_now(assembled: DataFrame) -> DataFrame:
    no_product = (assembled.where(F.col("product_key").isNotNull() & F.col("product").isNull())
                           .select("material_number", F.lit("product").alias("link_type"),
                                   F.col("product_key").alias("unresolved_key")))
    no_hierarchy = (assembled.where(F.col("product").isNotNull()
                                    & F.col("product.marketing_hierarchy_id").isNotNull()
                                    & F.col("hierarchy").isNull())
                             .select("material_number", F.lit("hierarchy").alias("link_type"),
                                     F.col("product.marketing_hierarchy_id").alias("unresolved_key")))
    return no_product.unionByName(no_hierarchy)


def sync_unresolved(spark: SparkSession, lake: Path, assembled: DataFrame) -> int:
    """One MERGE: (re)open what is unresolved now, close everything that is no longer in the set."""
    from delta.tables import DeltaTable

    now = unresolved_now(assembled)
    if not delta.exists(spark, lake, UNRESOLVED):
        spark.createDataFrame([], "material_number string, link_type string, unresolved_key string, "
                                  "first_seen_at timestamp, last_seen_at timestamp, resolved_at timestamp") \
             .write.format("delta").save(delta.table_path(lake, UNRESOLVED))
    (DeltaTable.forPath(spark, delta.table_path(lake, UNRESOLVED)).alias("t")
     .merge(now.alias("s"), "t.material_number = s.material_number AND t.link_type = s.link_type")
     .whenMatchedUpdate(set={"unresolved_key": "s.unresolved_key", "last_seen_at": "current_timestamp()",
                             "resolved_at": "NULL"})
     .whenNotMatchedInsert(values={"material_number": "s.material_number", "link_type": "s.link_type",
                                   "unresolved_key": "s.unresolved_key", "first_seen_at": "current_timestamp()",
                                   "last_seen_at": "current_timestamp()", "resolved_at": "NULL"})
     .whenNotMatchedBySourceUpdate(condition="t.resolved_at IS NULL", set={"resolved_at": "current_timestamp()"})
     .execute())
    return delta.read(spark, lake, UNRESOLVED).where("resolved_at IS NULL").count()


def run(spark: SparkSession, lake: Path, version: str = LANGUAGE_MAPPING_VERSION) -> dict[str, int]:
    """Rebuild the assembled table in one evaluation and one write, then sync the unresolved-link ledger."""
    lookups = build_lookups(spark, lake, version)
    try:
        (assemble(spark, lake, lookups).write.format("delta").mode("overwrite")
            .option("overwriteSchema", "true").save(delta.table_path(lake, ASSEMBLED)))
    finally:
        lookups.unpersist()                                              # the plan is lazy: only free it after the write
    assembled = delta.read(spark, lake, ASSEMBLED)
    return {"materials": assembled.count(), "open_unresolved_links": sync_unresolved(spark, lake, assembled)}


def main() -> None:
    from eventflow.common.spark import get_spark

    ap = argparse.ArgumentParser(description="Assemble materials with product, hierarchy and translations.")
    ap.add_argument("--lake", type=Path, required=True)
    args = ap.parse_args()
    spark = get_spark("eventflow-assembly")
    spark.sparkContext.setLogLevel("ERROR")
    print("assembled " + " ".join(f"{k}={v}" for k, v in run(spark, args.lake).items()))


if __name__ == "__main__":
    main()
