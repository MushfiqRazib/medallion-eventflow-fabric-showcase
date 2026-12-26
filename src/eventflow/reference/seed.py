"""Governed reference data: versioned, loaded idempotently, never edited in place.

A change to a mapping is a **new version** (new `mapping_version`, old rows set inactive); the pipeline names the
version it uses. That makes a re-run of old data reproducible and a mapping change reviewable.
"""

from __future__ import annotations

import argparse
import csv
from pathlib import Path

from pyspark.sql import SparkSession

from eventflow.common import delta

TABLES = {
    "ref_language_code_mapping": ("language_code_mapping.csv", ["mapping_version", "sap_code"],
                                  "mapping_version string, is_active boolean, sap_code string, epim_locale string"),
    "ref_language_broadcast": ("language_broadcast_mapping.csv", ["mapping_version", "root_locale", "target_locale"],
                               "mapping_version string, is_active boolean, root_locale string, target_locale string"),
}


def seed(spark: SparkSession, lake: Path, data_dir: Path) -> dict[str, int]:
    counts = {}
    for table, (csv_name, keys, schema) in TABLES.items():
        with open(Path(data_dir) / csv_name, newline="", encoding="utf-8") as fh:
            rows = [{**r, "is_active": r["is_active"].strip().lower() == "true"} for r in csv.DictReader(fh)]
        names = [f.split()[0] for f in schema.split(", ")]
        df = spark.createDataFrame([tuple(r[n] for n in names) for r in rows], schema)
        delta.upsert(spark, lake, table, df, keys)
        counts[table] = len(rows)
    return counts


def main() -> None:
    from eventflow.common.spark import get_spark

    ap = argparse.ArgumentParser(description="Load the governed reference tables from CSV (idempotent).")
    ap.add_argument("--lake", type=Path, required=True)
    ap.add_argument("--data", type=Path, default=Path("data/reference"))
    args = ap.parse_args()
    spark = get_spark("eventflow-reference")
    spark.sparkContext.setLogLevel("ERROR")
    for table, n in seed(spark, args.lake, args.data).items():
        print(f"{table:28s} rows={n}")


if __name__ == "__main__":
    main()
