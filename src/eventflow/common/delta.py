"""Small Delta helpers shared by the layers."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession


def table_path(lake: Path, table: str) -> str:
    return str((lake / table).resolve())


def exists(spark: SparkSession, lake: Path, table: str) -> bool:
    from delta.tables import DeltaTable

    return DeltaTable.isDeltaTable(spark, table_path(lake, table))


def read(spark: SparkSession, lake: Path, table: str) -> DataFrame:
    return spark.read.format("delta").load(table_path(lake, table))


def latest_version(spark: SparkSession, lake: Path, table: str) -> int:
    from delta.tables import DeltaTable

    return int(DeltaTable.forPath(spark, table_path(lake, table)).history(1).select("version").first()[0])


def read_increment(spark: SparkSession, lake: Path, table: str, checkpoint: int | None, latest: int) -> DataFrame:
    """First run: the table as of `latest`. Later runs: only the inserts committed in (checkpoint, latest].

    Only valid for insert-only tables (Bronze, Silver): updates and deletes would need other change types."""
    path = table_path(lake, table)
    if checkpoint is None:
        return spark.read.format("delta").option("versionAsOf", latest).load(path)
    return (spark.read.format("delta").option("readChangeFeed", "true")
            .option("startingVersion", checkpoint + 1).option("endingVersion", latest)
            .load(path).where("_change_type = 'insert'"))


def read_at(spark: SparkSession, lake: Path, table: str, version: int) -> DataFrame:
    return spark.read.format("delta").option("versionAsOf", version).load(table_path(lake, table))


def upsert(spark: SparkSession, lake: Path, table: str, df: DataFrame, keys: list[str]) -> None:
    """MERGE that replaces the row with the same key and inserts new ones (null-safe key match)."""
    from delta.tables import DeltaTable

    if not exists(spark, lake, table):
        df.limit(0).write.format("delta").save(table_path(lake, table))
    cond = " AND ".join(f"t.`{k}` <=> s.`{k}`" for k in keys)
    (DeltaTable.forPath(spark, table_path(lake, table)).alias("t")
     .merge(df.alias("s"), cond).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())


def insert_if_absent(spark: SparkSession, lake: Path, table: str, df: DataFrame, keys: list[str]) -> None:
    """MERGE ... WHEN NOT MATCHED INSERT: re-running the same input adds nothing."""
    from delta.tables import DeltaTable

    if not exists(spark, lake, table):
        df.limit(0).write.format("delta").save(table_path(lake, table))
    cond = " AND ".join(f"t.`{k}` <=> s.`{k}`" for k in keys)        # null-safe: a NULL key part still matches itself
    (DeltaTable.forPath(spark, table_path(lake, table)).alias("t")
     .merge(df.alias("s"), cond).whenNotMatchedInsertAll().execute())


def read_checkpoint(spark: SparkSession, lake: Path, table: str, key: str) -> int | None:
    if not exists(spark, lake, table):
        return None
    rows = read(spark, lake, table).where(f"pipeline_key = '{key}'").select("last_bronze_version").collect()
    return rows[0][0] if rows else None


def write_checkpoint(spark: SparkSession, lake: Path, table: str, key: str, version: int) -> None:
    from delta.tables import DeltaTable

    row = spark.createDataFrame([(key, version)], "pipeline_key string, last_bronze_version long")
    if not exists(spark, lake, table):
        row.write.format("delta").save(table_path(lake, table))
        return
    (DeltaTable.forPath(spark, table_path(lake, table)).alias("t")
     .merge(row.alias("s"), "t.pipeline_key = s.pipeline_key")
     .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
