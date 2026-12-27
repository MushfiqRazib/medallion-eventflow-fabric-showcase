"""A local Spark session with Delta Lake: the same code runs unchanged on Microsoft Fabric (where `spark` already exists)."""

from __future__ import annotations

import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession


def tune(spark: SparkSession, shuffle_partitions: int) -> None:
    """Session settings a notebook applies at runtime (a Fabric session already exists, so no builder)."""
    spark.conf.set("spark.sql.shuffle.partitions", str(shuffle_partitions))
    spark.conf.set("spark.databricks.delta.properties.defaults.enableChangeDataFeed", "true")   # for tables created now


def get_spark(app_name: str = "eventflow", shuffle_partitions: int = 4) -> SparkSession:
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)   # workers must use the driver's interpreter
    builder = (
        SparkSession.builder.master("local[2]")
        .appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))   # tiny data: 200 partitions is pure overhead
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", os.environ.get("EVENTFLOW_DRIVER_MEMORY", "3g"))   # default 1g: a long test session runs out
        .config("spark.ui.retainedJobs", "50").config("spark.ui.retainedStages", "50")   # the status store keeps 1000 of each
        .config("spark.sql.ui.retainedExecutions", "20")
        .config("spark.databricks.delta.properties.defaults.enableChangeDataFeed", "true")   # Silver reads Bronze by commit
        .config("spark.driver.host", "127.0.0.1")
    )
    jar_dir = os.environ.get("EVENTFLOW_DELTA_JARS")
    if jar_dir and list(Path(jar_dir).glob("*.jar")):
        # Networks that intercept TLS break Maven resolution; `make jars` downloads the Delta jars once.
        jars = sorted(str(p) for p in Path(jar_dir).glob("*.jar"))
        return builder.config("spark.jars", ",".join(jars)).getOrCreate()
    from delta import configure_spark_with_delta_pip

    return configure_spark_with_delta_pip(builder).getOrCreate()
