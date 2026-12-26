from datetime import timedelta

from eventflow.generator.scenarios import T0


def clock_at(hours: float):
    """A simulated 'now', `hours` after the scenario start (08:00)."""
    return lambda: int((T0 + timedelta(hours=hours)).timestamp() * 1_000_000)


def table(spark, lake, name):
    return spark.read.format("delta").load(str((lake / name).resolve()))
