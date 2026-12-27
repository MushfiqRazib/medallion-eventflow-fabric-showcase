from datetime import timedelta

from eventflow.generator.scenarios import T0


def clock_at(hours: float):
    """A simulated 'now', `hours` after the scenario start (08:00)."""
    return lambda: int((T0 + timedelta(hours=hours)).timestamp() * 1_000_000)


def table(spark, lake, name):
    return spark.read.format("delta").load(str((lake / name).resolve()))


def bronze_all(spark, lake, suffix=""):
    """Every topic's Bronze table (or quarantine table, `suffix="_quarantine"`) as one frame."""
    from functools import reduce

    from eventflow import TOPICS
    from eventflow.common import delta

    names = [f"bronze_{t}{suffix}" for t in TOPICS if delta.exists(spark, lake, f"bronze_{t}{suffix}")]
    return reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), [table(spark, lake, n) for n in names])
