"""A run lock with a lease, built on one conditional Delta `MERGE`.

Two overlapping runs of the same chain would write the same tables at the same time. The lock makes the second one stand
down. It needs no service beyond Delta itself:

* **A lock is a row that exists from the start** (`ensure`). Taking it is an *update* of that row, never an insert: two
  concurrent updates rewrite the same file, so Delta's optimistic concurrency lets exactly one commit succeed. (Two concurrent
  *inserts* of the same key would both succeed, which is why the row is created ahead of time.)
* **The lock is a lease.** It carries an expiry, so a crashed run cannot hold it forever: after `expires_at` anyone may take it.
* **Taking it is conditional**: only when the row is free, expired, or already ours (a renewal).
* **Release is owner-checked**, so a run that lost its lease to a successor cannot free the successor's lock.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession

from eventflow.common import delta
from eventflow.common.storage import Lake

LOCKS = "pipeline_locks"
SCHEMA = "lock_name string, owner string, acquired_at timestamp, expires_at timestamp"


def _utc(now: datetime | None) -> datetime:
    return (now or datetime.now(timezone.utc)).astimezone(timezone.utc)


def ensure(spark: SparkSession, lake: Lake, name: str) -> None:
    """Create the (free) lock row if it does not exist. Run it at deployment, like the control tables."""
    from delta.tables import DeltaTable

    if not delta.exists(spark, lake, LOCKS):
        spark.createDataFrame([], SCHEMA).write.format("delta").save(delta.table_path(lake, LOCKS))
    row = spark.createDataFrame([(name, None, None, None)], SCHEMA)
    (DeltaTable.forPath(spark, delta.table_path(lake, LOCKS)).alias("t")
     .merge(row.alias("s"), "t.lock_name = s.lock_name").whenNotMatchedInsertAll().execute())


def acquire(spark: SparkSession, lake: Lake, name: str, owner: str, lease_seconds: int,
            now: datetime | None = None) -> bool:
    """Take (or renew) the lock for `lease_seconds`. True only if this owner holds it afterwards."""
    from delta.tables import DeltaTable

    now = _utc(now)
    ensure(spark, lake, name)
    mine = spark.createDataFrame([(name, owner, now, now + timedelta(seconds=lease_seconds))], SCHEMA)
    try:
        (DeltaTable.forPath(spark, delta.table_path(lake, LOCKS)).alias("t")
         .merge(mine.alias("s"), "t.lock_name = s.lock_name")
         .whenMatchedUpdate(condition="t.owner IS NULL OR t.expires_at <= s.acquired_at OR t.owner = s.owner",
                            set={"owner": "s.owner", "acquired_at": "s.acquired_at", "expires_at": "s.expires_at"})
         .execute())
    except Exception:  # noqa: BLE001 - a concurrent commit on the same row: the other run won
        return False
    held = delta.read(spark, lake, LOCKS).where(f"lock_name = '{name}'").first()
    return held is not None and held["owner"] == owner


def release(spark: SparkSession, lake: Lake, name: str, owner: str) -> bool:
    """Free the lock if (and only if) `owner` still holds it."""
    from delta.tables import DeltaTable

    if not delta.exists(spark, lake, LOCKS):
        return False
    table = DeltaTable.forPath(spark, delta.table_path(lake, LOCKS))
    table.update(condition=f"lock_name = '{name}' AND owner = '{owner}'",
                 set={"owner": "NULL", "acquired_at": "NULL", "expires_at": "NULL"})
    held = delta.read(spark, lake, LOCKS).where(f"lock_name = '{name}'").first()
    return held is not None and held["owner"] is None
