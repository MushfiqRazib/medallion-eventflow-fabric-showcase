from datetime import timedelta

import pytest

from helpers import bronze_all, clock_at, table

pytest.importorskip("pyspark")
pytest.importorskip("delta")

from eventflow.bronze import loader
from eventflow.generator.make_events import write_landing
from eventflow.generator.scenarios import T0, build

pytestmark = pytest.mark.spark


def test_first_run_loads_every_valid_event_and_quarantines_the_broken_ones(spark, tmp_path):
    landing, lake = tmp_path / "landing", tmp_path / "lake"
    events = build()
    write_landing(events, landing)

    summary = loader.run(spark, landing, lake, clock=clock_at(12))

    distinct_valid = {e.event_id for e in events if e.raw is None and not e.omit_id}
    assert bronze_all(spark, lake).count() == len(distinct_valid)
    quarantine = table(spark, lake, "bronze_materials_quarantine")
    assert sorted(r.reason for r in quarantine.select("reason").collect()) == ["MALFORMED_JSON", "MISSING_EVENT_ID"]
    assert summary["materials"]["duplicates"] == 1          # S3: the redelivered file


def test_each_topic_lands_in_its_own_table(spark, tmp_path):
    landing, lake = tmp_path / "landing", tmp_path / "lake"
    events = build()
    write_landing(events, landing)
    loader.run(spark, landing, lake, clock=clock_at(12))

    for topic in ("materials", "products", "hierarchy", "content"):
        rows = table(spark, lake, f"bronze_{topic}")
        assert {r.topic for r in rows.select("topic").distinct().collect()} == {topic}
    first = next(e for e in events if e.topic == "materials" and e.raw is None and not e.omit_id and e.deliveries == 1)
    lineage = table(spark, lake, "bronze_materials").where(f"event_id = '{first.event_id}'").first()
    assert lineage.delivery_count == 1 and lineage.broker_enqueued_at is not None
    assert lineage.function_ingested_at is not None


def test_a_redelivery_is_a_duplicate_not_a_conflict(spark, tmp_path):
    landing, lake = tmp_path / "landing", tmp_path / "lake"
    write_landing(build(["S3"]), landing)
    summary = loader.run(spark, landing, lake, clock=clock_at(12))

    assert summary["materials"] == {"files": 2, "inserted": 1, "duplicates": 1, "quarantined": 0}


def test_rerun_is_idempotent(spark, tmp_path):
    landing, lake = tmp_path / "landing", tmp_path / "lake"
    write_landing(build(), landing)

    loader.run(spark, landing, lake, clock=clock_at(12))
    before = bronze_all(spark, lake).count()
    # a second run 1 minute later re-reads files inside the skew window; the MERGE adds nothing
    second = loader.run(spark, landing, lake, clock=clock_at(12.02))

    assert bronze_all(spark, lake).count() == before
    assert sum(s["inserted"] for s in second.values()) == 0


def test_a_file_that_arrives_late_in_an_old_folder_is_still_loaded(spark, tmp_path):
    landing, lake = tmp_path / "landing", tmp_path / "lake"
    everything_but_s4 = build(exclude=["S4"])
    write_landing(everything_but_s4, landing)
    loader.run(spark, landing, lake, clock=clock_at(3))                  # first run at 11:00

    late = next(e for e in build() if e.folder_at_event_time)            # arrives 13:05, filed under hour 09
    write_landing([late], landing)
    second = loader.run(spark, landing, lake, clock=clock_at(6))         # second run at 14:00

    assert second["materials"]["inserted"] == 1
    assert table(spark, lake, "bronze_materials").where(f"event_id = '{late.event_id}'").count() == 1


def test_same_event_id_with_a_different_payload_is_a_conflict(spark, tmp_path):
    landing, lake = tmp_path / "landing", tmp_path / "lake"
    events = build(["S1"])
    paths = write_landing(events, landing)
    loader.run(spark, landing, lake, clock=clock_at(12))

    tampered = paths[0].read_text().replace("Joint filler 5 kg", "Joint filler 50 kg")
    clone = paths[0].with_name(paths[0].stem + "_d2.json")
    clone.write_text(tampered)                                           # same id, different content
    import os
    ts = (T0 + timedelta(hours=13)).timestamp()
    os.utime(clone, (ts, ts))
    result = loader.run(spark, landing, lake, clock=clock_at(14))

    assert result["materials"]["inserted"] == 0
    reasons = [r.reason for r in table(spark, lake, "bronze_materials_quarantine").select("reason").collect()]
    assert reasons == ["EVENT_ID_CONFLICT"]
