from datetime import datetime, timezone

import pytest

from helpers import clock_at, table

pytest.importorskip("pyspark")
pytest.importorskip("delta")

from eventflow.bronze import loader
from eventflow.generator.make_events import write_landing
from eventflow.generator.scenarios import build
from eventflow.ingestion.handler import Delivery, LocalFolderWriter, process
from eventflow.silver import engine

pytestmark = pytest.mark.spark


def load(spark, tmp_path, events, hours=12.0):
    landing, lake = tmp_path / "landing", tmp_path / "lake"
    write_landing(events, landing)
    loader.run(spark, landing, lake, clock=clock_at(hours))
    return landing, lake


def rows(spark, lake, name, where="1=1"):
    return table(spark, lake, name).where(where).collect()


def test_header_rows_are_event_grained_and_typed(spark, tmp_path):
    _, lake = load(spark, tmp_path, build(["S0"]))
    engine.run(spark, lake)

    story = rows(spark, lake, "silver_materials", "material_number = 'M0000100'")
    assert len(story) == 3                                       # one row per event, nothing merged
    created = next(r for r in story if r.event_type == "material.created")
    assert created.is_active is True and created.material_type == "MAT"
    assert created.building_group_code == "T-445"


def test_changed_columns_separates_omitted_from_explicit_null(spark, tmp_path):
    _, lake = load(spark, tmp_path, build(["S0"]))
    engine.run(spark, lake)

    story = sorted(rows(spark, lake, "silver_materials", "material_number = 'M0000100'"), key=lambda r: r.event_ts)
    sparse_update, clearing_update = story[1], story[2]
    assert sparse_update.changed_columns == []                   # only a child array was carried
    assert clearing_update.changed_columns == ["building_group_type", "building_group_code"]
    assert clearing_update.building_group_code is None           # present AND null: a clear, not an omission


def test_channel_ids_are_canonical_whatever_their_json_type(spark, tmp_path):
    _, lake = load(spark, tmp_path, build(["S8"]))
    engine.run(spark, lake)

    channels = sorted(rows(spark, lake, "silver_materials_channels"), key=lambda r: r.event_ts)
    assert [r.channel_id for r in channels] == ["00", "00"]      # integer 0 and string "00" meet here
    assert channels[0].changed_columns == ["sales_org", "channel_id", "online_marketable", "delivering_plant_id"]
    assert channels[1].online_marketable is None and "online_marketable" not in channels[1].changed_columns


def test_nested_values_and_conversions_are_typed(spark, tmp_path):
    _, lake = load(spark, tmp_path, build(["S13"]))
    engine.run(spark, lake)

    pallet = rows(spark, lake, "silver_materials_uoms", "unit = 'PF'")[0]
    assert (pallet.conversion_numerator, pallet.conversion_denominator) == (96, 1)
    base = rows(spark, lake, "silver_materials_uoms", "uom_type = 'base'")[0]
    assert base.weight_value == pytest.approx(9.8) and base.weight_unit == "KGM"


def test_content_descriptions_become_child_rows(spark, tmp_path):
    _, lake = load(spark, tmp_path, build(["S12"]))
    engine.run(spark, lake)
    langs = sorted(r.language for r in rows(spark, lake, "silver_content_descriptions"))
    assert langs == ["DE", "EN", "XX"]                           # an unmapped language is kept; Gold decides


def test_event_without_a_business_key_is_rejected_not_fatal(spark, tmp_path):
    _, lake = load(spark, tmp_path, build(["S5", "S1"]))
    summary = engine.run(spark, lake)

    reasons = [r.reason for r in rows(spark, lake, "silver_rejects")]
    assert reasons == ["MISSING_BUSINESS_KEY"]
    assert summary["materials"]["rejects"] == 1
    assert len(rows(spark, lake, "silver_materials")) == 3       # the three good S1 events still went through


def test_second_run_reads_nothing_and_a_replay_adds_nothing(spark, tmp_path):
    _, lake = load(spark, tmp_path, build())
    first = engine.run(spark, lake)
    before = {t: table(spark, lake, t).count() for t in ("silver_materials", "silver_materials_channels")}

    again = engine.run(spark, lake)
    assert all(s.get("skipped") for s in again.values())

    # lose the checkpoints: the whole history is re-read, and insert-if-absent keeps every table unchanged
    spark.sql(f"DELETE FROM delta.`{(lake / engine.CONTROL).resolve()}`")
    engine.run(spark, lake)
    after = {t: table(spark, lake, t).count() for t in before}
    assert after == before and first["materials"]["bronze_rows"] > 0


def test_incremental_run_reads_only_bronze_commits_after_the_checkpoint(spark, tmp_path):
    events = build()
    first_half = [e for e in events if e.scenario in {"S0", "S1", "S2", "S3"}]
    second_half = [e for e in events if e.scenario not in {"S0", "S1", "S2", "S3"}]

    landing, lake = tmp_path / "landing", tmp_path / "lake"
    write_landing(first_half, landing)
    loader.run(spark, landing, lake, clock=clock_at(-1))     # cursor before every arrival time used below
    engine.run(spark, lake)
    done = table(spark, lake, "silver_materials").count()

    write_landing(second_half, landing)               # includes the late-arriving file of S4
    loader.run(spark, landing, lake, clock=clock_at(14))
    second = engine.run(spark, lake)

    new_material_events = [e for e in second_half if e.topic == "materials" and e.raw is None and not e.omit_id]
    assert second["materials"]["bronze_rows"] == len(new_material_events)
    assert second["products"]["bronze_rows"] == len([e for e in second_half if e.topic == "products"])
    assert table(spark, lake, "silver_materials").count() > done


def test_function_to_silver_end_to_end(spark, tmp_path):
    landing, lake = tmp_path / "landing", tmp_path / "lake"
    writer = LocalFolderWriter(landing)
    for event in build(["S0", "S1"]):
        process(Delivery(event.topic, event.content().encode(), f"msg-{event.event_id}", event.arrival,
                         broker_sequence=event.sequence), writer)
    loader.run(spark, landing, lake, clock=lambda: int(datetime.now(timezone.utc).timestamp() * 1_000_000))
    engine.run(spark, lake)
    assert len(rows(spark, lake, "silver_materials")) == 6
