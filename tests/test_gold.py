import os
from datetime import datetime, timedelta, timezone

import pytest

from helpers import clock_at, table

pytest.importorskip("pyspark")
pytest.importorskip("delta")

from eventflow.bronze import loader
from eventflow.common import delta
from eventflow.generator.make_events import write_landing
from eventflow.generator.scenarios import T0, build
from eventflow.gold import engine as gold
from eventflow.silver import engine as silver

pytestmark = pytest.mark.spark

LINEAGE_ONLY = {"gold_run_id", "gold_loaded_at"}


def pipeline(spark, tmp_path, events, hours=12.0):
    landing, lake = tmp_path / "landing", tmp_path / "lake"
    write_landing(events, landing)
    loader.run(spark, landing, lake, clock=clock_at(hours))
    silver.run(spark, lake)
    gold.run(spark, lake)
    return landing, lake


def row(spark, lake, name, where):
    return table(spark, lake, name).where(where).collect()[0]


def comparable(r):
    return {k: v for k, v in r.asDict().items() if k not in LINEAGE_ONLY}


def at_utc(h, m=0):
    return datetime(2026, 1, 10, h, m, tzinfo=timezone.utc)


# ------------------------------------------------------------------------------------ the fold itself

def test_fold_keeps_omitted_fields_and_applies_explicit_nulls(spark):
    schema = ("material_number string, event_id string, event_type string, event_ts timestamp, sequence_number long, "
              "message_online_marketable boolean, changed_columns array<string>, name string, building_group_code string")
    history = spark.createDataFrame([
        ("M1", "e1", "material.created", at_utc(8), 1, None, ["name", "building_group_code"], "Plasterboard", "T-445"),
        ("M1", "e2", "material.updated", at_utc(9), 2, None, [], None, None),               # carried nothing relevant
        ("M1", "e3", "material.updated", at_utc(10), 3, None, ["building_group_code"], None, None),   # explicit null
    ], schema)

    current = gold.fold(history, ("material_number",), ("name", "building_group_code")).collect()[0]
    assert current.name == "Plasterboard"                       # omitted twice, still known
    assert current.building_group_code is None                  # present and null: cleared
    assert current.event_count == 3 and current.event_id == "e3"

    naive = gold.naive_latest_wins(history, ("material_number",), ("name", "building_group_code")).collect()[0]
    assert naive.name is None                                   # what "latest event wins" would have kept


def test_fold_does_not_depend_on_arrival_order(spark):
    schema = ("k string, event_id string, event_type string, event_ts timestamp, sequence_number long, "
              "message_online_marketable boolean, changed_columns array<string>, a string")
    events = [("K", "e1", "t", at_utc(8), 1, None, ["a"], "first"), ("K", "e2", "t", at_utc(9), 2, None, ["a"], "second")]
    forward = gold.fold(spark.createDataFrame(events, schema), ("k",), ("a",)).collect()[0]
    reverse = gold.fold(spark.createDataFrame(events[::-1], schema), ("k",), ("a",)).collect()[0]
    assert forward.a == reverse.a == "second"


def test_rows_without_changed_columns_fall_back_to_non_null(spark):
    schema = "k string, event_id string, event_type string, event_ts timestamp, sequence_number long, " \
             "message_online_marketable boolean, changed_columns array<string>, a string"
    old_rows = [("K", "e1", "t", at_utc(8), 1, None, None, "kept"), ("K", "e2", "t", at_utc(9), 2, None, None, None)]
    assert gold.fold(spark.createDataFrame(old_rows, schema), ("k",), ("a",)).collect()[0].a == "kept"


# ------------------------------------------------------------------------------------ on the scenarios

def test_the_running_story_ends_with_the_right_current_state(spark, tmp_path):
    _, lake = pipeline(spark, tmp_path, build(["S0"]))

    m = row(spark, lake, "gold_materials", "material_number = 'M0000100'")
    assert (m.name, m.material_type, m.product_key, m.is_active) == ("Plasterboard 12.5 mm", "MAT", "P-10045", True)
    assert m.building_group_type is None and m.building_group_code is None       # cleared by event 3
    assert m.event_count == 3 and m.event_type == "material.updated"

    main = row(spark, lake, "gold_materials_channels", "material_number = 'M0000100' AND channel_id = '00'")
    assert main.online_marketable is True and main.delivering_plant_id == "PL02"  # full load + sparse delta, folded
    other = row(spark, lake, "gold_materials_channels", "material_number = 'M0000100' AND channel_id = '03'")
    assert other.online_marketable is False


def test_several_events_in_one_batch_all_count(spark, tmp_path):
    _, lake = pipeline(spark, tmp_path, build(["S1"]))
    m = row(spark, lake, "gold_materials", "material_number = 'M0000101'")
    assert m.name == "Joint filler 5 kg (new recipe)" and m.material_type == "MAT"
    plant = row(spark, lake, "gold_materials_channels", "material_number = 'M0000101'")
    assert plant.delivering_plant_id == "PL03" and plant.online_marketable is True


def test_latest_event_wins_would_have_lost_the_row(spark, tmp_path):
    _, lake = pipeline(spark, tmp_path, build(["S0"]))
    history = table(spark, lake, "silver_materials").where("material_number = 'M0000100'")
    naive = gold.naive_latest_wins(history, ("material_number",), ("name", "material_type", "product_key"))
    assert naive.collect()[0].name is None and naive.collect()[0].material_type is None
    assert row(spark, lake, "gold_materials", "material_number = 'M0000100'").material_type == "MAT"


def test_channel_id_forms_fold_into_one_channel(spark, tmp_path):
    _, lake = pipeline(spark, tmp_path, build(["S8"]))
    channels = table(spark, lake, "gold_materials_channels").collect()
    assert len(channels) == 1                                    # integer 0 and string "00" met in Silver
    assert channels[0].online_marketable is True and channels[0].delivering_plant_id == "PL02"
    assert channels[0].event_count == 2


def test_translations_are_folded_per_language(spark, tmp_path):
    _, lake = pipeline(spark, tmp_path, build(["S12"]))
    langs = {r.language: r.description_value for r in table(spark, lake, "gold_content_descriptions").collect()}
    assert langs["DE"] == "Fugenspachtel 5 kg" and set(langs) == {"EN", "DE", "XX"}


def test_gold_is_the_same_whatever_order_the_events_arrive_in(spark, tmp_path):
    events = build(["S1"])

    def run_in_batches(base, batches):
        landing, lake = base / "landing", base / "lake"
        for n, batch in enumerate(batches):
            paths = write_landing(batch, landing)
            arrival = (T0 + timedelta(hours=12 + n * 2)).timestamp()
            for p in paths:                                      # every batch arrives after the previous run
                os.utime(p, (arrival, arrival))
            loader.run(spark, landing, lake, clock=clock_at(12 + n * 2 + 1))
            silver.run(spark, lake)
            gold.run(spark, lake)
        return lake

    in_order = run_in_batches(tmp_path / "a", [events])
    reversed_batches = run_in_batches(tmp_path / "b", [events[2:], events[:2]])      # newest first, then the rest

    for name, where in (("gold_materials", "1=1"), ("gold_materials_channels", "1=1")):
        a = [comparable(r) for r in table(spark, in_order, name).where(where).collect()]
        b = [comparable(r) for r in table(spark, reversed_batches, name).where(where).collect()]
        assert a == b, name


def test_second_run_is_a_no_op_and_a_replay_gives_the_same_state(spark, tmp_path):
    _, lake = pipeline(spark, tmp_path, build())
    before = sorted((comparable(r) for r in table(spark, lake, "gold_materials").collect()),
                    key=lambda d: d["material_number"])

    assert all(s.get("skipped") for s in gold.run(spark, lake).values())

    spark.sql(f"DELETE FROM delta.`{(lake / gold.CONTROL).resolve()}`")
    gold.run(spark, lake)
    after = sorted((comparable(r) for r in table(spark, lake, "gold_materials").collect()),
                   key=lambda d: d["material_number"])
    assert after == before


def test_incremental_run_touches_only_keys_with_new_silver_rows(spark, tmp_path):
    events = build()
    early = [e for e in events if e.scenario in {"S0", "S1"}]
    later = [e for e in events if e.scenario in {"S2", "S3"}]

    landing, lake = tmp_path / "landing", tmp_path / "lake"
    write_landing(early, landing)
    loader.run(spark, landing, lake, clock=clock_at(-1))
    silver.run(spark, lake)
    gold.run(spark, lake)
    n_before = delta.read(spark, lake, "gold_materials").count()

    write_landing(later, landing)
    loader.run(spark, landing, lake, clock=clock_at(14))
    silver.run(spark, lake)
    second = gold.run(spark, lake)

    assert second["gold_materials"]["keys"] == 2                  # M0000102 and M0000103 only
    assert delta.read(spark, lake, "gold_materials").count() == n_before + 2
