from dataclasses import replace
from datetime import timedelta

import pytest

from helpers import clock_at, table

pytestmark = pytest.mark.spark

pytest.importorskip("pyspark")
pytest.importorskip("delta")

from eventflow.bronze import loader
from eventflow.generator.make_events import write_landing
from eventflow.generator.scenarios import at, channel, material
from eventflow.gold import engine as gold
from eventflow.silver import engine as silver

BASE = {"materialType": "MAT", "productKey": "P-10045", "isActive": True,
        "distributionChannels": [channel("1000", "00", True, "PL01")]}


def event(event_id, sequence, ev, **kw):
    return replace(ev, event_id=event_id, sequence=sequence, **kw)


def test_a_bulk_baseline_fills_gaps_but_never_overwrites_what_a_live_event_said(spark, tmp_path):
    landing, lake = tmp_path / "landing", tmp_path / "lake"
    live = [
        event("live-1", 1901, material("M0000400", "FL", "created", at(0), {**BASE, "name": "Live v1"})),
        event("live-2", 1902, material("M0000400", "FL", "updated", at(2), {"name": "Live v2"})),
    ]
    seed = [   # the baseline arrives last, from the temporary topic
        event("seed-1", 9001, material("M0000400", "FL", "created", at(5), {
            **BASE, "name": "Seed name", "buildingGroup": {"type": "TUN", "code": "T-SEED"}}),
            full_load=True, arrival_delay=timedelta(hours=6)),
        event("seed-2", 9002, material("M0000401", "FL", "created", at(5), {**BASE, "name": "Only in the seed"}),
              full_load=True, arrival_delay=timedelta(hours=6)),
    ]
    write_landing(live + seed, landing)
    loader.run(spark, landing, lake, clock=clock_at(14))
    silver.run(spark, lake)
    gold.run(spark, lake)

    rows = {r.material_number: r for r in table(spark, lake, "gold_materials").collect()}
    assert rows["M0000400"].name == "Live v2"                       # the seed arrived later but ranks below every live event
    assert rows["M0000400"].building_group_code == "T-SEED"         # ... and still fills what no live event ever said
    assert rows["M0000401"].name == "Only in the seed"              # a material only the baseline knows is simply present
    numbers = {r.event_id: r.sequence_number for r in table(spark, lake, "bronze_materials").collect()}
    assert numbers["seed-1"] == 0 and numbers["live-2"] == 1902
