import functools
import json
from dataclasses import replace
from datetime import timedelta
from pathlib import Path

import pytest

pytestmark = pytest.mark.spark

pytest.importorskip("pyspark")
pytest.importorskip("delta")

from eventflow import pipeline
from eventflow.generator.make_events import write_landing
from eventflow.generator.scenarios import T0, at, build, channel, material
from eventflow.ingestion.handler import LocalFolderWriter
from eventflow.product import engine as product
from eventflow.reference import seed
from helpers import clock_at, table

REFERENCE = Path(__file__).parents[1] / "data" / "reference"
SCENARIOS = ["S0", "S1", "S6", "S7", "S8", "S9", "S10", "S11", "S12", "S13"]


def flaky_factory(root, poison):
    """A writer that fails for any file whose name contains `poison` (a storage outage on one blob).
    Defined inside a function so it is pickled by value: the executors need not import this test module."""
    class Flaky(LocalFolderWriter):
        def write(self, name, content, metadata):
            if poison in name:
                raise OSError("storage unavailable")
            super().write(name, content, metadata)

    return lambda: Flaky(root)


def extra(event_id, sequence, ev):
    return replace(ev, event_id=event_id, sequence=sequence)


@pytest.fixture(scope="module")
def story(spark, tmp_path_factory):
    """Run the chain and the data product at three moments; remember what each run sent."""
    base = tmp_path_factory.mktemp("product")
    landing, lake, out = base / "landing", base / "lake", base / "feed"
    seed.seed(spark, lake, REFERENCE)
    events = build(SCENARIOS)
    hours = lambda e: (e.arrival - T0).total_seconds() / 3600
    sent: dict[str, dict[str, dict]] = {}
    seen: set[Path] = set()

    def step(label, until, extra_events=(), writer=None):
        batch = [e for e in events if hours(e) <= until and e.event_id not in done] + list(extra_events)
        done.update(e.event_id for e in batch)
        write_landing(batch, landing)
        pipeline.run_pipeline(spark, landing, lake, clock=clock_at(until))
        factory = writer or functools.partial(LocalFolderWriter, out)
        result = product.run(spark, lake, factory, now=T0 + timedelta(hours=until))
        files = set(out.rglob("*.json")) - seen
        seen.update(files)
        sent[label] = {f.name.split("_")[0]: json.loads(f.read_text()) for f in files}
        return result

    done: set[str] = set()
    a = step("A", 2.1)
    b = step("B", 4.5)
    new = extra("x-9001", 1900, material("M0000101", "X", "updated", at(6, 0), {"name": "Joint filler 5 kg (v3)"}))
    brand_new = extra("x-9002", 1901, material("M0000200", "X", "created", at(6, 5), {
        "materialType": "MAT", "productKey": "P-10045", "isActive": True, "name": "Brand new item",
        "distributionChannels": [channel("1000", "00", True, "PL01")]}))
    c = step("C", 7.0, [new, brand_new], writer=flaky_factory(out, "M0000200"))
    d = step("D", 7.2)                                               # the storage is back
    e = step("E", 7.4)                                               # nothing changed
    return {"A": a, "B": b, "C": c, "D": d, "E": e, "sent": sent, "spark": spark, "lake": lake}


def test_first_run_sends_full_messages_and_blocks_what_the_rules_forbid(story):
    a = story["A"]["scenarios"]
    assert a["FULL"] >= 6                                            # S0, S1, S8, S10, S11, S13 ...
    assert a["BLOCKED"] == 3                                         # PACK type, non-marketable channel, product not there yet
    pending = {r.material_number: r.reasons for r in table(story["spark"], story["lake"], "feed_pending").collect()}
    assert pending["M0000107"] == "TYPE_NOT_IN_SCOPE"
    assert pending["M0000109"] == "NO_DESIGNATED_CHANNEL"
    assert pending["M0000106"] == "PRODUCT_NOT_RESOLVED"


def test_a_channel_id_of_zero_and_the_string_00_are_the_same_designated_channel(story):
    msg = story["sent"]["A"]["M0000108"]                              # created with the integer 0
    assert msg["messageType"] == "FULL" and msg["channels"] == ["1000"]


def test_the_full_message_carries_every_block_and_only_designated_orgs(story):
    msg = story["sent"]["A"]["M0000100"]
    assert set(msg) >= {"messageType", "materialNumber", "core", "names", "product", "hierarchy", "channels", "units"}
    assert msg["channels"] == ["1000"]                                # channel "03" is not marketable
    assert msg["names"]["deu_DEU"].startswith("Gipskarton")
    assert "buildingGroup" not in msg["core"]                         # cleared by the third event


def test_a_changed_product_key_is_a_move_and_an_explicit_offline_flag_deactivates(story):
    b = story["sent"]["B"]
    assert b["M0000110"]["messageType"] == "MOVE" and b["M0000110"]["product"]["key"] == "P-10046"
    off = b["M0000111"]
    assert off["messageType"] == "DEACTIVATE" and off["active"] is False and "core" not in off
    assert b["M0000106"]["messageType"] == "FULL"                     # the product arrived, the block is lifted


def test_back_online_is_a_reactivation_and_a_small_change_sends_only_its_block(story):
    c = story["sent"]["C"]
    assert c["M0000111"]["messageType"] == "REACTIVATION" and "core" in c["M0000111"]
    update = c["M0000101"]
    assert update["messageType"] == "UPDATE"
    assert set(update) == {"messageType", "materialNumber", "core"}   # names, product, channels ... unchanged: not sent
    assert update["core"]["name"].endswith("(v3)")


def test_a_failed_delivery_does_not_advance_state_and_is_retried_next_run(story):
    assert story["C"]["failed"] == 1 and "M0000200" not in story["sent"]["C"]
    spark, lake = story["spark"], story["lake"]
    assert table(spark, lake, "feed_state").where("material_number = 'M0000200'").count() == 1   # written by run D, not C
    assert story["D"]["failed"] == 0 and story["sent"]["D"]["M0000200"]["messageType"] == "FULL"
    assert table(spark, lake, "feed_pending").where("material_number = 'M0000200' AND resolved_at IS NULL").count() == 0


def test_nothing_new_sends_nothing(story):
    assert story["E"]["sent"] == 0 and story["E"]["scenarios"].get("UNCHANGED", 0) > 0
    assert story["sent"]["E"] == {}
