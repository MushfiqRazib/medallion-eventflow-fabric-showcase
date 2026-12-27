import re
from pathlib import Path

import pytest

from eventflow.generator.replica import MISSING_HIERARCHY, build_replica, load_plan

ROOT = Path(__file__).parents[1]
PLAN = ROOT / "data" / "uat_replica" / "plan.json"


def test_plan_holds_structure_only():
    """A guard for the publish step: the plan may only contain invented references and generic shape words."""
    plan = load_plan(PLAN)
    allowed_keys = {"version", "note", "materials", "products", "hierarchies", "content", "ref", "product", "events",
                    "at_min", "fields", "clears", "channels", "alt_uoms", "is_active", "online_marketable",
                    "delivery_count", "arrival_delay_min", "org", "id_style", "marketable", "plant", "hierarchy",
                    "entity", "ctype", "langs"}
    ref = re.compile(r"[mph]\d\d|(material|product|hierarchy):[mph]\d\d")
    ctypes = {"Material Name", "Product Name", "Hierarchy Type", "Hierarchy Family", "Hierarchy Group"}
    fields = {"materialType", "isActive", "name", "productKey", "unitsOfMeasurement", "distributionChannels", "buildingGroup"}
    problems: list[str] = []

    def walk(node, key=""):
        if isinstance(node, dict):
            for k, v in node.items():
                if k not in allowed_keys:
                    problems.append(f"key {k}")
                walk(v, k)
        elif isinstance(node, list):
            for v in node:
                walk(v, key)
        elif isinstance(node, str):
            ok = {"ref": ref.fullmatch(node), "product": ref.fullmatch(node), "hierarchy": ref.fullmatch(node),
                  "entity": ref.fullmatch(node), "ctype": node in ctypes, "fields": node in fields,
                  "clears": node in fields, "langs": re.fullmatch(r"[A-Z]{2}", node),
                  "org": re.fullmatch(r"\d{4}", node), "id_style": node in {"int", "str1", "str2"},
                  "note": node.startswith("structure only")}
            if not ok.get(key):
                problems.append(f"value under {key}")

    walk(plan)
    assert problems == []


def test_replica_has_the_requested_sizes_and_is_deterministic():
    plan = load_plan(PLAN)
    events = build_replica(plan)
    keys = lambda topic: {e.business_key for e in events if e.topic == topic}
    assert (len(keys("materials")), len(keys("products"))) == (20, 10)
    assert len(keys("hierarchy")) == len(plan["hierarchies"]) - 1                  # one never arrives
    planned_content = sum(len(c["events"]) for c in plan["content"] if c["entity"] != f"hierarchy:{MISSING_HIERARCHY}")
    assert sum(e.topic == "content" for e in events) == planned_content
    assert [e.event_id for e in events] == [e.event_id for e in build_replica(plan)]
    assert len({e.event_id for e in events}) == len(events)


def test_replica_contains_nothing_that_looks_like_a_real_identifier():
    events = build_replica(load_plan(PLAN))
    assert all(re.fullmatch(r"M20\d{5}", e.business_key) for e in events if e.topic == "materials")
    assert all(re.fullmatch(r"P-200\d\d", e.business_key) for e in events if e.topic == "products")
    texts = " ".join(d["value"] for e in events if e.topic == "content" for d in e.data["descriptions"])
    assert "Plasterboard" in texts or "Joint filler" in texts


def test_replica_carries_the_deliberate_gaps():
    events = build_replica(load_plan(PLAN))
    assert sum(e.deliveries > 1 for e in events) == 1
    assert any(e.folder_at_event_time for e in events)                              # a late file in an old folder


@pytest.mark.spark
def test_replica_runs_through_the_chain_and_the_ledger_tells_the_story(spark, tmp_path):
    pytest.importorskip("delta")
    from datetime import timedelta

    from eventflow import pipeline
    from eventflow.generator.make_events import write_landing
    from eventflow.generator.scenarios import T0
    from eventflow.reference import seed
    from helpers import clock_at, table

    plan = load_plan(PLAN)
    events = build_replica(plan)
    landing, lake = tmp_path / "landing", tmp_path / "lake"
    seed.seed(spark, lake, ROOT / "data" / "reference")

    late_product = next(e for e in events if e.topic == "products" and e.type == "product.created"
                        and e.business_key == "P-20010")
    cut = late_product.arrival - timedelta(minutes=1)
    first_phase = [e for e in events if e.arrival <= cut]
    write_landing(first_phase, landing)
    hours = lambda t: (t - T0).total_seconds() / 3600
    pipeline.run_pipeline(spark, landing, lake, clock=clock_at(hours(cut)))

    product_of = {m["ref"]: m["product"] for m in plan["materials"]}
    hier_of = {p["ref"]: p["hierarchy"] for p in plan["products"]}
    n_late = sum(1 for p in product_of.values() if p == plan["products"][-1]["ref"])
    n_nohier = sum(1 for p in product_of.values() if hier_of[p] == MISSING_HIERARCHY)
    ledger = lambda: {(r.link_type, r.n) for r in table(spark, lake, "gold_unresolved_links")
                      .where("resolved_at IS NULL").groupBy("link_type").count().withColumnRenamed("count", "n").collect()}
    assert ("product", n_late) in ledger() and ("hierarchy", n_nohier) in ledger()

    write_landing([e for e in events if e.arrival > cut], landing)
    pipeline.run_pipeline(spark, landing, lake, clock=clock_at(hours(cut) + 12))
    assert ledger() == {("hierarchy", n_nohier)}                                      # the late product resolved

    assert table(spark, lake, "assembled_materials").count() == 20
    for topic in ("materials", "content"):
        assert table(spark, lake, f"bronze_{topic}").count() == sum(e.topic == topic for e in events)
    assert not (lake / "bronze_materials_quarantine").exists()
