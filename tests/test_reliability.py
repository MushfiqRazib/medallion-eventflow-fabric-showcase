import shutil
import threading
from dataclasses import replace
from datetime import timedelta
from pathlib import Path

import pytest

pytestmark = pytest.mark.spark

pytest.importorskip("pyspark")
pytest.importorskip("delta")

import functools

from pyspark.sql import functions as F

from eventflow import checks, pipeline
from eventflow.assembly import engine as assembly
from eventflow.common import locks
from eventflow.generator.make_events import write_landing
from eventflow.generator.scenarios import T0, at, build, channel, material
from eventflow.gold import engine as gold
from eventflow.ingestion.handler import LocalFolderWriter
from eventflow.product import engine as product
from eventflow.reference import seed
from eventflow.silver import engine as silver
from helpers import clock_at, table

REFERENCE = Path(__file__).parents[1] / "data" / "reference"
NOW = T0 + timedelta(hours=12)


# ------------------------------------------------------------------------------------ the lease lock

def test_a_lock_is_a_lease_that_expires_and_only_its_holder_can_release(spark, tmp_path):
    lake = tmp_path / "lake"
    assert locks.acquire(spark, lake, "chain", "a", 600, NOW) is True
    assert locks.acquire(spark, lake, "chain", "b", 600, NOW + timedelta(seconds=30)) is False     # still held
    assert locks.acquire(spark, lake, "chain", "a", 600, NOW + timedelta(seconds=60)) is True      # a renewal
    assert locks.acquire(spark, lake, "chain", "b", 600, NOW + timedelta(seconds=400)) is False    # renewed: expires at +660
    assert locks.acquire(spark, lake, "chain", "b", 600, NOW + timedelta(seconds=700)) is True     # a crashed holder: lease over
    assert locks.release(spark, lake, "chain", "a") is False                                       # a lost it; must not free b's
    held = table(spark, lake, locks.LOCKS).where("lock_name = 'chain'").first()
    assert held["owner"] == "b"
    assert locks.release(spark, lake, "chain", "b") is True
    assert locks.acquire(spark, lake, "chain", "a", 600, NOW + timedelta(seconds=701)) is True


def test_of_two_runs_that_start_together_exactly_one_gets_the_lock(spark, tmp_path):
    lake = tmp_path / "lake"
    locks.ensure(spark, lake, "chain")                      # the row exists before anyone races for it
    for round_ in range(4):
        results: dict[str, bool] = {}
        gate = threading.Barrier(2)

        def contender(owner: str, results=results, gate=gate, round_=round_) -> None:
            gate.wait()
            results[owner] = locks.acquire(spark, lake, "chain", owner, 600, NOW + timedelta(hours=round_))

        threads = [threading.Thread(target=contender, args=(o,)) for o in ("a", "b")]
        [t.start() for t in threads]
        [t.join() for t in threads]
        assert sorted(results.values()) == [False, True], results
        locks.release(spark, lake, "chain", next(o for o, ok in results.items() if ok))


def test_a_run_stands_down_when_the_chain_is_locked_and_a_failing_run_frees_the_lock(spark, tmp_path, monkeypatch):
    lake, landing = tmp_path / "lake", tmp_path / "landing"
    locks.acquire(spark, lake, pipeline.CHAIN_LOCK, "someone-else", 3600, NOW)
    assert pipeline.run_pipeline(spark, landing, lake, clock=clock_at(12.1)) == {"status": "LOCKED"}
    assert not (lake / "bronze_materials").exists()                  # it did nothing at all
    assert pipeline.describe({"status": "LOCKED"}).startswith("another run holds")

    locks.release(spark, lake, pipeline.CHAIN_LOCK, "someone-else")

    def boom(*_a, **_k):
        raise RuntimeError("storage unavailable")

    monkeypatch.setattr(pipeline.bronze, "run", boom)
    with pytest.raises(RuntimeError):
        pipeline.run_pipeline(spark, landing, lake, clock=clock_at(13))
    assert locks.acquire(spark, lake, pipeline.CHAIN_LOCK, "next-run", 60, NOW + timedelta(hours=1, seconds=1)) is True


# ------------------------------------------------------------------------------------ a chain to test against

@pytest.fixture(scope="module")
def chain(spark, tmp_path_factory):
    base = tmp_path_factory.mktemp("reliability")
    landing, lake, feed = base / "landing", base / "lake", base / "feed"
    seed.seed(spark, lake, REFERENCE)
    write_landing(build(["S0", "S1", "S6", "S12", "S13"]), landing)
    writer = functools.partial(LocalFolderWriter, feed)
    summary = pipeline.run_pipeline(spark, landing, lake, pipeline.Params(run_quick_checks=True), clock=clock_at(12),
                                    writer_factory=writer)
    return {"spark": spark, "landing": landing, "lake": lake, "feed": feed, "writer": writer, "summary": summary}


def fingerprint(spark, lake, name, columns):
    """An order-independent checksum of the business columns (not load times or run ids)."""
    return table(spark, lake, name).agg(F.count("*").alias("n"), F.sum(F.hash(*columns)).alias("h")).first().asDict()


def test_the_invariant_checks_pass_on_a_healthy_chain(chain):
    result = chain["summary"]["checks"]
    assert result["failed"] == [] and result["passed"] >= 12


def test_replaying_silver_gold_and_assembly_from_scratch_gives_the_same_tables(chain):
    spark, lake = chain["spark"], chain["lake"]
    watch = [("silver_materials", ["event_id"]), ("gold_materials", ["material_number", "name", "product_key", "is_active"]),
             ("assembled_materials", ["material_number", "name", "product_key"])]
    before = {n: fingerprint(spark, lake, n, c) for n, c in watch}
    for control in (silver.CONTROL, gold.CONTROL):                   # forget what was processed ...
        shutil.rmtree(lake / control)
    silver.run(spark, lake)                                          # ... and replay everything
    gold.run(spark, lake)
    assembly.run(spark, lake)
    assert {n: fingerprint(spark, lake, n, c) for n, c in watch} == before
    assert checks.summarise(checks.run_checks(spark, lake))["failed"] == []


def test_the_checks_catch_a_duplicated_gold_row_and_a_missing_silver_row(chain, tmp_path):
    spark = chain["spark"]
    broken = tmp_path / "broken"
    shutil.copytree(chain["lake"], broken)
    dup = table(spark, broken, "gold_materials").limit(1)
    dup.write.format("delta").mode("append").save(str((broken / "gold_materials").resolve()))
    from delta.tables import DeltaTable

    victim = table(spark, broken, "silver_materials").select("event_id").first()["event_id"]
    DeltaTable.forPath(spark, str((broken / "silver_materials").resolve())).delete(f"event_id = '{victim}'")
    failed = checks.summarise(checks.run_checks(spark, broken))["failed"]
    assert any(f.startswith("one_row_per_key:gold_materials") for f in failed)
    assert any(f.startswith("silver_accounts_for_bronze:materials") for f in failed)


def test_reconcile_is_a_dry_run_that_names_who_is_owed_a_message(chain):
    spark, lake, landing = chain["spark"], chain["lake"], chain["landing"]
    assert set(product.reconcile(spark, lake)) <= {"UNCHANGED", "BLOCKED"}                # in sync after the run
    sent_before = len(list(chain["feed"].rglob("*.json")))

    newcomer = material("M0000300", "X", "created", at(13, 0), {
        "materialType": "MAT", "productKey": "P-10045", "isActive": True, "name": "Late arrival item",
        "distributionChannels": [channel("1000", "00", True, "PL01")]})
    newcomer = replace(newcomer, event_id="x-300", sequence=1950)
    write_landing([newcomer], landing)
    pipeline.run_pipeline(spark, landing, lake, clock=clock_at(14))                       # no writer: nothing is delivered
    assert product.reconcile(spark, lake).get("FULL") == 1                                # one material is owed ...
    assert len(list(chain["feed"].rglob("*.json"))) == sent_before                        # ... and the dry run sent nothing

    second = pipeline.run_pipeline(spark, landing, lake, clock=clock_at(15), writer_factory=chain["writer"])
    assert second["data_product"]["sent"] == 1                                           # the next run delivers exactly that one
    assert set(product.reconcile(spark, lake)) <= {"UNCHANGED", "BLOCKED"}
