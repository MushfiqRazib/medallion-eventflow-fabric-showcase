import functools
import json
from pathlib import Path

import pytest

from eventflow import TOPICS
from eventflow.fabric_notebooks import notebook_files, parse
from eventflow.fabric_pipelines import all_activities, pipeline_files, referenced_notebooks

ROOT = Path(__file__).parents[1]
REFERENCE = ROOT / "data" / "reference"


# ------------------------------------------------------------------------------------ no Spark needed

def test_committed_notebooks_match_the_generator():
    for name, text in notebook_files().items():
        assert (ROOT / "fabric" / "notebooks" / name).read_text() == text, f"{name} is stale: run `make fabric`"


def test_committed_pipelines_match_the_generator():
    for name, definition in pipeline_files().items():
        committed = json.loads((ROOT / "fabric" / "pipelines" / f"{name}.json").read_text())
        assert committed == definition, f"{name} is stale: run `make fabric`"


def test_notebook_has_a_parameters_cell_and_valid_python():
    for name, text in notebook_files().items():
        cells = parse(text)
        assert [k for k, _ in cells].count("PARAMETERS CELL") == 1, name
        for kind, body in cells:
            if kind in ("CELL", "PARAMETERS CELL"):
                compile(body, name, "exec")


def test_there_is_one_bronze_notebook_per_topic():
    assert {f"nb_bronze_{t}.py" for t in TOPICS} <= set(notebook_files())


def test_every_notebook_a_pipeline_calls_exists():
    available = {n.removesuffix(".py") for n in notebook_files()}
    for name, definition in pipeline_files().items():
        assert referenced_notebooks(definition) <= available, name


def _assert_acyclic(name: str, acts: dict) -> None:
    seen: set[str] = set()

    def visit(n: str, path: tuple[str, ...] = ()) -> None:
        assert n not in path, f"{name}: cycle at {n}"
        if n in seen:
            return
        seen.add(n)
        for d in acts[n]["dependsOn"]:
            visit(d["activity"], (*path, n))

    for n in acts:
        visit(n)


def _scopes(activities):
    """The top-level list and every If branch: dependencies only reach inside their own scope."""
    yield activities
    for a in activities:
        yield from _scopes(a.get("typeProperties", {}).get("ifTrueActivities", []))


def test_activity_dependencies_resolve_and_the_chain_is_acyclic():
    for name, definition in pipeline_files().items():
        for scope in _scopes(definition["properties"]["activities"]):
            acts = {a["name"]: a for a in scope}
            for a in acts.values():
                for dep in a["dependsOn"]:
                    assert dep["activity"] in acts, f"{name}: {a['name']} depends on a missing activity"
            _assert_acyclic(name, acts)


def test_the_main_pipeline_gates_each_layer_on_a_flag_the_due_notebook_writes():
    top = pipeline_files()["pl_hourly_main"]["properties"]["activities"]
    main = all_activities(top)
    flags = {a["name"].removeprefix("If_") for a in main if a["type"] == "IfCondition" and a["name"].endswith("_due")}
    assert flags == {"silver_due", "generic_gold_due", "assembly_due", "data_product_due"}
    lookup = next(a for a in main if a["name"] == "Lookup_Due")
    assert all(f in lookup["typeProperties"]["source"]["sqlReaderQuery"] for f in flags)
    chain = next(a for a in top if a["name"] == "If_lock_acquired")["typeProperties"]["ifTrueActivities"]
    order = [a["name"] for a in chain]
    assert order.index("nb_due_flags") < order.index("Refresh_SQL_analytics_endpoint") < order.index("Lookup_Due")


def test_the_chain_runs_under_a_lock_that_is_always_released_and_a_failure_still_fails_the_run():
    top = {a["name"]: a for a in pipeline_files()["pl_hourly_main"]["properties"]["activities"]}
    assert set(top) == {"nb_lock_acquire", "If_lock_acquired", "nb_lock_release", "Fail_if_chain_failed"}
    release_conditions = set(top["nb_lock_release"]["dependsOn"][0]["dependencyConditions"])
    assert release_conditions == {"Succeeded", "Failed", "Skipped"}
    assert top["Fail_if_chain_failed"]["dependsOn"][0]["dependencyConditions"] == ["Failed"]
    assert "nb_health_checks" in referenced_notebooks(pipeline_files()["pl_hourly_main"])


# ------------------------------------------------------------------------------------ Spark

@pytest.mark.spark
def test_notebooks_run_locally_in_pipeline_order_and_agree_with_the_pipeline_module(spark, tmp_path):
    pytest.importorskip("delta")
    from eventflow import pipeline
    from eventflow.fabric_notebooks import run_local
    from eventflow.generator.make_events import write_landing
    from eventflow.generator.scenarios import build
    from eventflow.ingestion.handler import LocalFolderWriter
    from eventflow.reference import seed
    from helpers import clock_at, table

    landing = tmp_path / "landing"
    write_landing(build(["S0", "S1", "S6", "S12"]), landing)

    # A: the notebooks, each with the base parameters a pipeline would inject
    lake_a = str(tmp_path / "lake_a")
    seed.seed(spark, Path(lake_a), REFERENCE)
    base = {"LAKE": lake_a, "LANDING": str(landing), "LISTING": "local"}
    nb = ROOT / "fabric" / "notebooks"
    for topic in TOPICS:
        out = run_local(nb / f"nb_bronze_{topic}.py", spark, TOPIC=topic, **base)
        assert out["files"] > 0
    flags = run_local(nb / "nb_due_flags.py", spark, **base, NOW="2026-01-10T20:00:00+00:00")
    assert flags == {"silver": True, "generic_gold": True, "assembly": True, "data_product": True}
    for layer in ("silver", "generic_gold"):
        for topic in TOPICS:
            run_local(nb / f"nb_{layer}_{topic}.py", spark, TOPIC=topic, **base)
    assert run_local(nb / "nb_assembly.py", spark, **base)["materials"] > 0
    feed_a = tmp_path / "feed_a"
    sent = run_local(nb / "nb_data_product.py", spark, OUTPUT=str(feed_a), **base)
    assert sent["sent"] > 0 and sent["failed"] == 0 and any(feed_a.rglob("*.json"))
    assert run_local(nb / "nb_health_checks.py", spark, **base)["failed"] == []

    # the lock notebooks: the second run stands down, and only the holder can release
    assert run_local(nb / "nb_lock_acquire.py", spark, OWNER="run-1", **base)["acquired"] is True
    assert run_local(nb / "nb_lock_acquire.py", spark, OWNER="run-2", **base)["acquired"] is False
    assert run_local(nb / "nb_lock_release.py", spark, OWNER="run-2", **base)["released"] is False
    assert run_local(nb / "nb_lock_release.py", spark, OWNER="run-1", **base)["released"] is True

    # B: the same chain as one local call
    lake_b = tmp_path / "lake_b"
    seed.seed(spark, lake_b, REFERENCE)
    feed_b = tmp_path / "feed_b"
    first = pipeline.run_pipeline(spark, landing, lake_b, clock=clock_at(12),
                                  writer_factory=functools.partial(LocalFolderWriter, feed_b))
    for t in ("materials", "content"):
        assert table(spark, Path(lake_a), f"bronze_{t}").count() == table(spark, lake_b, f"bronze_{t}").count()
    assert table(spark, Path(lake_a), "assembled_materials").count() == table(spark, lake_b, "assembled_materials").count()
    assert first["due"] == {"silver": True, "generic_gold": True, "assembly": True, "data_product": True}
    assert first["data_product"]["sent"] == sent["sent"]                       # notebook and pipeline agree

    # a second hour with nothing new: Bronze reads nothing, and no downstream layer is due
    factory = functools.partial(LocalFolderWriter, feed_b)
    second = pipeline.run_pipeline(spark, landing, lake_b, clock=clock_at(12.02), writer_factory=factory)
    assert sum(s["inserted"] for s in second["bronze"].values()) == 0
    assert second["due"] == {"silver": False, "generic_gold": False, "assembly": False, "data_product": False}
    assert {second[s] for s in ("silver", "generic_gold", "assembly", "data_product")} == {"NOT_DUE"}
    forced = pipeline.run_pipeline(spark, landing, lake_b, pipeline.Params(force_run=True), clock=clock_at(12.04),
                                   writer_factory=factory)
    assert forced["assembly"] != "NOT_DUE" and forced["data_product"]["sent"] == 0   # forced run, nothing changed: nothing sent
