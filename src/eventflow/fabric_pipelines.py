"""Sanitised definitions of the Fabric data pipelines that orchestrate the notebooks.

These are readable sketches of the activity graph (ids and connections are placeholders), generated so they can never
drift from the notebooks they call. Fabric runs them; the local equivalent is `eventflow.pipeline`.

    python -m eventflow.fabric_pipelines --out fabric/pipelines

Shape of the hourly chain (`pl_hourly_main`):

    nb_lock_acquire -> If lock acquired [
        Invoke pl_bronze -> nb_due_flags -> Refresh SQL analytics endpoint -> Lookup_Due
        -> If silver_due -> Invoke pl_silver -> If generic_gold_due -> Invoke pl_generic_gold
        -> If assembly_due -> Invoke pl_assembly -> If data_product_due -> Invoke pl_data_product
        -> If run_quick_checks -> nb_health_checks ]
    -> nb_lock_release (always)        and        Fail_if_chain_failed (only when the chain failed)
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

from eventflow import TOPICS

WORKSPACE = "{{workspace_id}}"       # placeholders: infrastructure code swaps in the ids of the target environment


def notebook_ref(name: str) -> str:
    return f"{{{{notebook:{name}}}}}"


def pipeline_ref(name: str) -> str:
    return f"{{{{pipeline:{name}}}}}"
SESSION_TAG = "eventflow-hourly"     # same tag everywhere: sequential notebooks then share one high-concurrency session


def _expr(expression: str, kind: str = "string") -> dict[str, Any]:
    return {"value": {"value": expression, "type": "Expression"}, "type": kind}


def _depends(*names: str, conditions: tuple[str, ...] = ("Succeeded",)) -> list[dict[str, Any]]:
    return [{"activity": n, "dependencyConditions": list(conditions)} for n in names]


def notebook(name: str, after: str | None = None, parameters: dict[str, Any] | None = None) -> dict[str, Any]:
    props: dict[str, Any] = {"notebookId": notebook_ref(name), "workspaceId": WORKSPACE, "sessionTag": SESSION_TAG}
    if parameters:
        props["parameters"] = parameters
    return {"name": name, "type": "TridentNotebook", "dependsOn": _depends(after) if after else [],
            "policy": {"timeout": "0.02:00:00", "retry": 0, "retryIntervalInSeconds": 120,
                       "secureOutput": False, "secureInput": False},
            "typeProperties": props}


def invoke(pipeline: str, after: str | None = None, parameters: dict[str, Any] | None = None) -> dict[str, Any]:
    return {"name": f"Invoke_{pipeline}", "type": "ExecutePipeline", "dependsOn": _depends(after) if after else [],
            "policy": {"secureInput": False},
            "typeProperties": {"pipeline": {"referenceName": pipeline_ref(pipeline), "type": "PipelineReference"},
                               "waitOnCompletion": True, "parameters": parameters or {}}}


def _chain(prefix: str) -> dict[str, Any]:
    acts, previous = [], None
    for topic in TOPICS:
        name = f"nb_{prefix}_{topic}"
        acts.append(notebook(name, previous, {"SHUFFLE_PARTITIONS": _expr("@pipeline().parameters.shuffle_partitions", "int")}))
        previous = name
    return {"properties": {"parameters": {"shuffle_partitions": {"type": "int", "defaultValue": 16}}, "activities": acts}}


def _layer(notebook_name: str) -> dict[str, Any]:
    return {"properties": {"parameters": {"shuffle_partitions": {"type": "int", "defaultValue": 16}},
                           "activities": [notebook(notebook_name, None, {
                               "SHUFFLE_PARTITIONS": _expr("@pipeline().parameters.shuffle_partitions", "int")})]}}


def _due_gate(flag: str, child: str, after: str) -> dict[str, Any]:
    return {"name": f"If_{flag}", "type": "IfCondition", "dependsOn": _depends(after),
            "typeProperties": {
                "expression": {"value": f"@equals(activity('Lookup_Due').output.firstRow.{flag}, true)", "type": "Expression"},
                "ifTrueActivities": [invoke(child, None, {
                    "shuffle_partitions": _expr("@pipeline().parameters.shuffle_partitions", "int")})]}}


def main_pipeline() -> dict[str, Any]:
    refresh = {"name": "Refresh_SQL_analytics_endpoint", "type": "WebActivity", "dependsOn": _depends("nb_due_flags"),
               "typeProperties": {"method": "POST", "body": "{}", "connection": "<fabric-rest-connection>",
                                  "url": "https://api.fabric.microsoft.com/v1/workspaces/<workspace-id>/sqlEndpoints/"
                                         "<sql-endpoint-id>/refreshMetadata"}}
    lookup = {"name": "Lookup_Due", "type": "Lookup", "dependsOn": _depends("Refresh_SQL_analytics_endpoint"),
              "typeProperties": {"source": {"type": "DataWarehouseSource",
                                            "sqlReaderQuery": "SELECT silver_due, generic_gold_due, assembly_due, "
                                                              "data_product_due FROM dbo.pipeline_due"},
                                 "firstRowOnly": True,
                                 "datasetSettings": {"type": "DataWarehouseTable",
                                                     "externalReferences": {"connection": "<sql-endpoint-connection>"}}}}
    due_notebook = notebook("nb_due_flags", "Invoke_pl_bronze", {
        "FORCE_RUN": _expr("@pipeline().parameters.force_run", "bool"),
        "DAILY_PASS_HOUR_UTC": _expr("@pipeline().parameters.daily_pass_hour_utc", "int"),
        "SHUFFLE_PARTITIONS": _expr("@pipeline().parameters.shuffle_partitions", "int")})
    shuffle = {"shuffle_partitions": _expr("@pipeline().parameters.shuffle_partitions", "int")}
    run_id = _expr("@pipeline().RunId")
    checks = {"name": "If_run_quick_checks", "type": "IfCondition", "dependsOn": _depends("If_data_product_due"),
              "typeProperties": {
                  "expression": {"value": "@pipeline().parameters.run_quick_checks", "type": "Expression"},
                  "ifTrueActivities": [notebook("nb_health_checks")]}}
    chain = [invoke("pl_bronze", None, shuffle), due_notebook, refresh, lookup,
             _due_gate("silver_due", "pl_silver", "Lookup_Due"),
             _due_gate("generic_gold_due", "pl_generic_gold", "If_silver_due"),
             _due_gate("assembly_due", "pl_assembly", "If_generic_gold_due"),
             _due_gate("data_product_due", "pl_data_product", "If_assembly_due"), checks]
    acquire = notebook("nb_lock_acquire", None, {
        "OWNER": run_id, "LEASE_SECONDS": _expr("@pipeline().parameters.lock_lease_seconds", "int")})
    guarded = {"name": "If_lock_acquired", "type": "IfCondition", "dependsOn": _depends("nb_lock_acquire"),
               "typeProperties": {
                   "expression": {"value": "@equals(json(activity('nb_lock_acquire').output.result.exitValue).acquired, true)",
                                  "type": "Expression"},
                   "ifTrueActivities": chain}}
    # release on success, failure or skip; owner-checked, so a run that never got the lock frees nothing
    release = notebook("nb_lock_release", None, {"OWNER": run_id})
    release["dependsOn"] = _depends("If_lock_acquired", conditions=("Succeeded", "Failed", "Skipped"))
    # the release step would otherwise be the only leaf and turn a failed chain into a green run
    fail = {"name": "Fail_if_chain_failed", "type": "Fail",
            "dependsOn": _depends("If_lock_acquired", conditions=("Failed",)),
            "typeProperties": {"message": "The hourly chain failed; the lock was released.", "errorCode": "CHAIN_FAILED"}}
    return {"properties": {
        "parameters": {"force_run": {"type": "bool", "defaultValue": False},
                       "daily_pass_hour_utc": {"type": "int", "defaultValue": 3},
                       "shuffle_partitions": {"type": "int", "defaultValue": 16},
                       "run_quick_checks": {"type": "bool", "defaultValue": False},
                       "lock_lease_seconds": {"type": "int", "defaultValue": 5400}},
        "activities": [acquire, guarded, release, fail]}}


def pipeline_files() -> dict[str, dict[str, Any]]:
    return {
        "pl_bronze": _chain("bronze"),
        "pl_silver": _chain("silver"),
        "pl_generic_gold": _chain("generic_gold"),
        "pl_assembly": _layer("nb_assembly"),
        "pl_data_product": _layer("nb_data_product"),
        "pl_hourly_main": main_pipeline(),
    }


def all_activities(activities: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Every activity, including those nested in If Conditions."""
    out: list[dict[str, Any]] = []
    for a in activities:
        out.append(a)
        out.extend(all_activities(a.get("typeProperties", {}).get("ifTrueActivities", [])))
    return out


def referenced_notebooks(definition: dict[str, Any]) -> set[str]:
    return {a["name"] for a in all_activities(definition["properties"]["activities"]) if a["type"] == "TridentNotebook"}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", type=Path, required=True)
    args = ap.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    for name, definition in pipeline_files().items():
        (args.out / f"{name}.json").write_text(json.dumps(definition, indent=2) + "\n", encoding="utf-8")
    print(f"{len(pipeline_files())} pipelines written to {args.out}")


if __name__ == "__main__":
    main()
