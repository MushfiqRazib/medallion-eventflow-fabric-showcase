"""Fabric notebooks as thin wrappers: generate them, and run them locally the way a pipeline would.

Each notebook is a few cells: a parameters cell, a setup cell and a run cell that calls the same module the local CLI
calls. The files use Fabric's notebook source format, so they can be committed to a Fabric-connected Git folder.

    python -m eventflow.fabric_notebooks --out fabric/notebooks      # (re)generate

`run_local` executes a notebook the way a pipeline does: the parameters cell runs with its defaults, then the pipeline's
base parameters override them in an injected cell, then the remaining cells run.
"""

from __future__ import annotations

import argparse
import re
from pathlib import Path
from typing import Any

from eventflow import TOPICS

LAKEHOUSE = "lh_eventflow"
HEADER = """# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse_name": "__LAKEHOUSE__",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }
""".replace("__LAKEHOUSE__", LAKEHOUSE)
CELL_META = """
# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
"""


def _markdown(text: str) -> str:
    return "\n# MARKDOWN ********************\n\n" + "\n".join(f"# {line}" if line else "#" for line in text.split("\n")) + "\n"


def _code(body: str, parameters: bool = False) -> str:
    marker = "PARAMETERS CELL" if parameters else "CELL"
    return f"\n# {marker} ********************\n\n{body.strip()}\n{CELL_META}"


def _params(topic: str | None, extra: str = "") -> str:
    lines = []
    if topic:
        lines.append(f'TOPIC = "{topic}"')
    lines += ['LAKE = "Tables"                   # the default lakehouse table area; a OneLake abfss:// URL also works',
              'LANDING = "Files/landing"         # where the Azure Function lands raw event files',
              'LISTING = "onelake"               # "onelake" lists with notebookutils; "local" lists a folder',
              'SHUFFLE_PARTITIONS = 16           # hourly batches are small']
    return "\n".join(lines) + extra


DUE_PARAMS = ("\nFORCE_RUN = False                  # run every layer whether or not it looks due"
              "\nDAILY_PASS_HOUR_UTC = 3           # one unconditional pass per day"
              "\nNOW = None                         # ISO timestamp override, for replays and tests")
LOCK_PARAMS = ("\nLOCK_NAME = \"hourly_chain\""
               "\nOWNER = \"\"                         # the pipeline passes its run id, so only the holder can release")
PRODUCT_PARAMS = ("\nOUTPUT = \"Files/feed\"             # where the consumer feed is written (a lakehouse folder)"
                  "\nALLOWED_TYPES = [\"MAT\"]           # the consumer's rules, as data"
                  "\nVALID_SALES_ORGS = [\"1000\", \"2000\"]"
                  "\nDESIGNATED_CHANNEL = \"00\""
                  "\nNOW = None                         # ISO timestamp override, for replays and tests")


def render(layer: str, topic: str | None) -> str:
    """The notebook source for one layer (and topic)."""
    title = f"{layer} / {topic}" if topic else layer
    scope = f"the `{topic}` topic" if topic else "all topics"
    docs = {
        "bronze": f"Load new raw event files of {scope} into its Bronze Delta table (idempotent, arrival-time cursor).",
        "silver": f"Parse Bronze rows of {scope} into typed, event-grained Silver tables (reads only new commits).",
        "generic_gold": f"Fold Silver history of {scope} into the current state per business key.",
        "assembly": "Join materials with products, hierarchy and translations; maintain the unresolved-link ledger.",
        "due": "Decide which layers have work and record it in `pipeline_due` for the pipeline's Lookup.",
        "data_product": "Apply the consumer's rules, compare with what it was last told, and deliver full or delta messages.",
        "lock_acquire": "Take the chain's lease lock; the pipeline skips the run when another run holds it.",
        "lock_release": "Free the chain's lock if this run still holds it.",
        "checks": "Run the invariant checks (one row per key, Silver accounts for Bronze, the ledger and the feed are in sync).",
    }
    imports = {
        "bronze": "from pathlib import Path\n\nfrom eventflow.bronze import loader\nfrom eventflow.common.spark import tune\n"
                  "from eventflow.fabric import landing_discover",
        "silver": "from eventflow.common.spark import tune\nfrom eventflow.silver import engine",
        "generic_gold": "from eventflow.common.spark import tune\nfrom eventflow.gold import engine",
        "assembly": "from eventflow.assembly import engine\nfrom eventflow.common.spark import tune",
        "due": "from datetime import datetime, timezone\n\nfrom eventflow import pipeline\nfrom eventflow.common.spark import tune",
        "data_product": ("import functools\nfrom datetime import datetime, timezone\nfrom pathlib import Path\n\n"
                         "from eventflow.common.spark import tune\nfrom eventflow.fabric import onelake_writer\n"
                         "from eventflow.ingestion.handler import LocalFolderWriter\n"
                         "from eventflow.product import engine"),
        "lock_acquire": "import uuid\nfrom datetime import datetime, timezone\n\nfrom eventflow.common import locks",
        "lock_release": "from eventflow.common import locks",
        "checks": "from eventflow import checks\nfrom eventflow.common.spark import tune",
    }
    setup = imports[layer] + "\n\ntune(spark, SHUFFLE_PARTITIONS)" if layer not in ("lock_acquire", "lock_release") else imports[layer]
    extra = ""
    if layer == "bronze":
        setup += '\ndiscover = landing_discover(LANDING) if LISTING == "onelake" else None'
        run = "summary = loader.run(spark, Path(LANDING), LAKE, topics=(TOPIC,), discover=discover)\nresult = summary[TOPIC]"
    elif layer == "silver":
        run = "summary = engine.run(spark, LAKE, topics=(TOPIC,))\nresult = summary.get(TOPIC, {})"
    elif layer == "generic_gold":
        run = "result = engine.run(spark, LAKE, topics=(TOPIC,))"
    elif layer == "assembly":
        run = "result = engine.run(spark, LAKE)"
    elif layer == "data_product":
        run = ("now = datetime.fromisoformat(NOW) if NOW else datetime.now(timezone.utc)\n"
               "rules = engine.FeedRules(tuple(ALLOWED_TYPES), tuple(VALID_SALES_ORGS), DESIGNATED_CHANNEL)\n"
               "if LISTING == \"onelake\":      # notebookutils exists on the driver only, so the (small) batch is written from there\n"
               "    factory, on_driver = onelake_writer(OUTPUT), True\n"
               "else:\n"
               "    factory, on_driver = functools.partial(LocalFolderWriter, Path(OUTPUT)), False\n"
               "result = engine.run(spark, LAKE, factory, now, rules, on_driver)")
        extra = PRODUCT_PARAMS
    elif layer == "lock_acquire":
        run = ("now = datetime.fromisoformat(NOW) if NOW else datetime.now(timezone.utc)\n"
               "owner = OWNER or uuid.uuid4().hex[:12]\n"
               "result = {\"acquired\": locks.acquire(spark, LAKE, LOCK_NAME, owner, LEASE_SECONDS, now), \"owner\": owner}")
        extra = LOCK_PARAMS + "\nLEASE_SECONDS = 5400                # a crashed run frees the lock by itself after this long\nNOW = None"
    elif layer == "lock_release":
        run = "result = {\"released\": locks.release(spark, LAKE, LOCK_NAME, OWNER)}"
        extra = LOCK_PARAMS
    elif layer == "checks":
        run = ("result = checks.summarise(checks.run_checks(spark, LAKE))\n"
               "if FAIL_ON_ERROR and result[\"failed\"]:\n"
               "    raise RuntimeError(\"; \".join(result[\"failed\"]))      # fail the activity, so the pipeline fails")
        extra = "\nFAIL_ON_ERROR = True"
    else:
        run = ("now = datetime.fromisoformat(NOW) if NOW else datetime.now(timezone.utc)\n"
               "result = pipeline.evaluate_due(spark, LAKE, pipeline.Params(FORCE_RUN, DAILY_PASS_HOUR_UTC), now)")
        extra = DUE_PARAMS
    return (HEADER + _markdown(f"# {title}\n\n{docs[layer]}\n\n"
                               "Thin wrapper: the logic lives in the `eventflow` package attached to the Fabric Environment.")
            + _code(_params(topic, extra), parameters=True) + _code(setup)
            + _code(run) + _code("import json\n\nfrom eventflow.fabric import exit_with\n\nexit_with(json.dumps(result, default=str))"))


def notebook_files() -> dict[str, str]:
    files = {f"nb_{layer}_{t}.py": render(layer, t) for layer in ("bronze", "silver", "generic_gold") for t in TOPICS}
    files["nb_assembly.py"] = render("assembly", None)
    files["nb_due_flags.py"] = render("due", None)
    files["nb_data_product.py"] = render("data_product", None)
    for layer in ("lock_acquire", "lock_release", "checks"):
        files[f"nb_{layer if layer != 'checks' else 'health_checks'}.py"] = render(layer, None)
    return files


# ----------------------------------------------------------------------------------- running them locally

_MARKER = re.compile(r"^# (PARAMETERS CELL|CELL|MARKDOWN|METADATA) \*{20}$")


def parse(text: str) -> list[tuple[str, str]]:
    """(kind, body) per cell; `# META` lines and METADATA blocks are dropped."""
    cells: list[tuple[str, list[str]]] = []
    for line in text.splitlines():
        m = _MARKER.match(line)
        if m:
            cells.append((m.group(1), []))
        elif cells:
            cells[-1][1].append(line)
    return [(kind, "\n".join(body).strip()) for kind, body in cells if kind != "METADATA"]


def run_local(path: Path, spark: Any, **base_parameters: Any) -> Any:
    """Run a notebook file the way a pipeline Notebook activity does and return its `result`."""
    ns: dict[str, Any] = {"spark": spark}
    for kind, body in parse(Path(path).read_text()):
        if kind == "MARKDOWN":
            continue
        exec(compile(body, str(path), "exec"), ns)  # noqa: S102 - running the notebook is the point
        if kind == "PARAMETERS CELL":     # the pipeline injects its base parameters right after this cell
            exec("\n".join(f"{k} = {v!r}" for k, v in base_parameters.items()), ns)  # noqa: S102
    return ns.get("result")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", type=Path, required=True)
    args = ap.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    for name, text in notebook_files().items():
        (args.out / name).write_text(text, encoding="utf-8")
    print(f"{len(notebook_files())} notebooks written to {args.out}")


if __name__ == "__main__":
    main()
