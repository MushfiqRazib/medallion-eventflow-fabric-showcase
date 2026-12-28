# eventflow — a Medallion pipeline you can run on your laptop

A **fictional, fully runnable** example of an event-driven Medallion architecture: change events from four topics
land as raw files, then flow through **Bronze → Silver → Generic Gold → a consumer-specific data product** with
Spark and Delta Lake. It accompanies the 5-part blog series *"A Medallion Architecture That Survived Go-Live"*.

The code runs locally, and the same modules run on **Microsoft Fabric**: thin notebooks (`fabric/notebooks/`) call them,
and data pipelines (`fabric/pipelines/`) orchestrate the notebooks against one lakehouse. *Same logic, packaged for
testing*: these are illustrative wrappers, not production notebooks.

> The company ("Acme Building Supplies"), the downstream consumer ("Catalog Hub"), every key, name and number are
> **invented**. The patterns come from production experience; no real data or system details are used.

```mermaid
flowchart LR
    SB["Service Bus<br/>4 topics"] --> FN["Azure Function<br/>(raw files only)"] --> BL[("Blob<br/>landing zone")]
    BL --> BR["Bronze<br/>immutable event log"] --> SI["Silver<br/>typed, event-grained"]
    SI --> GG["Generic Gold<br/>current state"] --> DP["Data product<br/>Catalog Hub JSON"]
```

## Status

| Layer | Folder | State | Series part |
|---|---|---|---|
| Fictional data + 14 scenarios | `src/eventflow/generator`, `data/samples` | done | 1 |
| Raw-file naming + ingestion handler | `src/eventflow/ingestion` | **done, tested** | 1 |
| Azure Function (Service Bus → Blob), 4 triggers | `ingestion/` | **done** (registration tested; deploy needs Azure) | 1 |
| Second Function App for a one-off bulk load (temporary topic, sequence number 0) | `ingestion_fullload/`, `tests/test_fullload.py` | **done** (ordering rule tested; deploy needs Azure) | 5 |
| **Bronze** (one Delta table per topic, arrival cursor, idempotent MERGE, quarantine) | `src/eventflow/bronze` | **done, tested** | 1 |
| **Silver** (config-driven, presence signal, Change Data Feed increments, rejects) | `src/eventflow/silver` | **done, tested** | 2 |
| **Generic Gold** (fold of Silver history, presence-aware forward-fill) | `src/eventflow/gold` | **done, tested** | 2 |
| **Assembly** (joins, unresolved-link ledger, translations from versioned reference data) | `src/eventflow/assembly`, `src/eventflow/reference` | **done, tested** | 2 |
| **Data product** (gates, hashed blocks, last-emitted state, full/delta, failure-reporting delivery) | `src/eventflow/product` | **done, tested** | 3 |
| **Reliability** (lease lock, idle gates from real inserts, `reconcile`, replay, invariant checks) | `src/eventflow/common/locks.py`, `checks.py`, `pipeline.py` | **done, tested** | 4 |
| **Hourly chain** as code (due check, idle skip, parameters) | `src/eventflow/pipeline.py` | **done, tested** | 5 |
| **Fabric** notebooks (15, generated) and pipeline definitions (6, sanitised) | `fabric/`, `src/eventflow/fabric*.py` | **done**; notebooks run locally in tests, Fabric-only code (`fabric.py`) is not executed here | 1–5 |
| **UAT-shaped dummy dataset** (20 materials, 10 products, 10 hierarchies) | `data/uat_replica`, `generator/replica.py` | **done, tested** | 1–2 |
| **Infrastructure** (Terraform for Azure and Fabric, due-flag SQL view) and diagram sources | `infra/terraform`, `fabric/sql`, `docs/diagrams` | **sketches**: not applied or validated against a subscription | 5 |

## Quick start

Requires Python 3.10+ and Java 17 (for Spark).

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[spark,dev]"

python -m eventflow.generator.make_events --samples data/samples   # readable scenario documents
python -m eventflow.generator.make_events --landing lake/landing   # write the "blob" landing zone
python -m eventflow.reference.seed --lake lake/delta                # governed language mappings
python -m eventflow.pipeline --landing lake/landing --lake lake/delta --out lake/feed   # Bronze, due check, Silver, Gold, assembly, feed
```

Each layer also has its own CLI (`python -m eventflow.bronze.loader`, `.silver.engine`, `.gold.engine`, `.assembly.engine`).

Or with `make`: `make setup`, `make test-fast` (no Spark), `make test`, `make demo`, `make replica` (the UAT-shaped dataset),
`make fabric` (regenerate the Fabric notebooks and pipeline definitions).
Behind a TLS-intercepting proxy Maven downloads can fail; run `make jars` once and the session uses those jars.

Expected `make demo` output (the second run finds nothing to do: idempotency plus the due check):

```
bronze        materials  files=26 inserted=23 duplicates=1 quarantined=2
bronze        products   files=3 inserted=3 duplicates=0 quarantined=0
...
due           silver=True generic_gold=True assembly=True data_product=True
silver        4 tables processed, 34 source rows
generic_gold  7 tables processed, 70 source rows
assembly      materials=12 open_unresolved_links=0
data_product  scenarios={'FULL': 10, 'BLOCKED': 2} sent=10 failed=0 open_pending=2
--- second hour: nothing new ---
bronze        materials  files=0 inserted=0 duplicates=0 quarantined=0
...
due           silver=False generic_gold=False assembly=False data_product=False
silver        not due: skipped
```

`make replica` ends with `assembly materials=20 open_unresolved_links=1`: one product points at a hierarchy that never arrives.

## The scenarios

One scenario per failure mode taught in the series. Each is a small JSON document in `data/samples/`.

| ID | Scenario | Teaches |
|---|---|---|
| S0 | One material's life | the running story |
| S1 | Sparse updates in one hour | batch collapse, forward-fill (Part 2) |
| S2 | Explicit `null` clear | presence-aware fill (Part 2) |
| S3 | Duplicate delivery | idempotent MERGE (Part 1) ✔ |
| S4 | Late-arriving file in an old folder | arrival cursor vs folder scan (Part 1) ✔ |
| S5 | Malformed events | quarantine vs rejects (Parts 1, 2) ✔ |
| S6 | Material arrives before its product | unresolved links (Parts 2, 4) |
| S7 | Out-of-scope material type | scope gate (Part 3) |
| S8 | Channel id `0` then `"00"` | key normalisation (Part 3) |
| S9 | Only a non-marketable channel | empty-list gate, pending ledger (Parts 3, 4) |
| S10 | Product key changes | `move` (Part 3) |
| S11 | Offline, then back online | deactivate / reactivation (Part 3) |
| S12 | Unmapped language | language drop (Part 2) |
| S13 | Calculated attributes | governed decimals (Part 3) |

## Layout

```
src/eventflow/generator/   scenarios.py (S0..S13), replica.py (UAT-shaped dummy data) + make_events.py (CLI)
ingestion/ ingestion_fullload/   the two Function Apps (hourly topics; temporary bulk-load topic)
src/eventflow/ingestion/   blob_naming.py (file-name contract) + handler.py (message -> wrapped raw file)
src/eventflow/bronze/      discovery.py (arrival cursor) + loader.py (one Delta table per topic)
src/eventflow/silver/      spec.py (configuration) + engine.py
src/eventflow/gold/        engine.py (fold of Silver history)
src/eventflow/assembly/    engine.py (joins, unresolved-link ledger)
src/eventflow/product/     engine.py (consumer rules, last-emitted state, full/delta messages)
src/eventflow/pipeline.py  the hourly chain: due check, idle skip, parameters
src/eventflow/common/      local Spark + Delta session; storage.py (logical table -> local path or Fabric Tables/)
src/eventflow/fabric*.py   Fabric-only helpers; generators for the notebooks and pipeline definitions
fabric/notebooks/          15 Fabric-format notebooks (generated, thin wrappers)
fabric/pipelines/          6 sanitised pipeline definitions (generated)
fabric/sql/                the due-flag view as T-SQL (illustrative)
infra/terraform/           Azure and Fabric infrastructure sketch
docs/diagrams/             Mermaid sources; `make diagrams` renders them to blog/images/*.png
data/uat_replica/          structure-only plan for the UAT-shaped dummy dataset
tests/                     one test per behaviour; `-m spark` tests start a local Spark
docs/                      architecture.md and ADRs
blog/                      the article drafts
```

## Design notes

* **Bronze is boring on purpose**: append-only, the landed document kept verbatim, one row per broker message, one table per topic.
* **Nothing is lost silently**: unreadable or conflicting files go to `bronze_<topic>_quarantine` with a reason.
* **Discovery uses arrival time, not folder dates** — see `docs/adr/0002-…` and `tests/test_discovery.py`.
* Decisions are recorded as ADRs in `docs/adr/` (append-only; superseded, never rewritten).

## Series

1. *Foundations: architecture, ingestion, Bronze* — `blog/01-act-1-foundations.md` (tag `act-1-foundations`)
2. *Modeling the truth: Silver, Generic Gold, assembly* — `blog/02-act-2-modeling-the-truth.md` (tag `act-2-modeling-the-truth`)
3. *Serving a consumer: the data product, full vs delta* — `blog/03-act-3-serving-a-consumer.md` (tag `act-3-serving-a-consumer`)
4. *Reliability and testing* — `blog/04-act-4-reliability-and-testing.md` (tag `act-4-reliability-and-testing`)
5. *The pipeline chain: orchestration, infrastructure, go-live, lessons* — `blog/05-act-5-the-pipeline-chain.md` (tag `act-5-the-pipeline-chain`)

Licence: MIT.
