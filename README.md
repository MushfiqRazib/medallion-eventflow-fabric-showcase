# eventflow — a Medallion pipeline you can run on your laptop

A **fictional, fully runnable** example of an event-driven Medallion architecture: change events from four topics
land as raw files, then flow through **Bronze → Silver → Generic Gold → a consumer-specific data product** with
Spark and Delta Lake. It accompanies the 4-part blog series *"A Medallion Architecture That Survived Go-Live"*.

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
| **Bronze** (arrival cursor, idempotent MERGE, quarantine) | `src/eventflow/bronze` | **done, tested** | 1 |
| **Silver** (config-driven, presence signal, Change Data Feed increments, rejects) | `src/eventflow/silver` | **done, tested** | 2 |
| **Generic Gold** (fold of Silver history, presence-aware forward-fill) | `src/eventflow/gold` | **done, tested** | 2 |
| **Assembly** (joins, unresolved-link ledger, translations from versioned reference data) | `src/eventflow/assembly`, `src/eventflow/reference` | **done, tested** | 2 |
| Data product, full vs delta | — | planned | 3 |
| Reliability, testing, infra, go-live | — | planned | 4 |

## Quick start

Requires Python 3.10+ and Java 17 (for Spark).

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[spark,dev]"

python -m eventflow.generator.make_events --samples data/samples   # readable scenario documents
python -m eventflow.generator.make_events --landing lake/landing   # write the "blob" landing zone
python -m eventflow.reference.seed --lake lake/delta                # governed language mappings
python -m eventflow.bronze.loader --landing lake/landing --lake lake/delta
python -m eventflow.silver.engine --lake lake/delta
python -m eventflow.gold.engine --lake lake/delta
python -m eventflow.assembly.engine --lake lake/delta
```

Or with `make`: `make setup`, `make test-fast` (no Spark), `make test`, `make demo`.
Behind a TLS-intercepting proxy Maven downloads can fail; run `make jars` once and the session uses those jars.

Expected `make demo` output (second run inserts nothing — that is the point of idempotency):

```
materials  files= 26 inserted= 23 duplicates= 1 quarantined= 2
products   files=  3 inserted=  3 duplicates= 0 quarantined= 0
...
materials  bronze_rows=23 rejects=1 silver_materials=22 silver_materials_channels=16 silver_materials_uoms=6
...
gold_materials                   silver_rows=22 keys=12     # 22 events fold into 12 current-state rows
...
assembled materials=12 open_unresolved_links=0
...
materials  files=  0 inserted=  0 duplicates= 0 quarantined= 0
materials  bronze_rows=0 skipped=True
gold_materials                   silver_rows=0 skipped=True
```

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
src/eventflow/generator/   scenarios.py (S0..S13) + make_events.py (CLI)
src/eventflow/ingestion/   blob_naming.py (the file-name contract)
src/eventflow/bronze/      discovery.py (arrival cursor) + loader.py (Spark/Delta)
src/eventflow/common/      local Spark + Delta session
tests/                     one test per behaviour; `-m spark` tests start a local Spark
docs/                      architecture.md and ADRs
blog/                      the article drafts
```

## Design notes

* **Bronze is boring on purpose**: append-only, raw payload kept verbatim, one row per `(topic, event_id)`.
* **Nothing is lost silently**: unreadable or conflicting files go to `bronze_quarantine` with a reason.
* **Discovery uses arrival time, not folder dates** — see `docs/adr/0002-…` and `tests/test_discovery.py`.
* Decisions are recorded as ADRs in `docs/adr/` (append-only; superseded, never rewritten).

## Series

1. *Foundations: architecture, ingestion, Bronze* — `blog/01-act-1-foundations.md` (tag `act-1-foundations`)
2. *Modeling the truth: Silver, Generic Gold, assembly* — planned
3. *Serving a consumer: the data product, full vs delta* — planned
4. *Running it for real: reliability, testing, go-live, lessons* — planned

Licence: MIT.
