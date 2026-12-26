# eventflow — a Medallion pipeline you can run on your laptop

A **fictional, fully runnable** example of an event-driven Medallion architecture: change events from four topics
land as raw files, then flow through **Bronze → Silver → Generic Gold → a consumer-specific data product** with
Spark and Delta Lake. It accompanies the blog series *"A Medallion Architecture That Survived Go-Live"*.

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
| Raw-file naming (ingestion contract) | `src/eventflow/ingestion` | done | 2 |
| Azure Function (Service Bus → Blob) | `ingestion/` | planned | 2 |
| **Bronze** (arrival cursor, idempotent MERGE, quarantine) | `src/eventflow/bronze` | **done, tested** | 3 |
| Silver, Generic Gold, assembly, data product, reliability, infra | — | planned | 4–11 |

## Quick start

Requires Python 3.10+ and Java 17 (for Spark).

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[spark,dev]"

python -m eventflow.generator.make_events --samples data/samples   # readable scenario documents
python -m eventflow.generator.make_events --landing lake/landing   # write the "blob" landing zone
python -m eventflow.bronze.loader --landing lake/landing --lake lake/delta
```

Or with `make`: `make setup`, `make test-fast` (no Spark), `make test`, `make demo`.
Behind a TLS-intercepting proxy Maven downloads can fail; run `make jars` once and the session uses those jars.

Expected `make demo` output (second run inserts nothing — that is the point of idempotency):

```
materials  files= 25 inserted= 22 duplicates= 1 quarantined= 2
products   files=  3 inserted=  3 duplicates= 0 quarantined= 0
...
materials  files=  0 inserted=  0 duplicates= 0 quarantined= 0
```

## The scenarios

One scenario per failure mode taught in the series. Each is a small JSON document in `data/samples/`.

| ID | Scenario | Teaches |
|---|---|---|
| S0 | One material's life | the running story |
| S1 | Sparse updates in one hour | batch collapse, forward-fill (Part 5) |
| S2 | Explicit `null` clear | presence-aware fill (Parts 4–5) |
| S3 | Duplicate delivery | idempotent MERGE (Part 3) ✔ |
| S4 | Late-arriving file in an old folder | arrival cursor vs folder scan (Part 3) ✔ |
| S5 | Malformed events | quarantine vs rejects (Parts 3–4) ✔ |
| S6 | Material arrives before its product | unresolved links (Parts 6, 9) |
| S7 | Out-of-scope material type | scope gate (Part 7) |
| S8 | Channel id `0` then `"00"` | key normalisation (Part 7) |
| S9 | Only a non-marketable channel | empty-list gate, pending ledger (Parts 7, 9) |
| S10 | Product key changes | `move` (Part 8) |
| S11 | Offline, then back online | deactivate / reactivation (Part 8) |
| S12 | Unmapped language | language drop (Part 6) |
| S13 | Calculated attributes | governed decimals (Part 7) |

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

1. *The problem and the architecture on one page* — `blog/01-the-problem-and-the-architecture.md`
2–12. coming soon (see the status table).

Licence: MIT.
