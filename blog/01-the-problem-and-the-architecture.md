# Why "latest event wins" silently destroys your data — and the architecture that fixes it

**Part 1 of 12 · A Medallion architecture that survived go-live**
*The problem, and the whole architecture on one page.*

> All companies, keys and numbers in this series are **fictional**. The patterns come from running a production
> pipeline; the data in the repo is invented. Code: `github.com/<you>/medallion-eventflow-showcase` · tag `part-01-architecture`.

![Hero: the architecture on one page](images/01-architecture.png)
<!-- Export docs/architecture.md mermaid diagram as a 2x PNG -->

---

## The problem in three sentences

A downstream catalogue wants a **correct, current, deduplicated JSON feed every hour**.
The source system does not send tables; it sends **sparse change events** across four topics — materials, products,
a product hierarchy and multilingual content — that arrive in no particular order.
An event stream is not a table, and treating it like one is how pipelines go quietly wrong.

## One material's life

Meet **M0000100**, a 12.5 mm plasterboard from the fictional *Acme Building Supplies*. Three events arrive over two hours:

| # | Time | Event | What it carries |
|---|---|---|---|
| 1 | 08:00 | `material.created` | everything: type, product, name, units, channels, a building-group code |
| 2 | 09:00 | `material.updated` | only the delivering plant of one channel: `PL01 → PL02` |
| 3 | 10:00 | `material.updated` | `"buildingGroup": null` — the code was removed |

The correct current state after event 3 is: **everything from event 1, the new plant from event 2, and no building group.**

Now the obvious approach — "keep the latest event per material":

| After event 3 | Result |
|---|---|
| **Latest event wins** | `{ materialNumber: M0000100, buildingGroup: null }` — name, type, product, units and channels are **gone** |
| **Accumulate (what we need)** | full row, plant `PL02`, building group cleared |

No error. No warning. A row that looks fine and is wrong. We will fix this properly in Part 5; today we only need to
know that **the architecture has to make this class of bug structurally hard to write.**

## The architecture on one page

```
Service Bus (4 topics)
   └─ Azure Function ── one raw file per event ──▶ Blob landing zone
                                                    └─ BRONZE   immutable log, idempotent
                                                        └─ SILVER   typed, one row per event
                                                            └─ GENERIC GOLD   current state per key
                                                                └─ DATA PRODUCT   hourly JSON for the consumer
```

| Layer | Grain | Its one job | What it must never do |
|---|---|---|---|
| Landing | one file per event | keep exactly what arrived | interpret it |
| **Bronze** | one row per `(topic, event_id)` | immutable raw log; idempotent; quarantine | change or drop a payload |
| **Silver** | one row per event and key | typed columns, filtering, rejects, a *presence signal* | merge events |
| **Generic Gold** | one row per business key | accumulate deltas into complete current state | contain one consumer's rules |
| **Data product** | one message per entity per hour | apply the consumer's rules; full vs delta | be the only copy of the truth |

## Four principles that shaped every decision

1. **One job per layer.** If you cannot say what a layer is for in one sentence, split it.
2. **Never lose, never duplicate.** Idempotent writes, quarantine instead of drop, cursors that move only after success.
3. **Generic truth, specific rules.** Anything one consumer asked for lives in the data-product layer.
4. **Write the decision down.** Every non-obvious choice becomes an ADR — with the alternative we rejected.

## Three decisions, and what we turned down

**Hourly batch instead of streaming.** The source system itself updates on an hourly cycle; a real-time design would
add cost and complexity for no benefit. *Rejected: a streaming job per topic.*

**The function only writes files.** The Azure Function receives a message and writes it, untouched, to Blob. No parsing
rules, no business logic. That keeps ingestion trivially restartable and makes every later layer **replayable** from raw
files. *Rejected: parsing and merging inside the function.*

**Two Gold layers.** The generic layer accumulates truth; the data-product layer applies one consumer's rules.
When that consumer decided "only two material types matter", exactly one layer changed.
*Rejected: one Gold that emits the consumer's JSON directly — fast to build, impossible to reuse.*
(ADR-0001 in the repo.)

## Trade-offs we accepted

- **More tables, more hops.** Five layers are more to operate than one big job. We pay that to get replayability and
  one place for each kind of change.
- **Eventual consistency between topics.** A material can arrive before its product. We join on business keys and track
  what has not resolved yet (Part 6) instead of pretending the topics are transactional.
- **Hourly latency.** Fine for this consumer; wrong for a fraud detector.

## See it work

```bash
git checkout part-01-architecture
python -m eventflow.generator.make_events --samples data/samples
cat data/samples/S0.json        # the material's life above, as events
```

The generator produces 14 scenarios (S0–S13). Every later part uses one of them: duplicate deliveries, late files,
explicit nulls, a key that is `0` in one event and `"00"` in the next.

## Next

**Part 2 — Ingestion: Service Bus → Azure Function → Blob.** Why the function never processes anything, how a file name
can carry the whole idempotency contract, and what happens when the broker delivers the same message twice.

*Series index: 1 Architecture · 2 Ingestion · 3 Bronze · 4 Silver · 5 Generic Gold · 6 Assembly & translations ·
7 The data product · 8 Full vs delta · 9 Reliability · 10 Testing · 11 Infrastructure & go-live · 12 Lessons.*
