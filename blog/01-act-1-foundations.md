# Why "latest event wins" silently destroys your data — and the foundations that prevent it

**Part 1 of 4 · Act I: Foundations · A Medallion architecture that survived go-live**
*The problem, the architecture on one page, ingestion, and the Bronze layer.*

> All companies, keys and numbers in this series are **fictional**. The patterns come from running a production
> pipeline; the data in the repo is invented. Code: `github.com/<you>/medallion-eventflow-showcase` · tag `act-1-foundations`.

![Hero: the architecture on one page](images/01-architecture.png)
<!-- Export docs/architecture.md mermaid diagram as a 2x PNG -->

**The series:** **1 Foundations** (architecture, ingestion, Bronze) · 2 Modeling the truth (Silver, Generic Gold, assembly) ·
3 Serving a consumer (the data product, full vs delta) · 4 Running it for real (reliability, testing, go-live, lessons).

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

The correct state after event 3 is: **everything from event 1, the new plant from event 2, and no building group.**

The obvious approach is "keep the latest event per material":

| After event 3 | Result |
|---|---|
| **Latest event wins** | `{ materialNumber: M0000100, buildingGroup: null }` — name, type, product, units and channels are **gone** |
| **Accumulate (what we need)** | full row, plant `PL02`, building group cleared |

No error. No warning. A row that looks fine and is wrong. Part 2 fixes this properly; for now, remember that **the
architecture has to make this class of bug structurally hard to write.**

---

## 1. The architecture on one page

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

### Four principles that shaped every decision

1. **One job per layer.** If you cannot say what a layer is for in one sentence, split it.
2. **Never lose, never duplicate.** Idempotent writes, quarantine instead of drop, cursors that move only after success.
3. **Generic truth, specific rules.** Anything one consumer asked for lives in the data-product layer.
4. **Write the decision down.** Every non-obvious choice becomes an ADR — with the alternative we rejected.

### Three decisions, and what we turned down

**Hourly batch instead of streaming.** The source updates on an hourly cycle; a real-time design would add cost and
complexity for no benefit. *Rejected: a streaming job per topic.*

**The function only writes files.** It receives a message and writes it, untouched, to Blob — no parsing rules, no
business logic. That keeps ingestion trivially restartable and makes every later layer **replayable** from raw files.
*Rejected: parsing and merging inside the function.*

**Two Gold layers.** A generic layer accumulates truth; a data-product layer applies one consumer's rules. When the
consumer decided "only two material types matter", exactly one layer changed. *Rejected: one Gold that emits the
consumer's JSON directly — fast to build, impossible to reuse.* (ADR-0001 in the repo.)

---

## 2. Ingestion: the file name is the contract

The function's whole job is `message in → file out`. What makes that safe is the **file name**:

```
materials/2026/01/10/08/M0000100_20260110T080000000000Z_seq1001_evt-0005.json
└topic┘ └─ folder: hour enqueued ─┘ └business key┘ └── event time ──┘ └seq┘ └event id┘
```

Three properties are baked in:

- **Deterministic.** The same message always maps to the same name, so a retry overwrites instead of piling up.
- **Self-describing.** Key, event time, broker sequence and event id are readable without opening the file.
- **A redelivery is a different file.** The broker delivers *at least once*. When it re-sends a message, the second
  delivery is stored as `…_d2.json` rather than silently overwriting. Deduplication is **Bronze's** job, not the
  function's — the function never decides what is a duplicate.

And one property you must *not* rely on: **the folder date.** It records the hour the broker *enqueued* the message,
not when the file became visible — a backlog or a retry can make the file arrive hours later. That distinction is the
whole of the Bronze section below.

### What the function does when things go wrong

| Situation | Behaviour | Why |
|---|---|---|
| Payload is not valid JSON | **still written**, key falls back to the message id | dropping it would hide the problem; Bronze quarantines it with a reason |
| Storage write fails | the function **raises** | the broker redelivers, then dead-letters after the maximum delivery count |
| Same delivery processed twice | same name, `overwrite=True` | a retry is idempotent |
| Broker redelivers | `_d2` file | whether it is a duplicate is Bronze's decision |

The logic lives in a plain Python handler (`process(delivery, writer)`), so all of this is unit-tested without Azure;
the Azure Function is a 30-line wrapper with one Service Bus trigger per topic.

---

## 3. Bronze: boring on purpose

Bronze is an append-only Delta table with one row per `(topic, event_id)`. The raw payload is stored **verbatim**,
next to lineage columns that let you trace any downstream value back to the exact file:

| Column | Why it exists |
|---|---|
| `event_id`, `topic`, `event_type`, `event_ts`, `sequence_number` | the envelope, parsed |
| `payload` | the raw JSON, untouched — Silver can always be rebuilt from it |
| `payload_sha256` | tells a harmless duplicate from a conflicting one |
| `source_file_path`, `blob_last_modified` | lineage and arrival time |
| `bronze_run_id`, `bronze_ingested_at` | which run wrote it, when |

### Spark turning point 1 — read whole files, and let Spark say when they arrived

```python
raw = (spark.read.format("text").option("wholetext", True).load(paths)
       .select(F.col("value").alias("raw"),
               F.col("_metadata.file_path").alias("source_file_path"),
               F.col("_metadata.file_modification_time").alias("blob_last_modified")))
```

One JSON document per file means `wholetext` (otherwise a pretty-printed payload becomes many rows). The first version
listed files in Python and joined their timestamps back to the rows by path string; it broke on `file:/` versus
`file:///` URIs. Spark's hidden **`_metadata`** column carries the file path and modification time per row, so the join —
and the bug — disappeared. That modification time is the *arrival time* the cursor below relies on.

### Guarantee 1 — re-reading never duplicates

Inserts are `MERGE … WHEN NOT MATCHED THEN INSERT`, keyed on `(topic, event_id)`:

```python
(DeltaTable.forPath(spark, bronze_path).alias("t")
   .merge(new_rows.alias("s"), "t.topic = s.topic AND t.event_id = s.event_id")
   .whenNotMatchedInsertAll()
   .execute())
```

Run the loader twice on the same files and the second run inserts nothing:

```
materials  files= 26 inserted= 23 duplicates= 1 quarantined= 2
...
materials  files=  0 inserted=  0 duplicates= 0 quarantined= 0
```

**Spark turning point 2 — `MERGE` is not enough on its own.** An insert-only `MERGE` has no opinion about two *source*
rows with the same id inside one batch: both are "not matched", both get inserted. So the batch is deduplicated first,
with a window and a content hash:

```python
first  = Window.partitionBy("env.id").orderBy("source_file_path")
ranked = good.withColumn("_rn", F.row_number().over(first))
unique, extra = ranked.where("_rn = 1"), ranked.where("_rn > 1")          # first file wins

winner = unique.select(F.col("env.id").alias("_id"), F.col("payload_sha256").alias("_sha"))
conflict = (extra.join(winner, extra["env.id"] == winner["_id"])
                 .where(F.col("payload_sha256") != F.col("_sha")))          # same id, different content
```

Identical copies are *duplicates* (counted, skipped). Copies that differ are *conflicts* (quarantined). The same check
runs against what Bronze already holds, so a redelivery next week is recognised too.

That `duplicates= 1` is scenario S3 — the broker redelivered a message. Same id, same payload hash: skipped, counted,
not stored twice.

### Guarantee 2 — nothing is dropped silently

Two other files in that run were **quarantined**: one truncated JSON, one envelope without an id. Each lands in
`bronze_quarantine` with a reason (`MALFORMED_JSON`, `MISSING_EVENT_ID`). A third reason, `EVENT_ID_CONFLICT`, is the
interesting one: *same event id, different content*. Bronze keeps the first, quarantines the second and lets a human
decide — it never overwrites history.

**Spark turning point 3 — a corrupt document is not a `NULL` struct.** Our first test expected `MALFORMED_JSON` for a
truncated file and got `MISSING_EVENT_ID`. In `PERMISSIVE` mode `from_json` returns a struct **of nulls**, not a null
struct, so "is the struct null?" never fires. Ask Spark to keep the raw text of anything it could not parse:

```python
env = F.from_json("raw", ENVELOPE_SCHEMA,
                  {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt"})   # schema has a `_corrupt STRING`
reason = (F.when(F.col("env._corrupt").isNotNull(), "MALFORMED_JSON")
           .when(F.col("env.id").isNull(), "MISSING_EVENT_ID"))
```

### Guarantee 3 — late files are found

The first design scanned "from the last processed folder". It looks right and fails silently:

```
09:05  event happens ──────────────────────────────┐
11:00  hourly run (cursor = 11:00)                 │ file is filed under the 09:00 folder…
13:05  …the file finally arrives ◀─────────────────┘ …but a folder scan from 11:00 never looks there
```

In a real pipeline a measurable share of files lands in folders hours older than their arrival (retries, backlogs,
delayed commits). A folder scan misses them **forever, with no error**. So Bronze keeps a **cursor on arrival time**
(the file's last-modified timestamp) and re-reads a small skew window behind it. The test in the repo reproduces the
miss and the fix:

```python
assert len(discover_new(root / "materials", cursor_us)) == 1       # arrival-time cursor sees it
assert naive_folder_scan(root / "materials", last_run) == []       # folder scan is hours too late
```

Two details that cost real time to learn:

- **The cursor is the run's *start* time, taken before listing, and written only after the topic loaded.** A file that
  lands mid-run is seen next time; a crashed run simply repeats its window.
- **Store the cursor as epoch microseconds in a `long`, not as a timestamp.** Collecting a Spark timestamp back into
  Python quietly applies the machine's local time zone. An integer cannot be misread.

### Two Spark settings that matter on small hourly batches

```python
SparkSession.builder.config("spark.sql.shuffle.partitions", "4")                  # default 200: pure overhead for MBs of data
    .config("spark.databricks.delta.properties.defaults.enableChangeDataFeed", "true")   # every new table can be read by commit
```

Hourly batches are tiny; the default 200 shuffle partitions would make every join and window a swarm of near-empty tasks.
And enabling Change Data Feed *by default* means Bronze needs no special handling for Part 2's incremental reads.

### What Bronze deliberately does not do

It does not parse business fields, filter, deduplicate *meaning*, or merge events. That is Silver's job — and the
reason Bronze can be trusted as the source of truth for replay.

---

## Trade-offs we accepted

- **More tables, more hops.** Five layers are more to operate than one big job. We pay that for replayability and one
  place for each kind of change.
- **Arrival-time discovery trusts the storage layer's last-modified time.** If that is ever unreliable, so is the cursor.
- **Quarantine needs an owner.** A quarantine table nobody reads is just a slower way to lose data.
- **Hourly latency.** Fine for this consumer; wrong for a fraud detector.

## See it work

```bash
git checkout act-1-foundations
make setup && make demo            # lands 36 events as 37 files, then runs every layer twice
cat data/samples/S0.json           # the material's life above, as events
```

The 14 scenarios (S0–S13) are reused in every later part: sparse updates in one hour, an explicit `null`, a key that is
`0` in one event and `"00"` in the next.

## Next

**Part 2 — Modeling the truth.** Silver types and filters each event and records *which fields it actually carried*;
Generic Gold accumulates those events into current state, so a three-field update can never overwrite an 80-field row;
then we join four topics that never arrive together.
