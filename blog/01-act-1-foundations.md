# Medallion Architecture on Fabric, Part 1: An Event Stream Is Not a Table — The Foundations

*Foundations of an hourly Azure and Fabric pipeline that went live in production: ingestion, Bronze, and the bugs that raise no error.*

**Part 1 of 5 · Act I: Foundations · Azure, Microsoft Fabric, Spark and Delta Lake**
*The problem, the architecture on one page, ingestion, and the Bronze layer.*

A few weeks ago, the hourly data pipeline I had been building for months went live in production. It has been running since, and this series is what I would have liked to read before I started.

The pipeline turns **sparse change events** from a source system into a **correct, current JSON feed for a downstream consumer, every hour**: Service Bus, an Azure Function, Blob storage, and then Bronze, Silver and Gold layers on a Microsoft Fabric lakehouse, with Spark and Delta Lake doing the work. It is not complicated technology. It is a lot of small decisions that are easy to get wrong without noticing, and the expensive part is that most of those mistakes raise no error.

I will not walk you through a product tour. Each part starts from a problem, shows the design that fixed it, shows the Spark or Delta code that carries it, and says what we turned down and why. Along the way you will meet:

- why "keep the latest event per key" quietly destroys data,
- how a cursor can lose files without a single error,
- how one key arriving as `0` and then as `"00"` splits a business entity in two,
- and how an hourly run gets to about ten minutes when nothing has changed.

Everything is reproducible. The company, the keys and the numbers are **fictional**, and the repo runs on your laptop.
The patterns are real; the data is not.

> All companies, keys and numbers in this series are **fictional**. The patterns come from running a production pipeline; the data in the repo is invented, and its *shape* (envelopes, sparse deltas, arrival patterns) is measured from a real test feed. Code: [https://github.com/MushfiqRazib/medallion-eventflow-fabric-showcase](https://github.com/MushfiqRazib/medallion-eventflow-fabric-showcase) · tag `act-1-foundations`.
>
> **About the Fabric parts.** The repo runs the same Spark and Delta code locally so you can try it. In Fabric the code is attached to a Spark Environment as a package and called from thin notebooks (`fabric/notebooks/`) that pipelines orchestrate (`fabric/pipelines/`). *Same logic, packaged for testing* — these are not our production notebooks.

![Hero: the architecture on one page](images/01-architecture.png)

**The series:** **1 Foundations** (architecture, ingestion, Bronze) · 2 Modeling the truth (Silver, Generic Gold, assembly) · 3 Serving a consumer (the data product, full vs delta) · 4 Reliability and testing · 5 The pipeline chain (orchestration, go-live, lessons).

---

## The problem in three sentences

A downstream catalogue wants a **correct, current, deduplicated JSON feed every hour**.
The source system does not send tables; it sends **sparse change events** across four topics — materials, products, a product hierarchy and multilingual content — that arrive in no particular order.
An event stream is not a table, and treating it like one is how pipelines go quietly wrong.

## One material's life

Meet **M0000100**, a 12.5 mm plasterboard from the fictional *Acme Building Supplies*. Three events arrive over two hours:

| # | Time  | Event                | What it carries                                                         |
| - | ----- | -------------------- | ----------------------------------------------------------------------- |
| 1 | 08:00 | `material.created` | everything: type, product, name, units, channels, a building-group code |
| 2 | 09:00 | `material.updated` | only the delivering plant of one channel:`PL01 → PL02`               |
| 3 | 10:00 | `material.updated` | `"buildingGroup": null` — the code was removed                       |

The correct state after event 3 is: **everything from event 1, the new plant from event 2, and no building group.**

The obvious approach is "keep the latest event per material":

| After event 3                       | Result                                                                                                              |
| ----------------------------------- | ------------------------------------------------------------------------------------------------------------------- |
| **Latest event wins**         | `{ materialNumber: M0000100, buildingGroup: null }` — name, type, product, units and channels are **gone** |
| **Accumulate (what we need)** | full row, plant `PL02`, building group cleared                                                                    |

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

| Layer                  | Grain                                           | Its one job                                             | What it must never do         |
| ---------------------- | ----------------------------------------------- | ------------------------------------------------------- | ----------------------------- |
| Landing                | one file per event                              | keep exactly what arrived                               | interpret it                  |
| **Bronze**       | one row per broker message, one table per topic | immutable raw log; idempotent; quarantine               | change or drop a payload      |
| **Silver**       | one row per event and key                       | typed columns, filtering, rejects, a *presence signal* | merge events                  |
| **Generic Gold** | one row per business key                        | accumulate deltas into complete current state           | contain one consumer's rules  |
| **Data product** | one message per change, full or delta           | apply the consumer's rules; full vs delta               | be the only copy of the truth |

### Four principles that shaped every decision

1. **One job per layer.** If you cannot say what a layer is for in one sentence, split it.
2. **Never lose, never duplicate.** Idempotent writes, quarantine instead of drop, cursors that move only after success.
3. **Generic truth, specific rules.** Anything one consumer asked for lives in the data-product layer.
4. **Write the decision down.** Every non-obvious choice becomes an ADR — with the alternative we rejected.

### Three decisions, and what we turned down

**Hourly batch instead of streaming.** The source updates on an hourly cycle; a real-time design would add cost and complexity for no benefit. *Rejected: a streaming job per topic.*

**The function only writes files.** It receives a message and writes it, untouched, to Blob — no parsing rules, no
business logic. That keeps ingestion trivially restartable and makes every later layer **replayable** from raw files.
*Rejected: parsing and merging inside the function.*

**Two Gold layers.** A generic layer accumulates truth; a data-product layer applies one consumer's rules. When the consumer decided "only two material types matter", exactly one layer changed. *Rejected: one Gold that emits the consumer's JSON directly — fast to build, impossible to reuse.* (ADR-0001 in the repo.)

### Where each layer lives in Fabric

One **lakehouse** (`lh_eventflow`) holds every layer; the layer is the table-name prefix. Delta tables sit under `Tables/`, the landing zone under `Files/` (a OneLake shortcut to the storage account works too). Every Delta table in the lakehouse is also exposed read-only through its **SQL analytics endpoint**, which is how a pipeline can ask a SQL question about the state of the data (Part 5).

![The lakehouse: landing files, Delta tables per layer, and the SQL analytics endpoint](images/01-lakehouse-map.png)

| Layer         | Delta tables (one lakehouse)                                                        | Fabric notebooks that write them |
| ------------- | ----------------------------------------------------------------------------------- | -------------------------------- |
| Bronze        | `bronze_<topic>` ×4, `bronze_<topic>_quarantine`, `bronze_control`           | `nb_bronze_<topic>` ×4        |
| Silver        | `silver_<topic>` (+ child tables), `silver_rejects`, `silver_control`         | `nb_silver_<topic>` ×4        |
| Generic Gold  | `gold_<entity>` per header and child, `gold_control`, `gold_unresolved_links` | `nb_generic_gold_<topic>` ×4  |
| Assembly      | `assembled_materials`, `ref_language_*`                                         | `nb_assembly`                  |
| Data product  | `feed_state`, `feed_pending` (+ the feed files under `Files/`)                | `nb_data_product`              |
| Orchestration | `pipeline_due`                                                                    | `nb_due_flags`                 |

The tables are linked by **commits, not by joins**: each layer remembers the last version of its source table it processed (`*_control` tables) and reads only what was committed after it. That association is the backbone of Parts 2 and 5.

---

## 2. Ingestion: the file name is the contract

The function's whole job is `message in → file out`. What makes that safe is the **file name**:

```
materials/2026/01/10/08/M0000100_20260110T080000000000Z_seq1001_evt-0008.json
└topic┘ └─ folder: hour enqueued ─┘ └business key┘ └── event time ──┘ └broker seq┘ └message id┘
```

Three properties are baked in:

- **Deterministic.** The same message always maps to the same name, so a retry overwrites instead of piling up.
- **Self-describing.** Key, event time, broker sequence and event id are readable without opening the file.
- **A redelivery is a different file.** The broker delivers *at least once*. When it re-sends a message, the second delivery is stored as `…_d2.json` rather than silently overwriting. Deduplication is **Bronze's** job, not the function's — the function never decides what is a duplicate.

And one property you must *not* rely on: **the folder date.** It records the hour the broker *enqueued* the message,
not when the file became visible — a backlog or a retry can make the file arrive hours later. That distinction is the whole of the Bronze section below.

### The landed file: the sender's message, wrapped — never changed

The function does not alter what the sender published. It wraps it in two metadata blocks so every later row can be traced to a broker message and a function run (data collapsed here; this is a dummy file from the repo):

```json
{
  "source_metadata": {
    "service_bus": { "message_id": "evt-0008", "sequence_number": 1001, "enqueued_time_utc": "2026-01-10T08:00:30+00:00",
                     "delivery_count": 1, "topic_name": "materials", "subscription_name": "eventflow-ingestion", "...": "..." },
    "event_envelope": { "id": "src-evt-0008", "specversion": "1.0", "type": "material.created",
                        "source": "acme-erp", "time": "2026-01-10T08:00:00Z" }
  },
  "ingestion_metadata": { "ingested_at_utc": "2026-01-10T08:00:30+00:00", "business_key": "M0000100",
                          "processing_node": "azure-function", "...": "..." },
  "data": { "materialNumber": "M0000100", "...": "..." }
}
```

| Block                              | Written by                          | Used for                                                                                                                           |
| ---------------------------------- | ----------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------- |
| `source_metadata.service_bus`    | the broker (copied by the function) | **identity and order**: `message_id` is the event id, `sequence_number` the order, `delivery_count` spots redeliveries |
| `source_metadata.event_envelope` | the sender (copied as sent)         | event type and business time                                                                                                       |
| `ingestion_metadata`             | the function                        | when and by which run the file was written                                                                                         |
| `data`                           | the sender (copied as sent)         | the business payload — Silver's input                                                                                             |

The event id is the **broker message id**, not the sender's own id, because one of our four topics did not carry a
sender id at all. A key you can rely on has to exist on every topic.

### What the function does when things go wrong

| Situation                     | Behaviour                                                 | Why                                                                       |
| ----------------------------- | --------------------------------------------------------- | ------------------------------------------------------------------------- |
| Payload is not valid JSON     | **still written**, key falls back to the message id | dropping it would hide the problem; Bronze quarantines it with a reason   |
| Storage write fails           | the function **raises**                              | the broker redelivers, then dead-letters after the maximum delivery count |
| Same delivery processed twice | same name,`overwrite=True`                              | a retry is idempotent                                                     |
| Broker redelivers             | `_d2` file                                              | whether it is a duplicate is Bronze's decision                            |

The logic lives in a plain Python handler (`process(delivery, writer)`), so all of this is unit-tested without Azure; the Azure Function is a 30-line wrapper with one Service Bus trigger per topic.

*One more trigger appears at go-live (Part 5): a temporary topic that carries a one-off bulk load of more than 350,000 material events. It gets its own small Function App (`ingestion_fullload/`) and the same handler; the only difference is a `full_load` flag that stamps sequence number 0 on every file, for a reason Part 2's Gold section explains.*

---

## 3. Bronze: boring on purpose

Bronze is an append-only Delta table **per topic** (`bronze_materials`, `bronze_products`, `bronze_hierarchy`, `bronze_content`) with one row per broker message. The landed document is stored **verbatim**,
next to lineage columns that let you trace any downstream value back to the exact file:

| Column                                                                                           | Why it exists                                                                                                   |
| ------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------- |
| `event_id` (= broker message id), `topic`, `event_type`, `event_ts`, `sequence_number` | the envelope, parsed                                                                                            |
| `broker_enqueued_at`, `delivery_count`, `function_ingested_at`                             | the *golden thread*: broker → function → Bronze                                                              |
| `payload`                                                                                      | the whole landed document, untouched — Silver can always be rebuilt from it                                    |
| `payload_sha256`                                                                               | hash of the **sender's** content (header + data), not the file: tells a harmless duplicate from a conflict |
| `source_file_path`, `blob_last_modified`                                                     | lineage and arrival time                                                                                        |
| `bronze_run_id`, `bronze_ingested_at`                                                        | which run wrote it, when                                                                                        |

**Why one table per topic.** Each topic gets its own notebook (`nb_bronze_materials`, …), its own quarantine table, and — most usefully — its own Delta version history. Silver pins and checkpoints *each* Bronze table separately, so a quiet topic is never re-read because a busy one committed. A topic can fail, be replayed or be backfilled alone.

### The Bronze notebook is a thin wrapper

This is the whole Fabric notebook for one topic (`fabric/notebooks/nb_bronze_materials.py`, trimmed):

```python
# --- parameters cell: the pipeline overrides these ---
TOPIC = "materials"; LAKE = "Tables"; LANDING = "Files/landing"; SHUFFLE_PARTITIONS = 16

# --- run cell ---
summary = loader.run(spark, Path(LANDING), LAKE, topics=(TOPIC,), discover=landing_discover(LANDING))
result = summary[TOPIC]                       # {'files': 26, 'inserted': 23, 'duplicates': 1, 'quarantined': 2}
exit_with(json.dumps(result))                 # the value the pipeline sees
```

The logic is the module `eventflow.bronze.loader`, unit-tested locally; the notebook only supplies parameters, a lakehouse path and a OneLake file lister. A tiny adapter (`common/storage.py`) turns a logical table name into either a local folder or `Tables/<name>`, so the identical code runs in both places.

### Spark turning point 1 — read whole files, and let Spark say when they arrived

```python
raw = (spark.read.format("text").option("wholetext", True).load(paths)
       .select(F.col("value").alias("raw"),
               F.col("_metadata.file_path").alias("source_file_path"),
               F.col("_metadata.file_modification_time").alias("blob_last_modified")))
```

One JSON document per file means `wholetext` (otherwise a pretty-printed payload becomes many rows). The first version listed files in Python and joined their timestamps back to the rows by path string; it broke on `file:/` versus `file:///` URIs. Spark's hidden **`_metadata`** column carries the file path and modification time per row, so the join — and the bug — disappeared. That modification time is the *arrival time* the cursor below relies on.

### Guarantee 1 — re-reading never duplicates

Inserts are `MERGE … WHEN NOT MATCHED THEN INSERT`, keyed on the broker message id:

```python
(DeltaTable.forPath(spark, bronze_path).alias("t")
   .merge(new_rows.alias("s"), "t.event_id = s.event_id")
   .whenNotMatchedInsertAll()
   .execute())
```

Run the loader twice on the same files and the second run inserts nothing:

```
materials  files= 26 inserted= 23 duplicates= 1 quarantined= 2
...
materials  files=  0 inserted=  0 duplicates= 0 quarantined= 0
```

**Spark turning point 2 — `MERGE` is not enough on its own.** An insert-only `MERGE` has no opinion about two *source* rows with the same id inside one batch: both are "not matched", both get inserted. So the batch is deduplicated first, with a window and a content hash:

```python
first  = Window.partitionBy("event_id").orderBy("source_file_path")
ranked = good.withColumn("_rn", F.row_number().over(first))
unique, extra = ranked.where("_rn = 1"), ranked.where("_rn > 1")          # first file wins

winner = unique.select(F.col("event_id").alias("_id"), F.col("payload_sha256").alias("_sha"))
conflict = (extra.join(winner, extra["event_id"] == winner["_id"])
                 .where(F.col("payload_sha256") != F.col("_sha")))          # same id, different content
```

Identical copies are *duplicates* (counted, skipped). Copies that differ are *conflicts* (quarantined). The same check runs against what Bronze already holds, so a redelivery next week is recognised too.

**What exactly is hashed matters.** The first version hashed the whole file. Once the function started adding broker and run metadata, every redelivery differed in `delivery_count` and `ingested_at_utc`, so a harmless duplicate looked like a conflict. The hash now covers only what the *sender* said — its event header and its `data`:

```python
content = F.sha2(F.concat_ws("\u0001", F.get_json_object("raw", "$.source_metadata.event_envelope"),
                                       F.get_json_object("raw", "$.data")), 256)
```

`get_json_object` re-serialises each sub-document compactly, so whitespace cannot change the hash either. A redelivery hashes the same; a changed business value does not.

That `duplicates= 1` is scenario S3 — the broker redelivered a message. Same id, same payload hash: skipped, counted, not stored twice.

### Guarantee 2 — nothing is dropped silently

Two other files in that run were **quarantined**: one truncated JSON, one document without a broker message id. Each lands in `bronze_materials_quarantine` with a reason (`MALFORMED_JSON`, `MISSING_EVENT_ID`). A third reason, `EVENT_ID_CONFLICT`, is the interesting one: *same event id, different content*. Bronze keeps the first, quarantines the second and lets a human decide — it never overwrites history.

**Spark turning point 3 — a corrupt document is not a `NULL` struct.** Our first test expected `MALFORMED_JSON` for a truncated file and got `MISSING_EVENT_ID`. In `PERMISSIVE` mode `from_json` returns a struct **of nulls**, not a null
struct, so "is the struct null?" never fires. Ask Spark to keep the raw text of anything it could not parse:

```python
env = F.from_json("raw", ENVELOPE_SCHEMA,            # nested: source_metadata.service_bus / event_envelope, plus `_corrupt STRING`
                  {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt"})
reason = (F.when(F.col("env._corrupt").isNotNull(), "MALFORMED_JSON")
           .when(F.col("env.source_metadata.service_bus.message_id").isNull(), "MISSING_EVENT_ID"))
```

### Guarantee 3 — late files are found

The first design scanned "from the last processed folder". It looks right and fails silently:

```
09:05  event happens ──────────────────────────────┐
11:00  hourly run (cursor = 11:00)                 │ file is filed under the 09:00 folder…
13:05  …the file finally arrives ◀─────────────────┘ …but a folder scan from 11:00 never looks there
```

In a real pipeline a measurable share of files lands in folders hours older than their arrival (retries, backlogs,
delayed commits). A folder scan misses them **forever, with no error**. So Bronze keeps a **cursor on arrival time** (the file's last-modified timestamp) and re-reads a small skew window behind it. The test in the repo reproduces the miss and the fix:

```python
assert len(discover_new(root / "materials", cursor_us)) == 1       # arrival-time cursor sees it
assert naive_folder_scan(root / "materials", last_run) == []       # folder scan is hours too late
```

Two details that cost real time to learn:

- **The cursor is the run's *start* time, taken before listing, and written only after the topic loaded.** A file that lands mid-run is seen next time; a crashed run simply repeats its window.
- **Store the cursor as epoch microseconds in a `long`, not as a timestamp.** Collecting a Spark timestamp back into Python quietly applies the machine's local time zone. An integer cannot be misread.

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

- **More tables, more hops.** Five layers are more to operate than one big job. We pay that for replayability and one place for each kind of change.
- **Arrival-time discovery trusts the storage layer's last-modified time.** If that is ever unreliable, so is the cursor.
- **Quarantine needs an owner.** A quarantine table nobody reads is just a slower way to lose data.
- **Hourly latency.** Fine for this consumer; wrong for a fraud detector.

## See it work

```bash
git checkout act-1-foundations
make setup && make demo            # lands 36 events as 37 files, then runs the hourly chain twice
cat data/samples/S0.json           # the material's life above, as events
ls fabric/notebooks fabric/pipelines   # the same logic as Fabric notebooks and pipeline definitions
```

The second run of the chain finds nothing to do (`due silver=False …`) — that is the idle gate Part 5 builds on.

The 14 scenarios (S0–S13) are reused in every later part: sparse updates in one hour, an explicit `null`, a key that is  `0` in one event and `"00"` in the next. A second, **UAT-shaped dummy dataset** (`data/uat_replica/`: 20 materials, 10 products, 10 hierarchies, about 70 translations) is generated from a structure-only plan measured on a real test feed — envelopes, sparse deltas, arrival delays and language ranks are real, every value is invented — and `make replica` runs it through the chain.

## Next

**Part 2 — Modeling the truth.** Silver types and filters each event and records *which fields it actually carried*;
Generic Gold accumulates those events into current state, so a three-field update can never overwrite an 80-field row; then we join four topics that never arrive together.
