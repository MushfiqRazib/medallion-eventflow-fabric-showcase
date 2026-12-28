# Modeling the truth: Silver, Generic Gold, and why a null is not a missing field

**Part 2 of 5 · Act II: Modeling the truth · A Medallion architecture that survived go-live**
*Silver that remembers what each event carried, Generic Gold that accumulates sparse deltas, and joining four topics that never arrive together.*

> Fictional data throughout. Code: `github.com/<you>/medallion-eventflow-showcase` · tag `act-2-modeling-the-truth`.
> **Status of this draft:** all three sections are written and backed by tests; diagrams still to export.

**The series:** 1 Foundations · **2 Modeling the truth** · 3 Serving a consumer · 4 Reliability and testing · 5 The pipeline chain.

---

## Where Part 1 left us

Bronze holds every event exactly as it arrived: immutable, idempotent, with nothing lost silently. The hard part starts
now. The events are **sparse deltas**, and a pipeline that treats them as table rows destroys data without an error.
Act II turns the log into a model you can trust, in three steps:

1. **Silver** — type each event and record *which fields it carried*.
2. **Generic Gold** — accumulate events into the complete current state per business key.
3. **Assembly** — join materials, products, hierarchy and translations that never arrive in order.

---

## 1. Silver: typed, event-grained — and honest about what each event said

### What Silver is for (and what it must not do)

Silver turns the raw JSON of each Bronze row into **typed columns, one row per event**. It does **not** merge events;
merging is Gold's job, and mixing the two is how history gets lost. Silver's contract:

| It does | It never does |
|---|---|
| parse to typed columns | combine two events into one row |
| normalise keys to one canonical form | decide what the "current" value is |
| record which fields each event carried | fail the batch because one event is bad |
| keep unusable events in `silver_rejects` with a reason | drop anything silently |

### Architect's decision: Silver is configuration, not code

Four topics, one engine. What differs per topic is a small **spec**:

```python
"materials": TopicSpec(
    business_key_field="materialNumber", business_key_col="material_number",
    header=(
        Col("material_type", "materialType"),
        Col("is_active", "isActive", "boolean"),
        Col("building_group_type", "buildingGroup", path="$.type"),
        Col("building_group_code", "buildingGroup", path="$.code"),
    ),
    children=(Child("silver_materials_channels", "distributionChannels", (
        Col("sales_org", "salesOrg"),
        Col("channel_id", "id", transform=pad2),
        Col("online_marketable", "onlineMarketable", "boolean"),
    ), key_cols=("sales_org", "channel_id")),),
)
```

Adding a field to a topic is **one line**. Nobody copies a parsing function, so nobody forgets to apply a fix in the
third copy. (The same idea scaled to four topics, each with child tables for units, channels or translations.)

### Engineer's technique 1: a presence signal from the raw JSON keys

Back to our plasterboard, event 3: `"buildingGroup": null`. After parsing, "the field was not in the event" and "the
field was sent as null" look the same — a NULL column — yet they mean *keep the old value* and *clear it*.

The fix is to ask the **JSON keys**, not the values. Parsing the event's `data` as `map<string,string>` keeps a key
with a null value, so a presence check is exact:

```python
keys = F.map_keys(F.from_json(F.get_json_object("payload", "$.data"), "map<string,string>"))
changed = F.array_compact(F.array(*[
    F.when(F.array_contains(keys, c.key), F.lit(c.name)) for c in spec.header]))
```

Every Silver row gets `changed_columns`. For the three events of M0000100:

| Event | What it carried | `changed_columns` |
|---|---|---|
| 1 `created` | everything | all header columns |
| 2 `updated` (plant of one channel) | a child array only | `[]` |
| 3 `updated` (`buildingGroup: null`) | an explicit null | `["building_group_type", "building_group_code"]` — and both values are NULL |

Event 2 and event 3 both leave header values NULL, but only event 3 *means* it. Part 2's Gold layer relies on exactly
this column. (ADR-0004.)

**Spark turning point — ask Spark what JSON actually does.** Before trusting `map<string,string>`, we ran a 10-line
experiment on a nasty payload. What matters:

| In the JSON | In the map | Consequence |
|---|---|---|
| `"buildingGroup": null` | key **present**, value `NULL` | presence is exact |
| `"id": 0` (integer) | `"0"` | numbers arrive as strings: cast and normalise yourself |
| `"id": "00"` | `"00"` | same type as above, different text |
| `"weight": {"value": 9.8, "unit": "KGM"}` | the **JSON text** `{"value":9.8,...}` | read it with `get_json_object(v, '$.value')` |

That table is why one generic engine can parse every topic without a typed schema per topic.

### Engineer's technique 2: canonical keys at parse time

The full load sends a channel id as the JSON **integer** `0`; deltas send the string `"00"`. Left alone, Gold would hold
two rows for one channel and send the wrong sales organisations downstream. Silver normalises the id **once, where it is
parsed**:

```python
def pad2(c): return F.lpad(c, 2, "0")        # 0 -> "00", "03" -> "03", "10" -> "10"
```

A test feeds both forms and asserts a single canonical value. Rule of thumb: *normalise keys at the first typed layer,
never in a consumer.*

### Engineer's technique 3: children are the same trick, one level down

A material carries arrays — distribution channels, units of measure. Each element is again a `map<string,string>`, so the
spec-driven value builder and the presence signal work unchanged:

```python
def _value(col, m):                                   # m = the map for an event (header) or an array element (child)
    v = m[col.key]
    if col.path:               v = F.get_json_object(v, col.path)        # nested value, e.g. "$.type"
    if col.dtype != "string":  v = v.cast(col.dtype)
    return col.transform(v) if col.transform else v                       # e.g. pad2 for channel ids

arr  = F.from_json(F.get_json_object("payload", "$.data.distributionChannels"), "array<map<string,string>>")
rows = base.select(*LINEAGE, bk, F.explode(arr).alias("_e"))              # one row per channel
```

A channel delta that carries only a plant id gets `changed_columns = [sales_org, channel_id, delivering_plant_id]` — the
channel's `onlineMarketable` is *omitted*, not cleared. Gold will rely on that.

### Engineer's technique 4: commit-aware incremental reads (Delta Change Data Feed)

How does Silver know what is new in Bronze? The tempting answer is `event_ts > last_ts`, and it is wrong: a file whose
event time is 09:05 can reach Bronze at 13:05 and the filter has long moved past it.

Silver instead stores the **last Bronze table version** it processed (per topic: each topic has its own Bronze table) and reads exactly the inserts committed after it:

```python
spark.read.format("delta").option("readChangeFeed", "true")
     .option("startingVersion", checkpoint + 1).option("endingVersion", latest)   # latest is pinned at run start
     .load(bronze_path).where("_change_type = 'insert'")
```

- **Completeness is structural**: every committed insert is read once, whatever its event time.
- **Pinned end version**: one run sees one consistent snapshot.
- **Checkpoint after the write**: a crash repeats the window, and idempotent writes (insert-if-absent `MERGE` on
  `event_id`) make the repeat harmless. Delete the checkpoint and you have a replay.

*Do not confuse this with storage-level change feeds: this is Delta's own table versioning.* (ADR-0003.)

### Rejects, not exceptions

A valid envelope whose `data` has no business key is a **business** problem, not a transport problem. Bronze keeps it;
Silver writes it to `silver_rejects` with `MISSING_BUSINESS_KEY` and carries on with the rest of the batch. Three tiers,
so nothing is lost and nothing masks anything else:

| Where | What lands there |
|---|---|
| `bronze_<topic>_quarantine` | cannot even be read (bad JSON, no broker message id, conflicting duplicate) |
| `silver_rejects` | readable but unusable (no business key) |
| Silver tables | usable |

### In Fabric: four Silver notebooks, one Silver pipeline

Silver runs as `nb_silver_materials`, `nb_silver_products`, `nb_silver_hierarchy` and `nb_silver_content`, chained by the
`pl_silver` pipeline. Each notebook is the same few lines with a different `TOPIC` parameter:

```python
summary = engine.run(spark, LAKE, topics=(TOPIC,))        # reads bronze_<topic> by commit, writes silver_<topic> (+ children)
result = summary.get(TOPIC, {})                           # {'bronze_rows': 41, 'silver_materials': 41, ...}
```

Three Fabric details are worth knowing:

- **Change Data Feed must exist when the table is created.** The session sets the Delta default
  (`spark.databricks.delta.properties.defaults.enableChangeDataFeed`) before the first write, so every new Bronze and Silver table
  can be read by commit. (Turning it on later only helps commits made after that.)
- **Sequential notebooks can share one Spark session.** All notebook activities carry the same *session tag*
  (`eventflow-hourly`) and use the same Environment, so the second and later notebooks skip Spark start-up. Parallel branches
  beyond the high-concurrency limit queue instead.
- **A `*_control` table is the association between layers.** `silver_control` holds one row per topic: the Bronze version
  Silver last finished. It is also what the due check compares against (Part 5).

### Trade-offs we accepted in Silver

- **Presence is per top-level key.** A nested object is replaced as a unit, which matches how this source behaves but
  would be wrong for a source that sends partial objects.
- **An empty child array equals an omitted one.** We cannot express "clear all channels".
- **Coupled to Delta.** Change Data Feed and versions are a Delta feature; the checkpoint also forces you to keep
  enough table history (`VACUUM` retention) for it.

---

## 2. Generic Gold: the current state is a fold of history

### The question Gold answers

*"What do we know about this entity right now?"* With sparse deltas the answer is never "the latest row". It is, **per
attribute, the value of the latest event that actually carried it.** Silver already tells us which events carried
what (`changed_columns`), so Gold's job is a clean piece of arithmetic.

### Three designs, one winner

| Design | What goes wrong |
|---|---|
| **Latest row wins** | every field the newest event did not carry is lost — M0000100 ends with one field |
| **Patch the Gold row with `COALESCE(new, existing)`** | several events in one batch collapse to the last one; an explicit null can never clear; an **older event arriving late overwrites newer data** |
| **Fold the history of the touched keys** *(chosen)* | recompute cost grows with a key's history |

We started with the second design in the real project and moved to the third after two bugs: a batch containing three
events for one key kept only the last event's fields, and late events needed per-attribute ordering we did not have.
(ADR-0005 in the repo.)

### Architect's decision: Gold is a pure function of history

For every key that has **new** Silver rows, Gold re-reads that key's **entire** Silver history, folds it, and replaces
the Gold row. The consequence is the property worth designing for:

> The result depends only on the events, never on the order they arrived in, on batch boundaries, or on how many times
> the job ran.

A test proves it: the same events delivered in one batch and in two batches **newest-first** produce identical Gold tables.

**The order key has a second job at go-live.** The fold orders each key's history by `sequence_number` first. A one-off bulk baseline (Part 5) is stamped with sequence number `0`, so it sorts
*before* every live event. The baseline therefore fills fields no live event ever sent, and can never overwrite something a live event said later, even when the baseline files arrive last.
`tests/test_fullload.py` shows exactly that: a seed arrives after two live updates and the live name still wins, while a field only the seed knew (a building group) is still filled.

### Engineer's technique: presence-aware forward-fill with a window

For each attribute, carry forward the value of the last event whose `changed_columns` contains it:

```python
ordered = Window.partitionBy(*keys).orderBy("sequence_number", "event_ts", "event_id")
so_far  = ordered.rowsBetween(Window.unboundedPreceding, Window.currentRow)

carried = [
    F.last(F.when(present(a), F.struct(F.col(a).alias("v"))), ignorenulls=True)
     .over(so_far).getField("v").alias(a)
    for a in attrs
]
```

The detail that makes it correct is the **struct box**. Plain `F.last(col, ignorenulls=True)` skips every null, so an
explicit `"buildingGroup": null` would be *ignored* and the old value would live on. Wrapping the value in a struct means:

| Event says | Boxed value | `last(ignorenulls)` |
|---|---|---|
| attribute omitted | `NULL` struct | skipped — keep looking back |
| attribute = `"T-445"` | `{v: "T-445"}` | taken |
| attribute = `null` | `{v: NULL}` — a **non-null struct holding null** | taken — this is the clear |

Then one `row_number()` over the newest-first window keeps a single row per key.

### The story, event by event

| After event | `name` | `building_group_code` | channel `00` plant |
|---|---|---|---|
| 1 `created` | Plasterboard 12.5 mm | T-445 | PL01 |
| 2 `updated` (plant only) | Plasterboard 12.5 mm | T-445 | **PL02** |
| 3 `updated` (`buildingGroup: null`) | Plasterboard 12.5 mm | **NULL** | PL02 |

"Latest event wins" after event 3 leaves `{materialNumber, buildingGroup: null}`. The test suite asserts both results
side by side.

Children work the same way, keyed by parent plus child key: the full load's channel row (`onlineMarketable: true`,
plant `PL01`) and a later delta row (plant `PL02` only) fold into **one** channel row with both facts — possible only
because Silver already gave `0` and `"00"` the same key.

### Incremental, but not by timestamp

Gold finds the touched keys the same way Silver finds new Bronze rows: it stores the last **Silver table version** it
processed and reads the inserts committed since (Change Data Feed), pinned to a version so the history read sees the
same snapshot. Delete the checkpoint and the whole table is rebuilt to the identical result.

The whole run is five lines of Spark:

```python
touched = increment.select(*keys).distinct().cache()                       # keys with new Silver rows
history = (silver_at(version)                                             # pinned: one consistent snapshot
           .join(F.broadcast(touched), list(keys)))                       # whole history, touched keys only
current = fold(history, keys, attrs)
(DeltaTable.forPath(spark, gold_path).alias("t").merge(current.alias("s"), cond)
    .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())          # replace by key, idempotent
```

Two details earn their keep. The **broadcast join** against the (small) set of touched keys prunes the history read to
exactly those keys. And **pinning the Silver version** means the history we fold cannot grow halfway through the run.

On the demo data one run folds **22 Silver material events into 12 Gold rows**; the second run reads nothing:

```
gold_materials    silver_rows=22 keys=12
gold_materials    silver_rows=0 skipped=True
```

### In Fabric: Generic Gold and assembly notebooks

`nb_generic_gold_<topic>` ×4 (pipeline `pl_generic_gold`) call `engine.run(spark, LAKE, topics=(TOPIC,))`; each Silver table has a
Gold twin (`silver_materials` → `gold_materials`, children likewise) and `gold_control` remembers the Silver version per
entity. `nb_assembly` (pipeline `pl_assembly`) then writes `assembled_materials` and the `gold_unresolved_links` ledger.
Because the layers are linked by table versions, the pipeline never passes data between notebooks — only parameters in,
a small JSON summary out (`notebook.exit`), and every notebook can be re-run alone.

### Trade-offs we accepted in Gold

- **Work grows with the history of touched keys**, not only with the new rows. Fine for tens of events per key; a key
  with thousands needs snapshot-plus-tail.
- **No deletes.** Omitting something never removes it.
- **Correctness leans on Silver's presence signal.** Rows without it fall back to "non-null counts as present".

---

## 3. Assembly: joining topics that never arrive together

### The problem

Materials, products, hierarchy and translations come from four topics with **no shared transaction**. A material can
arrive hours before the product it points to. We have two ways to be wrong: pretend the join always succeeds (silent
`NULL`s), or fail the run (one late product blocks everything).

### Architect's decision: eventual consistency, made visible

Join on **business keys only** against whatever Generic Gold holds *right now*, and write every link that does not resolve
into a ledger. Nothing is guessed, nothing blocks, and the next run resolves it automatically.

```python
mat = mat.join(product, mat["product_key"] == product["_k"], "left")        # material -> product
mat = mat.join(hierarchy, mat["_hid"] == hierarchy["_k"], "left")           # product  -> hierarchy
```

Children (channels, units) become **sorted arrays** of structs, so the output is repeatable run to run:

```python
df.groupBy("material_number").agg(
    F.sort_array(F.collect_list(F.struct(*sort_keys_first, *other_cols))).alias("channels"))
```

`collect_list` has no ordering guarantee; putting the key columns first in the struct makes `sort_array` order by them.

### The unresolved-link ledger, in one `MERGE`

```python
(DeltaTable.forPath(spark, ledger).alias("t")
   .merge(unresolved_now.alias("s"), "t.material_number = s.material_number AND t.link_type = s.link_type")
   .whenMatchedUpdate(set={"unresolved_key": "s.unresolved_key", "last_seen_at": "current_timestamp()", "resolved_at": "NULL"})
   .whenNotMatchedInsert(values={...})
   .whenNotMatchedBySourceUpdate(condition="t.resolved_at IS NULL", set={"resolved_at": "current_timestamp()"})
   .execute())
```

Three behaviours from one statement: a link seen now is **opened or re-opened**; a link seen before and **not** in the
current set (`NOT MATCHED BY SOURCE`) is **closed** with a timestamp; nothing is ever deleted. The test walks it:
material `M0000106` arrives pointing at product `P-10099` → one open link; the product arrives four hours later → the link
closes and the assembled row now carries the product and its hierarchy.

### Translations are governed data, not code

Language rules change for business reasons, so they live in **versioned reference tables**, loaded idempotently from CSV
and selected by name: `mapping_version`, `is_active`, never edited in place. The rules themselves, each a few lines of Spark:

**1. Canonical locale, one winner, unknown languages dropped.** Two SAP codes can map to one locale (`EN` and `GB` both
become `eng_GLO`), and a code with no mapping must not leak downstream:

```python
joined = desc.join(F.broadcast(code_map), desc["language"] == code_map["sap_code"], "inner")   # unmapped codes vanish here
newest = Window.partitionBy("content_id", "epim_locale").orderBy(F.col("sequence_number").desc(), F.col("event_id").desc())
winner = joined.withColumn("_rn", F.row_number().over(newest)).where("_rn = 1")
```

**2. Broadcast root to dialect — explicit always wins.** `deu_DEU` is copied to `deu_AUT` and `deu_CHE`, unless the source
sent `deu_AUT` itself. A priority column and one window settle every conflict:

```python
copies = explicit.join(F.broadcast(bmap), explicit["lang"] == bmap["root_locale"]) \
                 .select("content_id", F.col("target_locale").alias("lang"), "value").withColumn("priority", F.lit(1))
both   = explicit.withColumn("priority", F.lit(0)).unionByName(copies)
best   = Window.partitionBy("content_id", "lang").orderBy("priority")
result = both.withColumn("_rn", F.row_number().over(best)).where("_rn = 1")
```

**3. Not everything is broadcast.** Material names are; product and hierarchy names are **not**, and only `eng_GLO` and
`deu_DEU` pass. The source sends those two and nothing else, so a broadcast would invent values it never sent. Showing it on
the demo data: the product name arrives in EN, DE and FR; the output keeps EN and DE.

### The performance turning point: build the lookups once

The first implementation called a `content_lookup(type)` function for every join. Each call re-read the content tables
and the reference tables — dozens of Delta scans for one assembly. The fix is to resolve *all* content types in one pass,
cache the result, and let every join filter it:

```python
lookups = hdr.join(arrays, "content_id", "left").select("content_type", "content_value", "translations").cache()
lookups.write.format("noop").mode("overwrite").save()          # materialise the cache with exactly one pass

def weave(df, lookups, content_type, join_key, out_col):
    lk = (lookups.where(F.col("content_type") == content_type)                 # a fresh projection per call = new column ids,
                 .select(F.col("content_value").alias("_jk"), F.col("translations").alias(out_col)))   # so one frame joins many times
    return df.join(lk, join_key == lk["_jk"], "left").drop("_jk")
```

Two small but real lessons: the `noop` format forces evaluation **without writing anything**, which is the cheapest way to
fill a cache; and the cache must live until the *write* has run, because a Spark plan is lazy — unpersisting it inside the
function that builds the plan frees it before it is ever used.

### Hierarchy names are joined by prefix

Hierarchy content is keyed by a *prefix* of the product's hierarchy id: `H01`, `H01-20`, `H01-20-300` are the type,
family and group names. No hierarchy-table join is needed:

```python
segments = F.split(F.col("_hid"), "-")
for content_type, depth, out in (("Hierarchy Type", 1, ...), ("Hierarchy Family", 2, ...), ("Hierarchy Group", 3, ...)):
    mat = weave(mat, lookups, content_type, F.concat_ws("-", F.slice(segments, 1, depth)), out)
```

### One evaluation, one write

The assembled table is rebuilt in full every run — one plan, one `overwrite`. It is small compared with the history it
summarises, and a full rebuild makes the table a pure function of Gold: no drift to repair.

### Trade-offs we accepted in assembly

- **A full rebuild every run.** Simple and always right; it stops being free when the material count is in the millions.
- **Eventual consistency is visible, not solved.** A material with an unresolved product is emitted without it until the
  product arrives (the next layer decides whether that is sendable).
- **Reference data is a dependency.** A missing mapping version means no translations, so the run should fail loudly
  rather than assemble empty names.

---

## See it work

```bash
git checkout act-2-modeling-the-truth
make setup && make demo          # the hourly chain (Bronze, due check, Silver, Gold, assembly), twice
make replica                     # the UAT-shaped dummy dataset: 20 materials, 10 products, 10 hierarchies
```

The replica run ends with `assembly materials=20 open_unresolved_links=1`: one product points at a hierarchy that never
arrives, so its material stays in the ledger — visible, not hidden. (A second product arrives hours after its material and
resolves on a later hour; `tests/test_replica.py` asserts both.)

In Fabric the layers of this article are `nb_silver_*`, `nb_generic_gold_*` and `nb_assembly`, orchestrated by `pl_silver`,
`pl_generic_gold` and `pl_assembly` (`fabric/pipelines/`).

## Next

**Part 3 — Serving a consumer.** The data product: business rules as code with a rule catalogue, and how to send only
what changed by diffing against what the consumer already has.
