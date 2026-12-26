# Modeling the truth: Silver, Generic Gold, and why a null is not a missing field

**Part 2 of 4 · Act II: Modeling the truth · A Medallion architecture that survived go-live**
*Silver that remembers what each event carried, Generic Gold that accumulates sparse deltas, and joining four topics that never arrive together.*

> Fictional data throughout. Code: `github.com/<you>/medallion-eventflow-showcase` · tag `act-2-modeling-the-truth`.
> **Status of this draft:** section 1 (Silver) is complete and backed by tests; sections 2–3 are outlined and get written as the code lands.

**The series:** 1 Foundations · **2 Modeling the truth** · 3 Serving a consumer · 4 Running it for real.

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

### Engineer's technique 2: canonical keys at parse time

The full load sends a channel id as the JSON **integer** `0`; deltas send the string `"00"`. Left alone, Gold would hold
two rows for one channel and send the wrong sales organisations downstream. Silver normalises the id **once, where it is
parsed**:

```python
def pad2(c): return F.lpad(c, 2, "0")        # 0 -> "00", "03" -> "03", "10" -> "10"
```

A test feeds both forms and asserts a single canonical value. Rule of thumb: *normalise keys at the first typed layer,
never in a consumer.*

### Engineer's technique 3: commit-aware incremental reads (Delta Change Data Feed)

How does Silver know what is new in Bronze? The tempting answer is `event_ts > last_ts`, and it is wrong: a file whose
event time is 09:05 can reach Bronze at 13:05 and the filter has long moved past it.

Silver instead stores the **last Bronze table version** it processed and reads exactly the inserts committed after it:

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
| `bronze_quarantine` | cannot even be read (bad JSON, no event id, conflicting duplicate) |
| `silver_rejects` | readable but unusable (no business key) |
| Silver tables | usable |

### Trade-offs we accepted in Silver

- **Presence is per top-level key.** A nested object is replaced as a unit, which matches how this source behaves but
  would be wrong for a source that sends partial objects.
- **An empty child array equals an omitted one.** We cannot express "clear all channels".
- **Coupled to Delta.** Change Data Feed and versions are a Delta feature; the checkpoint also forces you to keep
  enough table history (`VACUUM` retention) for it.

---

## 2. Generic Gold: accumulating current state *(to be written with the code)*

Outline:
- Why "latest event wins" fails (the M0000100 table from Part 1) and why `COALESCE(new, existing)` is *almost* right.
- **Presence-aware forward-fill**: window functions over the batch in event order, boxing each value in a struct so
  `last(..., ignorenulls=True)` skips *absent* but keeps *explicit null*.
- Why events in the **same batch** must all count (the "last row wins in a batch" bug).
- Ordering key: broker sequence number versus event time, and why the watermark must key off event time.
- Per-entity incremental runs and the same commit-aware checkpoint as Silver.
- Demo: S0 + S1 + S2 — the table after each event.

## 3. Assembly: joining topics that never arrive together *(to be written)*

Outline:
- Eventual consistency instead of distributed transactions; joins on business keys only.
- The key chain material → product → hierarchy; an `unresolved_links` table instead of silent NULLs.
- Translations as governed reference data: canonical language codes, root → dialect broadcast, explicit beats broadcast,
  deterministic winner among translations, unmapped languages dropped.
- Demo: S6 (material before product), S12 (unmapped language).

## See it work

```bash
git checkout act-2-modeling-the-truth
make setup && make demo
python -m eventflow.silver.engine --lake lake/delta
```

## Next

**Part 3 — Serving a consumer.** The data product: business rules as code with a rule catalogue, and how to send only
what changed by diffing against what the consumer already has.
