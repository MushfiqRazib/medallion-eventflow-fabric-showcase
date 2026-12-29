# Medallion Architecture on Fabric, Part 3: Serving a Consumer — What It Was Last Told

**Part 3 of 5 · Act III: Serving a consumer · A Medallion architecture that survived go-live**

*One consumer's rules as data, a payload in hashed blocks, a comparison against the last-emitted state, and delivery that reports its own failures — on Spark, Delta and a Fabric lakehouse.*

> Fictional data throughout. Code: [github.com/MushfiqRazib/medallion-eventflow-fabric-showcase](https://github.com/MushfiqRazib/medallion-eventflow-fabric-showcase) · tag `act-3-serving-a-consumer`.

**The series:** 1 Foundations · 2 Modeling the truth · **3 Serving a consumer** · 4 Reliability and testing · 5 The pipeline chain.

## Where Part 2 left us

`assembled_materials` holds the truth: one complete row per material, with its product, hierarchy and translations joined in,
and a ledger of what could not be joined yet. It is generic on purpose. A different consumer would want a different feed from it.

Our consumer, the fictional **Catalog Hub**, wants something narrower and more demanding:

- only the **material types** it cares about, only for **sales organisations** it serves online, only through the
  **designated online channel**, and only while the material is **active and online**;
- **full messages** the first time, **small deltas** afterwards, an explicit **deactivation** when a material drops out
  and a **reactivation** when it comes back;
- and it must never be told the same thing twice, or miss a change because one upload failed.

This part builds that layer. It is a different *kind* of work from Parts 1–2: there is no new data, only rules and memory.

## 1. Architect's decision: rules are data, the layer is a pure comparison

Two decisions shaped everything.

**The consumer's rules live in one small object, not in the query.**

![Python code example: 1. Architect's decision: rules are data, the layer is a pure comparison](images/act03-code-01.png)

When the consumer changed its mind about the material types, exactly one tuple changed. (This is why Generic Gold and the
data product are separate layers — ADR-0001 — and why the rules are an argument, not a constant.)

**The layer never asks "what happened?" — only "what is different from what the consumer was told?"** It keeps one
small table, `feed_state`, and every run compares today's truth with it. There is no event cursor to lose. A failed
delivery is not a special case: the state simply was not advanced, so the same difference shows up next hour.

![From today's truth to delivered messages: gates, blocks, comparison with the last-delivered state, upload, pending ledger](images/03-feed-flow.png)

## 2. Gates: collect every reason, not the first

A material can fail for several reasons at once, and the person looking at the pending list needs all of them.

**Spark turning point 1 — chained `when` reasons joined with `concat_ws`.** `concat_ws` skips nulls, so each gate that does
not fire contributes nothing:

![Python code example: 2. Gates: collect every reason, not the first](images/act03-code-02.png)

`_holds` wraps a condition in `coalesce(..., false)`: in SQL a `NULL` condition is neither true nor false, and a gate that
silently evaluates to `NULL` is a gate that silently lets everything through. Two of the gates are worth a story:

- **`OFFLINE` fires on an explicit `false` only.** A message that does not carry the flag changes nothing. The stricter
  variant, "require an explicit `true`", would block every material whose events never mention the flag, which is most
  of them; the gate has to be about what a source *said*, not about what it did not say.
- **`PRODUCT_NOT_RESOLVED` is the ledger from Part 2 meeting a consumer.** The material is held, not dropped. When the product
  arrives, the gate opens by itself, with no replay.

**Spark turning point 2 — the designated channel, with higher-order functions and no explode.** A sales organisation is
served online when its *designated* channel is marketable. One material has an array of channels, so the obvious code
explodes it, filters and regroups. Higher-order functions keep it in one row:

![Python code example: 2. Gates: collect every reason, not the first](images/act03-code-03.png)

This is where Part 2's small decision pays off. A channel id arrived as the integer `0` in full loads and as the string
`"00"` in deltas; Silver normalised both to `"00"` at parse time. Without that, this filter would have compared `"00"` with `"0"`,
found no designated channel, and quietly blocked a material for a reason nobody could see. The test `M0000108` (created with the
integer `0`) is delivered with `"channels": ["1000"]`.

## 3. A payload in blocks, each with its own hash

The message is built from six **blocks**: `core` (type, name, building group), `names` (material translations), `product`,
`hierarchy`, `channels` (the served orgs) and `units`. Each block gets a hash. Two reasons:

1. *Is anything different?* — one comparison per block instead of a deep diff.
2. *What exactly is different?* — a delta can then carry only the blocks that changed.

**Spark turning point 3 — native structs all the way, and where the Python boundary sits.** The tempting way to build the JSON is a
Python UDF: easy to read, but it runs row by row and every value crosses the JVM boundary twice. Everything the message needs is
a struct, an array or a map, so Spark builds it natively; the only Python left on the executors is the upload (section 5).

The one trick is **determinism**: the hash must not change because a translation row happened to arrive in another order.

![Python code example: 3. A payload in blocks, each with its own hash](images/act03-code-04.png)

`to_json` drops null fields, which is also how an absent block means "unchanged" in a delta, and how a cleared field simply
disappears from its (whole) block.

## 4. Remembering what the consumer was told

`feed_state` holds, per material, the status (`ACTIVE` / `INACTIVE`), the product key and the six block hashes of the last message
that was **delivered**. Each run joins the candidates to it and classifies every material:

![Table: Scenario, Condition, Sends](images/act03-table-01.png)

**Spark turning point 4 — a null-safe comparison, because "no hierarchy" must equal "no hierarchy".**

![Python code example: 4. Remembering what the consumer was told](images/act03-code-05.png)

With `=`, a material without a hierarchy compares `NULL = NULL`, which is not true, so it would look "changed" every hour and
be re-sent forever. `eqNullSafe` (`<=>`) treats two nulls as equal. The order of the `when` branches *is* the business rule: the
first match wins, so `REACTIVATION` is tested before `MOVE`.

![A material's life in the feed: blocked, active, updated, moved, deactivated, reactivated](images/03-feed-lifecycle.png)

### One material, three hours

Material `M0000111` is created online, goes offline, and comes back (scenario S11). These are the actual files from the test run:

![Json code example: One material, three hours](images/act03-code-06.png)

And a small change. Renaming `M0000101` sends **one block**, not an 80-field row:

![Json code example: One material, three hours](images/act03-code-07.png)

The rule that makes this safe: **a block that is present replaces the consumer's copy as a whole.** If a field inside `core` is
cleared, it is absent from the new `core`, and the consumer, replacing the block, drops it. (The trade-off: we resend a whole block
for a one-field change. We chose block granularity over field granularity because it keeps the contract one sentence long.)

## 5. Delivery that tells you what failed

The upload runs on the executors, one writer per partition, and **yields failures instead of raising**:

**Spark turning point 5 — `mapPartitions` as a failure channel.**

![Python code example: 5. Delivery that tells you what failed](images/act03-code-08.png)

A `foreach` that raises fails the stage, and Spark retries the whole task: every row of the partition, including files that already
succeeded. Returning the failures turns an exception into data, and the data drives what happens next:

- State is advanced **only for delivered materials**. A failed one keeps its old state, so next hour's comparison finds the
  same difference and tries again. That is the whole retry mechanism.
- A blocked or failed material is written to `feed_pending` with its reasons (`UPLOAD_FAILED` is just another reason). One
  `MERGE … WHEN NOT MATCHED BY SOURCE` opens, updates and closes rows — the same ledger pattern as Part 2.
- File names are `{material}_{yyyyMMddHH}_{hash8}.json`: **the same content has the same name**, so a retry overwrites its own file,
  while a different message in the same hour gets a different name instead of silently replacing the first.

In the test, the writer fails for one new material; that run reports `failed=1` and sends nothing for it; the next run
(storage is back) sends a `FULL` and the pending row closes itself. The run after that sends nothing at all.

## In Fabric: one notebook, one pipeline, one output area

The layer is the module `eventflow.product.engine`. In Fabric it is `nb_data_product` (parameters: the lakehouse, the output folder
under `Files/`, and the rule lists as plain values), called by the `pl_data_product` pipeline after assembly. The notebook ends with
`exit_with(json.dumps(result))`, so the pipeline sees `{"scenarios": {...}, "sent": 12, "failed": 0, "open_pending": 3}` and can fail the
run, branch, or alert on `failed > 0`.

Two Fabric-specific choices:

- **The batch is written from the driver.** The notebook's file API (`notebookutils.fs`) exists only on the driver, and one hour's
  messages are small, so in a notebook `upload(..., on_driver=True)` collects the batch and writes it there. Locally (and wherever a
  storage client can be created on executors) the default `mapPartitions` path spreads the writes. Same failure contract either way.
- **The pipeline's due check is level-triggered.** `data_product_due` is true whenever anyone is owed a message (the dry-run `reconcile` finds a FULL, UPDATE, MOVE,
  REACTIVATION or DEACTIVATE), or upstream did work. A failed upload, or a run that had nowhere to deliver, is therefore retried without a special case (Part 4).
  The flag is computed in `nb_due_flags` and read by the pipeline's Lookup (Part 5).

## Trade-offs we accepted

- **Block granularity.** Simple contract, bigger deltas than field-level diffs.
- **State is the memory.** Lose `feed_state` and the next run sends a `FULL` for everything, which is safe but noisy. (We would rather
  re-send than guess.)
- **Hierarchy gaps do not block delivery.** A material whose hierarchy has not arrived is sent without the hierarchy block;
  the block appears as an `UPDATE` when it resolves. Blocking would have held back thousands of otherwise-correct materials for one missing parent.
- **One message per change, not per hour.** Same-hour changes arrive as separate, idempotently named files; the consumer applies them in file order.

## See it work

- `git checkout act-3-serving-a-consumer`
- `make setup && make demo` — chain + data product, twice
- `cat lake/feed/feed/*/*/*/*/M0000100_*.json` — a FULL message
- `python -m pytest tests/test_product.py` — gates, move, deactivate, reactivation, delta, failure and retry

## Next

**Part 4 — Reliability and testing.** What happens when the pipeline itself is the thing that fails: run locks with leases, a
level-triggered reconciliation that finds everyone who is *owed* a message, idle gates that skip empty hours, and how to test a Spark
pipeline against a simulated clock.

*Originally published on Medium: [add the Medium link]*
