# ADR-0008: The data product compares with the last-emitted state, in hashed blocks, and delivery reports its failures

- **Status:** Accepted; decision 7 (due on an open `UPLOAD_FAILED`) is replaced by the level-triggered flag in ADR-0009
- **Date:** 2026-02-05
- **Deciders:** the platform team

## Context and forces

The consumer (Catalog Hub) needs only some materials, through one designated channel, as a full message the first time and
small deltas afterwards, with an explicit deactivation and reactivation. It must never be told the same thing twice and must
not miss a change when one upload fails. Generic Gold and assembly are shared truth and must not carry these rules (ADR-0001).

## Decision

1. **Rules are data** (`FeedRules`), passed into the layer; the gates are built from them.
2. **Gates collect every failing reason** (`concat_ws` of chained `when`), each condition wrapped so `NULL` means "does not
   fire". An explicit `false` takes a material offline; an absent flag changes nothing.
3. **The payload is six blocks** (core, names, product, hierarchy, channels, units). Each block has a hash over a deterministic JSON
   (maps and arrays sorted). A block that is present replaces the consumer's copy as a whole.
4. **State is the memory** (`feed_state`: status, product key, block hashes of the last *delivered* message). Each run classifies every
   material against it (FULL, REACTIVATION, MOVE, UPDATE, UNCHANGED, DEACTIVATE, BLOCKED) with null-safe comparisons. There is no event cursor.
5. **Delivery yields failures** (`mapPartitions`, or driver-side where the storage API exists only there). State advances only for
   delivered materials; blocked and failed materials go to `feed_pending` with reasons (`UPLOAD_FAILED` is a reason), maintained by one
   `MERGE ... WHEN NOT MATCHED BY SOURCE`.
6. **File names carry a content hash** (`{key}_{yyyyMMddHH}_{hash8}.json`): a retry overwrites its own file, a different message in the same
   hour does not overwrite the first.
7. **The pipeline's due check treats an open `UPLOAD_FAILED` as work**, so a retry does not wait for upstream changes.

## Alternatives rejected

- *Emit on every Gold change (event-triggered).* A failed send is lost with the cursor; level-triggered comparison cannot lose it.
- *Field-level deltas.* More precise, but the contract is no longer one sentence; bigger blocks are an accepted cost.
- *Building the JSON in a Python UDF.* Row-by-row, and the payload would be opaque to Spark's optimiser.
- *One message per entity per hour with a fixed file name.* A second change in the same hour would overwrite the first delta.
- *Blocking on a missing hierarchy.* It would hold back correct materials for one missing parent; the block arrives later as an UPDATE.

## Consequences

- Losing `feed_state` re-sends everything (safe, noisy).
- The consumer must apply messages in file order and treat a present block as authoritative.
- The reasons in `feed_pending` are the input to the reconciliation described in Part 4.
