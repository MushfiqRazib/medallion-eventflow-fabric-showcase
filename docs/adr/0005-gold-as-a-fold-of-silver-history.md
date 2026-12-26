# ADR-0005: Generic Gold is a deterministic fold of Silver history per touched key

- **Status:** Accepted
- **Date:** 2026-01-27
- **Deciders:** the platform team

## Context and forces

Silver holds one row per event, and events are sparse deltas. Generic Gold must expose the complete current state per
business key. Three designs were considered:

1. **Latest row wins.** One row per key from the newest event. Loses every field the newest event did not carry
   (scenario S0: a three-event material ends with only the field of event 3).
2. **Incremental patch with `COALESCE(new, existing)`.** Keep the Gold row, overlay each batch. Fixes (1), but:
   a batch that contains several events for one key collapses to the last event unless folded first; an explicit
   `null` can never clear a value; and an **older event arriving after a newer one overwrites newer data**
   (it carries no per-attribute ordering).
3. **Fold the history of the touched keys.** Recompute the current row from *all* Silver events of every key that
   has new rows, ordered by broker sequence, and replace the Gold row.

## Decision

Option 3. For each Silver table, Gold:

1. reads the Silver inserts committed since its checkpoint (Change Data Feed) to find the **touched keys**;
2. reads the **entire Silver history of those keys**, pinned to the same Silver version;
3. folds it with a window per key, ordered by `(sequence_number, event_ts, event_id)`: each attribute takes the value
   of the latest event whose `changed_columns` contains it. Values are boxed in a struct, so an explicit `null` is a
   carried value and clears the attribute, while an omitted attribute is skipped;
4. replaces the Gold row by key with `MERGE`, and stores the new checkpoint only afterwards.

Rows without `changed_columns` (written before the signal existed) fall back to "non-null counts as present".

Rejected: option 1 (data loss); option 2 (needs per-attribute sequence columns to be safe under late events, and still
cannot clear); a full recompute of every key on every run (cost grows with history instead of with change).

## Consequences

### Positive
- The result is a pure function of the history: **arrival order, batch boundaries, re-runs and replays cannot change it.**
- Several events per key in one batch, late events and explicit clears all work without special cases.
- Correctness is testable on a small in-memory frame (`fold`), independent of Delta.

### Negative / accepted trade-offs
- Work per run grows with the **history length of touched keys**, not just with the new rows. Fine while keys have
  tens of events; a key with a very long history needs compaction or a snapshot-plus-tail approach.
- Gold is only as good as Silver's `changed_columns`; a missing presence signal degrades to the null-based fallback.
- Deletes are not modelled: there is no way to remove a key or an array element by omission.

## References
- `src/eventflow/gold/engine.py` (`fold`, `process`), `tests/test_gold.py`
- ADR-0003 (commit-aware increments), ADR-0004 (presence signal)
