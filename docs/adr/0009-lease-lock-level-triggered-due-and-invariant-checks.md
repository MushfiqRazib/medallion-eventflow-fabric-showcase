# ADR-0009: A lease lock from one conditional MERGE, level-triggered due flags, and invariant checks

- **Status:** Accepted
- **Date:** 2026-02-06
- **Deciders:** the platform team

## Context and forces

An hourly schedule does not wait for the previous run, so runs can overlap and write the same tables. A run can crash without cleaning up.
A delivery can fail while upstream layers succeed. Delta versions change without new data (an empty `MERGE`, `OPTIMIZE`, `VACUUM`). Bugs and
manual edits can corrupt a table. We want recovery to be "run it again" and we want to *prove* that with tests.

## Decision

1. **A run lock is a pre-created row updated by a conditional `MERGE`** (`common/locks.py`): free, expired or already ours. Locks are never taken by insert:
   two concurrent inserts of one key both succeed in Delta, two concurrent updates of one row do not. Taking and renewing use the same statement.
   Release is owner-checked. The lock is a lease, so a crashed run frees it by expiry. Time is an argument, so expiry is testable.
2. **A layer is due only when its source has actual inserts** (`delta.has_new_rows`: a change-feed `isEmpty()` check), never merely a newer version.
3. **Due flags are level-triggered and cumulative:** a layer is due when it has its own news, when anything upstream is due, on `force_run`, or on the daily pass.
   The data product is due whenever anyone is owed a message (`reconcile`), so a failed delivery, or a run that could not deliver, is retried without a special case.
4. **`reconcile` is a dry run of the real classification** (`classified_view` is shared), returning counts per scenario.
5. **Invariant checks** (`checks.py`) are one query each: unique keys, Silver accounts for Bronze, assembly matches Gold, the ledger matches a recomputation, the feed is in sync.
   They are off by default on the hourly path (`run_quick_checks`) and raise when enabled so the pipeline fails.
6. **In Fabric** the lock is a notebook pair around the chain, released on succeeded, failed or skipped, with a `Fail` activity so a failed chain stays red.
7. **Replay is a supported operation:** forget the checkpoints, run again, compare an order-independent fingerprint.

## Alternatives rejected

- *An external lock service.* More to run and secure; the pipeline already depends on the lakehouse.
- *Comparing table versions for idle detection.* Versions move without news.
- *A failure ledger as the only trigger for retries.* It misses "could not deliver at all"; the level-triggered question does not.
- *Always running the checks.* They cost minutes at scale and belong on a validation schedule.

## Consequences

- The lock is as available as the lakehouse and has no fencing token: a run that outlives its lease can overlap its successor. Idempotent writes make that safe, not impossible.
- `reconcile` reads the current state; at much larger scale restrict it to touched keys and keep the full pass daily.
- A test found a gap in the earlier "upstream did work or a delivery failed" flag (a run without an output left someone owed with nothing due); the level-triggered flag replaced it.
