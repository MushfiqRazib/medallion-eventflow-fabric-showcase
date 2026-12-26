# ADR-0003: Silver reads Bronze by Delta table version (Change Data Feed), not by timestamp

- **Status:** Accepted
- **Date:** 2026-01-20
- **Deciders:** the platform team

## Context and forces

Silver must process "what is new in Bronze" every hour. The obvious filter is `event_ts > last_processed_ts`.
It fails in three ways we can reproduce with the demo data:

1. **Late files.** A file whose event time is 09:05 can reach Bronze at 13:05 (scenario S4). A timestamp filter
   already moved past 09:05 and never reads it.
2. **Clock and ordering.** `event_ts` comes from the source; it is not monotonic with arrival.
3. **A crash between "wrote Silver" and "stored the timestamp"** re-processes or skips an unknown window.

Widening the filter with an overlap window reduces the symptoms but never proves completeness.

## Decision

Silver stores, per topic, the **last Bronze table version it processed** (`silver_control`). A run:

1. pins the end of its window to the latest Bronze version at the start of the run (one consistent snapshot);
2. on the first run reads the table `versionAsOf` that version; afterwards reads the **inserts committed in
   `(checkpoint, latest]`** through Delta's Change Data Feed;
3. writes every Silver table with insert-if-absent `MERGE`, and only then stores the new checkpoint.

Change Data Feed is enabled by default for new tables via a session default, so Bronze needs no special handling.

Rejected: timestamp + overlap window (probabilistic); an `ingested_at` timestamp column (wall-clock dependent, ties
and skew at the edges); a `processed` flag column in Bronze (turns the immutable log into a mutable one).

## Consequences

### Positive
- Completeness is structural: every committed Bronze insert is read exactly once per topic, whatever its event time.
- Crash-safe: a failure before the checkpoint repeats the window, and idempotent writes make that harmless.
- A replay is one operation: delete the checkpoint.

### Negative / accepted trade-offs
- Couples Silver to Delta (Change Data Feed, versions). Moving off Delta would need another commit-aware mechanism.
- Table maintenance (`VACUUM`, log retention) must keep the versions Silver may still need; a checkpoint older than the
  retained history forces a full re-read.
- Each topic reads the same commits and filters by topic; with many topics a per-topic Bronze table would be cheaper.

## References
- `src/eventflow/silver/engine.py` (`read_bronze`, `run`), `src/eventflow/common/delta.py`
- `tests/test_silver.py::test_incremental_run_reads_only_bronze_commits_after_the_checkpoint`
