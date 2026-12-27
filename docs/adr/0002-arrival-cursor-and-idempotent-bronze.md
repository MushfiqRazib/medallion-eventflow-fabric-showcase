# ADR-0002: Discover new raw files by arrival time, and make Bronze inserts idempotent

- **Status:** Accepted; the Bronze key, hash and table layout are amended by ADR-0007
- **Date:** 2026-01-12
- **Deciders:** the platform team

## Context and forces

Raw files land in `topic/yyyy/mm/dd/hh/` folders. The first design scanned "from the last processed folder".
Measuring a sample showed that a noticeable share of files arrives in folders hours older than the moment they
actually arrive (a function retry, a backlog, a delayed commit). A folder scan misses them permanently and
nothing reports it. The message broker also delivers at least once, so the same event can land twice.

## Decision

1. Bronze keeps a **cursor per topic on the file's last-modified (arrival) time**, stored as epoch microseconds.
   The cursor is the time the run *started* and is written only after the topic loaded successfully.
2. Each run re-reads a small **skew window** behind the cursor; harmless because of (3).
3. Inserts are `MERGE … WHEN NOT MATCHED INSERT` on `(topic, event_id)`. The same id with the same payload is a
   duplicate and is skipped; the same id with a **different** payload is a conflict and goes to
   `bronze_quarantine`.
4. Unparsable files and envelopes without an id go to quarantine with a reason; nothing is dropped silently.

Rejected: scanning recent folders with a generous look-back (cost grows, still not complete); Change Feed on the
storage account (not available in every environment and not needed).

## Consequences

### Positive
- Late files are found; re-runs and redeliveries add nothing; conflicting duplicates are visible.

### Negative / accepted trade-offs
- Depends on the storage layer's last-modified time being trustworthy.
- A run that crashes before writing the cursor re-reads its whole window (safe, slightly wasteful).
- Quarantine needs an owner who looks at it.

## References

- `src/eventflow/bronze/discovery.py`, `src/eventflow/bronze/loader.py`
- `tests/test_discovery.py`, `tests/test_bronze.py`
