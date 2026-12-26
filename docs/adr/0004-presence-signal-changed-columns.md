# ADR-0004: Silver records which fields each event carried (`changed_columns`), including explicit nulls

- **Status:** Accepted
- **Date:** 2026-01-22
- **Deciders:** the platform team

## Context and forces

Sparse change events carry only what changed. After parsing, "the field was not in the event" and "the field was
sent as `null`" look identical (a NULL column), but they mean opposite things: keep the old value, or clear it.
Scenario S0, event 3: `"buildingGroup": null` is a removal. Without the distinction, Generic Gold can either never
clear anything (safe but wrong) or erase real values whenever a field is omitted (fast and wrong).

## Decision

Silver adds `changed_columns` (array of column names) to every header and child row: the configured columns whose
**source key exists in the event, with any value, including null**. It is derived from the event's JSON keys
(`from_json(… 'map<string,string>')` keeps a key with a null value), not from the parsed values.

- Presence is tracked per **top-level key**. A nested object (`buildingGroup`) is replaced as a unit, so its
  columns share one presence flag.
- Child rows get their own `changed_columns` (a channel delta may carry only a plant id).
- Canonical keys are produced at parse time (a channel id of integer `0` and string `"00"` both become `"00"`),
  so one business entity is never split in two downstream.

Rejected: a sentinel string for "cleared" (needs a contract with the source); parsing with a typed schema and
`NULL`-checking (loses the distinction); resolving clears inside Silver (Silver is event-grained by design and must
not merge events).

## Consequences

### Positive
- Generic Gold can accumulate correctly: omitted keeps, present-and-null clears.
- The rule is data, visible in every Silver row, and unit-testable per event.

### Negative / accepted trade-offs
- Every configured column must be wired into the presence computation; a new column in the spec gets it for free,
  but hand-written parsing would not.
- Nested-object presence is coarse: a partial nested object is treated as a whole replacement.
- An empty child array cannot be distinguished from an omitted one.

## References
- `src/eventflow/silver/engine.py` (`_changed`), `src/eventflow/silver/spec.py` (`pad2`)
- `tests/test_silver.py::test_changed_columns_separates_omitted_from_explicit_null`
