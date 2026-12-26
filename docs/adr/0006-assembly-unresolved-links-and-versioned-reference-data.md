# ADR-0006: Eventual-consistency assembly with a visible unresolved-link ledger, and versioned reference data for language rules

- **Status:** Accepted
- **Date:** 2026-02-03
- **Deciders:** the platform team

## Context and forces

The four topics arrive independently: a material can point to a product that has not been published yet, and a product
to a hierarchy that is still missing. Translations add a second axis: SAP language codes must become the consumer's
locales, some locales are *copies* of a root language (dialects), and the rules differ per content type.

## Decision

**Assembly (one row per material) joins on business keys only, against whatever Generic Gold holds now.**
Every link that does not resolve (`product_key` set but no product; product has a hierarchy id but no hierarchy) is
written to `gold_unresolved_links` with first/last-seen timestamps. One `MERGE ... WHEN NOT MATCHED BY SOURCE`
opens or refreshes links seen now and closes (timestamps, never deletes) links that disappeared. The assembled row
is emitted with the missing part empty and is completed automatically on a later run.

**Language rules are versioned reference data**, not code: `ref_language_code_mapping` (SAP code -> locale) and
`ref_language_broadcast` (root -> dialect), each row carrying `mapping_version` and `is_active`; the pipeline names the
version it uses. A change is a new version, never an in-place edit. Rules applied in Spark:

1. an unmapped language is dropped at the join (inner join), never passed through;
2. several source codes for one locale resolve to the newest event;
3. broadcast copies a root locale to its dialects with a lower priority, so an explicit translation always wins;
4. only material-level content is broadcast; product and hierarchy names keep only the languages the source sends.

Rejected: failing the run on an unresolved link (one late product blocks everything); silently emitting `NULL`s (the
gap is invisible); hard-coding the language tables (a business rule change would need a deployment); editing mapping
rows in place (past outputs become unreproducible).

## Consequences

### Positive
- Nothing blocks and nothing is guessed; the ledger answers "what is waiting for what, and since when".
- Rule changes are reviewable data changes; any past run can be reproduced by naming its mapping version.

### Negative / accepted trade-offs
- An assembled row can be incomplete until the missing topic arrives; the next layer must decide whether that is sendable.
- The assembled table is rebuilt in full each run: simple and drift-free, but not free at very large scale.
- A missing reference version yields no translations; it should fail the run rather than assemble empty names.

## References
- `src/eventflow/assembly/engine.py`, `src/eventflow/reference/seed.py`, `data/reference/`
- `tests/test_assembly.py`
