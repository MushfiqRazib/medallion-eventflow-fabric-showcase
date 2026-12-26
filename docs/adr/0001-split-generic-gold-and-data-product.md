# ADR-0001: Split Gold into a generic layer and a consumer-specific data product

- **Status:** Accepted
- **Date:** 2026-01-05
- **Deciders:** the platform team

## Context and forces

The first consumer (Catalog Hub) wants an hourly JSON feed with its own attribute names, scope filters and
full/delta behaviour. More consumers are expected. If the layer that accumulates current state also contains
Catalog Hub's rules, every new consumer either copies it or inherits rules that are not theirs.

## Decision

Two Gold grains. **Generic Gold** holds one accumulated current-state row per business key and contains no
consumer vocabulary. The **data product** layer reads Generic Gold and owns scope gates, naming, the JSON
contract, language policy and delivery mechanics.

Rejected: a single "Gold" that emits Catalog Hub JSON directly (fastest to build, impossible to reuse; a rule
change for one consumer would risk the shared truth).

## Consequences

### Positive
- A second consumer needs a new projection, not a new pipeline.
- Rule changes (for example "only two material types are in scope") touch one layer.

### Negative / accepted trade-offs
- More tables and one more hop; Generic Gold must be complete enough for consumers nobody has met yet.
- Two layers to keep in step when the source adds a field.

## References

- `docs/architecture.md`
