# Architecture on one page

![Architecture on one page](../blog/images/01-architecture.png)

Source: `docs/diagrams/01-architecture.mmd` (render with `make diagrams`).

## What each layer is allowed to do

| Layer | Grain | Job | Must never |
|---|---|---|---|
| Landing (Blob) | one file per delivered event | Keep exactly what arrived | Interpret the payload |
| **Bronze** | one row per broker message, one table per topic | Immutable raw log; idempotent; quarantine | Change or drop a payload |
| **Silver** | one row per event and key | Typed columns, filtering, rejects, a presence signal (which fields the event carried) | Merge events together |
| **Generic Gold** | one row per business key | Accumulate sparse deltas into the complete current state | Contain consumer-specific rules |
| **Data product** | one message per entity per hour | Apply the consumer's rules, shape the contract, full vs delta | Be the only place the truth exists |

## Principles

1. **One job per layer.** If you cannot say in one sentence what a layer is for, split it.
2. **Never lose, never duplicate.** Idempotent writes, quarantine instead of drop, cursors that move only after success.
3. **Generic truth, specific rules.** Anything a single consumer asked for lives in the data-product layer.
4. **Write the decision down.** ADRs in `docs/adr/`, append-only.

## Control plane (introduced gradually)

Watermarks (what did I already process), run locks (one run at a time), rejects and quarantine (what could not be
processed and why). Each part of the series adds one.
