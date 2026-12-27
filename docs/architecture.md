# Architecture on one page

```mermaid
flowchart LR
    subgraph SRC["Source (ERP / master data)"]
        T1["materials"]:::src
        T2["products"]:::src
        T3["hierarchy"]:::src
        T4["content (translations)"]:::src
    end
    FN["Azure Function<br/>one raw file per event"]:::fn
    BL[("Blob landing zone")]:::fn
    BR["BRONZE<br/>immutable, idempotent"]:::bronze
    SI["SILVER<br/>typed, event-grained"]:::silver
    GG["GENERIC GOLD<br/>current state per key"]:::gold
    DP["DATA PRODUCT<br/>Catalog Hub JSON"]:::dp
    T1 & T2 & T3 & T4 --> FN --> BL --> BR --> SI --> GG --> DP
    classDef src fill:#5b2a86,color:#fff;
    classDef fn fill:#0072C6,color:#fff;
    classDef bronze fill:#CD7F32,color:#fff;
    classDef silver fill:#9E9E9E,color:#000;
    classDef gold fill:#FFC93C,color:#000;
    classDef dp fill:#6A4FBF,color:#fff;
```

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
