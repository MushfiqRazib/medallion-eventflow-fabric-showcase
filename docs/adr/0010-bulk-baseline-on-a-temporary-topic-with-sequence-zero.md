# ADR-0010: A one-off bulk baseline arrives on a temporary topic with sequence number 0

- **Status:** Accepted
- **Date:** 2026-02-10
- **Deciders:** the platform team, with the source-system, data-services and consumer teams

## Context and forces

The hourly feed carries changes. At go-live the consumer needs a baseline: every material in scope, as of now. Gold must hold the initial production state, and the data product
must send a first full message for each material. More than 350,000 material events were to be published once, in a burst, while live traffic kept flowing.
Four parties had to agree on it (source system, data services, platform, consumer), so the mechanism had to be the existing event contract, not a special path.

## Decision

1. **The source side publishes the baseline to a temporary topic** using the live event contract. We ingest it through the normal pipeline.
2. **A dedicated Function App** (`ingestion_fullload/`) handles that topic: one trigger, the same handler, the same landing folder. Its backlog, concurrency and scale settings are separate from the hourly app, and it is deleted afterwards.
3. **Every file from the temporary topic carries `sequence_number: 0`** and keeps the broker's number in `original_sequence_number` (`Delivery.full_load`). Generic Gold orders a key's history by sequence number, so the baseline fills
   fields no live event sent and never overwrites a live event, whatever order the files arrive in.
4. **Loading is hourly and capped** (files per batch, minutes per run), so a bulk run cannot overrun its schedule. A capped run advances the arrival cursor to what it loaded, never to its start time.
5. **Settings that exist for the window are recorded with a revert note** (higher shuffle partitions, longer run limit), and so are the topic, subscription, connection setting and extra app.
6. **The first data-product runs classify the baseline as `FULL`** (Part 3), which is the consumer's initial state.

## Alternatives rejected

- *Load the baseline through a one-off extract and write Gold directly.* A second path that bypasses Bronze and Silver: not replayable, not covered by the checks.
- *Publish the baseline to the live topic.* It would share a backlog with live traffic and rank by arrival order, so a late-arriving baseline row could overwrite a newer live value.
- *One uncapped Bronze run.* A run longer than the schedule overlaps the next hour (the lock stands it down) and starves the live topics.

## Consequences

- The cap and the cursor rule are production behaviour; the demo repository includes the ordering rule (tested) and the Function App, not the cap.
- Sequence 0 means a baseline row can never "win" a conflict. If a baseline value is wrong, publish a corrected live event; do not rerun the seed.
- The temporary pieces are listed in the go-live checklist so they are removed, not forgotten.
