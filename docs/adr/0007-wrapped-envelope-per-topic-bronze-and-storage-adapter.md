# ADR-0007: Wrap the broker message, one Bronze table per topic, hash the sender's content, and keep storage behind an adapter

- **Status:** Accepted (amends ADR-0002: the Bronze key, the hash and the table layout)
- **Date:** 2026-02-04
- **Deciders:** the platform team

## Context and forces

The first Bronze design stored the message exactly as published and kept every topic in one table keyed on the
sender's event id. Running it against a realistic feed and on Fabric exposed four problems:

1. **Identity was not guaranteed.** One of the four topics carries no sender-level event id. Broker message ids exist on
   every topic.
2. **No lineage.** From a Bronze row you could not tell which broker message, delivery attempt or function run produced it.
3. **A shared table couples topics.** Silver pinned and checkpointed one Bronze version for all topics, so a quiet topic was
   re-read whenever a busy one committed, and four notebooks (one per topic) would all write the same table.
4. **The same code had to run on a laptop and in a Fabric notebook**, where tables live under `Tables/` of a lakehouse and
   there is already a Spark session.

## Decision

1. **The function wraps, never rewrites.** The landed file is `{source_metadata.service_bus, source_metadata.event_envelope,
   ingestion_metadata, data}`. The sender's header and `data` are copied untouched; the broker and function blocks are added.
2. **The event id is the broker message id** (`source_metadata.service_bus.message_id`); order is the broker sequence number.
3. **One Bronze table per topic** (`bronze_<topic>`, `bronze_<topic>_quarantine`), a shared `bronze_control` keyed by topic.
   Silver and Gold checkpoint each source table separately.
4. **`payload_sha256` hashes the sender's content only** (`event_envelope` and `data`), so a redelivery (different delivery
   count and write time) is a duplicate, while a changed business value is a conflict.
5. **Storage goes through `common/storage.py`:** a logical table name resolves to a local folder or to `Tables/<name>` /
   an `abfss://` URL. Fabric notebooks are thin wrappers (`fabric/notebooks/`, generated) that call the same modules; the only
   Fabric-specific code is the OneLake file lister and the notebook exit value (`fabric.py`).
6. **The hourly chain is code too** (`pipeline.py`): Bronze, a state-based due check, then Silver, Generic Gold and assembly.
   The due flags are persisted to `pipeline_due` so a pipeline Lookup can read them through the SQL analytics endpoint.

## Alternatives rejected

- *Keep the sender's id as the key.* Fails on the topic without one; a surrogate made from content would break on corrections.
- *One notebook for all topics.* One failure blocks every topic; no per-topic replay.
- *Hash the whole file.* Every redelivery looks like a conflict once metadata is added (we shipped this and saw it).
- *Duplicate the logic into notebooks.* Untestable, and the notebook and the tests drift apart.

## Consequences

- More objects (four Bronze tables, four quarantine tables) in exchange for independent topics.
- The Fabric-only helper is small and unexecuted in the local suite; everything else is covered by tests, including running
  the generated notebooks locally with the base parameters a pipeline would inject.
- A new wrapper field means updating the typed envelope schema in Bronze and the generator in one place each.
