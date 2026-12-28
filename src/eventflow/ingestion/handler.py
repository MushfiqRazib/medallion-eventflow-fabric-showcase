"""The ingestion contract: one Service Bus message in, one raw file out. Nothing else.

The handler is plain Python so it can be tested without Azure. `ingestion/function_app.py` is a thin trigger around it.

The landed file wraps the untouched broker message in three blocks, so every later layer can trace a row back to a
broker message and a function run:

    source_metadata.service_bus    message id, broker sequence number, enqueue time, delivery count ...
    source_metadata.event_envelope the sender's event header (type, time, source ...), as sent
    ingestion_metadata             when and by which function run the file was written
    data                           the business payload, as sent

Rules that keep ingestion safe to retry and safe to replay:

* The business payload and the sender's header are **never changed**; the handler only adds the metadata blocks.
* The name is deterministic, so a retry of the same delivery overwrites instead of piling up.
* A broker redelivery (`delivery_count` > 1) is a separate file; deciding what is a duplicate is Bronze's job.
* A payload that cannot be parsed is **still written** (the key falls back to the message id). Dropping it would
  hide the problem; Bronze quarantines it with a reason.
* A failed write raises, so the broker redelivers and, after the maximum delivery count, dead-letters the message.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Protocol

from eventflow.ingestion.blob_naming import blob_name

# Where the business key sits inside `data`, per topic. Only used to name the file.
TOPIC_KEY_FIELD = {"materials": "materialNumber", "products": "productKey", "hierarchy": "id", "content": "id"}


class RawWriter(Protocol):
    def write(self, name: str, content: bytes, metadata: Mapping[str, str]) -> None: ...


@dataclass(frozen=True)
class Delivery:
    topic: str
    body: bytes
    message_id: str
    enqueued_time: datetime            # when the broker accepted the message (UTC)
    delivery_count: int = 1
    broker_sequence: int | None = None
    subscription: str = "eventflow-ingestion"
    content_type: str = "application/json"
    correlation_id: str = ""
    ingested_at: datetime | None = None    # when this function run wrote the file (defaults to now)
    full_load: bool = False                # a one-off baseline from a temporary topic: ranks below every live event


def _envelope(body: bytes) -> dict:
    try:
        parsed = json.loads(body)
    except (ValueError, UnicodeDecodeError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _parse_time(value: object) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)
    except ValueError:
        return None


def _business_key(delivery: Delivery, body: dict) -> str:
    data = body.get("data") if isinstance(body.get("data"), dict) else {}
    return str(data.get(TOPIC_KEY_FIELD[delivery.topic]) or delivery.message_id)


def wrap(delivery: Delivery) -> bytes:
    """The file content: the broker message inside the metadata blocks. An unparsable body is written as it is."""
    body = _envelope(delivery.body)
    if not body:
        return delivery.body
    ingested = (delivery.ingested_at or datetime.now(timezone.utc)).astimezone(timezone.utc)
    enqueued = delivery.enqueued_time.astimezone(timezone.utc)
    service_bus = {
        "message_id": delivery.message_id,
        # A baseline must never outrank a live event: Gold orders by this number, so a full load carries 0 and keeps its real number aside.
        "sequence_number": 0 if delivery.full_load else (delivery.broker_sequence or 0),
        "enqueued_time_utc": enqueued.isoformat(),
        "delivery_count": delivery.delivery_count,
        "content_type": delivery.content_type,
        "correlation_id": delivery.correlation_id,
        "topic_name": delivery.topic,
        "subscription_name": delivery.subscription,
    }
    if delivery.full_load:
        service_bus["original_sequence_number"] = delivery.broker_sequence or 0
    doc = {
        "source_metadata": {
            "service_bus": service_bus,
            "event_envelope": {k: v for k, v in body.items() if k != "data"},
        },
        "ingestion_metadata": {
            "ingested_at_utc": ingested.isoformat(),
            "batch_window_start": enqueued.replace(minute=0, second=0, microsecond=0).isoformat(),
            "batch_window_end": ingested.isoformat(),
            "business_key": _business_key(delivery, body),
            "processing_node": "azure-function-full-load" if delivery.full_load else "azure-function",
        },
        "data": body.get("data"),
    }
    return json.dumps(doc, ensure_ascii=False).encode()


def target_name(delivery: Delivery, environment: str = "") -> str:
    env = _envelope(delivery.body)
    key = _business_key(delivery, env)
    sequence = delivery.broker_sequence or 0
    event_time = _parse_time(env.get("time")) or delivery.enqueued_time
    name = blob_name(
        delivery.topic, key, event_time, sequence, delivery.message_id,
        folder_time=delivery.enqueued_time,      # the folder is the hour the broker enqueued it, not the event hour
        delivery=delivery.delivery_count,
    )
    prefix = environment.strip("/")
    return f"{prefix}/{name}" if prefix else name


def process(delivery: Delivery, writer: RawWriter, environment: str = "") -> str:
    name = target_name(delivery, environment)
    writer.write(
        name,
        wrap(delivery),
        {"message_id": delivery.message_id, "delivery_count": str(delivery.delivery_count),
         "enqueued_time": delivery.enqueued_time.isoformat()},
    )
    return name


class LocalFolderWriter:
    """Writes into a directory that plays the role of the blob container (tests and the local demo)."""

    def __init__(self, root: Path) -> None:
        self.root = Path(root)

    def write(self, name: str, content: bytes, metadata: Mapping[str, str]) -> None:
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
