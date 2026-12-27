"""Azure Function (Python v2 model): four Service Bus topic triggers, one tiny handler.

App settings (Key Vault references in real deployments; never hard-code secrets):
    SERVICEBUS_CONNECTION      connection string (or use identity-based `SERVICEBUS_CONNECTION__fullyQualifiedNamespace`)
    SB_TOPIC_<TOPIC>           topic name, e.g. SB_TOPIC_MATERIALS
    SB_SUB_<TOPIC>             subscription name
    STORAGE_CONNECTION, RAW_CONTAINER
    ENVIRONMENT                path prefix such as `uat`; empty in production
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timezone

import azure.functions as func

from eventflow import TOPICS
from eventflow.ingestion.azure_blob import AzureBlobWriter
from eventflow.ingestion.handler import Delivery, process

app = func.FunctionApp()
log = logging.getLogger(__name__)
_writer: AzureBlobWriter | None = None


def writer() -> AzureBlobWriter:
    global _writer                                   # one client per worker process, created on first message
    if _writer is None:
        _writer = AzureBlobWriter(os.environ["STORAGE_CONNECTION"], os.environ.get("RAW_CONTAINER", "raw"))
    return _writer


def to_delivery(topic: str, msg: func.ServiceBusMessage) -> Delivery:
    enqueued = msg.enqueued_time_utc or datetime.now(timezone.utc)
    return Delivery(
        topic=topic,
        body=msg.get_body(),
        message_id=str(msg.message_id),
        enqueued_time=enqueued if enqueued.tzinfo else enqueued.replace(tzinfo=timezone.utc),
        delivery_count=int(msg.delivery_count or 1),
        broker_sequence=msg.sequence_number,
        subscription=os.environ.get(f"SB_SUB_{topic.upper()}", "eventflow-ingestion"),
        content_type=str(msg.content_type or "application/json"),
        correlation_id=str(msg.correlation_id or ""),
    )


def register(topic: str) -> None:
    @app.function_name(name=f"ingest_{topic}")
    @app.service_bus_topic_trigger(
        arg_name="msg",
        topic_name=f"%SB_TOPIC_{topic.upper()}%",
        subscription_name=f"%SB_SUB_{topic.upper()}%",
        connection="SERVICEBUS_CONNECTION",
    )
    def _ingest(msg: func.ServiceBusMessage) -> None:
        name = process(to_delivery(topic, msg), writer(), os.environ.get("ENVIRONMENT", ""))
        log.info("raw file written: %s", name)   # an exception here abandons the message: broker retry, then dead-letter


for _topic in TOPICS:
    register(_topic)
