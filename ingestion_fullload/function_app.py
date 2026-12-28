"""A second Function App for a one-off bulk load: one trigger on a temporary topic, the same handler, the same landing zone.

Why a separate app: the baseline is hundreds of thousands of messages that arrive in a burst. Keeping them out of the hourly app means
their backlog, concurrency and scale settings cannot slow the live topics, and the whole app (and its topic) can be deleted when the
load is done.

Every file it writes carries sequence number 0 (the real number is kept in `original_sequence_number`), so the baseline fills gaps in
Generic Gold but can never overwrite something a live event said later.

App settings: SERVICEBUS_CONNECTION, SB_TOPIC_FULLLOAD_MATERIALS, SB_SUB_FULLLOAD_MATERIALS, STORAGE_CONNECTION, RAW_CONTAINER, ENVIRONMENT.
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timezone

import azure.functions as func

from eventflow.ingestion.azure_blob import AzureBlobWriter
from eventflow.ingestion.handler import Delivery, process

app = func.FunctionApp()
log = logging.getLogger(__name__)
_writer: AzureBlobWriter | None = None


def writer() -> AzureBlobWriter:
    global _writer
    if _writer is None:
        _writer = AzureBlobWriter(os.environ["STORAGE_CONNECTION"], os.environ.get("RAW_CONTAINER", "raw"))
    return _writer


def to_delivery(msg: func.ServiceBusMessage) -> Delivery:
    enqueued = msg.enqueued_time_utc or datetime.now(timezone.utc)
    return Delivery(
        topic="materials",                                  # the same landing folder and Bronze table as the live topic
        body=msg.get_body(),
        message_id=str(msg.message_id),
        enqueued_time=enqueued if enqueued.tzinfo else enqueued.replace(tzinfo=timezone.utc),
        delivery_count=int(msg.delivery_count or 1),
        broker_sequence=msg.sequence_number,
        subscription=os.environ.get("SB_SUB_FULLLOAD_MATERIALS", "eventflow-fullload"),
        content_type=str(msg.content_type or "application/json"),
        correlation_id=str(msg.correlation_id or ""),
        full_load=True,
    )


@app.function_name(name="ingest_materials_full_load")
@app.service_bus_topic_trigger(
    arg_name="msg",
    topic_name="%SB_TOPIC_FULLLOAD_MATERIALS%",
    subscription_name="%SB_SUB_FULLLOAD_MATERIALS%",
    connection="SERVICEBUS_CONNECTION",
)
def ingest_materials_full_load(msg: func.ServiceBusMessage) -> None:
    name = process(to_delivery(msg), writer(), os.environ.get("ENVIRONMENT", ""))
    log.info("full-load file written: %s", name)
