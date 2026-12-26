"""Deterministic file naming for raw event files (shared by the generator and the ingestion function)."""

from __future__ import annotations

import re
from datetime import datetime, timezone

_UNSAFE = re.compile(r"[^A-Za-z0-9._-]")


def safe_key(business_key: str) -> str:
    return _UNSAFE.sub("_", business_key)


def blob_name(
    topic: str,
    business_key: str,
    event_time: datetime,
    sequence: int,
    event_id: str,
    folder_time: datetime | None = None,
    delivery: int = 1,
) -> str:
    """`{topic}/{yyyy}/{mm}/{dd}/{hh}/{key}_{eventTimeMicros}Z_seq{N}_{eventId}[_d{n}].json`.

    The folder is the hour the broker *enqueued* the message. A backlog or a retry can make the file arrive hours
    later, so discovery must never trust the folder date (Part 1, Bronze). A redelivery (`delivery` > 1) is a separate file.
    """
    folder_time = (folder_time or event_time).astimezone(timezone.utc)
    stamp = event_time.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%S%f")
    suffix = f"_d{delivery}" if delivery > 1 else ""
    return (
        f"{topic}/{folder_time:%Y/%m/%d/%H}/"
        f"{safe_key(business_key)}_{stamp}Z_seq{sequence}_{safe_key(event_id)}{suffix}.json"
    )
