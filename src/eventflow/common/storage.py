"""The storage adapter: logical table names in, physical locations out.

Engines never build paths themselves. Locally the lake root is a folder (`Path`); in a Fabric notebook it is the default
lakehouse's table area (`"Tables"`) or a full OneLake `abfss://` URL (`str`). Everything above this module is identical.
"""

from __future__ import annotations

from pathlib import Path

Lake = Path | str


def table_path(lake: Lake, table: str) -> str:
    if isinstance(lake, Path):
        return str((lake / table).resolve())
    return f"{lake.rstrip('/')}/{table}"


# one Bronze table per topic, so each topic can be loaded (and fail, and be replayed) on its own
def bronze_table(topic: str) -> str:
    return f"bronze_{topic}"


def quarantine_table(topic: str) -> str:
    return f"bronze_{topic}_quarantine"


BRONZE_CONTROL = "bronze_control"
