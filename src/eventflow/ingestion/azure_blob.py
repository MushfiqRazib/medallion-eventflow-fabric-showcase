"""Blob writer for the Azure Function (imported lazily so the rest of the package needs no Azure SDK)."""

from __future__ import annotations

from collections.abc import Mapping


class AzureBlobWriter:
    def __init__(self, connection_string: str, container: str) -> None:
        from azure.storage.blob import BlobServiceClient

        self._container = BlobServiceClient.from_connection_string(connection_string).get_container_client(container)

    def write(self, name: str, content: bytes, metadata: Mapping[str, str]) -> None:
        # overwrite=True: the same delivery always maps to the same name, so a retry is idempotent
        self._container.upload_blob(name=name, data=content, overwrite=True, metadata=dict(metadata))
