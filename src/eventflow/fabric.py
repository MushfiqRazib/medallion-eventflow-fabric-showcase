"""The only Fabric-specific code: listing landed files from a lakehouse `Files/` area (or a shortcut into it).

Everything else is storage-agnostic (`common.storage`). This module needs the Fabric runtime (`notebookutils`) and is
exercised in Fabric, not in the local test suite.
"""

from __future__ import annotations

from collections.abc import Callable

from eventflow.bronze.discovery import DEFAULT_SKEW_US, LandedFile


def _walk(nbu, root: str) -> list[LandedFile]:
    found: list[LandedFile] = []
    for item in nbu.fs.ls(root):
        if item.isDir:
            found.extend(_walk(nbu, item.path))
        elif item.name.endswith(".json"):
            found.append(LandedFile(item.path, int(item.modifyTime) * 1000))   # modifyTime is epoch milliseconds
    return found


def landing_discover(landing: str) -> Callable[[str, int | None, int], list[LandedFile]]:
    """A `discover(topic, cursor_us, skew_us)` for `bronze.loader.run`, listing with notebookutils.

    Same rule as the local version: a file is new when it arrived after `cursor - skew`; folders are never trusted."""
    import notebookutils as nbu

    def discover(topic: str, cursor_us: int | None, skew_us: int = DEFAULT_SKEW_US) -> list[LandedFile]:
        files = sorted(_walk(nbu, f"{landing.rstrip('/')}/{topic}"), key=lambda f: (f.modified_us, str(f.path)))
        return files if cursor_us is None else [f for f in files if f.modified_us > cursor_us - skew_us]

    return discover


def exit_with(value: str) -> str:
    """End the notebook with a value the pipeline can read (`@activity('...').output.result.exitValue`)."""
    try:
        import notebookutils
    except ImportError:               # a local run: print instead
        print(value)
        return value
    notebookutils.notebook.exit(value)
    return value


def onelake_writer(output: str) -> Callable[[], object]:
    """A writer factory for a lakehouse folder (e.g. `Files/feed`), writing with `notebookutils` on the driver.

    Use it with `product.engine.run(..., on_driver=True)`: the notebook API exists only on the driver."""
    def factory() -> object:
        import notebookutils as nbu

        class Writer:
            def write(self, name: str, content: bytes, metadata: object) -> None:
                nbu.fs.put(f"{output.rstrip('/')}/{name}", content.decode(), True)   # True = overwrite

        return Writer()

    return factory
