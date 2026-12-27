"""Find new raw files by *arrival time*, never by folder date.

Folder dates are when a file was written into a path; in production a measurable share of files lands in
folders hours (or days) older than the moment they actually arrive. A scan "from the last folder" misses
them forever, so Bronze keeps a cursor on the file's last-modified time instead.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

DEFAULT_SKEW_US = 5 * 60 * 1_000_000   # re-read 5 minutes behind the cursor; MERGE makes that harmless


@dataclass(frozen=True)
class LandedFile:
    path: Path | str       # a local file, or a OneLake / abfss path when listed from a Fabric notebook
    modified_us: int       # arrival time, epoch microseconds (a plain integer avoids timezone surprises)


def list_files(root: Path) -> list[LandedFile]:
    if not root.exists():
        return []
    return sorted(
        (LandedFile(p.resolve(), int(p.stat().st_mtime * 1_000_000)) for p in root.rglob("*.json")),
        key=lambda f: (f.modified_us, str(f.path)),
    )


def discover_new(root: Path, cursor_us: int | None, skew_us: int = DEFAULT_SKEW_US) -> list[LandedFile]:
    """Files that arrived after `cursor - skew`. No cursor yet = bootstrap with everything."""
    files = list_files(root)
    if cursor_us is None:
        return files
    return [f for f in files if f.modified_us > cursor_us - skew_us]


def naive_folder_scan(root: Path, since: datetime) -> list[LandedFile]:
    """The tempting-but-wrong alternative, kept for the demo: only folders from `since`'s hour onwards."""
    since = since.astimezone(timezone.utc)
    keep = []
    for f in list_files(root):
        parts = f.path.relative_to(root.resolve()).parts   # yyyy/mm/dd/hh/file (root = one topic directory)
        y, m, d, h = (int(x) for x in parts[0:4])
        if datetime(y, m, d, h, tzinfo=timezone.utc) >= since.replace(minute=0, second=0, microsecond=0):
            keep.append(f)
    return keep


def now_us() -> int:
    return int(datetime.now(timezone.utc).timestamp() * 1_000_000)
