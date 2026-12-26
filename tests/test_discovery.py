from datetime import timedelta

from eventflow.bronze.discovery import discover_new, naive_folder_scan
from eventflow.generator.make_events import write_landing
from eventflow.generator.scenarios import build


def test_bootstrap_returns_everything(tmp_path):
    write_landing(build(["S1"]), tmp_path / "landing")
    assert len(discover_new(tmp_path / "landing" / "materials", None)) == 3


def test_cursor_skips_old_files_but_rereads_inside_the_skew(tmp_path):
    root = tmp_path / "landing"
    files = write_landing(build(["S1"]), root)
    newest = max(int(f.stat().st_mtime * 1_000_000) for f in files)
    assert discover_new(root / "materials", newest + 60 * 1_000_000, skew_us=0) == []
    assert len(discover_new(root / "materials", newest + 60 * 1_000_000, skew_us=120 * 1_000_000)) >= 1


def test_arrival_cursor_finds_the_late_file_a_folder_scan_misses(tmp_path):
    root = tmp_path / "landing"
    late = next(e for e in build(["S4"]) if e.folder_at_event_time)
    write_landing([late], root)
    last_run = late.arrival - timedelta(hours=2)          # the previous run happened before the file arrived
    cursor_us = int(last_run.timestamp() * 1_000_000)

    assert len(discover_new(root / "materials", cursor_us)) == 1        # arrival-time cursor sees it
    assert naive_folder_scan(root / "materials", last_run) == []        # folder scan is hours too late
