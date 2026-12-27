"""CLI: write the scenario events as landing-zone files (the local "blob") and/or readable sample documents.

    python -m eventflow.generator.make_events --landing lake/landing
    python -m eventflow.generator.make_events --samples data/samples
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

from eventflow.generator.scenarios import REDELIVERY_GAP, SCENARIOS, Event, build
from eventflow.ingestion.blob_naming import blob_name


def write_landing(events: list[Event], root: Path) -> list[Path]:
    """One file per delivery. The file's modification time is the arrival time (Bronze relies on it)."""
    written: list[Path] = []
    for ev in events:
        for delivery in range(1, ev.deliveries + 1):
            arrival = ev.arrival + (delivery - 1) * REDELIVERY_GAP
            folder_time = ev.time if ev.folder_at_event_time else arrival
            name = blob_name(ev.topic, ev.business_key, ev.time, ev.sequence, ev.event_id or "noid",
                             folder_time=folder_time, delivery=delivery)
            path = root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(ev.content(delivery), encoding="utf-8")
            ts = arrival.timestamp()
            os.utime(path, (ts, ts))
            written.append(path)
    return written


def write_samples(events: list[Event], out: Path) -> None:
    out.mkdir(parents=True, exist_ok=True)
    for sid, (title, teaches, _) in SCENARIOS.items():
        group = [e for e in events if e.scenario == sid]
        if not group:
            continue
        doc = {
            "scenario": sid,
            "title": title,
            "teaches": teaches,
            "events": [
                {"_note": e.note, **e.envelope()} if e.raw is None else {"_note": e.note, "_raw": e.raw}
                for e in group
            ],
        }
        (out / f"{sid}.json").write_text(json.dumps(doc, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--landing", type=Path, help="directory that plays the role of the blob container")
    ap.add_argument("--samples", type=Path, help="directory for readable per-scenario sample documents")
    ap.add_argument("--replica", type=Path, help="build the UAT-shaped dummy dataset from this plan instead of the scenarios")
    ap.add_argument("--scenarios", help="comma list, e.g. S0,S1 (default: all)")
    ap.add_argument("--exclude", help="comma list of scenarios to skip")
    args = ap.parse_args()

    split = lambda v: [x.strip() for x in v.split(",") if x.strip()] if v else None
    if args.replica:
        from eventflow.generator.replica import build_replica, load_plan

        events = build_replica(load_plan(args.replica))
    else:
        events = build(split(args.scenarios), split(args.exclude))
    if args.landing:
        files = write_landing(events, args.landing)
        print(f"{len(events)} events -> {len(files)} files under {args.landing}")
    if args.samples:
        write_samples(events, args.samples)
        print(f"samples written to {args.samples}")
    if not (args.landing or args.samples):
        ap.error("give --landing and/or --samples")


if __name__ == "__main__":
    main()
