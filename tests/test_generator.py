import json
from datetime import timezone

from eventflow.generator.make_events import write_landing
from eventflow.generator.scenarios import SCENARIOS, T0, build


def test_every_scenario_produces_events_and_ids_are_deterministic():
    first, second = build(), build()
    assert [e.event_id for e in first] == [e.event_id for e in second]
    assert {e.scenario for e in first} == set(SCENARIOS)


def test_event_ids_are_unique_and_sequences_increase_per_topic():
    events = build()
    assert len({e.event_id for e in events}) == len(events)
    for topic in {e.topic for e in events}:
        seq = [e.sequence for e in events if e.topic == topic]
        assert seq == sorted(seq) and len(set(seq)) == len(seq)


def test_landing_files_carry_arrival_time_as_mtime(tmp_path):
    events = build(["S4"])
    late = next(e for e in events if e.folder_at_event_time)
    files = write_landing(events, tmp_path)
    assert len(files) == len(events)
    late_file = next(f for f in files if late.event_id in f.name)
    assert int(late_file.stat().st_mtime) == int(late.arrival.timestamp())
    # the folder is the event hour, although the file arrived 4 hours later
    assert f"{late.time:%Y/%m/%d/%H}" in late_file.as_posix()
    assert late.arrival.astimezone(timezone.utc) > T0


def test_redelivery_lands_as_a_separate_file(tmp_path):
    files = write_landing(build(["S3"]), tmp_path)
    assert len(files) == 2 and files[0].name != files[1].name
    first, second = (json.loads(f.read_text()) for f in files)
    # same sender message, same business content; only the broker/function metadata differs
    assert first["data"] == second["data"]
    assert first["source_metadata"]["event_envelope"] == second["source_metadata"]["event_envelope"]
    assert [d["source_metadata"]["service_bus"]["delivery_count"] for d in (first, second)] == [1, 2]
    assert first["source_metadata"]["service_bus"]["message_id"] == second["source_metadata"]["service_bus"]["message_id"]


def test_malformed_scenario_writes_unparsable_content(tmp_path):
    files = write_landing(build(["S5"]), tmp_path)
    contents = [f.read_text() for f in files]
    assert any(c.startswith("{ this is not json") for c in contents)
    parsed = [json.loads(c) for c in contents if not c.startswith("{ this")]
    assert any("message_id" not in p["source_metadata"]["service_bus"] for p in parsed)
