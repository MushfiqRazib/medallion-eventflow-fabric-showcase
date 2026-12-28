import json
from dataclasses import replace
from datetime import datetime, timezone

import pytest

from eventflow.bronze.discovery import discover_new
from eventflow.generator.scenarios import build
from eventflow.ingestion.handler import Delivery, LocalFolderWriter, process, target_name

ENQUEUED = datetime(2026, 1, 10, 9, 30, tzinfo=timezone.utc)


def delivery_of(event, delivery_count=1, **kw):
    return replace(event.delivery(delivery_count), **kw)


def test_business_payload_and_sender_header_are_kept_intact_inside_the_wrapper(tmp_path):
    event = build(["S0"])[4]
    name = process(delivery_of(event), LocalFolderWriter(tmp_path))
    doc = json.loads((tmp_path / name).read_text())
    assert doc["data"] == event.data
    assert doc["source_metadata"]["event_envelope"] == {k: v for k, v in event.broker_body().items() if k != "data"}
    bus = doc["source_metadata"]["service_bus"]
    assert bus["message_id"] == event.event_id and bus["sequence_number"] == event.sequence
    assert doc["ingestion_metadata"]["business_key"] == event.business_key


def test_name_carries_key_time_sequence_and_event_id():
    event = next(e for e in build(["S0"]) if e.business_key == "M0000100")
    name = target_name(delivery_of(event))
    assert name.startswith("materials/2026/01/10/08/M0000100_20260110T080000000000Z_")
    assert f"_seq{event.sequence}_{event.event_id}.json" in name


def test_same_delivery_maps_to_same_name_so_a_retry_overwrites(tmp_path):
    event = build(["S1"])[0]
    writer = LocalFolderWriter(tmp_path)
    first = process(delivery_of(event), writer)
    second = process(delivery_of(event), writer)
    assert first == second
    assert len(list(tmp_path.rglob("*.json"))) == 1


def test_redelivery_is_a_separate_file(tmp_path):
    event = build(["S3"])[0]
    writer = LocalFolderWriter(tmp_path)
    process(delivery_of(event, 1), writer)
    second = process(delivery_of(event, 2), writer)
    assert second.endswith("_d2.json")
    assert len(list(tmp_path.rglob("*.json"))) == 2


def test_folder_is_the_enqueue_hour_even_when_the_event_is_older():
    event = build(["S4"])[1]                         # event at 09:05, processed much later
    name = target_name(delivery_of(event, enqueued_time=ENQUEUED))
    assert "/2026/01/10/09/" in name and "T090500" in name


def test_unparsable_payload_is_still_written_under_the_message_id(tmp_path):
    d = Delivery("materials", b"{ not json", "msg-42", ENQUEUED, broker_sequence=7)
    name = process(d, LocalFolderWriter(tmp_path))
    assert "msg-42_" in name and "_seq7_msg-42" in name
    assert (tmp_path / name).read_bytes() == b"{ not json"


def test_environment_prefix_is_applied():
    d = Delivery("content", json.dumps({"id": "e1", "data": {"id": "C1"}}).encode(), "m", ENQUEUED)
    assert target_name(d, environment="uat/").startswith("uat/content/")
    assert target_name(d, environment="").startswith("content/")


def test_a_failing_writer_raises_so_the_broker_retries():
    class Broken:
        def write(self, *_):
            raise OSError("storage unavailable")

    with pytest.raises(OSError):
        process(Delivery("products", b"{}", "m", ENQUEUED), Broken())


def test_ingested_files_are_found_by_bronze_discovery(tmp_path):
    events = build(["S1"])
    writer = LocalFolderWriter(tmp_path)
    for e in events:
        process(delivery_of(e), writer)
    assert len(discover_new(tmp_path / "materials", None)) == len(events)


def test_function_app_registers_one_trigger_per_topic():
    func = pytest.importorskip("azure.functions")
    import importlib.util
    import pathlib

    path = pathlib.Path(__file__).parents[1] / "ingestion" / "function_app.py"
    spec = importlib.util.spec_from_file_location("function_app", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    names = sorted(f.get_function_name() for f in module.app.get_functions())
    assert names == ["ingest_content", "ingest_hierarchy", "ingest_materials", "ingest_products"]
    assert isinstance(module.app, func.FunctionApp)


def test_a_full_load_message_ranks_below_every_live_event_and_keeps_its_real_number(tmp_path):
    event = build(["S0"])[4]
    live = json.loads((tmp_path / process(delivery_of(event), LocalFolderWriter(tmp_path))).read_text())
    seed = replace(delivery_of(event), full_load=True)
    name = process(seed, LocalFolderWriter(tmp_path / "bulk"))
    bulk = json.loads((tmp_path / "bulk" / name).read_text())
    assert live["source_metadata"]["service_bus"]["sequence_number"] == event.sequence
    assert bulk["source_metadata"]["service_bus"]["sequence_number"] == 0
    assert bulk["source_metadata"]["service_bus"]["original_sequence_number"] == event.sequence
    assert bulk["ingestion_metadata"]["processing_node"] == "azure-function-full-load"
    assert bulk["data"] == live["data"]


def test_the_full_load_function_app_has_one_trigger_on_the_temporary_topic():
    pytest.importorskip("azure.functions")
    import importlib.util
    import pathlib

    path = pathlib.Path(__file__).parents[1] / "ingestion_fullload" / "function_app.py"
    spec = importlib.util.spec_from_file_location("function_app_fullload", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert [f.get_function_name() for f in module.app.get_functions()] == ["ingest_materials_full_load"]
