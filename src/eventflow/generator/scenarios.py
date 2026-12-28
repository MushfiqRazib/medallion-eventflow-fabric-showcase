"""Deterministic scenario library: S0 (the running story) and S1..S13, one per failure mode taught in the series.

Everything here is fictional. Keys, names and numbers are invented for the demo.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from typing import Any

from eventflow.ingestion.handler import Delivery, wrap

T0 = datetime(2026, 1, 10, 8, 0, 0, tzinfo=timezone.utc)
SOURCE = "acme-erp"
REDELIVERY_GAP = timedelta(minutes=7)
BASE_SEQUENCE = {"materials": 1000, "products": 2000, "hierarchy": 3000, "content": 4000}


def at(hours: float = 0.0, minutes: float = 0.0) -> datetime:
    return T0 + timedelta(hours=hours, minutes=minutes)


@dataclass
class Event:
    topic: str
    business_key: str
    type: str
    time: datetime
    data: dict[str, Any] | None
    scenario: str
    arrival_delay: timedelta = timedelta(seconds=30)
    folder_at_event_time: bool = False   # file lands in a folder as old as the event (late arrival)
    online_marketable: bool | None = None  # sender-header flag, not part of `data`
    raw: str | None = None                 # replaces the file content (malformed payloads)
    omit_id: bool = False                  # the landed file has no broker message id (e.g. a hand-replayed file)
    deliveries: int = 1                    # >1 = the broker redelivers; each delivery is a separate file
    full_load: bool = False                # delivered by the temporary bulk-load topic (sequence number 0 in the landed file)
    event_id: str = ""
    sequence: int = 0
    note: str = ""

    @property
    def arrival(self) -> datetime:
        return self.time + self.arrival_delay

    def broker_body(self) -> dict[str, Any]:
        """What the sender publishes: a small event header plus the business payload."""
        body: dict[str, Any] = {
            "id": f"src-{self.event_id}",
            "specversion": "1.0",
            "type": self.type,
            "source": SOURCE,
            "time": self.time.strftime("%Y-%m-%dT%H:%M:%SZ"),
        }
        if self.online_marketable is not None:
            body["onlineMarketable"] = self.online_marketable
        body["data"] = self.data
        return body

    def delivery(self, number: int = 1) -> Delivery:
        return Delivery(
            topic=self.topic, body=json.dumps(self.broker_body(), ensure_ascii=False).encode(),
            message_id=self.event_id, enqueued_time=self.arrival, delivery_count=number,
            broker_sequence=self.sequence, correlation_id=f"corr-{self.event_id}",
            ingested_at=self.arrival + (number - 1) * REDELIVERY_GAP, full_load=self.full_load,
        )

    def envelope(self) -> dict[str, Any]:
        """The landed document: the broker message inside the metadata blocks (see `ingestion.handler.wrap`)."""
        doc = json.loads(wrap(self.delivery()))
        if self.omit_id:
            doc["source_metadata"]["service_bus"].pop("message_id")
        return doc

    def content(self, delivery: int = 1) -> str:
        if self.raw is not None:
            return self.raw
        doc = json.loads(wrap(self.delivery(delivery)))
        if self.omit_id:
            doc["source_metadata"]["service_bus"].pop("message_id")
        return json.dumps(doc, ensure_ascii=False)


# --------------------------------------------------------------------------- builders

def material(key: str, scenario: str, kind: str, time: datetime, data: dict[str, Any], **kw: Any) -> Event:
    return Event("materials", key, f"material.{kind}", time, {"materialNumber": key, **data}, scenario, **kw)


def product(key: str, scenario: str, kind: str, time: datetime, hierarchy: str, main_org: str = "1000") -> Event:
    return Event("products", key, f"product.{kind}", time,
                 {"productKey": key, "marketingHierarchyId": hierarchy, "mainSalesOrg": main_org}, scenario)


def hierarchy(hid: str, scenario: str, time: datetime) -> Event:
    type_id, family_id = hid.split("-")[0], "-".join(hid.split("-")[:2])
    return Event("hierarchy", hid, "hierarchy.created", time,
                 {"id": hid, "typeId": type_id, "familyId": family_id, "groupId": hid}, scenario)


def content(content_id: str, ctype: str, value: str, scenario: str, time: datetime,
            texts: dict[str, str]) -> Event:
    return Event("content", content_id, "content.updated", time,
                 {"id": content_id, "type": ctype, "value": value,
                  "descriptions": [{"language": lang, "value": txt} for lang, txt in texts.items()]},
                 scenario)


def channel(org: str, cid: Any, marketable: bool | None = None, plant: str | None = None) -> dict[str, Any]:
    ch: dict[str, Any] = {"salesOrg": org, "id": cid}
    if marketable is not None:
        ch["onlineMarketable"] = marketable
    if plant is not None:
        ch["deliveringPlantId"] = plant
    return ch


def uoms(pallet: int | None = None, pack: int | None = None) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = [{"type": "base", "unit": "PCE", "weight": {"value": 9.8, "unit": "KGM"}}]
    if pallet:
        rows.append({"type": "alternative", "unit": "PF", "conversion": {"numerator": pallet, "denominator": 1}})
    if pack:
        rows.append({"type": "alternative", "unit": "PK", "conversion": {"numerator": pack, "denominator": 1}})
    return rows


# --------------------------------------------------------------------------- scenarios

def s0_story() -> list[Event]:
    """The running example: a plasterboard that is created, updated sparsely, cleared and translated."""
    s = "S0"
    return [
        hierarchy("H01-20-300", s, at(-0.17)),
        hierarchy("H01-20-310", s, at(-0.17)),
        product("P-10045", s, "created", at(-0.08), "H01-20-300"),
        content("ProductName-P-10045", "Product Name", "P-10045", s, at(-0.07),
                {"EN": "Plasterboard", "DE": "Gipskarton", "FR": "Plaque de plâtre"}),
        content("HierarchyType-H01", "Hierarchy Type", "H01", s, at(-0.06), {"EN": "Boards", "DE": "Platten"}),
        content("HierarchyFamily-H01-20", "Hierarchy Family", "H01-20", s, at(-0.06),
                {"EN": "Plasterboard", "DE": "Gipskarton"}),
        content("HierarchyGroup-H01-20-300", "Hierarchy Group", "H01-20-300", s, at(-0.06),
                {"EN": "Standard boards", "DE": "Standardplatten"}),
        material("M0000100", s, "created", at(0), {
            "materialType": "MAT", "productKey": "P-10045", "isActive": True,
            "name": "Plasterboard 12.5 mm",
            "unitsOfMeasurement": uoms(pallet=96),
            "distributionChannels": [channel("1000", 0, True, "PL01"), channel("1000", "03", False)],
            "buildingGroup": {"type": "TUN", "code": "T-445"},
        }),
        content("MaterialName-M0000100", "Material Name", "M0000100", s, at(0, 5),
               {"EN": "Plasterboard 12.5 mm", "DE": "Gipskarton 12,5 mm", "FR": "Plaque de plâtre 12,5 mm"}),
        material("M0000100", s, "updated", at(1), {"distributionChannels": [channel("1000", "00", plant="PL02")]}),
        material("M0000100", s, "updated", at(2), {"buildingGroup": None}),
    ]


def s1_sparse_updates_same_hour() -> list[Event]:
    s = "S1"
    return [
        material("M0000101", s, "created", at(0, 10), {
            "materialType": "MAT", "productKey": "P-10045", "isActive": True, "name": "Joint filler 5 kg",
            "unitsOfMeasurement": uoms(), "distributionChannels": [channel("1000", "00", True, "PL01")]}),
        material("M0000101", s, "updated", at(0, 30), {"name": "Joint filler 5 kg (new recipe)"}),
        material("M0000101", s, "updated", at(0, 50), {"distributionChannels": [channel("1000", "00", plant="PL03")]}),
    ]


def s2_explicit_null_clear() -> list[Event]:
    s = "S2"
    return [
        material("M0000102", s, "created", at(0, 10), {
            "materialType": "MAT", "productKey": "P-10045", "isActive": True, "name": "Corner bead",
            "distributionChannels": [channel("1000", "00", True, "PL01")],
            "buildingGroup": {"type": "VILMA", "code": "V-1"}}),
        material("M0000102", s, "updated", at(1, 10), {"buildingGroup": None}),
    ]


def s3_duplicate_delivery() -> list[Event]:
    s = "S3"
    return [
        material("M0000103", s, "created", at(0, 20), {
            "materialType": "MAT", "productKey": "P-10045", "isActive": True, "name": "Screw 3.5x35",
            "distributionChannels": [channel("1000", "00", True, "PL01")]}, deliveries=2,
            note="the broker redelivers the same message; each delivery lands as its own file"),
    ]


def s4_late_arrival() -> list[Event]:
    s = "S4"
    return [
        material("M0000104", s, "created", at(0, 25), {
            "materialType": "MAT", "productKey": "P-10045", "isActive": True, "name": "Primer 10 l",
            "distributionChannels": [channel("1000", "00", True, "PL01")]}),
        material("M0000104", s, "updated", at(1, 5), {"name": "Primer 10 l (deep penetration)"},
                 arrival_delay=timedelta(hours=4), folder_at_event_time=True,
                 note="arrives 4 h late but is filed in the folder of its event hour"),
    ]


def s5_malformed() -> list[Event]:
    s = "S5"
    return [
        Event("materials", "BROKEN", "material.created", at(1, 15), None, s, raw="{ this is not json",
              note="truncated payload"),
        Event("materials", "M0000105", "material.created", at(1, 16), {"materialNumber": "M0000105"}, s,
              omit_id=True, note="envelope without an id"),
        Event("materials", "NOKEY", "material.created", at(1, 17), {"name": "Item without a key"}, s,
              note="valid envelope, but the data has no material number: Bronze keeps it, Silver rejects it"),
    ]


def s6_material_before_product() -> list[Event]:
    s = "S6"
    return [
        material("M0000106", s, "created", at(1, 20), {
            "materialType": "MAT", "productKey": "P-10099", "isActive": True, "name": "Tile adhesive",
            "distributionChannels": [channel("2000", "00", True, "PL01")]}),
        product("P-10099", s, "created", at(4, 0), "H01-20-300", main_org="2000"),
    ]


def s7_out_of_scope_type() -> list[Event]:
    s = "S7"
    return [
        material("M0000107", s, "created", at(1, 25), {
            "materialType": "PACK", "productKey": "P-10045", "isActive": True, "name": "Transport pallet",
            "distributionChannels": [channel("1000", "00", True, "PL01")]}),
    ]


def s8_channel_id_types() -> list[Event]:
    s = "S8"
    return [
        material("M0000108", s, "created", at(1, 30), {
            "materialType": "MAT", "productKey": "P-10045", "isActive": True, "name": "Silicone sealant",
            "distributionChannels": [channel("1000", 0, True, "PL01")]},
            note="full load: channel id is the JSON integer 0"),
        material("M0000108", s, "updated", at(2, 30), {"distributionChannels": [channel("1000", "00", plant="PL02")]},
                 note="delta: the same channel id is the string \"00\""),
    ]


def s9_not_marketable() -> list[Event]:
    s = "S9"
    return [
        material("M0000109", s, "created", at(1, 35), {
            "materialType": "MAT", "productKey": "P-10045", "isActive": True, "name": "Display sample",
            "distributionChannels": [channel("1000", "00", False, "PL01")]}),
    ]


def s10_product_move() -> list[Event]:
    s = "S10"
    return [
        material("M0000110", s, "created", at(1, 40), {
            "materialType": "MAT", "productKey": "P-10045", "isActive": True, "name": "Insulation roll",
            "distributionChannels": [channel("1000", "00", True, "PL01")]}),
        material("M0000110", s, "updated", at(3, 40), {"productKey": "P-10046"}),
        product("P-10046", s, "created", at(3, 30), "H01-20-310"),
    ]


def s11_offline_then_online() -> list[Event]:
    s = "S11"
    return [
        material("M0000111", s, "created", at(1, 45), {
            "materialType": "MAT", "productKey": "P-10045", "isActive": True, "name": "Profile 60 mm",
            "distributionChannels": [channel("1000", "00", True, "PL01")]}, online_marketable=True),
        material("M0000111", s, "updated", at(3, 45), {"name": "Profile 60 mm"}, online_marketable=False,
                 note="message-level flag false: offline"),
        material("M0000111", s, "updated", at(5, 45), {"name": "Profile 60 mm"}, online_marketable=True,
                 note="back online"),
    ]


def s12_unmapped_language() -> list[Event]:
    s = "S12"
    return [
        content("MaterialName-M0000101", "Material Name", "M0000101", s, at(0, 15),
                {"EN": "Joint filler 5 kg", "DE": "Fugenspachtel 5 kg", "XX": "-"}),
    ]


def s13_calculated_attributes() -> list[Event]:
    s = "S13"
    return [
        material("M0000113", s, "created", at(2, 0), {
            "materialType": "MAT", "productKey": "P-10045", "isActive": True, "name": "Wall plaster 25 kg",
            "unitsOfMeasurement": uoms(pallet=96, pack=10),
            "distributionChannels": [channel("1000", "00", True, "PL01")]},
            note="96 pieces per pallet (0 decimals) and 9.6 packs per pallet (3 decimals)"),
    ]


SCENARIOS: dict[str, tuple[str, str, Any]] = {
    "S0": ("Running story", "one material's life: created, sparse update, cleared field, translations", s0_story),
    "S1": ("Sparse updates in one hour", "batch collapse and forward-fill (Part 5)", s1_sparse_updates_same_hour),
    "S2": ("Explicit null clear", "presence-aware fill (Parts 4-5)", s2_explicit_null_clear),
    "S3": ("Duplicate delivery", "idempotent MERGE (Part 3)", s3_duplicate_delivery),
    "S4": ("Late-arriving file", "arrival cursor vs folder scan (Part 3)", s4_late_arrival),
    "S5": ("Malformed events", "quarantine vs rejects (Parts 3-4)", s5_malformed),
    "S6": ("Material before product", "unresolved links, reconciliation (Parts 6, 9)", s6_material_before_product),
    "S7": ("Out-of-scope material type", "scope gate (Part 7)", s7_out_of_scope_type),
    "S8": ("Channel id 0 then \"00\"", "key normalisation (Part 7)", s8_channel_id_types),
    "S9": ("Only a non-marketable channel", "empty-list gate, pending ledger (Parts 7, 9)", s9_not_marketable),
    "S10": ("Product key changes", "move scenario (Part 8)", s10_product_move),
    "S11": ("Offline then online", "deactivate and reactivation (Part 8)", s11_offline_then_online),
    "S12": ("Unmapped language", "language drop (Part 6)", s12_unmapped_language),
    "S13": ("Calculated attributes", "governed decimals (Part 7)", s13_calculated_attributes),
}


def build(selected: list[str] | None = None, exclude: list[str] | None = None) -> list[Event]:
    """Events of the chosen scenarios. Ids and sequence numbers are assigned on the full set first,
    so an event keeps the same id whichever subset is requested."""
    events = [e for k in SCENARIOS for e in SCENARIOS[k][2]()]
    order = sorted(range(len(events)), key=lambda i: (events[i].time, i))
    counters: dict[str, int] = dict(BASE_SEQUENCE)
    out: list[Event] = []
    for n, i in enumerate(order, start=1):
        ev = events[i]
        counters[ev.topic] += 1
        out.append(replace(ev, event_id=f"evt-{n:04d}", sequence=counters[ev.topic]))
    return [e for e in out if (not selected or e.scenario in selected) and e.scenario not in (exclude or [])]
