"""A UAT-shaped dummy dataset: the *shape* of a real feed, none of its values.

`data/uat_replica/plan.json` was produced from a private measurement of a real test feed and holds only structure:
invented references (m01, p03, h02), which fields each event carried, explicit-null clears, minute offsets, arrival
delays, redelivery flags, channel-id styles and language ranks. This module invents every id, name, number and text
from a seeded random source, so the output is the same on every machine and contains nothing from any real system.

Two deliberate gaps are built in on top of the plan, so the unresolved-link ledger has something to show:
  * the last product arrives hours after the material that points to it (resolves later)
  * one hierarchy never arrives (its materials stay unresolved)
One broker redelivery is added too (the measured feed contained none).
"""

from __future__ import annotations

import json
import random
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from eventflow.generator.scenarios import BASE_SEQUENCE, Event

REPLICA_T0 = datetime(2026, 2, 2, 9, 0, 0, tzinfo=timezone.utc)
LATE_PRODUCT_DELAY = timedelta(hours=3)
MISSING_HIERARCHY = "h09"
LANGS = ("EN", "DE", "FR", "NL", "GB")

# noun -> (EN, DE, FR, NL); GB reuses EN with a British variant where it differs
LEXICON = [
    ("Plasterboard", "Gipskarton", "Plaque de plâtre", "Gipsplaat"),
    ("Joint filler", "Fugenspachtel", "Enduit de jointoiement", "Voegvuller"),
    ("Corner bead", "Eckschutzschiene", "Cornière d'angle", "Hoekprofiel"),
    ("Insulation roll", "Dämmrolle", "Rouleau isolant", "Isolatierol"),
    ("Tile adhesive", "Fliesenkleber", "Colle à carrelage", "Tegellijm"),
    ("Wall plaster", "Wandputz", "Enduit mural", "Muurpleister"),
    ("Silicone sealant", "Silikondichtmasse", "Mastic silicone", "Siliconenkit"),
    ("Deep primer", "Tiefengrund", "Primaire d'accrochage", "Diepgrond"),
    ("Screw", "Schraube", "Vis", "Schroef"),
    ("Metal profile", "Metallprofil", "Profilé métallique", "Metaalprofiel"),
]
CATEGORIES = [("Boards", "Platten", "Plaques", "Platen"), ("Finishing", "Ausbau", "Finition", "Afwerking"),
              ("Fixing", "Befestigung", "Fixation", "Bevestiging")]


def load_plan(path: Path) -> dict[str, Any]:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def _texts(words: tuple[str, ...], langs: list[str], suffix: str = "") -> dict[str, str]:
    en, de, fr, nl = words
    table = {"EN": en, "DE": de, "FR": fr, "NL": nl, "GB": en.replace("Plasterboard", "Plasterboard (UK)")}
    return {code: (table[code] + suffix if code in table else "-") for code in langs}


def _channel(org: str, style: str, index: int, marketable: bool | None, plant: bool, rnd: random.Random) -> dict[str, Any]:
    base = ["00", "03", "10", "20"][index % 4]
    cid: Any = int(base) if style == "int" else (str(int(base)) if style == "str1" else base)
    ch: dict[str, Any] = {"salesOrg": org, "id": cid}
    if marketable is not None:
        ch["onlineMarketable"] = marketable
    if plant:
        ch["deliveringPlantId"] = f"PL{rnd.randint(1, 4):02d}"
    return ch


def _uoms(alt: int, rnd: random.Random) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = [{"type": "base", "unit": "PCE",
                                   "weight": {"value": round(rnd.uniform(0.5, 25), 1), "unit": "KGM"}}]
    for unit in ("PF", "PK")[:alt]:
        rows.append({"type": "alternative", "unit": unit,
                     "conversion": {"numerator": rnd.choice([6, 10, 24, 48, 96]), "denominator": 1}})
    return rows


def build_replica(plan: dict[str, Any], seed: int = 42) -> list[Event]:
    rnd = random.Random(seed)
    t0 = REPLICA_T0
    scenario = "R"
    at = lambda minutes: t0 + timedelta(minutes=minutes)
    product_key = {p["ref"]: f"P-{20000 + i + 1}" for i, p in enumerate(plan["products"])}
    hier = {h["ref"]: {"type": f"H{i + 1:02d}", "family": f"H{i + 1:02d}-{(i + 2) * 10}",
                       "group": f"H{i + 1:02d}-{(i + 2) * 10}-{(i + 3) * 100}"} for i, h in enumerate(plan["hierarchies"])}
    material_no = {m["ref"]: f"M{2000000 + i + 1:07d}" for i, m in enumerate(plan["materials"])}
    words = {m["ref"]: LEXICON[i % len(LEXICON)] for i, m in enumerate(plan["materials"])}
    out: list[Event] = []
    last_product = plan["products"][-1]["ref"]
    redelivered = next(m["ref"] for m in plan["materials"] if len(m["events"]) >= 2)     # the feed shows none; add one

    # hierarchies (except the one that never arrives)
    for ref, h in hier.items():
        if ref == MISSING_HIERARCHY:
            continue
        out.append(Event("hierarchy", h["group"], "hierarchy.created", at(-90), {
            "id": h["group"], "typeId": h["type"], "familyId": h["family"], "groupId": h["group"]}, scenario))

    # products
    first_material = {p["ref"]: min((e["at_min"] for m in plan["materials"] if m["product"] == p["ref"]
                                     for e in m["events"]), default=0) for p in plan["products"]}
    for p in plan["products"]:
        hid = hier[p["hierarchy"]]["group"]
        first = at(-60) if p["ref"] != last_product else at(first_material[p["ref"]]) + LATE_PRODUCT_DELAY
        for n in range(p["events"]):
            kind = "created" if n == 0 else "updated"
            out.append(Event("products", product_key[p["ref"]], f"product.{kind}", first + timedelta(hours=n), {
                "productKey": product_key[p["ref"]], "marketingHierarchyId": hid, "mainSalesOrg": "1000"}, scenario))

    # materials
    for m in plan["materials"]:
        number, w = material_no[m["ref"]], words[m["ref"]]
        mtype = "PACK" if rnd.random() < 0.1 else "MAT"
        dims = f"{rnd.choice([5, 10, 12.5, 15, 25])} {rnd.choice(['mm', 'kg', 'l'])}"
        for n, ev in enumerate(m["events"]):
            data: dict[str, Any] = {"materialNumber": number}
            f, clears = set(ev["fields"]), set(ev["clears"])
            if "materialType" in f:
                data["materialType"] = mtype
            if "productKey" in f:
                data["productKey"] = product_key[m["product"]]
            if "isActive" in f:
                data["isActive"] = ev["is_active"] if ev["is_active"] is not None else True
            if "name" in f:
                data["name"] = f"{w[0]} {dims}" + (" (revised)" if n else "")
            if "unitsOfMeasurement" in f:
                data["unitsOfMeasurement"] = _uoms(ev["alt_uoms"], rnd)
            if "distributionChannels" in f:
                data["distributionChannels"] = [
                    _channel(c["org"], c["id_style"], i, c["marketable"], c["plant"], rnd) for i, c in enumerate(ev["channels"])]
            if "buildingGroup" in f:
                data["buildingGroup"] = {"type": rnd.choice(["TUN", "VILMA"]), "code": f"B-{rnd.randint(1, 999)}"}
            if "buildingGroup" in clears:
                data["buildingGroup"] = None
            delay = timedelta(minutes=ev["arrival_delay_min"])
            out.append(Event("materials", number, "material.created" if n == 0 else "material.updated", at(ev["at_min"]),
                             data, scenario, arrival_delay=delay, folder_at_event_time=delay >= timedelta(hours=3),
                             online_marketable=ev["online_marketable"],
                             deliveries=2 if (m["ref"] == redelivered and n == 1) else max(1, ev["delivery_count"])))

    # content translations
    for c in plan["content"]:
        kind, ref = c["entity"].split(":")
        if kind == "hierarchy" and ref == MISSING_HIERARCHY:
            continue
        if kind == "material":
            cid, value, w = f"MaterialName-{material_no[ref]}", material_no[ref], words[ref]
        elif kind == "product":
            cid, value = f"ProductName-{product_key[ref]}", product_key[ref]
            w = LEXICON[int(ref[1:]) % len(LEXICON)]
        else:
            level = {"Hierarchy Type": "type", "Hierarchy Family": "family", "Hierarchy Group": "group"}[c["ctype"]]
            value = hier[ref][level]
            cid, w = f"{c['ctype'].replace(' ', '')}-{value}", CATEGORIES[int(ref[1:]) % len(CATEGORIES)]
            if level != "type":
                w = tuple(f"{x} {level}" for x in w)
        for n, ev in enumerate(c["events"]):
            langs = [x for x in ev["langs"] if x in LANGS or x == "XX"]
            body = {"id": cid, "type": c["ctype"], "value": value,
                    "descriptions": [{"language": code, "value": txt}
                                     for code, txt in _texts(w, langs, " (revised)" if n else "").items()]}
            out.append(Event("content", cid, "content.updated", at(ev["at_min"]), body, scenario,
                             arrival_delay=timedelta(minutes=rnd.choice([30, 40, 55]))))
    return assign_ids(out)


def assign_ids(events: list[Event], prefix: str = "rep") -> list[Event]:
    order = sorted(range(len(events)), key=lambda i: (events[i].time, i))
    counters = dict(BASE_SEQUENCE)
    result: list[Event] = []
    for n, i in enumerate(order, start=1):
        ev = events[i]
        counters[ev.topic] += 1
        result.append(replace(ev, event_id=f"{prefix}-{n:04d}", sequence=counters[ev.topic]))
    return result
