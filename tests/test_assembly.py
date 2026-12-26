import os
from datetime import timedelta

import pytest

from helpers import clock_at, table

pytest.importorskip("pyspark")
pytest.importorskip("delta")

from pathlib import Path

from eventflow.assembly import engine as assembly
from eventflow.bronze import loader
from eventflow.generator.make_events import write_landing
from eventflow.generator.scenarios import T0, build
from eventflow.gold import engine as gold
from eventflow.reference import seed
from eventflow.silver import engine as silver

pytestmark = pytest.mark.spark

REFERENCE = Path(__file__).parents[1] / "data" / "reference"


def run_pipeline(spark, lake, landing, hours):
    loader.run(spark, landing, lake, clock=clock_at(hours))
    silver.run(spark, lake)
    gold.run(spark, lake)
    return assembly.run(spark, lake)


def langs(row, column):
    return {t.lang: t.value for t in (row[column] or [])}


# ------------------------------------------------------------------------------------ the language rules

def test_two_sap_codes_for_one_locale_resolve_to_the_newest_and_unmapped_codes_drop(spark):
    schema = "content_id string, language string, description_value string, sequence_number long, event_id string"
    desc = spark.createDataFrame([
        ("c1", "EN", "English", 1, "e1"), ("c1", "GB", "British", 2, "e2"),
        ("c1", "DE", "German", 3, "e3"), ("c1", "XX", "-", 4, "e4"),
    ], schema)
    code_map = spark.createDataFrame([("EN", "eng_GLO"), ("GB", "eng_GLO"), ("DE", "deu_DEU")],
                                     "sap_code string, epim_locale string")
    result = {r.lang: r.value for r in assembly.canonical_translations(desc, code_map).collect()}
    assert result == {"eng_GLO": "British", "deu_DEU": "German"}      # GB is newer than EN; XX has no mapping


def test_broadcast_fills_dialects_but_an_explicit_translation_always_wins(spark):
    explicit = spark.createDataFrame([("c1", "eng_GLO", "E"), ("c1", "deu_DEU", "D"), ("c1", "deu_AUT", "Austrian")],
                                     "content_id string, lang string, value string")
    bmap = spark.createDataFrame([("eng_GLO", "eng_GBR"), ("deu_DEU", "deu_AUT"), ("deu_DEU", "deu_CHE")],
                                 "root_locale string, target_locale string")
    result = {r.lang: r.value for r in assembly.with_broadcast(explicit, bmap).collect()}
    assert result == {"eng_GLO": "E", "eng_GBR": "E", "deu_DEU": "D", "deu_AUT": "Austrian", "deu_CHE": "D"}


def test_only_the_active_rows_of_the_named_version_are_used(spark):
    ref = spark.createDataFrame([("2026_01", True, "EN", "eng_GLO"), ("2026_01", False, "DE", "deu_DEU"),
                                 ("2025_12", True, "FR", "fra_FRA")],
                                "mapping_version string, is_active boolean, sap_code string, epim_locale string")
    assert [r.sap_code for r in assembly.active(ref, "2026_01").collect()] == ["EN"]


# ------------------------------------------------------------------------------------ the assembled story

@pytest.fixture(scope="module")
def story(spark, tmp_path_factory):
    base = tmp_path_factory.mktemp("assembly")
    landing, lake = base / "landing", base / "lake"
    write_landing(build(["S0", "S1", "S12"]), landing)
    seed.seed(spark, lake, REFERENCE)
    first = run_pipeline(spark, lake, landing, 12)
    return lake, first


def test_a_material_is_joined_to_its_product_and_hierarchy(spark, story):
    lake, _ = story
    a = table(spark, lake, "assembled_materials").where("material_number = 'M0000100'").collect()[0]
    assert a.product.marketing_hierarchy_id == "H01-20-300"
    assert (a.hierarchy.type_id, a.hierarchy.family_id, a.hierarchy.group_id) == ("H01", "H01-20", "H01-20-300")
    assert [c.channel_id for c in a.channels] == ["00", "03"]
    assert a.channels[0].delivering_plant_id == "PL02"


def test_material_names_are_broadcast_to_dialects(spark, story):
    lake, _ = story
    a = table(spark, lake, "assembled_materials").where("material_number = 'M0000100'").collect()[0]
    names = langs(a, "material_name_translations")
    assert set(names) == {"eng_GLO", "eng_GBR", "deu_DEU", "deu_AUT", "deu_CHE", "fra_FRA", "fra_BEL", "fra_CHE"}
    assert names["eng_GBR"] == names["eng_GLO"] == "Plasterboard 12.5 mm"


def test_product_and_hierarchy_names_are_never_broadcast(spark, story):
    lake, _ = story
    a = table(spark, lake, "assembled_materials").where("material_number = 'M0000100'").collect()[0]
    assert set(langs(a, "product_name_translations")) == {"eng_GLO", "deu_DEU"}      # FR was sent, and is dropped
    assert langs(a, "hierarchy_family_names")["deu_DEU"] == "Gipskarton"             # joined by the 2-segment prefix
    assert langs(a, "hierarchy_group_names")["eng_GLO"] == "Standard boards"         # and by the 3-segment prefix
    assert langs(a, "hierarchy_type_names")["deu_DEU"] == "Platten"


def test_an_unmapped_language_never_reaches_the_output(spark, story):
    lake, _ = story
    a = table(spark, lake, "assembled_materials").where("material_number = 'M0000101'").collect()[0]
    names = langs(a, "material_name_translations")
    assert "XX" not in names and names["deu_CHE"] == "Fugenspachtel 5 kg"


def test_rebuilding_gives_the_same_table(spark, story):
    lake, first = story
    before = sorted(table(spark, lake, "assembled_materials").drop("assembled_at").collect(),
                    key=lambda r: r.material_number)
    again = assembly.run(spark, lake)
    after = sorted(table(spark, lake, "assembled_materials").drop("assembled_at").collect(),
                   key=lambda r: r.material_number)
    assert again == first and after == before


# ------------------------------------------------------------------------------------ unresolved links

def test_a_material_that_arrives_before_its_product_is_tracked_then_resolved(spark, tmp_path):
    landing, lake = tmp_path / "landing", tmp_path / "lake"
    events = build(["S0", "S6"])
    product_late = [e for e in events if e.scenario == "S6" and e.topic == "products"]
    everything_else = [e for e in events if e not in product_late]

    write_landing(everything_else, landing)
    seed.seed(spark, lake, REFERENCE)
    first = run_pipeline(spark, lake, landing, 12)

    open_links = table(spark, lake, assembly.UNRESOLVED).where("resolved_at IS NULL").collect()
    assert first["open_unresolved_links"] == 1
    assert (open_links[0].material_number, open_links[0].link_type, open_links[0].unresolved_key) == \
        ("M0000106", "product", "P-10099")
    waiting = table(spark, lake, "assembled_materials").where("material_number = 'M0000106'").collect()[0]
    assert waiting.product is None and waiting.product_key == "P-10099"        # kept, not guessed

    paths = write_landing(product_late, landing)                                 # the product finally arrives
    arrival = (T0 + timedelta(hours=14)).timestamp()
    for p in paths:
        os.utime(p, (arrival, arrival))
    second = run_pipeline(spark, lake, landing, 15)

    assert second["open_unresolved_links"] == 0
    link = table(spark, lake, assembly.UNRESOLVED).collect()[0]
    assert link.resolved_at is not None and link.first_seen_at <= link.last_seen_at
    done = table(spark, lake, "assembled_materials").where("material_number = 'M0000106'").collect()[0]
    assert done.product.marketing_hierarchy_id == "H01-20-300" and done.hierarchy.group_id == "H01-20-300"
