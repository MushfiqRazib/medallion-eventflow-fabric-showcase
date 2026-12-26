"""Silver is configuration, not code: one engine, one spec per topic.

A spec says which top-level keys of the event's `data` become typed columns. Adding a field to an existing topic is
one line here. Presence is tracked per **top-level key**: a nested object such as `buildingGroup` is replaced as a
unit, so all of its columns share the key's presence.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

from pyspark.sql import Column
from pyspark.sql import functions as F


@dataclass(frozen=True)
class Col:
    name: str                              # Silver column
    key: str                               # key in `data` (header) or in the array element (child)
    dtype: str = "string"
    path: str | None = None                # JSON path inside the value of `key`, e.g. "$.type"
    transform: Callable[[Column], Column] | None = None


@dataclass(frozen=True)
class Child:
    table: str
    array_key: str
    cols: tuple[Col, ...]
    key_cols: tuple[str, ...]              # business key of a child row (together with event_id)


@dataclass(frozen=True)
class TopicSpec:
    topic: str
    table: str
    business_key_field: str                # key in `data` that identifies the entity
    business_key_col: str
    header: tuple[Col, ...]
    children: tuple[Child, ...] = ()


def pad2(c: Column) -> Column:
    """A channel id is the integer 0 in one feed and the string "00" in another: one canonical form at parse time."""
    return F.lpad(c, 2, "0")


SPECS: dict[str, TopicSpec] = {
    "materials": TopicSpec(
        topic="materials", table="silver_materials",
        business_key_field="materialNumber", business_key_col="material_number",
        header=(
            Col("material_type", "materialType"),
            Col("product_key", "productKey"),
            Col("is_active", "isActive", "boolean"),
            Col("name", "name"),
            Col("building_group_type", "buildingGroup", path="$.type"),
            Col("building_group_code", "buildingGroup", path="$.code"),
        ),
        children=(
            Child("silver_materials_channels", "distributionChannels", (
                Col("sales_org", "salesOrg"),
                Col("channel_id", "id", transform=pad2),
                Col("online_marketable", "onlineMarketable", "boolean"),
                Col("delivering_plant_id", "deliveringPlantId"),
            ), key_cols=("sales_org", "channel_id")),
            Child("silver_materials_uoms", "unitsOfMeasurement", (
                Col("uom_type", "type"),
                Col("unit", "unit"),
                Col("weight_value", "weight", "double", path="$.value"),
                Col("weight_unit", "weight", path="$.unit"),
                Col("conversion_numerator", "conversion", "long", path="$.numerator"),
                Col("conversion_denominator", "conversion", "long", path="$.denominator"),
            ), key_cols=("uom_type", "unit")),
        ),
    ),
    "products": TopicSpec(
        topic="products", table="silver_products",
        business_key_field="productKey", business_key_col="product_key",
        header=(Col("marketing_hierarchy_id", "marketingHierarchyId"), Col("main_sales_org", "mainSalesOrg")),
    ),
    "hierarchy": TopicSpec(
        topic="hierarchy", table="silver_hierarchy",
        business_key_field="id", business_key_col="hierarchy_id",
        header=(Col("type_id", "typeId"), Col("family_id", "familyId"), Col("group_id", "groupId")),
    ),
    "content": TopicSpec(
        topic="content", table="silver_content",
        business_key_field="id", business_key_col="content_id",
        header=(Col("content_type", "type"), Col("content_value", "value")),
        children=(
            Child("silver_content_descriptions", "descriptions", (
                Col("language", "language"),
                Col("description_value", "value"),
            ), key_cols=("language",)),
        ),
    ),
}
