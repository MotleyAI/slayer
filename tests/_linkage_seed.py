"""The linkage seed (spec: queries/population › A connected group no dataset determines is linked).

Datasource ``test``::

    orders (id, ordered_at, store_id):  O1 2025-01-10 T1 | O2 2025-02-10 T1 | O3 2025-02-20 T2 | O4 2025-03-05 T2
    items (id, order_id, sku, gift_sku): I1 O1 A | I2 O1 B | I3 O2 B | I4 O3 C | I5 NULL A   (gift_sku = sku)
    products (sku, category):           A food | B food | C toys | D toys
    supplies (id, sku, cost, name, store_id): S1 A 2 flour T1 | S2 A 3 salt T1 | S3 B 5 NULL T2 | S4 D 7 wax T2
    stores (id): T1 | T2
    tickets (id, priority): K1 high | K2 low

``items`` joins many-to-one to ``orders`` and ``products``; ``supplies`` to ``products``; ``ordered_at`` is the axis
of ``orders``. Variants add a relationship: ``store`` (``orders`` and ``supplies`` to ``stores``), ``gift``
(``items.gift_sku`` to ``products`` as ``gift``), ``main`` (names ``items.sku`` to ``products`` ``main``), ``ticket``
(the unrelated ``tickets`` dataset); ``orphan`` adds item I6 O2 C, an O2 item that links no supply.
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator
from typing import Any

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine

from tests._dev1737_fixtures import TableSpec, seed_backend
from tests._engine_helpers import seeded_exec_engine

DS = "test"
ORDER_ITEMS = "count(items.*, partition_by=orders.id)"
SUPPLY_COST = "sum(supplies.cost, partition_by=supplies.id)"
#: ``O * S`` of the spec.
OS = f"{ORDER_ITEMS} * {SUPPLY_COST}"
OID, SID = "orders.id", "supplies.id"
LINKAGE = "items join orders join products join supplies"
LINKAGE_SOURCES = ["items", "orders", "products", "supplies"]
LINKED = [("O1", "S1"), ("O1", "S2"), ("O1", "S3"), ("O2", "S3")]
#: ``O * S`` per linked cell.
LINKED_OS = {("O1", "S1"): 4.0, ("O1", "S2"): 6.0, ("O1", "S3"): 10.0, ("O2", "S3"): 5.0}

TABLES = [
    TableSpec(name="orders", columns=[("id", "TEXT"), ("ordered_at", "DATE"), ("store_id", "TEXT")],
              rows=[("O1", "2025-01-10", "T1"), ("O2", "2025-02-10", "T1"), ("O3", "2025-02-20", "T2"),
                    ("O4", "2025-03-05", "T2")]),
    TableSpec(name="items", columns=[("id", "TEXT"), ("order_id", "TEXT"), ("sku", "TEXT"), ("gift_sku", "TEXT")],
              rows=[("I1", "O1", "A", "A"), ("I2", "O1", "B", "B"), ("I3", "O2", "B", "B"), ("I4", "O3", "C", "C"),
                    ("I5", None, "A", "A")]),
    TableSpec(name="products", columns=[("sku", "TEXT"), ("category", "TEXT")],
              rows=[("A", "food"), ("B", "food"), ("C", "toys"), ("D", "toys")]),
    TableSpec(name="supplies", columns=[("id", "TEXT"), ("sku", "TEXT"), ("cost", "DOUBLE"), ("name", "TEXT"),
                                        ("store_id", "TEXT")],
              rows=[("S1", "A", 2.0, "flour", "T1"), ("S2", "A", 3.0, "salt", "T1"), ("S3", "B", 5.0, None, "T2"),
                    ("S4", "D", 7.0, "wax", "T2")]),
    TableSpec(name="stores", columns=[("id", "TEXT")], rows=[("T1",), ("T2",)]),
    TableSpec(name="tickets", columns=[("id", "TEXT"), ("priority", "TEXT")], rows=[("K1", "high"), ("K2", "low")]),
]


def _f(name: str, datatype: DataType = DataType.STRING) -> DatasetField:
    return DatasetField(name=name, datatype=datatype)


def _to(target: str, column: str, key: str, *, name: str | None = None) -> DatasetRelationship:
    return DatasetRelationship(to=target, from_columns=[column], to_columns=[key], name=name,
                               cardinality=RelationshipCardinality.MANY_TO_ONE)


def datasets(*, store: bool = False, gift: bool = False, main: bool = False, ticket: bool = False,
             products_filters: tuple[str, ...] = ()) -> list[SlayerDataset]:
    """The seed's datasets with the named variants."""
    orders_fields = [_f("id"), _f("ordered_at", DataType.DATE)]
    items_fields = [_f("id"), _f("order_id"), _f("sku")]
    items_relationships = [_to("orders", "order_id", "id"), _to("products", "sku", "sku", name="main" if main else None)]
    supplies_fields = [_f("id"), _f("sku"), _f("cost", DataType.FLOAT), _f("name")]
    if store:
        orders_fields.append(_f("store_id"))
        supplies_fields.append(_f("store_id"))
    if gift:
        items_fields.append(_f("gift_sku"))
        items_relationships.append(_to("products", "gift_sku", "sku", name="gift"))
    out = [
        SlayerDataset(name="orders", source="orders", data_source=DS, fields=orders_fields, primary_key=["id"],
                      default_time_dimension="ordered_at",
                      relationships=[_to("stores", "store_id", "id")] if store else []),
        SlayerDataset(name="items", source="items", data_source=DS, fields=items_fields, primary_key=["id"],
                      relationships=items_relationships),
        SlayerDataset(name="products", source="products", data_source=DS,
                      fields=[_f("sku"), _f("category")], primary_key=["sku"],
                      filters=list(products_filters)),
        SlayerDataset(name="supplies", source="supplies", data_source=DS, fields=supplies_fields, primary_key=["id"],
                      relationships=[_to("products", "sku", "sku"),
                                     *([_to("stores", "store_id", "id")] if store else [])]),
    ]
    if store:
        out.append(SlayerDataset(name="stores", source="stores", data_source=DS, fields=[_f("id")],
                                 primary_key=["id"]))
    if ticket:
        out.append(SlayerDataset(name="tickets", source="tickets", data_source=DS,
                                 fields=[_f("id"), _f("priority")], primary_key=["id"]))
    return out


ORPHAN = ("I6", "O2", "C", "C")


def tables(*, orphan: bool = False) -> list[TableSpec]:
    """The seed's tables, with the ``orphan`` item."""
    return [t.model_copy(update={"rows": [*t.rows, ORPHAN]}) if orphan and t.name == "items" else t for t in TABLES]


@contextlib.asynccontextmanager
async def linkage_seeded(backend: str, *, orphan: bool = False,
                         **variants: Any) -> AsyncGenerator[tuple[SlayerQueryEngine, str]]:
    """``(engine, db_path)`` over the linkage seed with ``datasets``' variants (``orphan``: ``tables``')."""
    async with seeded_exec_engine(dialect=backend, seed=lambda p: seed_backend(backend, p, tables(orphan=orphan)),
                                  datasets=datasets(**variants)) as (engine, db_path):
        yield engine, db_path


@contextlib.asynccontextmanager
async def linkage_engine(backend: str, **variants: Any) -> AsyncGenerator[SlayerQueryEngine]:
    """Executing engine over the linkage seed with ``datasets``' variants."""
    async with linkage_seeded(backend, **variants) as (engine, _):
        yield engine
