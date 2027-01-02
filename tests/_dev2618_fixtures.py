"""Seeds and helpers for source-anchor reads and path identity (spec: queries/references).

TPC-H-shaped schema, every relationship many-to-one; ``lineitem → partsupp`` joins on ``(part_key, supp_key)``::

    region (region_key, name): R1 AMERICA | R2 EUROPE
    nation (nation_key, name, region_key): N1 BRAZIL R1 | N2 FRANCE R2 | N3 GERMANY R2
    customer (cust_key, market_segment, nation_key): C1 BUILDING N1 | C2 AUTOMOBILE N2 | C3 BUILDING N3
    supplier (supp_key, name, nation_key): S1 sup1 N1 | S2 sup2 N2 | S3 sup3 N3
    part (part_key, brand, retail_price[, introduced]):
        P1 Brand#1 10 1996-02-01 | P2 Brand#2 20 1997-03-01 | P3 Brand#3 30 1996-05-01 | P4 Brand#4 40 1996-08-01
    partsupp (part_key, supp_key): P1 S1 | P2 S1 | P2 S2 | P3 S3 | P4 S2        (no P4 S3)
    orders (order_key, cust_key, order_date):
        O1 C1 1997-03-01 | O2 C2 1997-06-01 | O3 C3 1996-05-01 | O4 C1 1997-11-01
    lineitem (line_key, order_key, part_key, supp_key, quantity):
        L1 O1 P1 S1 2 | L2 O1 P2 S2 1 | L3 O2 P2 S1 3 | L4 O2 P4 S3 1 | L5 O3 P4 S2 5 | L6 O4 P1 S1 1 | L7 O4 P3 S3 2

``lineitem → part`` and ``lineitem → partsupp → part`` reach the same part; L4 has no ``partsupp`` row.
``part.introduced`` exists only with ``dated_parts`` (it makes ``part`` a spine axis); ``null_part_line`` adds
L8 O1 NULL S1 1.
"""

from __future__ import annotations

import contextlib
import re
from collections.abc import AsyncGenerator
from typing import Any, Optional

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.models import DatasetField, DatasetMetric, DatasetRelationship, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse

from tests._dev1737_fixtures import TableSpec, seed_backend
from tests._dev2212_fixtures import BACKENDS as BACKENDS, DS
from tests._engine_helpers import seeded_exec_engine

_TYPES = {DataType.STRING: "TEXT", DataType.INTEGER: "INT", DataType.FLOAT: "DOUBLE", DataType.DATE: "DATE"}


def rel(to: str, *cols: str, name: Optional[str] = None, to_cols: Optional[tuple[str, ...]] = None,
         cardinality: RelationshipCardinality = RelationshipCardinality.MANY_TO_ONE) -> DatasetRelationship:
    return DatasetRelationship(to=to, name=name, from_columns=list(cols), to_columns=list(to_cols or cols),
                               cardinality=cardinality)


def dataset(name: str, columns: list[tuple[str, DataType]], *, keys: tuple[str, ...],
             rels: tuple[DatasetRelationship, ...] = (), **extra: Any) -> SlayerDataset:
    fields = [DatasetField(name=c, datatype=t) for c, t in columns]
    return SlayerDataset(name=name, source=name, data_source=DS, fields=fields, relationships=list(rels),
                         primary_key=[c for c, _ in columns if c in keys], **extra)


def _table(dataset: SlayerDataset, rows: list[tuple]) -> TableSpec:
    return TableSpec(name=dataset.name, columns=[(f.name, _TYPES[DataType(f.datatype)]) for f in dataset.fields],
                     rows=rows)


S, N, F, D = DataType.STRING, DataType.INTEGER, DataType.FLOAT, DataType.DATE

_PART_ROWS = [("P1", "Brand#1", 10.0, "1996-02-01"), ("P2", "Brand#2", 20.0, "1997-03-01"),
              ("P3", "Brand#3", 30.0, "1996-05-01"), ("P4", "Brand#4", 40.0, "1996-08-01")]


def tpch_datasets(*, dated_parts: bool = False, filters: Optional[dict[str, list[str]]] = None,
                  ) -> list[SlayerDataset]:
    """The TPC-H-shaped datasets; ``filters`` adds dataset filters by dataset name."""
    filters = filters or {}
    part_cols = [("part_key", S), ("brand", S), ("retail_price", F), *([("introduced", D)] if dated_parts else [])]
    return [
        dataset("region", [("region_key", S), ("name", S)], keys=("region_key",)),
        dataset("nation", [("nation_key", S), ("name", S), ("region_key", S)], keys=("nation_key",),
                rels=(rel("region", "region_key"),), filters=filters.get("nation", [])),
        dataset("customer", [("cust_key", S), ("market_segment", S), ("nation_key", S)], keys=("cust_key",),
                 rels=(rel("nation", "nation_key"),), filters=filters.get("customer", [])),
        dataset("supplier", [("supp_key", S), ("name", S), ("nation_key", S)], keys=("supp_key",),
                 rels=(rel("nation", "nation_key"),), filters=filters.get("supplier", [])),
        dataset("part", part_cols, keys=("part_key",), filters=filters.get("part", [])),
        dataset("partsupp", [("part_key", S), ("supp_key", S)], keys=("part_key", "supp_key"),
                 rels=(rel("part", "part_key"), rel("supplier", "supp_key")), filters=filters.get("partsupp", [])),
        dataset("orders", [("order_key", S), ("cust_key", S), ("order_date", D)], keys=("order_key",),
                 rels=(rel("customer", "cust_key"),), filters=filters.get("orders", [])),
        dataset("lineitem", [("line_key", S), ("order_key", S), ("part_key", S), ("supp_key", S), ("quantity", F)],
                 keys=("line_key",),
                 rels=(rel("orders", "order_key"), rel("part", "part_key"), rel("supplier", "supp_key"),
                       rel("partsupp", "part_key", "supp_key")),
                 metrics=[DatasetMetric(name="line_count", expression="count(*)"),
                          DatasetMetric(name="brand_count", expression="count_distinct(part.brand)")],
                 filters=filters.get("lineitem", [])),
    ]


def _tpch_tables(datasets: list[SlayerDataset], *, null_part_line: bool) -> list[TableSpec]:
    by = {d.name: d for d in datasets}
    dated = by["part"].get_field("introduced") is not None
    return [
        _table(by["region"], [("R1", "AMERICA"), ("R2", "EUROPE")]),
        _table(by["nation"], [("N1", "BRAZIL", "R1"), ("N2", "FRANCE", "R2"), ("N3", "GERMANY", "R2")]),
        _table(by["customer"], [("C1", "BUILDING", "N1"), ("C2", "AUTOMOBILE", "N2"), ("C3", "BUILDING", "N3")]),
        _table(by["supplier"], [("S1", "sup1", "N1"), ("S2", "sup2", "N2"), ("S3", "sup3", "N3")]),
        _table(by["part"], [r if dated else r[:3] for r in _PART_ROWS]),
        _table(by["partsupp"], [("P1", "S1"), ("P2", "S1"), ("P2", "S2"), ("P3", "S3"), ("P4", "S2")]),
        _table(by["orders"], [("O1", "C1", "1997-03-01"), ("O2", "C2", "1997-06-01"), ("O3", "C3", "1996-05-01"),
                              ("O4", "C1", "1997-11-01")]),
        _table(by["lineitem"], [("L1", "O1", "P1", "S1", 2.0), ("L2", "O1", "P2", "S2", 1.0),
                                ("L3", "O2", "P2", "S1", 3.0), ("L4", "O2", "P4", "S3", 1.0),
                                ("L5", "O3", "P4", "S2", 5.0), ("L6", "O4", "P1", "S1", 1.0),
                                ("L7", "O4", "P3", "S3", 2.0),
                                *([("L8", "O1", None, "S1", 1.0)] if null_part_line else [])]),
    ]


@contextlib.asynccontextmanager
async def _engine(backend: str, datasets: list[SlayerDataset], tables: list[TableSpec],
                  ) -> AsyncGenerator[SlayerQueryEngine]:
    async with seeded_exec_engine(dialect=backend, seed=lambda p: seed_backend(backend, p, tables),
                                  datasets=datasets) as (engine, _):
        yield engine


@contextlib.asynccontextmanager
async def tpch_engine(backend: str, *, null_part_line: bool = False, **kw: Any) -> AsyncGenerator[SlayerQueryEngine]:
    """Executing engine over the TPC-H-shaped seed (``tpch_datasets``' keywords)."""
    datasets = tpch_datasets(**kw)
    async with _engine(backend, datasets, _tpch_tables(datasets, null_part_line=null_part_line)) as engine:
        yield engine


def date_role_datasets() -> list[SlayerDataset]:
    """``store_sales → date_dim`` on the sale date; ``store_sales → store → date_dim`` on the store's closing date."""
    return [
        dataset("date_dim", [("date_key", N), ("year", N)], keys=("date_key",)),
        dataset("store", [("store_key", S), ("close_date_key", N)], keys=("store_key",),
                 rels=(rel("date_dim", "close_date_key", to_cols=("date_key",)),)),
        dataset("store_sales", [("sale_id", S), ("sale_date_key", N), ("store_key", S), ("amount", F)],
                 keys=("sale_id",),
                 rels=(rel("date_dim", "sale_date_key", to_cols=("date_key",)), rel("store", "store_key"))),
    ]


@contextlib.asynccontextmanager
async def date_role_engine(backend: str) -> AsyncGenerator[SlayerQueryEngine]:
    datasets = date_role_datasets()
    tables = [_table(datasets[0], [(1, 2024), (2, 2025)]), _table(datasets[1], [("T1", 2)]),
              _table(datasets[2], [("X1", 1, "T1", 5.0)])]
    async with _engine(backend, datasets, tables) as engine:
        yield engine


def parallel_edges_datasets() -> list[SlayerDataset]:
    """``orders`` relates to ``customers`` twice on the same keys, as ``buyer`` and ``payer``."""
    return [
        dataset("customers", [("customer_id", S), ("region", S)], keys=("customer_id",)),
        dataset("orders", [("order_id", S), ("customer_id", S)], keys=("order_id",),
                 rels=(rel("customers", "customer_id", name="buyer"), rel("customers", "customer_id", name="payer"))),
    ]


@contextlib.asynccontextmanager
async def parallel_edges_engine(backend: str) -> AsyncGenerator[SlayerQueryEngine]:
    datasets = parallel_edges_datasets()
    tables = [_table(datasets[0], [("C1", "EAST")]), _table(datasets[1], [("O1", "C1")])]
    async with _engine(backend, datasets, tables) as engine:
        yield engine


def twin_datasets() -> list[SlayerDataset]:
    """``profiles`` is ``customers``' one-to-one twin; ``orders`` reaches it directly and through ``customers``."""
    return [
        dataset("customers", [("customer_id", S), ("region", S)], keys=("customer_id",),
                 rels=(rel("profiles", "customer_id", cardinality=RelationshipCardinality.ONE_TO_ONE),)),
        dataset("profiles", [("customer_id", S), ("score", F)], keys=("customer_id",)),
        dataset("orders", [("order_id", S), ("customer_id", S), ("amount", F)], keys=("order_id",),
                 rels=(rel("customers", "customer_id"), rel("profiles", "customer_id"))),
    ]


@contextlib.asynccontextmanager
async def twin_engine(backend: str) -> AsyncGenerator[SlayerQueryEngine]:
    """Orders O1 C1 10 | O2 C1 20 | O3 C2 5; scores C1 2 | C2 3."""
    datasets = twin_datasets()
    tables = [_table(datasets[0], [("C1", "EAST"), ("C2", "WEST")]),
              _table(datasets[1], [("C1", 2.0), ("C2", 3.0)]),
              _table(datasets[2], [("O1", "C1", 10.0), ("O2", "C1", 20.0), ("O3", "C2", 5.0)])]
    async with _engine(backend, datasets, tables) as engine:
        yield engine


def fanning_twin_datasets() -> list[SlayerDataset]:
    """``c`` is ``a``'s twin (keyed by ``a_id``); ``a`` reaches ``b`` reversed directly and through ``c``."""
    return [
        dataset("a", [("a_id", S)], keys=("a_id",)),
        dataset("c", [("a_id", S)], keys=("a_id",), rels=(rel("a", "a_id"),)),
        dataset("b", [("b_id", S), ("a_id", S)], keys=("b_id",), rels=(rel("a", "a_id"), rel("c", "a_id"))),
    ]


@contextlib.asynccontextmanager
async def fanning_twin_engine(backend: str) -> AsyncGenerator[SlayerQueryEngine]:
    """A1 and A2 (twins alike); b: B1 A1 | B2 A1 | B3 A2."""
    datasets = fanning_twin_datasets()
    tables = [_table(datasets[0], [("A1",), ("A2",)]), _table(datasets[1], [("A1",), ("A2",)]),
              _table(datasets[2], [("B1", "A1"), ("B2", "A1"), ("B3", "A2")])]
    async with _engine(backend, datasets, tables) as engine:
        yield engine


def subscription_datasets() -> list[SlayerDataset]:
    """``statuses → subscriptions ← plans ← charges``; ``charges`` also relates to ``subscriptions`` and ``statuses``."""
    month = ("customer", "month")
    return [
        dataset("subscriptions", [("customer", S), ("month", D)], keys=month),
        dataset("statuses", [("customer", S), ("month", D), ("status", S)], keys=(*month, "status"),
                rels=(rel("subscriptions", *month),)),
        dataset("plans", [("customer", S), ("plan", S), ("month", D), ("product", S), ("value", F)],
                keys=("customer", "plan", "month"), rels=(rel("subscriptions", *month),)),
        dataset("charges", [("customer", S), ("plan", S), ("month", D), ("kind", S), ("status", S), ("amount", F)],
                keys=("customer", "plan", "month", "kind"),
                rels=(rel("subscriptions", *month), rel("plans", "customer", "plan", "month"),
                      rel("statuses", *month, "status"))),
    ]


@contextlib.asynccontextmanager
async def subscription_engine(backend: str, *, unreached: bool = True) -> AsyncGenerator[SlayerQueryEngine]:
    """c1: one status row, plans core 60 and addon 40, each cancelled (−60, −40). ``unreached`` adds c2: a core plan 7
    cancelled (−7) and no status row."""
    m = "2026-03-01"
    c2 = unreached
    by = {d.name: d for d in subscription_datasets()}
    tables = [
        _table(by["subscriptions"], [("c1", m), *([("c2", m)] if c2 else [])]),
        _table(by["statuses"], [("c1", m, "active")]),
        _table(by["plans"], [("c1", "p1", m, "core", 60.0), ("c1", "p2", m, "addon", 40.0),
                             *([("c2", "p3", m, "core", 7.0)] if c2 else [])]),
        _table(by["charges"], [("c1", "p1", m, "cancel", "active", -60.0), ("c1", "p2", m, "cancel", "active", -40.0),
                               *([("c2", "p3", m, "cancel", "active", -7.0)] if c2 else [])]),
    ]
    async with _engine(backend, list(by.values()), tables) as engine:
        yield engine


def plans_query(plans: str, **extra: Any) -> dict[str, Any]:
    """Cancelled charges and plan value over the plans reached as ``plans``, a path from its first dataset."""
    return {"population": plans.split(".")[0],
            "metrics": [{"metric": f"sum({plans}.charges.amount) FILTER (WHERE {plans}.charges.kind = 'cancel')",
                         "alias": "cancelled"},
                        {"metric": f"sum({plans}.value)", "alias": "value"}], **extra}


def _dotted(text: str) -> str:
    """``text`` with every arrow between dataset names written as a dot."""
    return re.sub(r"\s*[←→]\s*", ".", text)


def path_notices(resp: SlayerResponse, reference: str, *paths: tuple[str, ...]) -> list[str]:
    """Messages of response notices scheduled for removal in 3.0 that name ``reference`` and every path in ``paths``
    (each a dataset sequence, spelled with arrows or dots)."""
    out = []
    for w in resp.warnings or []:
        if getattr(w, "removal", None) != "3.0" or getattr(w, "kind", None) == "deprecated_input":
            continue
        message = w.human_message()
        if reference in message and all(".".join(p) in _dotted(message) for p in paths):
            out.append(message)
    return out


def scheduled_notices(resp: SlayerResponse) -> list[str]:
    """Messages of every response notice scheduled for removal in 3.0, deprecations aside."""
    return [w.human_message() for w in resp.warnings or []
            if getattr(w, "removal", None) == "3.0" and getattr(w, "kind", None) != "deprecated_input"]
