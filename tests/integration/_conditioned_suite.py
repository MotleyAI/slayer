"""The live conditioned-relationship checks every Tier 1 database runs (spec: sql/conditioned-joins › Every Tier 1
database returns the same rows, › The boundary instant, › Parity; models/range-keys › Tier at the order date, › A
constant instant).

Tables are the ``tests/_conditioned_fixtures.py`` seed, prefixed ``pit_``, plus:

    edge_orders: 1 at the database's greatest date, 2 at a lesser one, 3 on 2024-06-01 — all customer 7, whose last
        version is open-ended.
    parity_orders / parity_changes: orders exactly at a change, before the first version, with a key that has no
        versions, with a NULL instant, and a change with a NULL start.
    levels / steps / price: the ``tests/_point_fixtures.py`` seed.
"""

from __future__ import annotations

from typing import Any

import sqlglot
from sqlglot import exp

from slayer.core.models import SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from tests._conditioned_fixtures import (
    CHANGE_ROWS,
    ORDERS,
    TIER_AT_SALE_REVENUE,
    TIER_NOW_REVENUE,
    by,
    interval_test,
    orders_dataset,
    rel,
    rows,
    tier_asof,
    tier_at_sale,
    tier_changes_dataset,
    tier_changes_table,
    tier_history_dataset,
    tier_history_table,
    tier_now,
)
from tests._dev1737_fixtures import SERVER_TYPES, SPARK_TABLE, TableSpec, seed_statements
from tests._point_fixtures import (
    AT,
    PRICE,
    STEP_FEES,
    STEP_TIERS,
    levels_dataset,
    levels_table,
    per_step,
    price_dataset,
    step_queries,
    steps_dataset,
    steps_table,
)
from tests._multi_row_insert import insert_rows

TABLE_PREFIX = "pit_"
_TYPES_OF = {"mariadb": "mysql", "motherduck": "duckdb"}
_SUFFIX = {"clickhouse": " ENGINE = MergeTree ORDER BY tuple()", "spark": SPARK_TABLE}
_TYPED_TEMPORALS = ("trino", "presto", "bigquery", "spark", "oracle")

#: Each database's greatest date and a lesser one, as SQL (tasks.md, task 1.2).
GREATEST_DATE_SQL: dict[str, tuple[str, str]] = {
    "postgres": ("DATE 'infinity'", "DATE '5874897-12-31'"),
    "motherduck": ("DATE 'infinity'", "DATE '5881580-07-10'"),
    "redshift": ("DATE '5874897-12-31'", "DATE '5874897-12-30'"),
    "mysql": ("DATE '9999-12-31'", "DATE '9999-12-30'"),
    "mariadb": ("DATE '9999-12-31'", "DATE '9999-12-30'"),
    "tsql": ("CAST('9999-12-31' AS DATE)", "CAST('9999-12-30' AS DATE)"),
    "oracle": ("DATE '9999-12-31'", "DATE '9999-12-30'"),
    "clickhouse": ("toDate32('2299-12-31')", "toDate32('2299-12-30')"),
    "trino": ("DATE '5881580-07-11'", "DATE '5881580-07-10'"),
    "presto": ("DATE '5881580-07-11'", "DATE '5881580-07-10'"),
    "spark": ("DATE '+5881580-07-11'", "DATE '+5881580-07-10'"),
    "snowflake": ("DATE_FROM_PARTS(5881580, 7, 11)", "DATE_FROM_PARTS(5881580, 7, 10)"),
    "bigquery": ("DATE '9999-12-31'", "DATE '9999-12-30'"),
}

PARITY_ORDERS = TableSpec(name="parity_orders", columns=ORDERS.columns, rows=[
    (1, 7, 1, "2024-06-01", 100.0), (2, 7, 1, "2025-01-01", 200.0), (3, 8, 1, "2024-01-01", 40.0),
    (4, 9, 1, "2024-07-01", 60.0), (5, 7, 1, None, 70.0), (6, 8, 1, "2024-07-01", 50.0)])
PARITY_CHANGES = TableSpec(name="parity_changes", columns=tier_changes_table().columns,
                           rows=[*CHANGE_ROWS, (8, "void", None)])
#: ``(order, tier)`` both forms return over the parity tables.
PARITY_TIERS = [(1.0, "silver"), (2.0, "gold"), (3.0, None), (4.0, None), (5.0, None), (6.0, "bronze")]
#: ``lead(x, 1)`` is no as-of end: the same values over an ordinary range key, joined without the native as-of join.
GENERIC_END = "lead(changed_at, 1) over (partition by customer_id order by changed_at)"

_EDGE = TableSpec(name="edge_orders", columns=ORDERS.columns, rows=[(3, 7, 1, "2024-06-01", 100.0)])
EDGE_REVENUE = {None: 10.0, "gold": 1.0, "silver": 100.0}
_EDGE_HISTORY = [(7, "silver", "2023-01-01", "2025-01-01"), (7, "gold", "2025-01-01", None)]



def suite_tables() -> list[TableSpec]:
    return [ORDERS, tier_history_table(), tier_changes_table(), _EDGE,
            TableSpec(name="edge_history", columns=tier_history_table().columns, rows=_EDGE_HISTORY),
            PARITY_ORDERS, PARITY_CHANGES, levels_table(), steps_table(), PRICE]


def server_statements(dialect: str, *, prefix: str = "") -> list[str]:
    """CREATE + INSERT of every table on ``dialect``; ``prefix`` qualifies each name."""
    types = dict(SERVER_TYPES[_TYPES_OF.get(dialect, dialect)])
    out: list[str] = []
    for table in suite_tables():
        column_types = {**types, "DATE": "Nullable(Date32)"} if dialect == "clickhouse" and table is _EDGE else types
        named = table.model_copy(update={"name": f"{prefix}{TABLE_PREFIX}{table.name}"})
        out += seed_statements(named, types=column_types, suffix=_SUFFIX.get(dialect, ""),
                               bits=dialect in ("tsql", "oracle"), typed_temporals=dialect in _TYPED_TEMPORALS,
                               backslashes=dialect == "spark", dialect=dialect)
    greatest, lesser = GREATEST_DATE_SQL[dialect]
    edge = f"{prefix}{TABLE_PREFIX}{_EDGE.name}"
    out.append(insert_rows(edge, [f"(1, 7, 1, {greatest}, 10.0)", f"(2, 7, 1, {lesser}, 1.0)"], dialect=dialect))
    return out


def _homed(model: SlayerDataset, *, data_source: str, prefix: str, table: str) -> SlayerDataset:
    return model.model_copy(update={"data_source": data_source, "source": f"{prefix}{TABLE_PREFIX}{table}"})


def suite_datasets(*, data_source: str, prefix: str = "") -> list[SlayerDataset]:
    """The datasets over ``server_statements``' tables, on datasource ``data_source``."""
    generic = tier_changes_dataset(end=GENERIC_END).model_copy(update={"name": "parity_generic"})
    native = tier_changes_dataset().model_copy(update={"name": "parity_changes"})
    parity = orders_dataset([
        rel("parity_changes", pairs=[("customer_id", "customer_id")], name="native",
            condition=interval_test("order_date", via="native", start="changed_at")),
        rel("parity_generic", pairs=[("customer_id", "customer_id")], name="generic",
            condition=interval_test("order_date", via="generic", start="changed_at"))])
    edge_history = tier_history_dataset(relationships=[]).model_copy(update={"name": "edge_history"})
    edge = orders_dataset([rel("edge_history", pairs=[("customer_id", "customer_id")], name="tier_at_sale",
                               condition=interval_test("order_date", via="tier_at_sale"))])
    models = [
        (orders_dataset([tier_at_sale(), tier_now(), tier_asof()]), "orders"),
        (tier_history_dataset(relationships=[]), "tier_history"),
        (tier_changes_dataset(), "tier_changes"),
        (edge.model_copy(update={"name": "edge_orders"}), "edge_orders"),
        (edge_history, "edge_history"),
        (parity.model_copy(update={"name": "parity_orders"}), "parity_orders"),
        (native, "parity_changes"),
        (generic, "parity_changes"),
        (levels_dataset(relationships=[rel("price", pairs=[("product", "product"), ("tier", "tier")], condition=AT,
                                           name="at")]), "levels"),
        (steps_dataset(), "steps"),
        (price_dataset(), "price"),
    ]
    history = tier_history_dataset(relationships=[])
    # Stored with its fields: a save refuses a condition reading a dataset that declares none.
    tier_qb = SlayerDataset.model_validate({"name": "tier_qb", "data_source": data_source, "fields": history.fields,
                                            "source_queries": [{"population": "tier_history", "dimensions": [
                                                f"tier_history.{f.name}" for f in history.fields]}]})
    hop = [("customer_id", "customer_id")]
    qb_orders = orders_dataset([rel("tier_qb", pairs=hop, name="tier"),
                                rel("tier_qb", pairs=hop, name="tier_at_sale",
                                    condition=interval_test("order_date", via="tier_at_sale"))])
    return [*(_homed(m, data_source=data_source, prefix=prefix, table=t) for m, t in models), tier_qb,
            _homed(qb_orders.model_copy(update={"name": "qb_orders"}), data_source=data_source, prefix=prefix,
                   table="orders")]


def _q(dataset: str, dimension: str, **extra: Any) -> SlayerQuery:
    return SlayerQuery.model_validate({"dimensions": [f"{dataset}.{dimension}"],
                                       "metrics": [{"metric": f"sum({dataset}.amount)", "alias": "revenue"}], **extra})


async def _revenue(engine: SlayerQueryEngine, dataset: str, dimension: str) -> dict[Any, Any]:
    return by(await engine.execute(_q(dataset, dimension)), f"{dataset}.{dimension}")


async def check_tiers(engine: SlayerQueryEngine) -> None:
    """Tier at sale, tier now (also under a zone, its clock that zone's day) and the as-of tier: the groups and sums
    every database returns."""
    assert await _revenue(engine, "orders", "tier_at_sale.tier") == TIER_AT_SALE_REVENUE
    assert await _revenue(engine, "orders", "tier_now.tier") == TIER_NOW_REVENUE
    assert await _revenue(engine, "orders", "tier_asof.tier") == TIER_AT_SALE_REVENUE
    zoned = await engine.execute(_q("orders", "tier_now.tier", time_zone="Asia/Tokyo"))
    assert by(zoned, "orders.tier_now.tier") == TIER_NOW_REVENUE
    assert "CURRENT_DATE" not in (zoned.sql or "").upper()


#: ``qb_orders o`` joined one-to-one to ``orders p``; ``o``'s ``tier`` and ``tier_at_sale`` reach query-backed ``tier_qb``.
QB_JOINED = {"dataset": "qb_orders", "alias": "o",
             "joins": [{"type": "left", "dataset": "orders", "alias": "p", "on": "o.id = p.id"}]}


async def check_query_backed_hop(engine: SlayerQueryEngine) -> None:
    """A joined alias's hop into a query-backed dataset: a dimension, a filter and an interval relationship (spec:
    queries/joined-relations › A path from an alias into a query-backed dataset)."""
    async def revenue(dimension: str, **extra: Any) -> dict[Any, Any]:
        query = {"population": QB_JOINED, "dimensions": [dimension],
                 "metrics": [{"metric": "sum(o.amount)", "alias": "revenue"}], **extra}
        return by(await engine.execute(SlayerQuery.model_validate(query)), dimension)

    assert await revenue("o.tier.tier") == {"bronze": 90.0, "gold": 600.0, "silver": 600.0, None: 60.0}
    assert await revenue("p.customer_id", filters=["o.tier.tier = 'gold'"]) == {7.0: 600.0}
    assert await revenue("o.tier_at_sale.tier") == TIER_AT_SALE_REVENUE


async def check_boundary(engine: SlayerQueryEngine) -> None:
    """An order at the greatest date joins no open-ended version; one a day before does."""
    assert await _revenue(engine, "edge_orders", "tier_at_sale.tier") == EDGE_REVENUE


async def check_points(engine: SlayerQueryEngine) -> None:
    """The level in effect at each step's ``(day, seq)`` and the price in effect on its day."""
    tiers = await engine.execute(step_queries("k.cur.tier"))
    assert per_step(tiers, "k.cur.tier") == STEP_TIERS
    fees = await engine.execute(step_queries("k.cur.at.fee"))
    assert per_step(fees, "k.cur.at.fee") == STEP_FEES


def _asof_joins(sql: str | None, *, read: str) -> int:
    assert sql is not None
    joins = sqlglot.parse_one(sql, read=read).find_all(exp.Join)
    return sum(1 for j in joins if "ASOF" in {str(j.args.get(k) or "").upper() for k in ("method", "kind")}
               or j.args.get("match_condition") is not None)


async def check_parity(engine: SlayerQueryEngine, *, read: str) -> None:
    """The native as-of join and the generic join over the windowed end return the same rows."""
    found = {}
    for hop in ("native", "generic"):
        resp = await engine.execute(SlayerQuery.model_validate({
            "dimensions": ["parity_orders.id", f"parity_orders.{hop}.tier"],
            "metrics": [{"metric": "sum(parity_orders.amount)", "alias": "revenue"}]}))
        found[hop] = (rows(resp, "parity_orders.id", f"parity_orders.{hop}.tier"), _asof_joins(resp.sql, read=read))
    assert found["native"][1] == 1, found
    assert found["generic"][1] == 0, found
    assert found["native"][0] == found["generic"][0] == PARITY_TIERS
