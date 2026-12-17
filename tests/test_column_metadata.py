"""Per-result-column labels and descriptions, and coercing declared datatypes (spec: queries/column-metadata;
queries/saved-measures › dotted references; queries/measure-naming › colliding keys)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

import pytest
import sqlglot
from sqlglot import exp

from slayer.core.enums import DataType
from slayer.core.errors import NameCollisionError, QueryTypeError
from slayer.core.models import DatasetField, DatasetMetric, DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.plan import plan_query
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.ir.source_bundle import ResolvedSourceBundle

from tests._engine_helpers import seed_tables, seeded_exec_engine
from tests._slayer_sql_fixtures import converted, run as run_sql

BACKENDS = ("sqlite", "duckdb")
#: The amounts sum to 34.75.
AMOUNT_SUM = 34.75
#: That sum cast to an integer: SQLite truncates, DuckDB rounds.
INTEGER_CAST = {"sqlite": 34, "duckdb": 35}


def _orders() -> SlayerDataset:
    return SlayerDataset(
        name="orders", sql_table="orders", data_source="test",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True, label="Order ID",
                         description="Order key"),
            DatasetField(name="customer_id", datatype=DataType.INTEGER),
            DatasetField(name="amount", datatype=DataType.FLOAT, label="Amount", description="Order amount"),
            DatasetField(name="status", datatype=DataType.STRING, label="Status", description="Order status"),
        ],
        metrics=[
            DatasetMetric(name="order_count", expression="count(id)", label="Orders",
                          description="Number of orders"),
            DatasetMetric(name="net_revenue", expression="sum(amount)", description="Revenue net of refunds"),
        ],
        relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"])],
    )


def _customers() -> SlayerDataset:
    return SlayerDataset(
        name="customers", sql_table="customers", data_source="test",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
            DatasetField(name="spend", datatype=DataType.FLOAT),
        ],
        metrics=[DatasetMetric(name="aov", expression="avg(spend)", label="AOV", description="Average order value")],
    )


def _seed(db_path: str) -> None:
    seed_tables(db_path, {
        "orders": ("id INT, customer_id INT, amount DOUBLE, status TEXT",
                   [(1, 1, 10.5, "paid"), (2, 1, 20.25, "paid"), (3, 2, 4.0, "void")]),
        "customers": ("id INT, spend DOUBLE", [(1, 30.75), (2, 4.0)]),
    })


@pytest.fixture(params=BACKENDS)
def dialect(request: pytest.FixtureRequest) -> str:
    return request.param


@pytest.fixture
async def engine(dialect: str) -> AsyncIterator[SlayerQueryEngine]:
    async with seeded_exec_engine(dialect=dialect, seed=_seed, datasets=[_orders(), _customers()]) as (eng, _):
        yield eng


def _q(**query: Any) -> SlayerQuery:
    return SlayerQuery.model_validate({"population": "orders", **query})


async def _stage_fields(engine: SlayerQueryEngine, **query: Any) -> dict[str, DatasetField]:
    """The fields of a query-backed model whose final stage is ``query``, by name."""
    saved = await engine.save_dataset(SlayerDataset(name="qb", data_source="test", source_queries=[_q(**query)]))
    return {f.name: f for f in saved.fields}


def _metric_label(resp: SlayerResponse, column: str) -> str | None:
    meta = resp.attributes.metrics.get(column) or resp.attributes.dimensions.get(column)
    return meta.label if meta is not None else None


# --------------------------------------------------------------------------- #
# A column's description; the response and the stage schema agree
# --------------------------------------------------------------------------- #
async def test_entry_description_reaches_the_stage_field(engine: SlayerQueryEngine) -> None:
    fields = await _stage_fields(engine, dimensions=["orders.status"], metrics=[
        {"metric": "sum(orders.amount)", "alias": "revenue", "description": "Paid revenue"}])
    assert fields["revenue"].description == "Paid revenue"


async def test_saved_metric_description_reaches_the_stage_field(engine: SlayerQueryEngine) -> None:
    fields = await _stage_fields(engine, dimensions=["orders.status"], metrics=["orders.net_revenue"])
    assert fields["net_revenue"].description == "Revenue net of refunds"


async def test_only_an_observed_value_inherits_the_field_description(engine: SlayerQueryEngine) -> None:
    fields = await _stage_fields(engine, dimensions=["orders.status"], metrics=[
        {"metric": "count(orders.id)", "alias": "c"}, {"metric": "sum(orders.amount)", "alias": "s"},
        {"metric": "avg(orders.amount)", "alias": "a"}, {"metric": "count_distinct(orders.id)", "alias": "cd"},
        {"metric": "max(orders.amount)", "alias": "mx"}, {"metric": "max(orders.amount * 2)", "alias": "mx2"},
        {"metric": "max(orders.amount) + 1", "alias": "mx1"},
    ])
    assert {n: fields[n].description for n in ("c", "s", "a", "cd", "mx", "mx2", "mx1")} == {
        "c": None, "s": None, "a": None, "cd": None, "mx": "Order amount", "mx2": None, "mx1": None}


async def test_dimension_takes_the_field_description(engine: SlayerQueryEngine) -> None:
    fields = await _stage_fields(engine, dimensions=["orders.status"], metrics=["count(orders.*)"])
    assert fields["status"].description == "Order status"


async def test_response_and_stage_schema_agree(engine: SlayerQueryEngine) -> None:
    query = {"dimensions": ["orders.status"],
             "metrics": ["orders.order_count", "max(orders.amount)", "sum(orders.amount)"]}
    expected = {"orders.status": "Status", "orders.order_count": "Orders", "orders.amount_max": "Amount",
                "orders.amount_sum": None}
    resp = await engine.execute(_q(**query), dry_run=True)
    fields = await _stage_fields(engine, **query)
    assert {c: _metric_label(resp, c) for c in expected} == expected
    assert {c: fields[c.removeprefix("orders.")].label for c in expected} == expected


async def test_dotted_saved_metric_description_is_inherited(engine: SlayerQueryEngine) -> None:
    fields = await _stage_fields(engine, metrics=[
        "customers.aov", {"metric": "customers.aov", "alias": "x", "label": "Mean order"}])
    assert set(fields) == {"customers__aov", "x"}
    assert (fields["customers__aov"].label, fields["customers__aov"].description) == ("AOV", "Average order value")
    assert (fields["x"].label, fields["x"].description) == ("Mean order", "Average order value")


# --------------------------------------------------------------------------- #
# A coercing declared datatype makes a distinct value
# --------------------------------------------------------------------------- #
def _sum_casts(sql: str, *, dialect: str) -> list[exp.Cast]:
    """Every CAST in ``sql`` whose operand computes a SUM."""
    return [c for c in sqlglot.parse_one(sql, dialect=dialect).find_all(exp.Cast) if c.this.find(exp.Sum)]


async def test_two_coercions_of_one_sum(engine: SlayerQueryEngine, dialect: str) -> None:
    resp = await engine.execute(_q(metrics=[
        {"metric": "sum(orders.amount)", "alias": "as_int", "datatype": "Integer"},
        {"metric": "sum(orders.amount)", "alias": "as_dec", "datatype": "Decimal"},
    ]))
    [row] = resp.data
    assert (type(row["as_int"]), row["as_int"]) == (int, INTEGER_CAST[dialect])
    assert row["as_dec"] == AMOUNT_SUM
    assert resp.sql is not None
    casts = _sum_casts(resp.sql, dialect=dialect)
    if dialect == "sqlite":  # the Decimal coercion is the registered fixed-decimal cast
        calls = [f for f in sqlglot.parse_one(resp.sql, dialect=dialect).find_all(exp.Anonymous)
                 if f.name.lower() == "slayer_cast_decimal" and f.find(exp.Sum)]
        assert (len(casts), len(calls)) == (1, 1)
        assert casts[0].find_ancestor(exp.Anonymous) is None
        assert calls[0].find_ancestor(exp.Cast) is None
        return
    assert len(casts) == 2
    assert casts[0].to != casts[1].to
    assert not any(c.find_ancestor(exp.Cast) and c.find_ancestor(exp.Cast) in casts for c in casts)


#: The SQL a lone ``sum(orders.amount)`` entry declared ``Integer`` generated before per-column coercion.
SINGLE_COERCION_SQL = {
    "sqlite": 'SELECT\n  CAST(SUM(orders.amount) AS INTEGER) AS "x"\nFROM orders AS orders',
    "duckdb": 'SELECT\n  CAST(SUM(orders.amount) AS BIGINT) AS "x"\nFROM orders AS orders',
}


async def test_single_declared_datatype_sql_is_unchanged(engine: SlayerQueryEngine, dialect: str) -> None:
    resp = await engine.execute(_q(metrics=[{"metric": "sum(orders.amount)", "alias": "x", "datatype": "Integer"}]))
    assert resp.sql == SINGLE_COERCION_SQL[dialect]


#: ``sum(customers.spend)`` per status, cast to an integer: paid 30.75, void 4.0.
STAGED_INTEGER_CAST = {"sqlite": [30, 4], "duckdb": [31, 4]}


def _integer_casts(sql: str, *, dialect: str) -> list[exp.Cast]:
    return [c for c in sqlglot.parse_one(sql, dialect=dialect).find_all(exp.Cast) if c.to.is_type(*exp.DataType.INTEGER_TYPES)]


async def test_coercion_of_a_staged_aggregate_casts_once_in_its_producer(
    engine: SlayerQueryEngine, dialect: str,
) -> None:
    resp = await engine.execute(_q(
        dimensions=["orders.status"],
        metrics=[{"metric": "sum(customers.spend)", "alias": "x", "datatype": "Integer"}]))
    assert [(type(r["x"]), r["x"]) for r in resp.data] == [(int, v) for v in STAGED_INTEGER_CAST[dialect]]
    assert resp.sql is not None
    [cast_] = _integer_casts(resp.sql, dialect=dialect)
    assert cast_.this.find(exp.Sum) is not None


async def test_staged_aggregate_read_raw_and_coerced(engine: SlayerQueryEngine, dialect: str) -> None:
    resp = await engine.execute(_q(dimensions=["orders.status"], metrics=[
        {"metric": "sum(customers.spend)", "alias": "raw"},
        {"metric": "sum(customers.spend)", "alias": "as_int", "datatype": "Integer"},
    ]))
    assert [r["raw"] for r in resp.data] == [30.75, 4.0]
    assert [(type(r["as_int"]), r["as_int"]) for r in resp.data] == [(int, v) for v in STAGED_INTEGER_CAST[dialect]]
    assert resp.sql is not None
    assert len(_integer_casts(resp.sql, dialect=dialect)) == 1


async def test_formula_text_naming_two_coercions_is_refused(engine: SlayerQueryEngine) -> None:
    query = _q(
        metrics=[{"metric": "sum(orders.amount)", "alias": "as_int", "datatype": "Integer"},
                 {"metric": "sum(orders.amount)", "alias": "as_dec", "datatype": "Decimal"}],
        filters=["sum(orders.amount) > 10"])
    with pytest.raises(QueryTypeError) as ei:
        await engine.execute(query)
    assert "as_int" in str(ei.value)
    assert "as_dec" in str(ei.value)


#: A raw and a coerced column of one sum.
RAW_AND_INT = [{"metric": "sum(orders.amount)", "alias": "raw"},
               {"metric": "sum(orders.amount)", "alias": "as_int", "datatype": "Integer"}]


@pytest.mark.parametrize("query", [
    {"filter": ["raw > 10"]},
    {"filter": ["as_int > 10"]},
    {"order": [{"field": "raw", "direction": "desc"}]},
    {"order": [{"field": "as_int", "direction": "desc"}]},
], ids=["filter_raw", "filter_coerced", "order_raw", "order_coerced"])
async def test_an_alias_names_its_own_column(engine: SlayerQueryEngine, query: dict) -> None:
    resp = await engine.execute(_q(dimensions=["orders.status"], metrics=RAW_AND_INT, **query))
    assert resp.data[0]["orders.status"] == "paid"


async def test_declared_array_casts_nothing(engine: SlayerQueryEngine, dialect: str) -> None:
    resp = await engine.execute(_q(metrics=[{"metric": "sum(orders.amount)", "alias": "a", "datatype": "Array"}]))
    assert resp.data == [{"a": AMOUNT_SUM}]
    assert resp.sql is not None
    assert not list(sqlglot.parse_one(resp.sql, dialect=dialect).find_all(exp.Cast))


async def test_text_declared_datatype_shares_the_value(engine: SlayerQueryEngine) -> None:
    # A declared String casts nothing, so the formula's text still names one value.
    resp = await engine.execute(_q(
        dimensions=["orders.status"],
        metrics=["sum(orders.amount)", {"metric": "sum(orders.amount)", "alias": "s", "datatype": "String"}],
        order=[{"field": "sum(orders.amount)", "direction": "asc"}]))
    assert [r["orders.status"] for r in resp.data] == ["void", "paid"]


async def test_formula_text_naming_one_coercion_orders_by_it(engine: SlayerQueryEngine) -> None:
    resp = await engine.execute(_q(
        dimensions=["orders.status"],
        metrics=[{"metric": "sum(orders.amount)", "datatype": "Integer"}],
        order=[{"field": "sum(orders.amount)", "direction": "asc"}]))
    assert [r["orders.status"] for r in resp.data] == ["void", "paid"]


def test_non_coercing_declared_datatype_shares_the_value() -> None:
    bundle = ResolvedSourceBundle(dialect="postgres", population=_orders(), referenced_datasets=[_customers()])
    planned = plan_query(query=_q(metrics=[
        "count(orders.id)", {"metric": "count(orders.id)", "alias": "n", "datatype": "Integer"}]), bundle=bundle)
    slots = [*planned.row_slots, *planned.aggregate_slots, *planned.combined_expression_slots]
    assert len([s for s in slots if not s.hidden]) == 1


# --------------------------------------------------------------------------- #
# Repeated saved metrics and metadata conflicts
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("metrics", [
    ["orders.order_count", "orders.order_count"],
    ["orders.order_count", {"metric": "orders.order_count", "label": "Orders"}],
], ids=["twice", "restated_label"])
async def test_repeated_saved_metric_merges(engine: SlayerQueryEngine, metrics: list[Any]) -> None:
    resp = await engine.execute(_q(metrics=metrics))
    assert resp.columns == ["orders.order_count"]
    assert _metric_label(resp, "orders.order_count") == "Orders"


@pytest.mark.parametrize(("label", "columns"), [("Orders", 1), ("Other", 2)], ids=["restated", "conflicting"])
async def test_slayer_sql_merges_a_restated_saved_metric(engine: SlayerQueryEngine, label: str, columns: int) -> None:
    text = f"SELECT AGG(orders.order_count), AGG(orders.order_count) WITH (label = '{label}') FROM orders"
    [query] = await converted(engine, text)
    aliases = [m.get("alias") for m in query["metrics"] if isinstance(m, dict)]
    assert len({a for a in aliases if a is not None}) == columns - 1
    assert len((await run_sql(engine, text)).columns) == 2


@pytest.mark.parametrize("second", [
    {"metric": "orders.order_count", "label": "Other"},
    {"metric": "orders.order_count", "description": "Other"},
    {"metric": "orders.order_count", "datatype": "Float"},
    {"metric": "count(orders.id)", "label": "Other"},
    {"metric": "count(orders.id)", "description": "Other"},
    {"metric": "count(orders.id)", "datatype": "Float"},
], ids=["label", "description", "coerced_type", "formula_label", "formula_description", "formula_coerced_type"])
async def test_merge_with_conflicting_metadata_suggests_alias(engine: SlayerQueryEngine, second: dict) -> None:
    query = _q(metrics=[second["metric"], second])
    with pytest.raises(NameCollisionError) as ei:
        await engine.execute(query)
    assert "flatten" not in ei.value.summary
    assert ei.value.suggestion is not None
    assert "alias" in ei.value.suggestion
