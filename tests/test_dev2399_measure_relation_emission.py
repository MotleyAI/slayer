"""The SQL a source-measure metric emits on BigQuery: the engine's ``AGG`` reads the measure in the query's context,
never an ordinary aggregate or a per-entity pick, and constructs BigQuery refuses on a measure are never emitted.

Spec: compatibility/measure-relation-sources › AGG of a source measure evaluates the engine's measure in the
query's context; Source measures are read only inside AGG (an ordinary source column keeps its meaning).
"""

from __future__ import annotations

from typing import Any

import pytest
import sqlglot
from sqlglot import exp

from slayer.core.enums import DataType
from slayer.core.errors import SlayerError, UnevaluableEntityError
from slayer.core.models import DatasetField, DatasetMetric, DatasourceConfig, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.sql.dialects import dialect_for_ds_type
from tests._dev2243_fixtures import metric
from tests._dev2399_fixtures import (
    DS, MEASURE, REVENUE, agg_calls, assert_reads_measure, catalog_engine, credit_document, dry_sql,
    first_cast_of_agg, graph_document, native_orders, parsed, team_document,
)

BY_REGION = {"population": "orders", "dimensions": ["orders.Orders_region"], "metrics": ["orders.revenue"]}
MONTH = [{"field": "orders.Orders_order_date", "granularity": "month"}]


async def _sql(query: dict[str, Any], *, documents: tuple[str, ...] = (), datasets: tuple[SlayerDataset, ...] = (),
               ) -> str:
    async with catalog_engine(documents=documents or ((graph_document(),) if not datasets else ()),
                              datasets=datasets) as (engine, _):
        return await dry_sql(engine, query)


# --------------------------------------------------------------------------- #
# One dataset
# --------------------------------------------------------------------------- #
async def test_a_plain_group_by_reads_the_measure_with_agg() -> None:
    sql = await _sql(BY_REGION)
    assert_reads_measure(sql)
    cast = first_cast_of_agg(sql)
    assert cast is not None, sql
    assert cast.to.sql(dialect="bigquery") == "FLOAT64", sql


async def test_the_grand_total_reads_the_measure_with_agg() -> None:
    assert_reads_measure(await _sql({"population": "orders", "metrics": ["orders.revenue"]}))


async def test_a_query_filter_reaches_the_measure() -> None:
    sql = await _sql({**BY_REGION, "filters": ["orders.Orders_order_date >= '2024-02-01'"]})
    assert_reads_measure(sql)
    assert "2024-02-01" in sql


async def test_a_time_grain_reaches_the_measure() -> None:
    assert_reads_measure(await _sql({"population": "orders", "metrics": ["orders.revenue"], "time_dimensions": MONTH}))


async def test_a_filter_on_the_metric_reads_the_measure_with_agg() -> None:
    sql = await _sql({**BY_REGION, "filters": ["orders.revenue > 100"]})
    assert any(lit.this == "100" for lit in parsed(sql).find_all(exp.Literal)), sql
    assert_reads_measure(sql, count=None)
    for clause in parsed(sql).find_all(exp.Where, exp.Having):
        bare = [c for c in clause.find_all(exp.Column) if c.name == MEASURE and not c.find_ancestor(*_agg_types())]
        assert bare == [], sql


async def test_a_dataset_filter_wraps_the_measure_relation() -> None:
    sql = await _sql(BY_REGION, datasets=(native_orders(filters=["Orders_amount > 15"]),))
    assert_reads_measure(sql)
    assert "Orders_amount" in sql
    assert "15" in sql


async def test_a_dataset_without_a_primary_key_reads_the_measure_with_agg() -> None:
    base = native_orders()
    keyless = base.model_copy(update={"fields": [f.model_copy(update={"primary_key": False}) for f in base.fields]})
    assert_reads_measure(await _sql({**BY_REGION, "metrics": ["orders.revenue", "cumsum(orders.revenue)"],
                                     "time_dimensions": MONTH}, datasets=(keyless,)))


async def test_a_mixed_metric_routes_each_aggregate_by_its_kind() -> None:
    doc = graph_document(metrics=[metric("revenue_per_order", f"{REVENUE} / COUNT(DISTINCT Orders_order_id)")])
    sql = await _sql({**BY_REGION, "metrics": ["orders.revenue_per_order"]}, documents=(doc,))
    assert_reads_measure(sql)
    counts = [n for n in parsed(sql).find_all(exp.Count) if any(c.name == "Orders_order_id" for c in n.find_all(exp.Column))]
    assert counts, sql


async def test_a_model_scoped_metric_over_the_source_measure_metric() -> None:
    doc = graph_document(model_metrics=[metric("share", "AGG(orders.revenue) / 360")])
    assert_reads_measure(await _sql({"population": "orders", "dimensions": ["orders.Orders_region"],
                                     "metrics": ["share"]}, documents=(doc,)))


@pytest.mark.parametrize("transform", ["cumsum(orders.revenue)", "change(orders.revenue)"])
async def test_a_transform_reads_the_evaluated_measure(transform: str) -> None:
    sql = await _sql({"population": "orders", "metrics": [transform], "time_dimensions": MONTH})
    assert_reads_measure(sql, count=None)


async def test_an_aggregate_over_the_evaluated_measure() -> None:
    sql = await _sql({"population": "orders", "dimensions": ["orders.Orders_region"], "time_dimensions": MONTH,
                      "metrics": ["avg(orders.revenue, partition_by=orders.Orders_region)"]})
    assert_reads_measure(sql)


# --------------------------------------------------------------------------- #
# Across joins (Ossie measure-relation condition 4)
# --------------------------------------------------------------------------- #
def _no_per_entity_pick(sql: str, measure: str = MEASURE) -> None:
    """The measure is never projected through an aggregation or a ``SELECT DISTINCT`` before ``AGG`` reads it."""
    for select in parsed(sql).find_all(exp.Select):
        projected = [c.name for e in select.expressions for c in e.find_all(exp.Column)
                     if not any(a is not None for a in [c.find_ancestor(*_agg_types())])]
        if select.args.get("distinct") is not None:
            assert measure not in projected, sql
        if select.args.get("group") is not None:
            assert measure not in projected, sql


def _agg_types() -> tuple[type, ...]:
    agg = getattr(exp, "Agg", None)
    return (exp.Anonymous,) if agg is None else (agg, exp.Anonymous)


async def test_a_fan_out_dimension_does_not_duplicate_the_measure() -> None:
    """Spec scenario: A join that repeats rows does not duplicate the measure (shape; values are live)."""
    sql = await _sql({"population": "orders", "dimensions": ["orders.teams.team"], "metrics": ["orders.revenue"]},
                     documents=(team_document(),))
    assert_reads_measure(sql)
    _no_per_entity_pick(sql)


async def test_a_to_one_measure_read_from_the_many_side() -> None:
    """Spec scenario: A to-one dataset's measure read from the many side counts each row once (shape)."""
    sql = await _sql({"population": "orders", "dimensions": ["orders.region"], "metrics": ["orders.customers.credit"]},
                     documents=(credit_document(),))
    assert_reads_measure(sql, measure="Customers_total_credit")
    _no_per_entity_pick(sql, measure="Customers_total_credit")


async def test_the_untrusted_to_one_projection_never_projects_a_measure() -> None:
    sql = await _sql({"population": "orders", "dimensions": ["orders.region", "orders.customers.Customers_credit_limit"],
                      "metrics": ["count(orders.order_id)", "orders.customers.credit"]},
                     documents=(credit_document(),))
    distinct = [s for s in parsed(sql).find_all(exp.Select) if s.args.get("distinct") is not None]
    assert distinct, sql
    for select in distinct:
        assert "Customers_total_credit" not in {c.name for e in select.expressions for c in e.find_all(exp.Column)}, sql
        assert not any(isinstance(e, exp.Star) for e in select.expressions), sql
    assert_reads_measure(sql, measure="Customers_total_credit")


async def test_a_to_one_measure_beside_an_ordinary_metric() -> None:
    sql = await _sql({"population": "orders", "dimensions": ["orders.region"],
                      "metrics": ["orders.customers.credit", "count(orders.order_id)"]},
                     documents=(credit_document(),))
    assert_reads_measure(sql, measure="Customers_total_credit")


# --------------------------------------------------------------------------- #
# Fail closed: constructs BigQuery refuses on a measure
# --------------------------------------------------------------------------- #
def _refused_constructs(sql: str) -> list[str]:
    tree = parsed(sql)
    found = []
    if any(isinstance(c.parent, exp.Window) for c in agg_calls(sql)):
        found.append("AGG OVER")
    if any(isinstance(a, exp.Distinct) for c in agg_calls(sql) for a in c.find_all(exp.Distinct)):
        found.append("AGG(DISTINCT)")
    for kind in (exp.Rollup, exp.Cube, exp.GroupingSets):
        if tree.find(kind) is not None:
            found.append(kind.__name__)
    for union in tree.find_all(exp.Union):
        if any(MEASURE == c.name for side in (union.this, union.expression) for c in side.find_all(exp.Column)
               if not c.find_ancestor(*_agg_types())):
            found.append("measure through a set operator")
    return found


async def _refused_or_clean(engine: SlayerQueryEngine, run: Any, *, construct: str) -> None:
    """Either SQL free of every construct BigQuery refuses on a measure, or a typed refusal naming ``construct`` and
    the measure."""
    try:
        sql = await run(engine)
    except UnevaluableEntityError:
        raise
    except SlayerError as exc:
        assert "measure" in str(exc).casefold(), exc
        assert construct.casefold() in str(exc).casefold(), exc
        return
    assert _refused_constructs(sql) == [], sql


@pytest.mark.parametrize(("text", "construct"), [
    ("SELECT Orders_region, AGG(revenue) AS r FROM graph.orders GROUP BY ROLLUP (Orders_region)", "ROLLUP"),
    ("SELECT Orders_region, AGG(revenue) AS r FROM graph.orders GROUP BY CUBE (Orders_region)", "CUBE"),
    ("SELECT Orders_region, AGG(revenue) AS r FROM graph.orders GROUP BY GROUPING SETS ((Orders_region), ())",
     "GROUPING SETS"),
    ("SELECT Orders_region, AGG(revenue) OVER () AS r FROM graph.orders GROUP BY Orders_region", "OVER"),
    ("SELECT AGG(revenue) AS r FROM graph.orders UNION ALL SELECT AGG(revenue) AS r FROM graph.orders", "UNION"),
], ids=["rollup", "cube", "grouping_sets", "agg_over", "union"])
async def test_slayer_sql_never_emits_a_construct_bigquery_refuses(text: str, construct: str) -> None:
    async def run(engine: SlayerQueryEngine) -> str:
        response = await engine.execute_slayer_sql(text, data_source=DS, dry_run=True)
        assert response.sql is not None
        return response.sql

    async with catalog_engine(documents=(graph_document(),)) as (engine, _):
        await _refused_or_clean(engine, run, construct=construct)


@pytest.mark.parametrize("metrics", [
    ["rank(orders.revenue, direction='desc')"], ["orders.revenue", "lag(orders.revenue)"], ["last(orders.revenue)"],
])
async def test_a_transform_over_the_measure_emits_no_construct_bigquery_refuses(metrics: list[str]) -> None:
    async with catalog_engine(documents=(graph_document(),)) as (engine, _):
        sql = await dry_sql(engine, {"population": "orders", "metrics": metrics, "time_dimensions": MONTH})
    assert _refused_constructs(sql) == [], sql
    assert_reads_measure(sql, count=None)


# --------------------------------------------------------------------------- #
# An ordinary source column keeps its meaning
# --------------------------------------------------------------------------- #
async def test_an_ordinary_source_column_renders_as_a_column_on_bigquery() -> None:
    """Spec scenario: An ordinary source column keeps its meaning (shape; values are live)."""
    doc = graph_document(metrics=[metric("paid", "SUM(source.Orders_amount)"), metric("revenue", REVENUE)])
    sql = await _sql({"population": "orders", "dimensions": ["orders.Orders_region"],
                      "metrics": ["orders.paid", "orders.revenue"]}, documents=(doc,))
    assert_reads_measure(sql)
    sums = [n for n in parsed(sql).find_all(exp.Sum)]
    assert any(c.name == "Orders_amount" for s in sums for c in s.find_all(exp.Column)), sql
    assert not [lit for s in sums for lit in s.find_all(exp.Literal) if lit.is_string], sql


#: Datasource types whose SQL reads a double-quoted token as a string, with a connection string for each.
DOUBLE_QUOTE_STRING_TYPES = {
    "bigquery": "bigquery://proj/ds", "mysql": "mysql+pymysql://u:p@h/db", "spark": "impala://h:10000/db",
    "databricks": "databricks://token:t@h?http_path=/sql/1.0/w&catalog=c&schema=s",
}


@pytest.mark.parametrize("ds_type", sorted(DOUBLE_QUOTE_STRING_TYPES))
async def test_a_source_column_reader_is_a_column_on_every_dialect(ds_type: str) -> None:
    ds = DatasourceConfig(name="src", type=ds_type, connection_string=DOUBLE_QUOTE_STRING_TYPES[ds_type])
    dataset = SlayerDataset(name="orders", sql_table="orders", data_source="src",
                            fields=[DatasetField(name="id", primary_key=True), DatasetField(name="region"),
                                    DatasetField(name="amount", datatype=DataType.FLOAT)],
                            metrics=[DatasetMetric(name="paid", expression="SUM(source.amount)")])
    async with catalog_engine(datasets=(dataset,), datasource=ds) as (engine, _):
        response = await engine.execute({"population": "orders", "dimensions": ["orders.region"],
                                         "metrics": ["orders.paid"]}, dry_run=True)
    assert response.sql is not None
    tree = sqlglot.parse_one(response.sql, dialect=dialect_for_ds_type(ds_type).sqlglot_name)
    sums = list(tree.find_all(exp.Sum))
    assert any(c.name == "amount" for s in sums for c in s.find_all(exp.Column)), response.sql
    assert not [lit for s in sums for lit in s.find_all(exp.Literal) if lit.is_string], response.sql
