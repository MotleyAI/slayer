"""Spec: queries/computed-dimensions › An ungrained aggregate behind a name is refused by that name; A dimension
naming a query metric's alias never fails internally. lang/entry-point › A statement's refusal of an ungrained
aggregate behind a name is in statement terms."""

from __future__ import annotations

import re
from collections.abc import AsyncGenerator
from typing import Any

import pytest
import pytest_asyncio
from pydantic import BaseModel

from slayer.core.errors import (
    ComputedDimensionError, DistinctDimensionValuesError, NameCollisionError, PartKind, QueryTypeError, Remedy,
)
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.lang import Conversion, in_sql
from slayer.lang.native import WrittenPart
from tests._dev2420_fixtures import assert_same_outcome, orders_engine, outcome
from tests._module_engines import MODULE_LOOP, checked
from tests._slayer_sql_shop import shop_engine

#: The fix of a metric that is the whole entry, of one inside an expression or under a transform, of a metric
#: entry's alias, and of a reference in a raw-row query.
WHOLE = "metric_as_dimension"
NESTED = "metric_in_dimension"
ALIAS = "metric_alias_in_dimension"
RAW = "raw_rows_no_reference"
NAME_KINDS = {WHOLE, NESTED, ALIAS}

N = {"metric": "count(orders.*)", "alias": "n"}
TOTAL = {"metric": "sum(orders.amount)", "alias": "total"}
PARTITIONED = {"metric": "sum(orders.amount, partition_by=orders.status)", "alias": "total"}
JSON_KEYS = re.compile(r"\b(dimensions|time_dimensions|metrics|distinct_dimension_values)\b")

SHARED = pytest_asyncio.fixture(scope="module", loop_scope="module")


@SHARED
async def shop(tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with checked(shop_engine(tmp_path_factory.mktemp("shop"))) as engine:
        yield engine


@SHARED
async def saved() -> AsyncGenerator[SlayerQueryEngine]:
    async with checked(orders_engine("duckdb")) as engine:
        yield engine


def over_orders(*dimensions: Any, metrics: tuple[dict[str, str], ...] = (N,), **more: Any) -> dict[str, Any]:
    return {"population": "orders", "dimensions": list(dimensions), "metrics": list(metrics), **more}


def aliased(field: str, alias: str) -> dict[str, str]:
    return {"field": field, "alias": alias}


async def refusal(engine: SlayerQueryEngine, query: Any, kind: type[QueryTypeError]) -> QueryTypeError:
    with pytest.raises(kind) as raised:
        await engine.execute(query)
    assert type(raised.value) is kind
    return raised.value


def fix_of(error: QueryTypeError, kind: str) -> Remedy:
    """The one fix ``error`` carries, of ``kind``."""
    assert [str(r.kind) for r in error.remedies] == [kind], error
    return error.remedies[0]


def assert_names(error: QueryTypeError, *, written: str, kind: str) -> None:
    """``error`` names reference ``written`` in its summary and as the one reference of its one fix, of ``kind``."""
    assert fix_of(error, kind).names == [written], error
    assert re.search(rf"(?<![\w.\"]){re.escape(written)}(?![\w.\"])", error.summary), error.summary
    assert "CASE WHEN" not in str(error)


# --------------------------------------------------------------------------- #
# A metric's name
# --------------------------------------------------------------------------- #
WHOLE_ENTRIES = ["revenue", "orders.revenue", "customers.customer_count", "revenue_per_customer", '"revenue"',
                 'orders."revenue"', "orders.customers.customer_count"]


@MODULE_LOOP
@pytest.mark.filterwarnings("ignore::FutureWarning")
@pytest.mark.parametrize("written", WHOLE_ENTRIES)
async def test_a_metric_as_a_dimension_is_refused_by_its_name(shop: SlayerQueryEngine, written: str) -> None:
    error = await refusal(shop, over_orders(written), ComputedDimensionError)
    assert_names(error, written=written, kind=WHOLE)


@MODULE_LOOP
async def test_a_model_scoped_metric_with_no_population_is_refused_by_its_name(shop: SlayerQueryEngine) -> None:
    error = await refusal(shop, {"dimensions": ["revenue_per_customer"]}, ComputedDimensionError)
    assert_names(error, written="revenue_per_customer", kind=WHOLE)


@MODULE_LOOP
async def test_a_metric_as_a_time_dimension_is_refused_by_its_name(shop: SlayerQueryEngine) -> None:
    query = over_orders(time_dimensions=[{"field": "orders.revenue", "granularity": "month"}])
    error = await refusal(shop, query, ComputedDimensionError)
    assert_names(error, written="orders.revenue", kind=WHOLE)
    assert error.part is not None
    assert error.part.kind is PartKind.TIME_DIMENSIONS


@MODULE_LOOP
@pytest.mark.filterwarnings("ignore::FutureWarning")
@pytest.mark.parametrize("written", ["revenue", "revenue_per_customer"])
async def test_a_metric_as_a_time_dimension_with_variables_is_refused_by_its_name(
        shop: SlayerQueryEngine, written: str) -> None:
    query = over_orders(variables={"start": "2024-01-01"}, time_dimensions=[
        {"field": written, "granularity": "month", "date_range": ["{start}", "2024-12-31"]}])
    error = await refusal(shop, query, ComputedDimensionError)
    assert_names(error, written=written, kind=WHOLE)


NESTED_ENTRIES = {
    "inside an expression": ("CASE WHEN revenue > 50 THEN 1 ELSE 0 END", "revenue"),
    "under a transform": ("rank(orders.revenue, direction='desc')", "orders.revenue"),
    "the first of two": ("orders.revenue / order_count", "orders.revenue"),
    "before its bare twin": ("orders.revenue + revenue", "orders.revenue"),
    "under FILTER": ("orders.revenue FILTER (WHERE orders.status = 'paid')", "orders.revenue"),
    "beside a written partitioned aggregate": (
        "orders.revenue + sum(orders.amount, partition_by=orders.status)", "orders.revenue"),
}


@MODULE_LOOP
@pytest.mark.filterwarnings("ignore::FutureWarning")
@pytest.mark.parametrize("case", NESTED_ENTRIES)
async def test_a_metric_inside_a_dimension_is_refused_by_its_name(shop: SlayerQueryEngine, case: str) -> None:
    field, written = NESTED_ENTRIES[case]
    error = await refusal(shop, over_orders(aliased(field, "a")), ComputedDimensionError)
    assert_names(error, written=written, kind=NESTED)
    assert "sum(amount)" not in str(error)


# --------------------------------------------------------------------------- #
# The alias of a query metric
# --------------------------------------------------------------------------- #
ALIAS_ENTRIES = {
    "the whole entry": (TOTAL, "total", "total"),
    "inside an expression": (TOTAL, "CASE WHEN total > 5 THEN 1 ELSE 0 END", "total"),
    "shadowing a model-scoped metric": ({"metric": "sum(orders.amount)", "alias": "revenue_per_customer"},
                                        "revenue_per_customer", "revenue_per_customer"),
}


@MODULE_LOOP
@pytest.mark.parametrize("case", ALIAS_ENTRIES)
async def test_a_query_metrics_alias_in_a_dimension_is_refused_as_an_alias(shop: SlayerQueryEngine, case: str) -> None:
    metric, field, written = ALIAS_ENTRIES[case]
    error = await refusal(shop, over_orders(aliased(field, "d"), metrics=(metric,)), ComputedDimensionError)
    assert_names(error, written=written, kind=ALIAS)


@MODULE_LOOP
@pytest.mark.parametrize("metric", ["sum(orders.amount)", "orders.revenue"])
async def test_a_bare_dimension_naming_an_ungrained_metrics_alias_is_refused_by_it(
        shop: SlayerQueryEngine, metric: str) -> None:
    query = over_orders("total", metrics=({"metric": metric, "alias": "total"},))
    error = await refusal(shop, query, ComputedDimensionError)
    assert_names(error, written="total", kind=ALIAS)


@MODULE_LOOP
async def test_a_bare_dimension_naming_a_partitioned_metrics_alias_collides(shop: SlayerQueryEngine) -> None:
    await refusal(shop, over_orders("total", metrics=(PARTITIONED,)), NameCollisionError)
    response = await shop.execute(over_orders(aliased("total", "t"), metrics=(PARTITIONED,)))
    assert response.columns == ["t", "total"]
    assert sorted(tuple(row.values()) for row in response.data) == [(12.0, 12.0), (270.0, 270.0), (276.5, 276.5)]


@MODULE_LOOP
async def test_other_aliases_keep_their_reading(shop: SlayerQueryEngine) -> None:
    response = await shop.execute(over_orders(aliased("upper(orders.status)", "us"), "us || '-x'"))
    assert response.columns == ["us", "concat_us_x", "n"]
    assert sorted(tuple(row.values()) for row in response.data) == [
        ("OPEN", "OPEN-x", 2), ("PAID", "PAID-x", 5), ("VOID", "VOID-x", 1)]
    monthly = await shop.execute(over_orders(
        aliased("date_part('month', m)", "mn"),
        time_dimensions=[{"field": "orders.created_at", "granularity": "month", "alias": "m"}]))
    assert monthly.columns == ["mn", "m", "n"]
    assert sorted((row["mn"], row["n"]) for row in monthly.data) == [(1, 2), (2, 2), (3, 1), (4, 1), (5, 1), (6, 1)]
    staged = await shop.execute([
        {"name": "s", "population": "orders", "dimensions": ["orders.status"],
         "metrics": [{"metric": "orders.revenue", "alias": "rev"}]},
        {"population": "s", "dimensions": ["s.rev"], "metrics": [{"metric": "count(s.*)", "alias": "n"}]}])
    assert staged.columns == ["s.rev", "n"]
    assert sorted(tuple(row.values()) for row in staged.data) == [(12.0, 1), (270.0, 1), (276.5, 1)]


# --------------------------------------------------------------------------- #
# The arms' order, and what stays as it is
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_metric_in_a_raw_row_query_is_refused_as_raw_rows(shop: SlayerQueryEngine) -> None:
    query = {"population": "orders", "distinct_dimension_values": False, "dimensions": ["orders.revenue"]}
    error = await refusal(shop, query, DistinctDimensionValuesError)
    fix_of(error, RAW)
    assert "orders.revenue" in error.summary


@MODULE_LOOP
async def test_a_metric_under_a_transform_in_a_raw_row_query_is_refused_as_a_transform(shop: SlayerQueryEngine) -> None:
    query = {"population": "orders", "distinct_dimension_values": False,
             "dimensions": [aliased("rank(orders.revenue, direction='desc')", "r")]}
    error = await refusal(shop, query, ComputedDimensionError)
    assert_names(error, written="orders.revenue", kind=RAW)


_GRAIN = ("ComputedDimensionError: The aggregate inside the computed dimension must declare the grain it aggregates "
          "over with partition_by=, e.g. 'CASE WHEN sum(orders.amount, partition_by=orders.city) > 5000 THEN 1 ELSE 0 "
          "END'. Without partition_by the group key is a function of the query's own dimensions and adds no grouping."
          "\n  at dimension {name!r}")
_RAW_ROWS = ("DistinctDimensionValuesError: The computed dimension references an aggregate, so it cannot be used with "
             "distinct_dimension_values=False (raw rows).\n  at dimension 'amount_sum'\n  suggestion: Remove the flag "
             "(the default aggregates) or drop the aggregate from the dimension.")
#: A written aggregate's refusal, captured before the change.
WRITTEN = {
    "alone": (over_orders("sum(orders.amount)"), _GRAIN.format(name="amount_sum")),
    "inside an expression": (over_orders("CASE WHEN sum(orders.amount) > 5 THEN 1 ELSE 0 END"),
                             _GRAIN.format(name="iif_amount_sum_5_1_0")),
    "under a transform": (
        over_orders("cumsum(sum(orders.amount))"),
        "ComputedDimensionError: The aggregate 'sum(amount)' inside the transform in the computed dimension must "
        "declare partition_by= explicitly: the ungrained default (the query's own dimensions) would include the "
        "dimension being defined.\n  at dimension 'cumsum_amount_sum'"),
    "in a raw-row query": ({"population": "orders", "distinct_dimension_values": False,
                            "dimensions": ["sum(orders.amount)"]}, _RAW_ROWS),
}


@MODULE_LOOP
@pytest.mark.parametrize("case", WRITTEN)
async def test_a_written_aggregate_keeps_its_refusal(shop: SlayerQueryEngine, case: str) -> None:
    query, text = WRITTEN[case]
    with pytest.raises(QueryTypeError) as raised:
        await shop.execute(query)
    assert str(raised.value) == text
    assert not NAME_KINDS & {str(r.kind) for r in raised.value.remedies}


@MODULE_LOOP
async def test_a_partitioned_or_row_level_metric_stays_a_dimension(saved: SlayerQueryEngine) -> None:
    def by(field: str) -> dict[str, Any]:
        return over_orders(aliased(field, "k"))

    def monthly(field: str) -> dict[str, Any]:
        return over_orders(time_dimensions=[{"field": field, "granularity": "month", "alias": "m"}])
    pairs = [(by("orders.by_status"), by("sum(orders.amount, partition_by=orders.status)")),
             (monthly("orders.placed"), monthly("orders.created_at"))]
    for name, longhand in pairs:
        got = await outcome(saved, name)
        assert got.error is None, got
        assert got.rows, got
        assert_same_outcome(got, await outcome(saved, longhand))


# --------------------------------------------------------------------------- #
# Restated for a statement
# --------------------------------------------------------------------------- #
class Statement(BaseModel):
    """A statement's conversion — its native queries and the item behind the refused entry, as written (aliased when
    ``alias`` is given, in CTE ``stage`` when one is) — with the place, the reference and the words of the fix its
    refusal shows, and the type it keeps."""

    queries: list[dict[str, Any]]
    item: str
    alias: str | None = None
    stage: str | None = None
    kind: str
    reference: str
    fix: tuple[str, ...]

    def conversion(self) -> Conversion:
        part = WrittenPart(stage=self.stage, kind="dimensions", index=0, text=self.alias or self.item,
                           native=self.alias, expression=self.item)
        return Conversion(queries=self.queries, columns=[], parts=[part])


_GROUPED = ("GROUP BY", "partition_by=")
_BY_METRIC = over_orders({"field": "revenue_per_customer"})
STATEMENTS = {
    # SELECT revenue_per_customer, COUNT(*) AS n FROM shop_model.orders GROUP BY 1
    "a whole select item": Statement(queries=[_BY_METRIC], item="revenue_per_customer", kind="ComputedDimensionError",
                                     reference="revenue_per_customer", fix=_GROUPED),
    # SELECT CASE WHEN revenue > 50 THEN 1 ELSE 0 END AS b, COUNT(*) AS n FROM shop_model.orders GROUP BY 1
    "a name inside an item": Statement(
        queries=[over_orders(aliased("CASE WHEN orders.revenue > 50 THEN 1 ELSE 0 END", "b"))],
        item="CASE WHEN revenue > 50 THEN 1 ELSE 0 END", alias="b", kind="ComputedDimensionError",
        reference="revenue", fix=("partition_by=",)),
    # SELECT rank(revenue, direction='desc') AS r, COUNT(*) AS n FROM shop_model.orders GROUP BY 1
    "a name under a transform": Statement(
        queries=[over_orders(aliased("rank(orders.revenue, direction='desc')", "r"))],
        item="rank(revenue, direction='desc')", alias="r", kind="ComputedDimensionError", reference="revenue",
        fix=("partition_by=",)),
    # SELECT revenue_per_customer
    "a statement that lists rows": Statement(
        queries=[{"dimensions": [{"field": "revenue_per_customer"}], "distinct_dimension_values": False}],
        item="revenue_per_customer", kind="DistinctDimensionValuesError", reference="revenue_per_customer",
        fix=("remove", "GROUP BY")),
    # WITH c AS (SELECT revenue_per_customer, COUNT(*) AS n FROM shop_model.orders GROUP BY 1) SELECT * FROM c
    "an item of a CTE": Statement(
        queries=[{**_BY_METRIC, "name": "c"},
                 {"population": "c", "dimensions": [{"field": "c.revenue_per_customer"}, {"field": "c.n"}]}],
        item="revenue_per_customer", stage="c", kind="ComputedDimensionError", reference="revenue_per_customer",
        fix=_GROUPED),
}


@MODULE_LOOP
@pytest.mark.parametrize("case", STATEMENTS)
async def test_a_statements_refusal_is_in_statement_terms(shop: SlayerQueryEngine, case: str) -> None:
    statement = STATEMENTS[case]
    query: Any = statement.queries if len(statement.queries) > 1 else statement.queries[0]
    with pytest.raises(QueryTypeError) as raised:
        await shop.execute(query)
    restated = in_sql(raised.value, statement.conversion())
    assert type(restated) is type(raised.value)
    assert type(restated).__name__ == statement.kind
    assert restated.location == (statement.alias or statement.item)
    written = rf"(?<![\w.]){re.escape(statement.reference)}(?![\w.])"
    assert re.search(written, restated.summary), restated.summary
    assert restated.suggestion is not None, restated
    for word in statement.fix:
        assert word.lower() in restated.suggestion.lower(), restated.suggestion
    for line in (restated.summary, restated.suggestion, str(restated)):
        assert JSON_KEYS.search(line) is None, line
        assert "orders.revenue" not in line, line
    assert ("outside GROUP BY" in restated.suggestion) == (case in ("a whole select item", "an item of a CTE"))
