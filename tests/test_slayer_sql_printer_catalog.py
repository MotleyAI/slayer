"""Spec: lang/printer › the optional catalog: the same text save where ``FROM`` would capture a name, which prints
as what it names; each such statement converts back to its query's SQL."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from typing import Any

import pytest
import pytest_asyncio

from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2243_fixtures import dataset, document_text, field, metric, relationship
from tests._ossie_gate_fixtures import Table, file_provider, gate_engine
from tests._slayer_sql_fixtures import BASE_ERROR, MODULE_LOOP, error, result_rows, scott_engine
from tests._slayer_sql_printing import (
    SCOTT_GOLDENS, SHOP_JOIN, SPEC_GOLDENS, converted, holds, printed, printed_on, round_trip_problem_on, spacing,
)
from tests._slayer_sql_roundtrip import converted_back
from tests._slayer_sql_shop import shop_engine

# ``orders`` holds a measure named as the model-scoped metric ``revenue`` and one named as a metric's result name.
ORDERS = Table(name="orders", columns=(("id", "INT"), ("customer_id", "INT"), ("status", "TEXT"), ("amount", "DOUBLE")),
               rows=((1, 1, "paid", 40.0), (2, 1, "paid", 75.5), (3, 2, "void", 12.0)))
CUSTOMERS = Table(name="customers", columns=(("id", "INT"), ("name", "TEXT")), rows=((1, "Ann"), (2, "Bob")))
MODEL_REVENUE = "AGG(orders.revenue) / AGG(customers.customer_count)"
CAPTURE_MODEL = document_text(
    name="capture_model",
    datasets=[
        dataset("orders", primary_key=["id"], fields=[
            field("id", datatype="Integer"), field("customer_id", datatype="Integer"), field("status"),
            field("amount", datatype="Float")],
            metrics=[metric("revenue", "SUM(amount)"), metric("amount_sum", "COUNT(*)")]),
        dataset("customers", primary_key=["id"], fields=[field("id", datatype="Integer"), field("name")],
                metrics=[metric("customer_count", "COUNT(*)")]),
    ],
    relationships=[relationship("orders_to_customers", src="orders", to="customers", from_columns=["customer_id"],
                                to_columns=["id"])],
    metrics=[metric("revenue", MODEL_REVENUE)],
)
MODEL_SCOPED = {"population": "orders", "metrics": ["revenue"]}
RESULT_NAME = {"population": "orders", "dimensions": ["orders.status"], "metrics": ["sum(orders.amount)"],
               "filters": ["amount_sum > 100"]}
HIDDEN_DATASET = {"population": {"dataset": "orders", "alias": "o", "joins": [
    {"type": "inner", "dataset": "customers", "alias": "c", "on": "c.id = o.customer_id"}]},
    "dimensions": ["customers.name"]}
HIDDEN_FILL = {"population": HIDDEN_DATASET["population"], "dimensions": ["fill(o.customer_id, customers.id)"],
               "metrics": ["count(*)"]}


@pytest_asyncio.fixture(scope="module", loop_scope="module", name="scott")
async def _scott(tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with scott_engine("duckdb", tmp_path_factory.mktemp("scott")) as engine:
        yield engine


@pytest_asyncio.fixture(scope="module", loop_scope="module", name="shop")
async def _shop(tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with shop_engine(tmp_path_factory.mktemp("shop")) as engine:
        yield engine


@pytest_asyncio.fixture(scope="module", loop_scope="module", name="capture")
async def _capture(tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    base = tmp_path_factory.mktemp("capture")
    provider = file_provider("duckdb", base / "db", [ORDERS, CUSTOMERS])
    async with gate_engine(provider, base / "engine", data_source="shop", documents=[CAPTURE_MODEL]) as engine:
        yield engine


# --------------------------------------------------------------------------- #
# The catalog is optional, and changes nothing where FROM captures no name
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("name", SCOTT_GOLDENS)
async def test_a_scenario_prints_its_statement_with_a_catalog(scott: SlayerQueryEngine, name: str) -> None:
    query, want = SPEC_GOLDENS[name]
    assert spacing(await printed_on(scott, query)) == spacing(want)


@MODULE_LOOP
async def test_equal_input_and_catalog_print_the_same_text(shop: SlayerQueryEngine) -> None:
    query = {"population": "orders", "dimensions": ["orders.status"],
             "metrics": [{"metric": "sum(orders.discount)", "alias": "revenue"}], "filters": ["revenue > 1"]}
    assert await printed_on(shop, query) == await printed_on(shop, dict(query))


#: Queries whose every bare name is no column of their population.
UNCAPTURED: dict[str, Any] = {
    "an alias in a filter and an order entry": {
        "population": "orders", "dimensions": ["orders.status"],
        "metrics": [{"metric": "sum(orders.amount)", "alias": "total"}], "filters": ["total > 50"],
        "order": [{"field": "total"}]},
    "a model-scoped metric": {"population": "orders", "dimensions": ["orders.status"],
                              "metrics": ["revenue_per_customer"]},
    "no bare name": {"population": "orders", "dimensions": ["customers.region"], "metrics": ["orders.revenue"]},
    "a stage list": [{"name": "s", "population": "orders", "dimensions": ["orders.status"],
                      "metrics": [{"metric": "sum(orders.amount)", "alias": "total"}]},
                     {"population": "s", "metrics": [{"metric": "max(s.total)", "alias": "top"}],
                      "filters": ["top > 1"]}],
}


@MODULE_LOOP
@pytest.mark.parametrize("name", sorted(UNCAPTURED))
async def test_the_catalog_changes_no_text_where_from_captures_no_name(shop: SlayerQueryEngine, name: str) -> None:
    assert await printed_on(shop, UNCAPTURED[name]) == printed(UNCAPTURED[name])


# --------------------------------------------------------------------------- #
# A name FROM would capture
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_model_scoped_metric_a_measure_hides_prints_as_its_expression(capture: SlayerQueryEngine) -> None:
    text = await printed_on(capture, MODEL_SCOPED)
    assert holds(text, f"SELECT {MODEL_REVENUE} FROM orders")
    assert await round_trip_problem_on(capture, MODEL_SCOPED) is None


@MODULE_LOOP
async def test_a_population_in_another_case_reads_its_catalog_entry(capture: SlayerQueryEngine) -> None:
    """A native query reads ``ORDERS`` as ``orders``."""
    query = {**MODEL_SCOPED, "population": "ORDERS"}
    assert holds(await printed_on(capture, query), f"SELECT {MODEL_REVENUE} FROM ORDERS")
    assert await round_trip_problem_on(capture, query) is None


@MODULE_LOOP
async def test_a_stage_read_in_another_case_prints_after_the_stage(shop: SlayerQueryEngine) -> None:
    """``a`` reads ``T``, the stage ``t`` listed after it."""
    query: list[SlayerQuery | dict[str, Any]] = [{"name": "a", "population": "T", "metrics": [{"metric": "max(t.n)", "alias": "top"}]},
             {"name": "t", "population": "orders", "dimensions": ["orders.status"],
              "metrics": [{"metric": "count(orders.*)", "alias": "n"}]},
             {"population": "a", "metrics": [{"metric": "max(a.top)", "alias": "m"}]}]
    text = await printed_on(shop, query)
    assert spacing(text).index("WITH t AS") < spacing(text).index("a AS"), text
    assert await round_trip_problem_on(shop, query) is None


@MODULE_LOOP
async def test_a_stage_column_qualified_in_another_case_keeps_its_name(shop: SlayerQueryEngine) -> None:
    """``ORDERS.id`` is the population's own ``id``: the later stage reads it as ``s.id``."""
    query: list[SlayerQuery | dict[str, Any]] = [{"name": "s", "population": "orders", "dimensions": ["ORDERS.id", "customers.id"]},
             {"population": "s", "metrics": [{"metric": "max(s.id)", "alias": "n"}]}]
    assert holds(await printed_on(shop, query), "SELECT DISTINCT ORDERS.id, customers.id FROM orders")
    assert await round_trip_problem_on(shop, query) is None


@MODULE_LOOP
async def test_a_result_name_a_measure_hides_prints_as_its_expression(capture: SlayerQueryEngine) -> None:
    assert holds(await printed_on(capture, RESULT_NAME), "HAVING AGG(sum(orders.amount)) > 100")
    assert await round_trip_problem_on(capture, RESULT_NAME) is None


def test_a_result_name_prints_as_written_with_no_catalog() -> None:
    assert holds(printed(RESULT_NAME), "amount_sum > 100")


@MODULE_LOOP
async def test_a_dataset_an_alias_hides_prints_as_its_alias_qualified_path(capture: SlayerQueryEngine) -> None:
    assert holds(await printed_on(capture, HIDDEN_DATASET), "SELECT DISTINCT o.customers.name FROM orders AS o")
    assert await round_trip_problem_on(capture, HIDDEN_DATASET) is None


@MODULE_LOOP
async def test_fill_values_headed_by_a_dataset_an_alias_hides_print_as_their_path(capture: SlayerQueryEngine) -> None:
    assert holds(await printed_on(capture, HIDDEN_FILL), "GROUP BY o.customer_id WITH FILL FROM o.customers.id")
    assert await round_trip_problem_on(capture, HIDDEN_FILL) is None


@MODULE_LOOP
async def test_a_dataset_an_alias_hides_prints_as_written_with_no_catalog(capture: SlayerQueryEngine) -> None:
    text = printed(HIDDEN_DATASET)
    assert holds(text, "SELECT DISTINCT customers.name FROM orders AS o")
    with pytest.raises(error(BASE_ERROR), match="alias"):
        await converted(capture, text)


# --------------------------------------------------------------------------- #
# Every kind of written-out name converts back to its query's SQL
# --------------------------------------------------------------------------- #
#: ``amount`` and ``status`` are columns of ``o``; each query reads the name as the entry it declares.
AMOUNT = {"metric": "sum(o.discount)", "alias": "amount"}
DOUBLE = {"metric": "amount * 2", "alias": "double"}
#: Name → (query, the read ``FROM`` would capture, ``None`` where the clause reads an alias first).
WRITTEN_OUT: dict[str, tuple[Any, str | None]] = {
    "an alias read in a metric": ({"population": SHOP_JOIN, "dimensions": ["o.status"], "metrics": [AMOUNT, DOUBLE]},
                                  "amount * 2"),
    "an alias read in a filter": ({"population": SHOP_JOIN, "dimensions": ["o.status"], "metrics": [AMOUNT],
                                   "filters": ["amount > 1"]}, "amount > 1"),
    "an alias read in an order entry": ({"population": SHOP_JOIN, "dimensions": ["o.status"], "metrics": [AMOUNT],
                                         "order": [{"field": "amount", "direction": "desc"}]}, None),
    "an alias read in a dimension": ({"population": SHOP_JOIN, "dimensions": [
        {"field": "o.customer_id", "alias": "status"}, {"field": "status + 1", "alias": "next"}]}, "status + 1"),
    "an alias read in a time dimension": ({"population": SHOP_JOIN, "dimensions": [
        {"field": "o.created_at", "alias": "status"}], "time_dimensions": [{"field": "status", "granularity": "month"}],
        "metrics": [AMOUNT]}, "date_trunc('month', status)"),
    "an alias read in a filled time dimension": ({"population": SHOP_JOIN, "dimensions": [
        {"field": "o.created_at", "alias": "status"}], "time_dimensions": [
        {"field": "fill(status)", "granularity": "month"}], "metrics": [AMOUNT]}, "date_trunc('month', status)"),
    "an alias read as a fill's values": ({"population": SHOP_JOIN, "dimensions": [
        {"field": "o.customer_id", "alias": "status"}, "fill(c.id, status)"], "metrics": [AMOUNT]},
        "WITH FILL FROM status"),
    "an alias read in a transform argument": (
        {"population": SHOP_JOIN, "time_dimensions": [{"field": "o.created_at", "granularity": "month"}],
         "metrics": [AMOUNT, {"metric": "cumsum(amount)", "alias": "run"}]}, "cumsum(amount)"),
    "an entry with a declared type": ({"population": SHOP_JOIN, "dimensions": ["o.status"],
                                       "metrics": [{**AMOUNT, "datatype": "Integer"}, DOUBLE]}, "amount * 2"),
    "a stage": ([{"name": "s", "population": SHOP_JOIN, "dimensions": ["o.status"], "metrics": [AMOUNT, DOUBLE]},
                 {"population": "s", "metrics": [{"metric": "max(s.double)", "alias": "m"}]}], "amount * 2"),
}


#: Name → (query over a named population, a bare name that reads the population's own column, as printed). The
#: pre-2.0 reading (`queries/references`) reads it before the entry declaring it: in an entry a field or a measure,
#: in a filter a field.
OWN_COLUMN: dict[str, tuple[Any, str]] = {
    "a field in an entry": ({"population": "orders", "dimensions": [{"field": "orders.status", "alias": "amount"}],
                             "metrics": [{"metric": "max(amount)", "alias": "m"}]}, "max(amount)"),
    "a field in a filter": ({"population": "orders", "dimensions": [{"field": "orders.status", "alias": "amount"}],
                             "filters": ["amount > 20"]}, "amount > 20"),
    "a stage column in an entry": ([
        {"name": "s", "population": SHOP_JOIN, "dimensions": ["o.status"], "metrics": [AMOUNT, DOUBLE]},
        {"population": "s", "dimensions": [{"field": "s.status", "alias": "amount"}],
         "metrics": [{"metric": "max(amount)", "alias": "m"}]}], "max(amount)"),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", sorted(OWN_COLUMN))
async def test_a_named_populations_own_column_prints_as_written(shop: SlayerQueryEngine, name: str) -> None:
    query, kept = OWN_COLUMN[name]
    assert holds(await printed_on(shop, query), kept)
    assert await round_trip_problem_on(shop, query) is None


@MODULE_LOOP
async def test_a_quoted_name_reads_the_field_of_its_spelling_only(shop: SlayerQueryEngine) -> None:
    """``"Amount"`` is no spelling of the field ``amount``: it reads the entry."""
    query = {"population": "orders", "dimensions": [{"field": "orders.status", "alias": "Amount"}],
             "metrics": [{"metric": 'max("Amount")', "alias": "m"}]}
    assert holds(await printed_on(shop, query), "max(orders.status)")
    assert await round_trip_problem_on(shop, query) is None


@MODULE_LOOP
async def test_a_measure_named_like_an_entry_reads_the_measure_in_an_entry(capture: SlayerQueryEngine) -> None:
    query = {"population": "orders", "metrics": [{"metric": "count(orders.*)", "alias": "amount_sum"},
                                                 {"metric": "amount_sum * 2", "alias": "d"}]}
    assert holds(await printed_on(capture, query), "amount_sum * 2")
    assert await round_trip_problem_on(capture, query) is None


@MODULE_LOOP
async def test_an_order_key_named_like_a_measure_reads_the_entry(capture: SlayerQueryEngine) -> None:
    query = {"population": "orders", "dimensions": ["orders.status"],
             "metrics": [{"metric": "sum(orders.amount)", "alias": "amount_sum"}],
             "order": [{"field": "amount_sum", "direction": "desc"}]}
    assert holds(await printed_on(capture, query), "ORDER BY AGG(sum(orders.amount)) DESC")
    assert await round_trip_problem_on(capture, query) is None


#: The written-out names `lang/printer` lists as round-trip exceptions that return the same rows.
SAME_ROWS = {"an entry with a declared type"}


@MODULE_LOOP
@pytest.mark.parametrize("name", sorted(WRITTEN_OUT))
async def test_a_written_out_name_converts_back_to_the_same_sql(shop: SlayerQueryEngine, name: str) -> None:
    query, captured = WRITTEN_OUT[name]
    text = await printed_on(shop, query)
    assert captured is None or not holds(text, captured), text
    if name in SAME_ROWS:  # a declared type written out as a cast: a round-trip exception returning the same rows
        assert sorted(result_rows(await shop.execute(await converted_back(shop, text)))) == sorted(
            result_rows(await shop.execute(query)))
        return
    assert await round_trip_problem_on(shop, query) is None


@MODULE_LOOP
async def test_an_entry_with_a_declared_type_prints_as_a_cast(shop: SlayerQueryEngine) -> None:
    query, _ = WRITTEN_OUT["an entry with a declared type"]
    assert "CAST(" in spacing(await printed_on(shop, query)).upper()


@pytest.mark.parametrize("name", sorted(WRITTEN_OUT))
def test_a_captured_name_prints_as_written_with_no_catalog(name: str) -> None:
    query, captured = WRITTEN_OUT[name]
    assert captured is None or holds(printed(query), captured)
