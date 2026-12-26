"""SQLite computes ``Decimal`` values in decimal arithmetic at every position (spec: queries/exact-decimals › SQLite
computes decimals in decimal arithmetic; aggregations/native-type-preservation › Dialects without exact decimal
storage keep the inferred cast)."""

from __future__ import annotations

from decimal import Decimal
from typing import Any, Optional

import pytest

from slayer.core.enums import DataType
from slayer.core.models import Aggregation, DatasetField, DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._exact_decimal_fixtures import (
    BY_ROW, DEC, FLOAT, INT, SUM_AMOUNT, assert_decimal, big_dataset, big_engine, filtered_ids, m, q, row_value,
    table_engine,
)

STRING = DataType.STRING


@pytest.fixture
async def engine():
    async with big_engine("sqlite") as eng:
        yield eng


def one_row(resp: SlayerResponse) -> dict[str, Any]:
    assert len(resp.data) == 1, resp.data
    return resp.data[0]


def _dataset(name: str, *fields: tuple[str, DataType], **extra: Any) -> SlayerDataset:
    return SlayerDataset(name=name, source=name, data_source="test",
                         primary_key=[n for n, _ in fields if n == "id"],
                         fields=[DatasetField(name=n, datatype=t) for n, t in fields], **extra)


def _q(population: str, **fields: Any) -> SlayerQuery:
    return SlayerQuery.model_validate({"population": population, **fields})


# --------------------------------------------------------------------------- #
# Reading the column
# --------------------------------------------------------------------------- #
async def test_a_text_column_is_exact_end_to_end(engine: SlayerQueryEngine) -> None:
    resp = await engine.execute(q(metrics=[m("sum(big.amount)")]))
    assert_decimal(one_row(resp)["v"], SUM_AMOUNT)


async def test_a_numeric_affinity_column_is_exact_from_the_stored_value() -> None:
    tables = {"aff": ("id INTEGER PRIMARY KEY, v DECIMAL(38,10)", [(1, "12345678901234567.0000000001"), (2, 0.5)])}
    async with table_engine("sqlite", tables=tables, datasets=[_dataset("aff", ("id", INT), ("v", DEC))]) as eng:
        resp = await eng.execute(_q("aff", metrics=[m("sum(aff.v)")]))
    assert_decimal(one_row(resp)["v"], "12345678901234568.5")


async def test_a_decimal_field_over_a_declared_decimal_column_is_exact() -> None:
    tables = {"orders": ("id INTEGER PRIMARY KEY, amount DECIMAL(18,2)", [(1, 1.10), (2, 2.20)])}
    async with table_engine("sqlite", tables=tables, datasets=[_dataset("orders", ("id", INT), ("amount", DEC))]) as eng:
        resp = await eng.execute(_q("orders", metrics=[m("sum(orders.amount)")]))
    assert_decimal(one_row(resp)["v"], "3.3")


async def test_a_column_cell_is_a_decimal_never_text(engine: SlayerQueryEngine) -> None:
    resp = await engine.execute(q(dimensions=["big.id", "big.amount", "big.small"]))
    assert all(isinstance(r["big.amount"], Decimal) and isinstance(r["big.small"], Decimal) for r in resp.data), resp.data
    assert {r["big.id"]: r["big.amount"] for r in resp.data}["A"] == Decimal("12345678901234567.0000000001")


async def test_text_that_is_not_a_number_reads_as_null() -> None:
    tables = {"nums": ("id INTEGER PRIMARY KEY, x TEXT", [(1, "12.5"), (2, "abc"), (3, "")])}
    async with table_engine("sqlite", tables=tables, datasets=[_dataset("nums", ("id", INT), ("x", DEC))]) as eng:
        resp = await eng.execute(_q("nums", metrics=[m("sum(nums.x)", "s"), m("count(nums.x)", "c")]))
    row = one_row(resp)
    assert_decimal(row["s"], "12.5")
    assert row["c"] == 1


# --------------------------------------------------------------------------- #
# Comparison and membership
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(("condition", "kept"), [
    ("big.small > 2.5", {"A", "B"}), ("big.small = 10", {"A"}), ("big.small IN (3.33, 1.01)", {"B", "C"}),
    ("big.small BETWEEN 1.5 AND 10", {"A", "B"}), ("big.small IS NOT DISTINCT FROM 10", {"A"}),
    ("big.small IS DISTINCT FROM 3.330", {"A", "C"}), ("big.small <> 10.0", {"B", "C"}),
    ("big.small < max(big.small, partition_by=[])", {"B", "C"}),
])
async def test_comparison_and_membership(engine: SlayerQueryEngine, condition: str, kept: set[str]) -> None:
    assert await filtered_ids(engine, condition) == kept


@pytest.mark.parametrize(("condition", "kept"), [("small > 2.5", {"A", "B"}), ("small <= 3.33", {"B", "C"}),
                                                ("small <> 10", {"B", "C"}), ("(small) > 2.5", {"A", "B"}),
                                                ("2.5 < (small)", {"A", "B"})])
async def test_a_dataset_filter_compares_decimals_as_numbers(condition: str, kept: set[str]) -> None:
    async with big_engine("sqlite") as eng:
        big = await eng.storage.get_dataset("big", data_source="test")
        assert big is not None
        await eng.storage.save_dataset(big.model_copy(update={"filters": [condition]}))
        resp = await eng.execute(q(dimensions=["big.id"]))
    assert {r["big.id"] for r in resp.data} == kept


async def test_having_compares_the_decimal_sum(engine: SlayerQueryEngine) -> None:
    resp = await engine.execute(q(metrics=[m("sum(big.small)")], filters=["sum(big.small) > 14"]))
    assert_decimal(one_row(resp)["v"], "14.34")


@pytest.mark.parametrize(("metric", "expected"), [("max(big.small)", "10.00"), ("min(big.small)", "1.01")])
async def test_min_and_max_are_numeric(engine: SlayerQueryEngine, metric: str, expected: str) -> None:
    assert_decimal(one_row(await engine.execute(q(metrics=[m(metric)])))["v"], expected)


async def test_ordering_is_numeric(engine: SlayerQueryEngine) -> None:
    resp = await engine.execute(q(dimensions=["big.small"], order=[{"field": "big.small", "direction": "desc"}]))
    assert [r["big.small"] for r in resp.data] == [Decimal("10.00"), Decimal("3.33"), Decimal("1.01")]


# --------------------------------------------------------------------------- #
# Equal values are one group and one key
# --------------------------------------------------------------------------- #
_VALS = {
    "vals": ("id INTEGER PRIMARY KEY, v TEXT, k INTEGER", [(1, "1.0", 1), (2, "1.00", 2), (3, "2", 3)]),
    "keys": ("id INTEGER PRIMARY KEY, label TEXT", [(1, "one"), (2, "two")]),
}
_VALS_DATASETS = [
    _dataset("vals", ("id", INT), ("v", DEC), ("k", INT),
             relationships=[DatasetRelationship(to="keys", from_columns=["v"], to_columns=["id"])]),
    _dataset("keys", ("id", INT), ("label", STRING)),
]


@pytest.fixture
async def vals_engine():
    async with table_engine("sqlite", tables=_VALS, datasets=_VALS_DATASETS) as eng:
        yield eng


async def test_equal_values_are_one_group(vals_engine: SlayerQueryEngine) -> None:
    resp = await vals_engine.execute(_q("vals", dimensions=["vals.v"], metrics=[m("count(vals.*)", "n")]))
    assert sorted((r["vals.v"], r["n"]) for r in resp.data) == [(Decimal(1), 2), (Decimal(2), 1)]


async def test_equal_values_are_one_distinct_value(vals_engine: SlayerQueryEngine) -> None:
    resp = await vals_engine.execute(_q("vals", metrics=[m("count_distinct(vals.v)", "n")]))
    assert one_row(resp)["n"] == 2


async def test_distinct_dimension_values(vals_engine: SlayerQueryEngine) -> None:
    resp = await vals_engine.execute(_q("vals", dimensions=["vals.v"]))
    assert sorted(r["vals.v"] for r in resp.data) == [Decimal(1), Decimal(2)]


async def test_equal_values_are_equal_join_keys(vals_engine: SlayerQueryEngine) -> None:
    resp = await vals_engine.execute(_q("vals", dimensions=["vals.id", "vals.keys.label"]))
    assert {r["vals.id"]: r["vals.keys.label"] for r in resp.data} == {1: "one", 2: "one", 3: "two"}


async def test_a_grain_join_back_on_a_decimal_key(vals_engine: SlayerQueryEngine) -> None:
    resp = await vals_engine.execute(_q("vals", dimensions=["vals.id"],
                                        metrics=[m("count(vals.*, partition_by=vals.v)", "n")]))
    assert {r["vals.id"]: r["n"] for r in resp.data} == {1: 2, 2: 2, 3: 1}


@pytest.mark.parametrize(("condition", "kept"), [("vals.v = 1", {1, 2}), ("vals.v = vals.k", {1})])
async def test_a_decimal_equals_an_integer_of_the_same_value(vals_engine: SlayerQueryEngine, condition: str,
                                                             kept: set[int]) -> None:
    resp = await vals_engine.execute(_q("vals", dimensions=["vals.id"], filters=[condition]))
    assert {r["vals.id"] for r in resp.data} == kept


# --------------------------------------------------------------------------- #
# Windows and ranked values
# --------------------------------------------------------------------------- #
def _by_day(resp: SlayerResponse, name: str) -> list[Any]:
    return [r[name] for r in sorted(resp.data, key=lambda r: str(r["day"]))]


async def test_running_and_windowed_sums(engine: SlayerQueryEngine) -> None:
    resp = await engine.execute(q(time_dimensions=[BY_ROW], metrics=[
        m("cumsum(sum(big.small))", "cs"), m("sum(big.small, window='2d')", "w")]))
    assert _by_day(resp, "cs") == [Decimal("10.00"), Decimal("13.33"), Decimal("14.34")]
    assert _by_day(resp, "w") == [Decimal("10.00"), Decimal("13.33"), Decimal("4.34")]
    assert all(isinstance(v, Decimal) for v in _by_day(resp, "cs") + _by_day(resp, "w")), resp.data


async def test_a_partitioned_maximum(engine: SlayerQueryEngine) -> None:
    resp = await engine.execute(q(dimensions=["big.id"], metrics=[m("max(big.small, partition_by=big.qty)")]))
    assert {r["big.id"]: r["v"] for r in resp.data} == {"A": Decimal("10.00"), "B": Decimal("3.33"), "C": Decimal("1.01")}
    assert all(isinstance(r["v"], Decimal) for r in resp.data), resp.data


async def test_first_ranked_by_a_decimal(engine: SlayerQueryEngine) -> None:
    assert one_row(await engine.execute(q(metrics=[m("first(big.qty, big.small)")])))["v"] == 5


async def test_a_percentile_disc_ranks_numerically(engine: SlayerQueryEngine) -> None:
    assert_decimal(one_row(await engine.execute(q(metrics=[m("percentile_disc(big.small, p=0.5)")])))["v"], "3.33")


# --------------------------------------------------------------------------- #
# Float operations read the decimal as a number
# --------------------------------------------------------------------------- #
_FLOAT_METRICS = [m("avg(big.small)", "a"), m("median(big.small)", "b"), m("stddev_samp(big.small)", "c"),
                  m("percentile(big.small, p=0.5)", "e"), m("sum(big.small) / 3", "f")]


async def test_float_operations_equal_duckdbs(engine: SlayerQueryEngine) -> None:
    got = one_row(await engine.execute(q(metrics=_FLOAT_METRICS)))
    async with big_engine("duckdb") as duck:
        want = one_row(await duck.execute(q(metrics=_FLOAT_METRICS)))
    assert all(isinstance(got[k], float) for k in want), got
    assert got == {k: pytest.approx(v) for k, v in want.items()}


@pytest.mark.parametrize(("expression", "expected"), [
    ("big.small + big.ratio", 3.53), ("greatest(big.small, big.ratio)", 3.33), ("big.small / 3", 1.11),
])
async def test_a_decimal_operand_of_a_float_operation(engine: SlayerQueryEngine, expression: str,
                                                      expected: float) -> None:
    value, typed = await row_value(engine, expression)
    assert typed is FLOAT
    assert isinstance(value, float), value
    assert value == pytest.approx(expected), value


_CUSTOM = [Aggregation(name="share_above", expression="AVG(CASE WHEN {value} > {threshold} THEN 1.0 ELSE 0 END)"),
           Aggregation(name="geomean", expression="EXP(AVG(LN({value})))")]
_CUSTOM_METRICS = [m("share_above(big.small, threshold=2.5)", "s"), m("geomean(big.small)", "g")]


async def test_a_custom_aggregation_reads_the_decimal_as_a_number() -> None:
    dataset = big_dataset(aggregations=_CUSTOM)
    async with big_engine("sqlite", dataset=dataset) as lite, big_engine("duckdb", dataset=dataset) as duck:
        got = one_row(await lite.execute(q(metrics=_CUSTOM_METRICS)))
        want = one_row(await duck.execute(q(metrics=_CUSTOM_METRICS)))
    assert got == {k: pytest.approx(float(v)) for k, v in want.items()}
    assert got["s"] == pytest.approx(2 / 3)


@pytest.mark.parametrize(("expression", "expected"), [
    ("greatest(big.small, 5)", "5"), ("least(big.small, 5)", "3.33"), ("greatest(big.small, big.qty)", "4"),
])
async def test_a_decimal_greatest_compares_an_integer_as_a_number(engine: SlayerQueryEngine, expression: str,
                                                                  expected: str) -> None:
    value, typed = await row_value(engine, expression)
    assert typed is DEC
    assert_decimal(value, expected)


# --------------------------------------------------------------------------- #
# The time spine and paging are unaffected
# --------------------------------------------------------------------------- #
_SALES = {"sales": ("id INTEGER PRIMARY KEY, day TEXT, amount TEXT",
                    [(1, "2024-01-10", "1.10"), (2, "2024-03-05", "2.20"), (3, "2024-04-01", "0.01")])}
_SALES_DATASET = _dataset("sales", ("id", INT), ("day", DataType.DATE), ("amount", DEC), default_time_dimension="day")


async def _spine(**page: Any) -> list[tuple[str, Optional[Decimal]]]:
    spine = {"field": "time_spine.timestamp", "granularity": "month", "date_range": ["2024-01-01", "2024-04-30"]}
    query = _q("sales", time_dimensions=[spine], metrics=[m("sum(sales.amount)", "s")],
               order=[{"field": "time_spine.timestamp", "direction": "asc"}], **page)
    async with table_engine("sqlite", tables=_SALES, datasets=[_SALES_DATASET]) as eng:
        resp = await eng.execute(query)
    assert all(r["s"] is None or isinstance(r["s"], Decimal) for r in resp.data), resp.data
    return [(str(r["time_spine.timestamp"])[:7], r["s"]) for r in resp.data]


async def test_the_spine_carries_exact_sums() -> None:
    assert await _spine() == [("2024-01", Decimal("1.10")), ("2024-02", None), ("2024-03", Decimal("2.20")),
                              ("2024-04", Decimal("0.01"))]


async def test_a_page_of_the_spine() -> None:
    assert await _spine(limit=2, offset=1) == [("2024-02", None), ("2024-03", Decimal("2.20"))]


# --------------------------------------------------------------------------- #
# A Float field over an exact column keeps the inferred cast
# --------------------------------------------------------------------------- #
async def test_a_float_field_over_a_decimal_column_keeps_the_float_cast() -> None:
    tables = {"orders": ("id INTEGER PRIMARY KEY, amount DECIMAL(18,2)", [(1, 1.00), (2, 2.00)])}
    dataset = SlayerDataset(name="orders", source="orders", data_source="test", primary_key=["id"], fields=[
        DatasetField(name="id", datatype=INT),
        DatasetField(name="amount", datatype=FLOAT, db_type="DECIMAL(18,2)")])
    async with table_engine("sqlite", tables=tables, datasets=[dataset]) as eng:
        resp = await eng.execute(_q("orders", metrics=[m("sum(orders.amount)")]))
    assert resp.sql is not None
    assert "AS REAL)" in resp.sql, resp.sql
    value = one_row(resp)["v"]
    assert isinstance(value, float)
    assert value == 3.0
