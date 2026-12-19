"""A ``Decimal`` value is typed, computed and returned exactly on SQLite, DuckDB and Postgres (spec: queries/exact-decimals;
queries/casts › Cast to a decimal type is a Decimal; queries/mixed-type-coercion)."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path
from typing import Any, Optional

import duckdb
import pytest
import sqlglot
from pytest_postgresql import factories
from sqlalchemy.exc import DBAPIError
from sqlglot import exp

from slayer.core.enums import DataType
from slayer.core.errors import ScalarOperandTypeError, SlayerError
from slayer.core.models import DatasetField, DatasetMetric, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._dev2217_fixtures import sql_engine
from tests._dev2243_fixtures import dataset, document_text, field, metric
from tests._dev2373_fixtures import stage_columns
from tests._exact_decimal_fixtures import (
    BACKENDS, BY_ROW, DEC, FLOAT, INT, SUM_AMOUNT, TIER1_DIALECTS, assert_decimal, big_dataset, big_engine, d, filtered_ids, m,
    planned_type, q, row_value,
)
from tests._ossie_gate import sqlglot_name

postgresql_proc = factories.postgresql_proc(port=None, postgres_options="-c unix_socket_directories=")

_FLOATING = (exp.DataType.Type.DOUBLE, exp.DataType.Type.FLOAT)


@pytest.fixture(params=BACKENDS)
def backend(request: pytest.FixtureRequest) -> str:
    return request.param


@pytest.fixture
def pg_info(backend: str, request: pytest.FixtureRequest) -> Any:
    return request.getfixturevalue("postgresql_proc") if backend == "postgres" else None


@pytest.fixture
async def engine(backend: str, pg_info: Any):
    async with big_engine(backend, pg_info=pg_info) as eng:
        yield eng


def float_casts(sql: Optional[str], *, dialect: str) -> list[exp.Cast]:
    assert sql is not None
    return [c for c in sqlglot.parse_one(sql, dialect=sqlglot_name(dialect)).find_all(exp.Cast) if c.to.this in _FLOATING]


def one_row(resp: SlayerResponse) -> dict[str, Any]:
    assert len(resp.data) == 1, resp.data
    return resp.data[0]


def by_day(resp: SlayerResponse, name: str) -> list[Any]:
    return [r[name] for r in sorted(resp.data, key=lambda r: str(r["day"]))]


def assert_decimals(values: list[Any], expected: list[Optional[str]], *, where: str = "") -> None:
    assert len(values) == len(expected), (where, values)
    for value, want in zip(values, expected):
        if want is None:
            assert value is None, (where, values)
        else:
            assert_decimal(value, want, where=where)


# --------------------------------------------------------------------------- #
# A Decimal value is never computed through a float
# --------------------------------------------------------------------------- #
class TestNeverAFloat:
    async def test_a_sum_keeps_every_digit(self, engine: SlayerQueryEngine, backend: str) -> None:
        resp = await engine.execute(q(metrics=[m("sum(big.amount)")]))
        assert_decimal(one_row(resp)["v"], SUM_AMOUNT)
        assert float_casts(resp.sql, dialect=backend) == [], resp.sql

    async def test_a_saved_metric_with_a_declared_decimal(self, backend: str, pg_info: Any) -> None:
        dataset_ = big_dataset(metrics=[DatasetMetric(name="total", expression="SUM(amount)", datatype=DEC)])
        async with big_engine(backend, pg_info=pg_info, dataset=dataset_) as eng:
            resp = await eng.execute(q(metrics=["big.total"]))
        assert_decimal(one_row(resp)["big.total"], SUM_AMOUNT)

    async def test_a_dimension_is_a_decimal(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(dimensions=["big.id", "big.small"]))
        assert {r["big.id"]: r["big.small"] for r in resp.data} == {
            "A": Decimal("10.00"), "B": Decimal("3.33"), "C": Decimal("1.01")}
        assert all(isinstance(r["big.small"], Decimal) for r in resp.data), resp.data

    async def test_a_filter_compares_the_decimal(self, engine: SlayerQueryEngine) -> None:
        assert await filtered_ids(engine, "big.small > 2.5") == {"A", "B"}

    async def test_order_is_numeric(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(dimensions=["big.small"], order=[{"field": "big.small", "direction": "asc"}]))
        assert_decimals([r["big.small"] for r in resp.data], ["1.01", "3.33", "10.00"])

    async def test_a_group_key_is_a_decimal(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(dimensions=["big.small"], metrics=[m("count(big.*)", "n")]))
        assert sorted((r["big.small"], r["n"]) for r in resp.data) == [
            (Decimal("1.01"), 1), (Decimal("3.33"), 1), (Decimal("10.00"), 1)]
        assert all(isinstance(r["big.small"], Decimal) for r in resp.data), resp.data

    async def test_a_ranked_value_is_a_decimal(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(metrics=[m("first(big.small, big.id)")]))
        assert_decimal(one_row(resp)["v"], "10.00")

    async def test_a_later_stage_reads_a_decimal(self, engine: SlayerQueryEngine) -> None:
        first = q(name="s", metrics=[m("sum(big.small)", "t")])
        resp = await engine.execute([first, SlayerQuery.model_validate({"population": "s", "dimensions": ["s.t"]})])
        assert_decimal(one_row(resp)["s.t"], "14.34")
        assert resp.column_types["s.t"] is DEC

    def test_a_later_stage_types_the_column_decimal(self) -> None:
        first = q(name="s", metrics=[m("sum(big.small)", "t")])
        root = SlayerQuery.model_validate({"population": "s", "dimensions": ["s.t"]})
        assert stage_columns([first, root], stage="s", datasets=[big_dataset()])["t"].datatype is DEC

    async def test_a_query_backed_dataset_keeps_the_decimal(self, backend: str, pg_info: Any) -> None:
        saved = SlayerDataset.model_validate({"name": "qb", "data_source": "test", "source_queries": [
            {"population": "big", "metrics": [m("sum(big.amount)", "s")]}]})
        async with big_engine(backend, pg_info=pg_info, extra_datasets=[saved]) as eng:
            resp = await eng.execute(SlayerQuery.model_validate({"population": "qb", "dimensions": ["qb.s"]}))
        assert_decimal(one_row(resp)["qb.s"], SUM_AMOUNT)
        assert resp.column_types["qb.s"] is DEC

    async def test_a_decimal_field_over_a_double_column(self) -> None:
        dataset_ = big_dataset(extra_fields=[DatasetField(name="rd", expression="ratio", datatype=DEC)])
        async with big_engine("duckdb", dataset=dataset_) as eng:
            resp = await eng.execute(q(metrics=[m("sum(big.rd)")]))
        assert resp.sql is not None
        tree = sqlglot.parse_one(resp.sql, dialect="duckdb")
        assert [c for c in tree.find_all(exp.Cast) if c.this.find(exp.Column)] == [], resp.sql
        (expected,) = duckdb.sql("SELECT SUM(x) FROM (VALUES (0.1::DOUBLE), (0.2), (0.3)) t(x)").fetchone() or (None,)
        assert one_row(resp)["v"] == expected


async def test_the_compliance_case_format_decimal_exact(tmp_path: Path) -> None:
    """Formerly the compliance gap ``format-decimal-exact``."""
    sql = ("CREATE TABLE big (id VARCHAR, amount DECIMAL(38,2));"
           "INSERT INTO big VALUES ('A', 12345678901234567.89), ('B', 0.01);")
    doc = document_text(name="m", datasets=[dataset("big", primary_key=["id"], fields=[
        field("id"), field("amount", datatype="Decimal")], metrics=[metric("total", "SUM(amount)")])])
    async with sql_engine(tmp_path, sql=sql, documents=[doc]) as engine:
        response = await engine.execute({"population": "big", "metrics": ["big.total"]})
    assert response.data == [{"big.total": Decimal("12345678901234567.90")}]


# --------------------------------------------------------------------------- #
# Decimal typing
# --------------------------------------------------------------------------- #
class TestTyping:
    async def test_exact_arithmetic(self, engine: SlayerQueryEngine) -> None:
        expected = {"a": "28.68", "b": "26.34", "c": "2.34", "e": "205.6356", "f": "-14.34"}
        resp = await engine.execute(q(metrics=[
            m("sum(big.small) * 2", "a"), m("sum(big.small) + sum(big.qty)", "b"), m("sum(big.small) % 3", "c"),
            m("sum(big.small) * sum(big.small)", "e"), m("-sum(big.small)", "f")]))
        row = one_row(resp)
        for name, want in expected.items():
            assert_decimal(row[name], want, where=name)
            assert resp.column_types[name] is DEC, name

    async def test_exact_aggregates(self, engine: SlayerQueryEngine) -> None:
        expected = {"a": "0.1000000002", "b": "12345678901234567.0000000001", "c": "3.33", "e": "10.00", "f": "1.01"}
        resp = await engine.execute(q(metrics=[
            m("min(big.amount)", "a"), m("max(big.amount)", "b"), m("percentile_disc(big.small, p=0.5)", "c"),
            m("first(big.small, big.id)", "e"), m("last(big.small, big.id)", "f")]))
        row = one_row(resp)
        for name, want in expected.items():
            assert_decimal(row[name], want, where=name)
            assert resp.column_types[name] is DEC, name

    async def test_running_sum_and_change(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(time_dimensions=[BY_ROW], metrics=[
            m("cumsum(sum(big.small))", "cs"), m("change(sum(big.small))", "ch")]))
        assert_decimals(by_day(resp, "cs"), ["10.00", "13.33", "14.34"], where="cumsum")
        assert_decimals(by_day(resp, "ch"), [None, "-6.67", "-2.32"], where="change")
        assert (resp.column_types["cs"], resp.column_types["ch"]) == (DEC, DEC)

    async def test_float_results(self, engine: SlayerQueryEngine) -> None:
        names = ["a", "b", "c", "e", "f"]
        resp = await engine.execute(q(metrics=[
            m("avg(big.small)", "a"), m("sum(big.small) / 3", "b"), m("median(big.small)", "c"),
            m("stddev_samp(big.small)", "e"), m("sum(big.small) + sum(big.ratio)", "f")]))
        row = one_row(resp)
        assert {n: resp.column_types[n] for n in names} == dict.fromkeys(names, FLOAT)
        assert all(isinstance(row[n], float) for n in names), row
        assert (row["a"], row["b"]) == (pytest.approx(4.78), pytest.approx(4.78))

    async def test_change_pct_is_a_float(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(time_dimensions=[BY_ROW], metrics=[m("change_pct(sum(big.small))", "p")]))
        assert resp.column_types["p"] is FLOAT

    async def test_scalar_functions_keep_the_decimal(self, engine: SlayerQueryEngine) -> None:
        expected = {"abs(-big.small)": "3.33", "round(big.small, 1)": "3.3", "trunc(big.small, 1)": "3.3",
                    "ceil(big.small)": "4", "floor(big.small)": "3", "mod(big.small, 3)": "0.33"}
        for expression, want in expected.items():
            value, typed = await row_value(engine, expression)
            assert_decimal(value, want, where=expression)
            assert typed is DEC, expression

    @pytest.mark.parametrize(("expression", "expected"), [
        ("coalesce(big.small, 0)", DEC), ("iif(big.qty > 3, big.small, big.qty)", DEC),
        ("greatest(big.small, big.ratio)", FLOAT),
    ])
    async def test_conditionals(self, engine: SlayerQueryEngine, expression: str, expected: DataType) -> None:
        value, typed = await row_value(engine, expression)
        assert typed is expected
        if expected is DEC:
            assert_decimal(value, "3.33")

    @pytest.mark.parametrize("backend", ["duckdb", "postgres"])
    async def test_collect_is_a_list_of_decimals(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(metrics=[m("collect(big.small)", "c")]))
        assert_decimals(list(one_row(resp)["c"]), ["1.01", "3.33", "10.00"])

    def test_collect_types_its_elements_decimal(self) -> None:
        first = q(name="s", metrics=[m("collect(big.small)", "c")])
        root = SlayerQuery.model_validate({"population": "s", "dimensions": ["s.c"]})
        column = stage_columns([first, root], stage="s", datasets=[big_dataset()])["c"]
        assert (column.datatype, column.element_type) == (DataType.ARRAY, DEC)


@pytest.mark.parametrize("dialect", TIER1_DIALECTS)
@pytest.mark.parametrize(("expression", "expected"), [
    ("big.small + big.qty", DEC), ("big.small - 1", DEC), ("big.small * big.qty", DEC), ("big.small % 2", DEC),
    ("big.small + big.ratio", FLOAT), ("big.small / big.qty", FLOAT), ("big.qty / 2", FLOAT),
    ("sum(big.small)", DEC), ("min(big.small)", DEC), ("max(big.small)", DEC),
    ("first(big.small, big.id)", DEC), ("last(big.small, big.id)", DEC),
    ("percentile_disc(big.small, p=0.5)", DEC), ("sum(big.small, partition_by=big.qty)", DEC),
    ("avg(big.small)", FLOAT), ("median(big.small)", FLOAT), ("percentile(big.small, p=0.5)", FLOAT),
    ("weighted_avg(big.small, weight=big.qty)", FLOAT), ("stddev_samp(big.small)", FLOAT),
    ("stddev_pop(big.small)", FLOAT), ("var_samp(big.small)", FLOAT), ("var_pop(big.small)", FLOAT),
    ("corr(big.small, other=big.qty)", FLOAT), ("covar_samp(big.small, other=big.qty)", FLOAT),
    ("covar_pop(big.small, other=big.qty)", FLOAT),
    ("abs(big.small)", DEC), ("ceil(big.small)", DEC), ("floor(big.small)", DEC), ("round(big.small, 1)", DEC),
    ("trunc(big.small, 1)", DEC), ("mod(big.small, 3)", DEC),
    ("coalesce(big.qty, big.small)", DEC), ("CASE WHEN big.qty > 3 THEN big.qty ELSE big.small END", DEC),
    ("coalesce(big.small, big.ratio)", FLOAT), ("greatest(big.id, big.small)", FLOAT),
    ("big.small * 1.5", DEC), ("big.qty * 1.5", DEC), ("big.ratio * 1.5", FLOAT),
    ("big.qty * 1.0", INT), ("big.qty + 1e3", INT), ("big.qty * 2.5e-1", DEC), ("0.5", DEC), ("2.0", INT),
    ("CAST(big.small AS DECIMAL(10,2))", DEC), ("CAST(big.qty AS NUMERIC)", DEC), ("CAST(big.small AS DOUBLE)", FLOAT),
    ("round(big.small / big.qty, 2)", DEC), ("trunc(big.small / big.qty, 2)", DEC), ("round(big.small / 3, -1)", DEC),
    ("round(big.small / big.qty, 9)", DEC), ("round(big.small / big.qty, 10)", FLOAT),
    ("round(big.small / 3, big.qty)", FLOAT), ("round(big.qty / 3, 2)", FLOAT), ("round(big.ratio / 3, 2)", FLOAT),
    ("trunc(big.small / big.qty, 10)", FLOAT), ("trunc(big.small / 3, big.qty)", FLOAT), ("trunc(big.small / 3, -2)", DEC),
    ("round(big.small, big.qty)", FLOAT), ("trunc(big.small, big.qty)", FLOAT), ("round(big.small, -1)", DEC),
    ("round(big.small, CAST(1 AS INTEGER))", DEC), ("trunc(big.small, CAST(-1 AS BIGINT))", DEC),
])
def test_the_type_is_the_same_on_every_dialect(dialect: str, expression: str, expected: DataType) -> None:
    assert planned_type(expression, dialect=dialect) is expected


# --------------------------------------------------------------------------- #
# A fractional literal is a Decimal
# --------------------------------------------------------------------------- #
class TestLiterals:
    @pytest.mark.parametrize(("expression", "expected", "value"), [
        ("big.small * 1.5", DEC, "4.995"), ("big.qty * 1.5", DEC, "6.0"), ("big.ratio * 1.5", FLOAT, None),
    ])
    async def test_a_constant_factor_stays_exact(self, engine: SlayerQueryEngine, expression: str,
                                                 expected: DataType, value: Optional[str]) -> None:
        got, typed = await row_value(engine, expression)
        assert typed is expected
        if value is None:
            assert isinstance(got, float), got
        else:
            assert_decimal(got, value)

    @pytest.mark.parametrize(("expression", "expected", "value"), [
        ("big.qty * 1.0", INT, 4), ("big.qty + 1e3", INT, 1004), ("big.qty * 2.5e-1", DEC, Decimal("1.0")),
    ])
    async def test_whole_number_literals_stay_integers(self, engine: SlayerQueryEngine, expression: str,
                                                       expected: DataType, value: Any) -> None:
        got, typed = await row_value(engine, expression)
        assert typed is expected
        assert got == value
        assert isinstance(got, Decimal if expected is DEC else int), got

    @pytest.mark.parametrize(("condition", "kept"), [
        ("big.ratio > 0.15", {"B", "C"}), ("big.qty > 3.5", {"B", "C"}), ("big.ratio IN (0.1, 0.3)", {"A", "C"}),
        ("big.qty IN (3, 4.0)", {"A", "B"}), ("big.qty BETWEEN 3.5 AND 4.5", {"B"}),
    ])
    async def test_a_fractional_literal_in_a_filter(self, engine: SlayerQueryEngine, condition: str, kept: set[str]) -> None:
        assert await filtered_ids(engine, condition) == kept

    async def test_a_fractional_percentile_parameter(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(metrics=[m("percentile(big.ratio, p=0.5)")]))
        assert one_row(resp)["v"] == pytest.approx(0.2)


# --------------------------------------------------------------------------- #
# A declared Decimal over a non-decimal value casts to a fixed decimal
# --------------------------------------------------------------------------- #
class TestDeclaredDecimal:
    async def test_a_float_average_declared_decimal(self, engine: SlayerQueryEngine, backend: str) -> None:
        resp = await engine.execute(q(metrics=[m("avg(big.small)", "a", datatype="Decimal"),
                                               m("sum(big.ratio)", "r", datatype="Decimal")]))
        row = one_row(resp)
        assert_decimal(row["a"], "4.78", where="a")
        assert_decimal(row["r"], "0.6", where="r")
        assert (resp.column_types["a"], resp.column_types["r"]) == (DEC, DEC)
        if backend != "sqlite":
            assert (row["a"].as_tuple().exponent, row["r"].as_tuple().exponent) == (-9, -9)

    async def test_a_decimal_sum_declared_decimal_is_not_cast(self, engine: SlayerQueryEngine, backend: str) -> None:
        resp = await engine.execute(q(metrics=[m("sum(big.amount)", "s", datatype="Decimal")]))
        assert_decimal(one_row(resp)["s"], SUM_AMOUNT)
        assert resp.sql is not None
        assert list(sqlglot.parse_one(resp.sql, dialect=backend).find_all(exp.Cast)) == [], resp.sql


# --------------------------------------------------------------------------- #
# A rounded quotient of exact numbers is computed in decimal
# --------------------------------------------------------------------------- #
class TestRoundedQuotient:
    async def test_a_ratio_rounded_in_decimal(self, engine: SlayerQueryEngine) -> None:
        expected = {"a": "1.20", "b": "1.19", "c": "4.780000"}
        resp = await engine.execute(q(metrics=[
            m("round(sum(big.small) / sum(big.qty), 2)", "a"), m("trunc(sum(big.small) / sum(big.qty), 2)", "b"),
            m("round(sum(big.small) / 3, 6)", "c")]))
        row = one_row(resp)
        for name, want in expected.items():
            assert_decimal(row[name], want, where=name)
            assert resp.column_types[name] is DEC, name

    @pytest.mark.parametrize(("expression", "expected"), [
        ("round(CAST(1 AS DECIMAL(10,0)) / 8, 2)", "0.13"), ("round(CAST(-1 AS DECIMAL(10,0)) / 8, 2)", "-0.13"),
        ("round(CAST(124999999 AS DECIMAL(10,0)) / 1000000000, 2)", "0.12"),
        ("trunc(CAST(-1 AS DECIMAL(10,0)) / 8, 2)", "-0.12"), ("trunc(CAST(1 AS DECIMAL(10,0)) / 8, 2)", "0.12"),
    ])
    async def test_ties_and_near_ties(self, engine: SlayerQueryEngine, expression: str, expected: str) -> None:
        value, typed = await row_value(engine, expression)
        assert_decimal(value, expected)
        assert typed is DEC

    async def test_a_large_quotient_keeps_its_digits(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(metrics=[m("round(sum(big.amount) / 3, 6)", "a"),
                                               m("round(sum(big.amount) / 3, -1)", "b"),
                                               m("trunc(sum(big.amount) / 3, -1)", "c"),
                                               m("round(sum(big.small) / 2, -1)", "e"),
                                               m("trunc(sum(big.small) / 2, -1)", "f")]))
        row = one_row(resp)
        assert_decimal(row["a"], "4115226300411522.433333", where="a")
        assert_decimal(row["b"], "4115226300411520", where="b")
        assert_decimal(row["c"], "4115226300411520", where="c")
        assert_decimal(row["e"], "10", where="e")
        assert_decimal(row["f"], "0", where="f")

    async def test_beyond_nine_digits_the_quotient_is_a_float(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(metrics=[m("round(sum(big.small) / 3, 10)", "r"),
                                               m("trunc(sum(big.small) / 3, 10)", "t")]))
        assert (resp.column_types["r"], resp.column_types["t"]) == (FLOAT, FLOAT)
        assert all(isinstance(v, float) for v in one_row(resp).values())

    @pytest.mark.parametrize("function", ["round", "trunc"])
    async def test_a_non_literal_digit_count_is_a_float(self, engine: SlayerQueryEngine, function: str) -> None:
        value, typed = await row_value(engine, f"{function}(big.small / 3, big.qty)")
        assert typed is FLOAT
        assert isinstance(value, float)


class TestDigits:
    @pytest.mark.parametrize(("function", "expected"), [("round", 3.3), ("trunc", 3.3)])
    async def test_digits_from_a_column_read_the_decimal_as_a_float(
            self, engine: SlayerQueryEngine, function: str, expected: float) -> None:
        value, typed = await row_value(engine, f"{function}(big.small, big.qty - 3)")
        assert typed is FLOAT
        assert isinstance(value, float), value
        assert value == pytest.approx(expected)

    @pytest.mark.parametrize(("expression", "expected"), [
        ("round(big.small, CAST(1 AS INTEGER))", "3.3"), ("trunc(big.small, CAST(1 AS BIGINT))", "3.3"),
        ("round(big.small, CAST(-1 AS INTEGER))", "0"),
    ])
    async def test_a_cast_literal_digit_count_is_exact(self, engine: SlayerQueryEngine, expression: str,
                                                       expected: str) -> None:
        value, typed = await row_value(engine, expression)
        assert typed is DEC
        assert_decimal(value, expected)


async def test_a_duckdb_divisor_rounding_to_zero_is_an_error() -> None:
    query = q(dimensions=[d("round(big.small / 0.00000000002, 0)")], filters=["big.id = 'B'"])
    async with big_engine("duckdb") as eng:
        with pytest.raises((SlayerError, DBAPIError)) as info:
            await eng.execute(query)
    assert "rounds to 0" in str(info.value), str(info.value)


async def test_a_sqlite_divisor_past_ten_digits_is_exact() -> None:
    async with big_engine("sqlite") as eng:
        value, typed = await row_value(eng, "round(big.small / 0.00000000002, 0)")
    assert typed is DEC
    assert_decimal(value, "166500000000")


# --------------------------------------------------------------------------- #
# Exactness holds within the database's decimal precision
# --------------------------------------------------------------------------- #
async def test_an_overflow_is_an_error() -> None:
    query = q(dimensions=[d("big.amount * big.amount")], filters=["big.id = 'A'"])
    async with big_engine("duckdb") as eng:
        with pytest.raises((SlayerError, DBAPIError)) as info:
            await eng.execute(query)
    assert "overflow" in str(info.value).lower(), str(info.value)


# --------------------------------------------------------------------------- #
# Type checks read the new typing
# --------------------------------------------------------------------------- #
async def test_a_numeric_function_over_text_declared_decimal_is_refused_at_save() -> None:
    bad = big_dataset(extra_fields=[DatasetField(name="bad", expression="abs(id)", datatype=DEC)])
    async with big_engine("duckdb") as eng:
        with pytest.raises(ScalarOperandTypeError):
            await eng.save_dataset(bad)


async def test_a_conditional_mixing_decimal_and_text_is_refused(engine: SlayerQueryEngine) -> None:
    query = q(dimensions=[d("coalesce(big.small, big.id)")])
    with pytest.raises(ScalarOperandTypeError) as info:
        await engine.execute(query)
    assert "Decimal" in str(info.value), str(info.value)
    assert "String" in str(info.value), str(info.value)
