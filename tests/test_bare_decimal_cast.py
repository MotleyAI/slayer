"""A bare DECIMAL / NUMERIC cast keeps the fraction on SQLite, DuckDB and Postgres (spec: queries/casts)."""

from __future__ import annotations

from decimal import Decimal
from typing import Any

import pytest
import sqlglot
from pytest_postgresql import factories
from sqlglot import exp

from slayer.core.enums import DataType
from slayer.core.models import Aggregation, DatasetField, SlayerDataset
from slayer.core.query import SlayerQuery
from tests._exact_decimal_fixtures import BACKENDS, SUM_AMOUNT, assert_decimal, big_engine, d, m, q, table_engine
from tests._ossie_gate import sqlglot_name

postgresql_proc = factories.postgresql_proc(port=None, postgres_options="-c unix_socket_directories=")

_DECIMAL_TYPES = (exp.DataType.Type.DECIMAL, exp.DataType.Type.BIGDECIMAL)
_DOUBLE = {"sqlite": "REAL", "duckdb": "DOUBLE", "postgres": "DOUBLE PRECISION"}


@pytest.fixture(params=BACKENDS)
def backend(request: pytest.FixtureRequest) -> str:
    return request.param


@pytest.fixture
def pg_info(backend: str, request: pytest.FixtureRequest) -> Any:
    return request.getfixturevalue("postgresql_proc") if backend == "postgres" else None


def _items() -> SlayerDataset:
    return SlayerDataset(name="items", source="items", data_source="test", primary_key=["id"], fields=[
        DatasetField(name="id", datatype=DataType.INTEGER), DatasetField(name="price", datatype=DataType.FLOAT)])


def _decimal(value: Any) -> Decimal:
    assert value is not None, value
    assert not isinstance(value, str), value
    return Decimal(str(value))


async def test_a_bare_decimal_in_an_aggregate(backend: str, pg_info: Any) -> None:
    tables = {"items": (f"id INTEGER PRIMARY KEY, price {_DOUBLE[backend]}", [(1, 1.25), (2, 2.5)])}
    async with table_engine(backend, tables=tables, datasets=[_items()], pg_info=pg_info) as engine:
        resp = await engine.execute(SlayerQuery.model_validate({"population": "items", "metrics": [
            {"metric": "sum(CAST(items.price AS NUMERIC))", "alias": "a"},
            {"metric": "sum(items.price::numeric)", "alias": "b"},
        ]}))
        sql_resp = await engine.execute_slayer_sql("SELECT round(avg(price)::numeric, 2) AS r FROM items")
    (row,) = resp.data
    assert (_decimal(row["a"]), _decimal(row["b"])) == (Decimal("3.75"), Decimal("3.75")), resp.sql
    (sql_row,) = sql_resp.data
    assert _decimal(sql_row["r"]) == Decimal("1.88"), sql_resp.sql


def _decimal_casts(sql: str | None, *, backend: str) -> list[str]:
    assert sql is not None
    tree = sqlglot.parse_one(sql, dialect=sqlglot_name(backend))
    casts = [c.sql() for c in tree.find_all(exp.Cast) if c.to.this in _DECIMAL_TYPES]
    return casts + (["SLAYER_CAST_DECIMAL"] if "SLAYER_CAST_DECIMAL" in sql.upper() else [])


async def test_a_bare_decimal_over_an_exact_decimal_keeps_every_digit(backend: str, pg_info: Any) -> None:
    async with big_engine(backend, pg_info=pg_info) as engine:
        dims = await engine.execute(q(dimensions=[d("CAST(big.amount AS NUMERIC)", "a"), d("coalesce(big.small, 0)::numeric", "s")],
                                      filters=["big.id = 'B'"]))
        total = await engine.execute(q(metrics=[m("sum(big.amount)::numeric")]))
    (row,) = dims.data
    assert_decimal(row["a"], "0.1000000002", where="CAST(big.amount AS NUMERIC)")
    assert_decimal(row["s"], "3.33", where="coalesce(big.small, 0)::numeric")
    assert (dims.column_types["a"], dims.column_types["s"]) == (DataType.DECIMAL, DataType.DECIMAL)
    assert _decimal_casts(dims.sql, backend=backend) == [], dims.sql
    (total_row,) = total.data
    assert_decimal(total_row["v"], SUM_AMOUNT, where="sum(big.amount)::numeric")
    assert _decimal_casts(total.sql, backend=backend) == [], total.sql


async def test_try_cast_over_an_exact_decimal_is_never_null(backend: str, pg_info: Any) -> None:
    async with big_engine(backend, pg_info=pg_info) as engine:
        resp = await engine.execute(q(dimensions=["big.id", d("TRY_CAST(big.amount AS DECIMAL)", "a")]))
    got = {r["big.id"]: r["a"] for r in resp.data}
    assert_decimal(got["A"], "12345678901234567.0000000001", where="row A")
    assert_decimal(got["B"], "0.1000000002", where="row B")


async def test_a_bare_decimal_over_a_declared_decimal_aggregation_is_unchanged(backend: str, pg_info: Any) -> None:
    items = _items().model_copy(update={"aggregations": [
        Aggregation(name="dsum", expression="SUM({value})", datatype=DataType.DECIMAL)]})
    tables = {"items": (f"id INTEGER PRIMARY KEY, price {_DOUBLE[backend]}", [(1, 0.1000000002), (2, 1.0)])}
    async with table_engine(backend, tables=tables, datasets=[items], pg_info=pg_info) as engine:
        resp = await engine.execute(SlayerQuery.model_validate({"population": "items", "metrics": [
            {"metric": "CAST(dsum(items.price) AS NUMERIC)", "alias": "a"}]}))
    (row,) = resp.data
    assert abs(_decimal(row["a"]) - Decimal("1.1000000002")) < Decimal("1e-12"), resp.sql
    assert _decimal_casts(resp.sql, backend=backend) == [], resp.sql
