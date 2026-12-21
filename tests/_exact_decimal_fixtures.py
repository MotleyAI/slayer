"""Scenario data of ``queries/exact-decimals``, seeded on SQLite, DuckDB and Postgres.

big (id, amount, small, ratio, qty), a plain Ossie document (no ``db_type``):
   A  12345678901234567.0000000001  10.00  0.1  3
   B                 0.1000000002    3.33  0.2  4
   C                 0.2000000003    1.01  0.3  5
SQLite holds ``amount`` and ``small`` as TEXT.
"""

from __future__ import annotations

import contextlib
import tempfile
from collections.abc import AsyncGenerator, Iterable, Sequence
from decimal import Decimal
from typing import Any, Optional

import pytest

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasetMetric, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.core.scope import DatasetScope
from slayer.core.syntax import parse_expr
from slayer.engine.binding import bind_expr
from slayer.engine.key_metadata import SlotTyping
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.sql.dialects import dialect_for_ds_type
from tests._engine_helpers import _engine_generate, seed_tables, seeded_exec_engine
from tests._multi_row_insert import insert_rows
from tests._ossie_gate import TIER1_DIALECTS as TIER1_DIALECTS  # re-exported: the one Tier-1 dialect list
from tests._pg_helpers import pg_database, pg_query_engine

BACKENDS = ("sqlite", "duckdb", "postgres")
IN_PROCESS = ("sqlite", "duckdb")
DEC, FLOAT, INT = DataType.DECIMAL, DataType.FLOAT, DataType.INTEGER

SUM_AMOUNT = Decimal("12345678901234567.3000000006")
#: ``(id, amount, small, ratio, qty)``.
ROWS: list[tuple[Any, ...]] = [
    ("A", "12345678901234567.0000000001", "10.00", 0.1, 3),
    ("B", "0.1000000002", "3.33", 0.2, 4),
    ("C", "0.2000000003", "1.01", 0.3, 5),
]
_COLUMNS = {
    "sqlite": "id TEXT PRIMARY KEY, amount TEXT, small TEXT, ratio REAL, qty INTEGER",
    "duckdb": "id VARCHAR PRIMARY KEY, amount DECIMAL(38,10), small DECIMAL(7,2), ratio DOUBLE, qty INTEGER",
    "postgres": "id TEXT PRIMARY KEY, amount NUMERIC(38,10), small NUMERIC(7,2), ratio DOUBLE PRECISION, qty INTEGER",
}
#: A daily axis in ``id`` order (``qty`` is 3, 4, 5), for the time-ordered transforms and windows.
BY_ROW = {"field": "date_add(DATE '2024-01-01', big.qty, 'day')", "granularity": "day", "alias": "day"}


def big_dataset(*, data_source: str = "test", extra_fields: Iterable[DatasetField] = (),
                metrics: Sequence[DatasetMetric] = (), **extra: Any) -> SlayerDataset:
    return SlayerDataset.model_validate({
        "name": "big", "source": "big", "data_source": data_source, "primary_key": ["id"],
        "fields": [
            DatasetField(name="id", datatype=DataType.STRING),
            DatasetField(name="amount", datatype=DEC),
            DatasetField(name="small", datatype=DEC),
            DatasetField(name="ratio", datatype=FLOAT),
            DatasetField(name="qty", datatype=INT),
            *extra_fields,
        ],
        "metrics": list(metrics),
        **extra,
    })


def _pg_statements(table: str, columns: str, rows: Sequence[tuple[Any, ...]]) -> list[str]:
    def lit(v: Any) -> str:
        return "NULL" if v is None else repr(v) if isinstance(v, (int, float)) else "'" + str(v).replace("'", "''") + "'"
    values = ", ".join("(" + ", ".join(lit(v) for v in row) + ")" for row in rows)
    return [f"CREATE TABLE {table} ({columns})", f"INSERT INTO {table} VALUES {values}"]


@contextlib.asynccontextmanager
async def table_engine(
    backend: str, *, tables: dict[str, tuple[str, list[tuple[Any, ...]]]], datasets: Sequence[SlayerDataset],
    pg_info: Any = None,
) -> AsyncGenerator[SlayerQueryEngine]:
    """An executing engine over ``tables`` (``{name: (column DDL, rows)}``); datasets use datasource ``test``."""
    if backend == "duckdb":
        pytest.importorskip("duckdb")
    if backend != "postgres":
        async with seeded_exec_engine(dialect=backend, seed=lambda p: seed_tables(p, tables), datasets=list(datasets),
                                      cache=False) as (engine, _):
            yield engine
        return
    assert pg_info is not None, "postgres needs the postgresql_proc fixture"
    statements = [s for name, (cols, rows) in tables.items() for s in _pg_statements(name, cols, rows)]
    with pg_database(pg_info, statements=statements, name="test") as ds, tempfile.TemporaryDirectory() as tmp:
        async with pg_query_engine(ds, base_dir=tmp, datasets=datasets, validate=False) as engine:
            yield engine


@contextlib.asynccontextmanager
async def big_engine(
    backend: str, *, pg_info: Any = None, dataset: Optional[SlayerDataset] = None,
    extra_datasets: Sequence[SlayerDataset] = (), rows: Optional[list[tuple[Any, ...]]] = None,
    columns: Optional[str] = None,
) -> AsyncGenerator[SlayerQueryEngine]:
    tables = {"big": (columns or _COLUMNS[backend], ROWS if rows is None else rows)}
    async with table_engine(backend, tables=tables, datasets=[dataset or big_dataset(), *extra_datasets],
                            pg_info=pg_info) as engine:
        yield engine


def q(**fields: Any) -> SlayerQuery:
    return SlayerQuery.model_validate({"population": "big", **fields})


def d(expression: str, alias: str = "v") -> dict[str, str]:
    return {"field": expression, "alias": alias}


def m(expression: str, alias: str = "v", **kw: Any) -> dict[str, Any]:
    return {"metric": expression, "alias": alias, **kw}


def ids(resp: SlayerResponse) -> set[str]:
    return {r["big.id"] for r in resp.data}


async def filtered_ids(engine: SlayerQueryEngine, *filters: str) -> set[str]:
    return ids(await engine.execute(q(dimensions=["big.id"], filters=list(filters))))


async def row_value(engine: SlayerQueryEngine, expression: str, *, row: str = "B") -> tuple[Any, Optional[DataType]]:
    """``expression`` as a dimension at ``big.id = row``, and its planned type."""
    resp = await engine.execute(q(dimensions=[d(expression)], filters=[f"big.id = '{row}'"]))
    assert len(resp.data) == 1, resp.data
    return resp.data[0]["v"], resp.column_types.get("v")


async def metric_values(engine: SlayerQueryEngine, *metrics: dict[str, Any], **extra: Any) -> SlayerResponse:
    return await engine.execute(q(metrics=list(metrics), **extra))


def is_decimal(value: Any, expected: Decimal | str) -> bool:
    """A ``Decimal`` equal by value to ``expected`` (trailing zeros aside)."""
    return isinstance(value, Decimal) and value == Decimal(expected)


def assert_decimal(value: Any, expected: Decimal | str, *, where: str = "") -> None:
    assert is_decimal(value, expected), f"{where}: expected Decimal({expected}), got {value!r}"


def planned_type(expression: str, *, dialect: str = "duckdb", dataset: Optional[SlayerDataset] = None) -> Optional[DataType]:
    """The type ``expression`` derives over ``big`` (or ``dataset``) on ``dialect``."""
    dataset = dataset or big_dataset()
    scope = DatasetScope(population=dataset)
    bundle = ResolvedSourceBundle(dialect=dialect_for_ds_type(dialect).sqlglot_name, datasource_type=dialect,
                                  population=dataset)
    key = bind_expr(parse_expr(expression), scope=scope, bundle=bundle).value_key
    return SlotTyping(scope=scope, bundle=bundle).value_type(key)


async def emit(query: SlayerQuery, *, dialect: str, dataset: Optional[SlayerDataset] = None) -> str:
    """Dry-run SQL for ``query`` over ``big`` on ``dialect``."""
    return await _engine_generate(query=query, dataset=dataset or big_dataset(), dialect=dialect)


# --------------------------------------------------------------------------- #
# Server databases (the integration files)
# --------------------------------------------------------------------------- #
_SERVER_COLUMNS = {
    "mysql": "id VARCHAR(8) PRIMARY KEY, amount DECIMAL(38,10), small DECIMAL(7,2), ratio DOUBLE, qty INTEGER",
    "clickhouse": "id String, amount Decimal(38,10), small Decimal(7,2), ratio Float64, qty Int32",
    "tsql": "id VARCHAR(8) PRIMARY KEY, amount DECIMAL(38,10), small DECIMAL(7,2), ratio FLOAT, qty INT",
    "trino": "id VARCHAR, amount DECIMAL(38,10), small DECIMAL(7,2), ratio DOUBLE, qty INTEGER",
    "duckdb": "id VARCHAR PRIMARY KEY, amount DECIMAL(38,10), small DECIMAL(7,2), ratio DOUBLE, qty INTEGER",
    "spark": "id STRING, amount DECIMAL(38,10), small DECIMAL(7,2), ratio DOUBLE, qty INT",
    "oracle": "id VARCHAR2(8) PRIMARY KEY, amount NUMBER(38,10), small NUMBER(7,2), ratio BINARY_DOUBLE, qty NUMBER(10)",
}
_SUFFIX = {"clickhouse": " ENGINE = MergeTree ORDER BY id", "spark": " USING parquet"}


def decimal_statements(dialect: str) -> list[str]:
    """CREATE + INSERT of ``big`` on a server ``dialect``; decimals as unquoted exact literals."""
    values = [f"('{i}', {a}, {s}, {r!r}, {n})" for i, a, s, r, n in ROWS]
    return [f"CREATE TABLE big ({_SERVER_COLUMNS[dialect]}){_SUFFIX.get(dialect, '')}",
            insert_rows("big", values, dialect=dialect, columns=("id", "amount", "small", "ratio", "qty"))]


async def check_decimal_scenarios(engine: SlayerQueryEngine, *, dialect: str) -> None:
    """The sum, the constant factor and the rounded quotient with its tie and near-tie; on ClickHouse, the product and
    ``%`` too."""
    failures: list[str] = []

    def check(where: str, value: Any, expected: str) -> None:
        if not is_decimal(value, expected):
            failures.append(f"{where}: expected Decimal({expected}), got {value!r}")

    row = (await metric_values(engine, m("sum(big.amount)", "s"), m("round(sum(big.small) / sum(big.qty), 2)", "r"),
                               m("trunc(sum(big.small) / sum(big.qty), 2)", "t"))).data[0]
    check("sum", row["s"], str(SUM_AMOUNT))
    check("round quotient", row["r"], "1.20")
    check("trunc quotient", row["t"], "1.19")
    for expression, expected in (("big.small * 1.5", "4.995"), ("big.qty * 1.5", "6.0"),
                                 ("round(CAST(1 AS DECIMAL(10,0)) / 8, 2)", "0.13"),
                                 ("round(CAST(-1 AS DECIMAL(10,0)) / 8, 2)", "-0.13"),
                                 ("round(CAST(124999999 AS DECIMAL(10,0)) / 1000000000, 2)", "0.12")):
        check(expression, (await row_value(engine, expression))[0], expected)
    if dialect == "clickhouse":
        check("product", (await row_value(engine, "big.amount * big.amount", row="A"))[0],
              "152415787532388345526596758146624.78024691340000000001")
        check("row modulo", (await row_value(engine, "big.small % 3", row="A"))[0], "1.00")
        check("sum modulo", (await metric_values(engine, m("sum(big.small) % 3", "x"))).data[0]["x"], "2.34")
    if dialect == "oracle":  # a whole-valued NUMBER result is fetched as int
        whole = (await metric_values(engine, m("sum(big.small)", "w"), filters=["big.id = 'A'"])).data[0]["w"]
        check("whole-valued sum", whole, "10")
    assert not failures, "\n".join(failures)
