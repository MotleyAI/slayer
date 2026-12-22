"""An INT list beside a DOUBLE list, per server dialect (spec: queries/list-functions › Mixed numeric types).

``mixed``: id 1 has scores ``[2, 3]`` / prices ``[2.0]``; id 2 has ``[5]`` / ``[7.5]``.
"""

from __future__ import annotations

import json

from slayer.core.enums import DataType
from slayer.core.errors import SlayerError
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev1737_fixtures import SPARK_TABLE
from tests._multi_row_insert import insert_rows

_ROWS: tuple[tuple[int, tuple[int, ...], tuple[float, ...]], ...] = ((1, (2, 3), (2.0,)), (2, (5,), (7.5,)))
#: dialect → (id, INT list, DOUBLE list) column types.
_TYPES: dict[str, tuple[str, str, str]] = {
    "postgres": ("INTEGER", "INTEGER[]", "DOUBLE PRECISION[]"),
    "trino": ("INTEGER", "ARRAY(INTEGER)", "ARRAY(DOUBLE)"),
    "presto": ("INTEGER", "ARRAY(INTEGER)", "ARRAY(DOUBLE)"),
    "clickhouse": ("Int32", "Array(Int32)", "Array(Float64)"),
    "bigquery": ("INT64", "ARRAY<INT64>", "ARRAY<FLOAT64>"),
    "snowflake": ("NUMBER(38,0)", "ARRAY", "ARRAY"),
    "duckdb": ("INTEGER", "INTEGER[]", "DOUBLE[]"),
    "spark": ("INT", "ARRAY<INT>", "ARRAY<DOUBLE>"),
    "redshift": ("INTEGER", "SUPER", "SUPER"),
    # No list type: JSON text.
    "oracle": ("NUMBER(10)", "VARCHAR2(64)", "VARCHAR2(64)"),
}
_SUFFIX = {"clickhouse": " ENGINE = MergeTree ORDER BY tuple()", "spark": SPARK_TABLE}
#: Each filter keeps id 1 only.
MIXED_FILTERS = ("contains(mixed.scores, 2.0)", "contains_any(mixed.scores, mixed.prices)", "contains_any(mixed.prices, mixed.scores)")


def _list(values: tuple[float, ...], *, dialect: str, sql_type: str, double: bool) -> str:
    items = ", ".join(repr(v) for v in values)
    if dialect == "postgres":
        return f"ARRAY[{items}]::{sql_type}"
    if dialect in ("trino", "presto"):
        return f"CAST(ARRAY[{items}] AS {sql_type})"
    if dialect == "bigquery":
        return f"{sql_type}[{items}]"
    if dialect == "spark":
        return f"CAST(ARRAY({items}) AS {sql_type})"
    if dialect == "snowflake":  # REAL elements, so VARIANT compares FIXED with REAL
        return "ARRAY_CONSTRUCT(" + ", ".join(f"{v}::FLOAT" if double else str(v) for v in values) + ")"
    if dialect == "redshift":
        return f"JSON_PARSE('[{items}]')"
    if dialect == "oracle":
        return f"'{json.dumps(list(values))}'"
    return f"[{items}]"


def mixed_numbers_statements(*, dialect: str, prefix: str = "") -> list[str]:
    """CREATE + INSERT of ``mixed`` on a server ``dialect``."""
    id_type, int_list, double_list = _TYPES[dialect]
    name = f"{prefix}mixed"
    rows = [(str(rid), _list(scores, dialect=dialect, sql_type=int_list, double=False),
             _list(prices, dialect=dialect, sql_type=double_list, double=True)) for rid, scores, prices in _ROWS]
    if dialect == "snowflake":  # ARRAY_CONSTRUCT is not allowed in VALUES
        insert = f"INSERT INTO {name} " + " UNION ALL ".join("SELECT " + ", ".join(r) for r in rows)
    else:
        insert = insert_rows(name, ["(" + ", ".join(r) + ")" for r in rows], dialect=dialect)
    return [f"CREATE TABLE {name} (id {id_type}, scores {int_list}, prices {double_list}){_SUFFIX.get(dialect, '')}",
            insert]


def mixed_numbers_dataset(*, data_source: str, explicit_sql: bool = False) -> SlayerDataset:
    columns = [DatasetField(name="id", datatype=DataType.INTEGER),
               DatasetField(name="scores", datatype=DataType.ARRAY, element_type=DataType.INTEGER),
               DatasetField(name="prices", datatype=DataType.ARRAY, element_type=DataType.FLOAT)]
    if explicit_sql:
        columns = [c.model_copy(update={"expression": c.name}) for c in columns]
    return SlayerDataset(name="mixed", source="mixed", data_source=data_source, fields=columns, primary_key=['id'])


async def check_mixed_numbers(engine: SlayerQueryEngine) -> None:
    """Every ``MIXED_FILTERS`` entry keeps id 1 alone."""
    failures: list[str] = []
    for flt in MIXED_FILTERS:
        resp = await engine.execute(SlayerQuery.model_validate(
            {"population": "mixed", "dimensions": ["mixed.id"], "filters": [flt]}))
        kept = {int(r["mixed.id"]) for r in resp.data}
        if kept != {1}:
            failures.append(f"{flt}: kept {sorted(kept)}\nSQL:\n{resp.sql}")
    assert not failures, "\n\n".join(failures)


async def check_mixed_numbers_refused(engine: SlayerQueryEngine, *, database: str) -> None:
    """On a database without lists every ``MIXED_FILTERS`` entry is refused at plan time naming ``database``."""
    failures: list[str] = []
    for flt in MIXED_FILTERS:
        try:
            await engine.execute(SlayerQuery.model_validate(
                {"population": "mixed", "dimensions": ["mixed.id"], "filters": [flt]}))
            failures.append(f"{flt}: ran, expected a refusal naming {database!r}")
        except SlayerError as exc:
            if database not in str(exc):
                failures.append(f"{flt}: refused without {database!r}: {exc}")
    assert not failures, "\n\n".join(failures)
