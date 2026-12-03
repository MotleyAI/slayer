"""Spec: lang/set-operations › INTERSECT ALL and EXCEPT ALL on every Tier-1 dialect, native or emulated."""

from __future__ import annotations

import pytest
import sqlglot
from sqlglot import exp

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.query import SlayerQuery
from tests._engine_helpers import _engine_generate
from tests._ossie_gate import TIER1

#: Dialects emulating ``INTERSECT ALL`` / ``EXCEPT ALL`` over row numbers: no native form, or one that depends on
#: the server version (MySQL before 8.0.31, MariaDB) or does not keep SQL's multiset counts (ClickHouse).
EMULATED = ("sqlite", "tsql", "snowflake", "bigquery", "mysql", "clickhouse")
#: Dialects that run both natively.
NATIVE = ("duckdb", "postgres", "trino")
OPERATIONS = {"intersect": exp.Intersect, "except": exp.Except}

T = SlayerDataset(name="t", sql_table="t", data_source="shop", fields=[
    DatasetField(name="k", datatype=DataType.INTEGER), DatasetField(name="v", datatype=DataType.STRING)])


def _set_query(operation: str) -> list[SlayerQuery | dict]:
    stage = {"population": "t", "dimensions": ["t.k", "t.v"], "distinct_dimension_values": False}
    return [{"name": "a", **stage}, {"name": "b", **stage, "filter": ["t.k > 0"]},
            {"name": "u", "operation": operation, "all": True, "inputs": ["a", "b"]}]


async def _tree(dialect: str, operation: str) -> exp.Expr:
    sql = await _engine_generate(query=_set_query(operation), dataset=T, dialect=dialect)
    return sqlglot.parse_one(sql, read=dialect)


def _native_all(tree: exp.Expr, operation: str) -> bool:
    return any(node.args.get("distinct") is False for node in tree.find_all(OPERATIONS[operation]))


def _row_numbered_by_every_column(tree: exp.Expr) -> bool:
    """A ``ROW_NUMBER()`` window partitioned by both columns."""
    for window in tree.find_all(exp.Window):
        if isinstance(window.this, exp.RowNumber):
            keys = {c.name.lower() for part in window.args.get("partition_by") or [] for c in part.find_all(exp.Column)}
            if len(keys) >= 2:
                return True
    return False


def test_every_tier1_dialect_is_classified() -> None:
    assert sorted(EMULATED + NATIVE) == sorted(TIER1)


@pytest.mark.parametrize("operation", sorted(OPERATIONS))
@pytest.mark.parametrize("dialect", EMULATED)
async def test_a_dialect_without_the_all_operators_emulates_them(dialect: str, operation: str) -> None:
    tree = await _tree(dialect, operation)
    assert not _native_all(tree, operation), tree.sql(dialect=dialect)
    assert _row_numbered_by_every_column(tree), tree.sql(dialect=dialect)


@pytest.mark.parametrize("operation", sorted(OPERATIONS))
@pytest.mark.parametrize("dialect", NATIVE)
async def test_a_dialect_with_the_all_operators_emits_them(dialect: str, operation: str) -> None:
    tree = await _tree(dialect, operation)
    assert _native_all(tree, operation), tree.sql(dialect=dialect)
