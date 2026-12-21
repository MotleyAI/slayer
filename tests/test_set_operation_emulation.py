"""Spec: lang/set-operations › INTERSECT ALL and EXCEPT ALL on every Tier-1 dialect, native or emulated."""

from __future__ import annotations

from typing import Optional

import pytest
import sqlglot
from sqlglot import exp

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.query import SlayerQuery
from tests._dev2120_fixtures import patch_profile
from tests._engine_helpers import _engine_generate
from tests._ossie_gate import TIER1_DIALECTS, sqlglot_name

#: Dialects emulating ``INTERSECT ALL`` / ``EXCEPT ALL`` over row numbers. ClickHouse has both, but with set-membership
#: semantics (25.12: ``INTERSECT ALL`` keeps every matching left row, ``EXCEPT ALL`` drops every one), not SQL's counts.
EMULATED = ("sqlite", "tsql", "snowflake", "bigquery", "clickhouse", "presto", "redshift", "spark")
#: Dialects that run both natively.
NATIVE = ("duckdb", "postgres", "trino")
#: Native from this server version, emulated below it and when the version is unknown.
VERSION_GATED = {"mysql": (8, 0, 31), "mariadb": (10, 5, 0), "oracle": (21, 0, 0)}
OPERATIONS = {"intersect": exp.Intersect, "except": exp.Except}

T = SlayerDataset(name="t", source="t", data_source="shop", fields=[
    DatasetField(name="k", datatype=DataType.INTEGER), DatasetField(name="v", datatype=DataType.STRING)])


def _set_query(operation: str) -> list[SlayerQuery | dict]:
    stage = {"population": "t", "dimensions": ["t.k", "t.v"], "distinct_dimension_values": False}
    return [{"name": "a", **stage}, {"name": "b", **stage, "filter": ["t.k > 0"]},
            {"name": "u", "operation": operation, "all": True, "inputs": ["a", "b"]}]


async def _tree(dialect: str, operation: str) -> exp.Expr:
    sql = await _engine_generate(query=_set_query(operation), dataset=T, dialect=dialect)
    return sqlglot.parse_one(sql, read=sqlglot_name(dialect))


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
    assert sorted((*EMULATED, *NATIVE, *VERSION_GATED)) == sorted(TIER1_DIALECTS)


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


@pytest.mark.parametrize("operation", sorted(OPERATIONS))
@pytest.mark.parametrize(("version", "native"), [
    ((8, 0, 31), True), ((8, 0, 46), True), ((8, 4, 0), True), ((8, 0, 30), False), ((8, 0, 14), False), (None, False),
], ids=["8.0.31", "8.0.46", "8.4.0", "8.0.30", "8.0.14", "unknown"])
async def test_mysql_emits_the_all_operators_from_8_0_31(monkeypatch: pytest.MonkeyPatch,
                                                         version: Optional[tuple[int, int, int]], native: bool,
                                                         operation: str) -> None:
    patch_profile(monkeypatch, version=version)
    tree = await _tree("mysql", operation)
    assert _native_all(tree, operation) is native, tree.sql(dialect="mysql")
    assert _row_numbered_by_every_column(tree) is not native, tree.sql(dialect="mysql")


@pytest.mark.parametrize("operation", sorted(OPERATIONS))
@pytest.mark.parametrize(("version", "native"), [
    ((18, 0, 0), False), ((19, 0, 0), False), ((21, 0, 0), True), ((23, 0, 0), True), (None, False),
], ids=["18c", "19c", "21c", "23ai", "unknown"])
async def test_oracle_emits_the_all_operators_from_21c(monkeypatch: pytest.MonkeyPatch,
                                                       version: Optional[tuple[int, int, int]], native: bool,
                                                       operation: str) -> None:
    patch_profile(monkeypatch, version=version)
    tree = await _tree("oracle", operation)
    assert _native_all(tree, operation) is native, tree.sql(dialect="oracle")
    assert _row_numbered_by_every_column(tree) is not native, tree.sql(dialect="oracle")
