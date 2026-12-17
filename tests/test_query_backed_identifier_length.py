"""Query-backed backing SQL must length-fit identifiers.

The backing SQL of a query-backed (virtual) dataset is emitted once and then
referenced by outer queries; an over-limit projection alias inside it gets
silently truncated by bounded backends. The fix threads ``projection_aliases``
through ``_expand_query_backed_dataset`` and teaches the flat-rename wrapper to
decode fitted names and fit its own output aliases; ``DatasetField.sql`` carries the
fitted flat name while ``DatasetField.name`` stays canonical.
"""
from __future__ import annotations

import tempfile

import sqlglot

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.sql.dialects import get_dialect
from slayer.storage.yaml_storage import YAMLStorage

from tests.test_dev1756_identifier_length import (
    _FIT_MARKER_RE,
    _assert_within_limit,
    _nbytes,
)

# 73 chars — over the postgres 63-byte limit.
LONGCOL = "a_very_long_field_name_that_certainly_exceeds_sixty_three_bytes_for_fit"
# 310 chars — over both the T-SQL (128) and BigQuery (300) limits.
LONG310 = "c" * 310

# Pre-change expansion of the under-limit stage — pins "no churn for the
# common case" byte for byte.
GOLDEN_UNDER_LIMIT_PG = (
    'SELECT\n  _stage_inner."orders.status" AS "status"\nFROM (\n  SELECT\n'
    '    orders.status AS "orders.status"\n  FROM orders_t AS orders\n'
    "  GROUP BY\n    orders.status\n) AS _stage_inner"
)


def _long_field(name: str) -> list[DatasetField]:
    return [
        DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
        DatasetField(name=name, expression="amount", datatype=DataType.FLOAT),
    ]


async def _expand(
    *,
    ds_type: str,
    fields: list[DatasetField],
    dimensions: list[str],
) -> tuple[SlayerDataset, str]:
    """Expand a one-stage query-backed dataset; returns (dataset, backing sql)."""
    tmp = tempfile.TemporaryDirectory()
    try:
        storage = YAMLStorage(base_dir=tmp.name)
        await storage.save_datasource(
            DatasourceConfig(name="ds", type=ds_type, database="db")
        )
        await storage.save_dataset(SlayerDataset(
            name="orders", source="orders_t", data_source="ds", fields=fields, primary_key=["id"],
        ))
        engine = SlayerQueryEngine(storage=storage)
        stage = SlayerQuery(population="orders", dimensions=dimensions)
        model = SlayerDataset(name="qb", source_queries=[stage], data_source="ds")
        expanded = await engine._expand_query_backed_dataset(
            dataset=model, runtime_kwarg=None,
        )
        sql = expanded.source_query()
        assert sql is not None
        return expanded, sql
    finally:
        tmp.cleanup()


def _outer_aliases(sql: str, dialect: str) -> list[str]:
    return list(sqlglot.parse_one(sql, dialect=dialect).named_selects)


class TestPremise:
    def test_the_long_names_are_over_their_limits(self) -> None:
        assert _nbytes(LONGCOL) > 63
        assert _nbytes(LONG310) > 300


class TestBackingSqlIsLengthFitted:
    async def test_postgres_backing_sql_within_limit(self) -> None:
        _, sql = await _expand(
            ds_type="postgres", fields=_long_field(LONGCOL), dimensions=[f"orders.{LONGCOL}"],
        )
        _assert_within_limit(sql, 63)
        assert LONGCOL not in sql

    async def test_postgres_column_bridges_canonical_to_fitted(self) -> None:
        expanded, sql = await _expand(
            ds_type="postgres", fields=_long_field(LONGCOL), dimensions=[f"orders.{LONGCOL}"],
        )
        col = next(c for c in expanded.fields if c.name == LONGCOL)
        fitted = get_dialect("postgres").fit_alias(LONGCOL)
        assert col.physical_name == fitted
        assert col.physical_name != col.name
        assert _nbytes(fitted) <= 63
        assert fitted in _outer_aliases(sql, "postgres")

    async def test_tsql_mangled_and_fitted(self) -> None:
        expanded, sql = await _expand(
            ds_type="mssql", fields=_long_field(LONG310), dimensions=[f"orders.{LONG310}"],
        )
        _assert_within_limit(sql, 128, dialect="tsql")
        assert LONG310 not in sql
        col = next(c for c in expanded.fields if c.name == LONG310)
        assert col.physical_name == get_dialect("tsql").fit_alias(LONG310)

    async def test_bigquery_mangled_and_fitted(self) -> None:
        expanded, sql = await _expand(
            ds_type="bigquery", fields=_long_field(LONG310), dimensions=[f"orders.{LONG310}"],
        )
        _assert_within_limit(sql, 300, dialect="bigquery")
        assert LONG310 not in sql
        col = next(c for c in expanded.fields if c.name == LONG310)
        assert col.physical_name == get_dialect("bigquery").fit_alias(LONG310)

    async def test_under_limit_expansion_is_byte_identical(self) -> None:
        expanded, sql = await _expand(
            ds_type="postgres",
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
                DatasetField(name="status", expression="status", datatype=DataType.STRING),
            ],
            dimensions=["orders.status"],
        )
        assert sql == GOLDEN_UNDER_LIMIT_PG
        assert [(c.name, c.physical_name) for c in expanded.fields] == [("status", "status")]
        assert not _FIT_MARKER_RE.search(sql)

    async def test_unbounded_dialect_keeps_canonical_aliases(self) -> None:
        expanded, sql = await _expand(
            ds_type="sqlite", fields=_long_field(LONGCOL), dimensions=[f"orders.{LONGCOL}"],
        )
        assert LONGCOL in sql
        assert not _FIT_MARKER_RE.search(sql)
        col = next(c for c in expanded.fields if c.name == LONGCOL)
        assert col.physical_name == col.name


class TestOuterQueryThroughVirtualModel:
    async def test_outer_query_sql_within_limit_and_keys_canonical(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        try:
            storage = YAMLStorage(base_dir=tmp.name)
            await storage.save_datasource(
                DatasourceConfig(name="ds", type="postgres", database="db")
            )
            await storage.save_dataset(SlayerDataset(
                name="orders", source="orders_t", data_source="ds",
                fields=_long_field(LONGCOL), primary_key=["id"],
            ))
            stage = SlayerQuery(population="orders", dimensions=[f"orders.{LONGCOL}"])
            await storage.save_dataset(SlayerDataset(
                name="qb", source_queries=[stage], data_source="ds",
            ))
            engine = SlayerQueryEngine(storage=storage)
            resp = await engine.execute(
                query=SlayerQuery(population="qb", dimensions=[f"qb.{LONGCOL}"]),
                dry_run=True,
            )
            assert resp.sql is not None
            _assert_within_limit(resp.sql, 63)
            assert LONGCOL not in resp.sql
            assert f"qb.{LONGCOL}" in resp.columns
        finally:
            tmp.cleanup()
