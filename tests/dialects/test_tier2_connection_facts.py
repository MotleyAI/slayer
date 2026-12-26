"""Tier-2 dialects' connection facts: Athena apart from Presto, SQLAlchemy backend names, Presto column types."""

from __future__ import annotations

from typing import Any

import pytest
import sqlalchemy as sa
from sqlalchemy.dialects import oracle as oracle_types
from sqlglot import exp

from slayer.core.enums import DataType
from slayer.sql.dialects import dialect_for_ds_type, dialect_for_sa_backend
from slayer.sql.dialects.athena import AthenaDialect
from slayer.sql.dialects.presto import PrestoDialect
from slayer.sql.dialects.reflection import TableLocation
from slayer.sql.dialects.spark import SparkDialect


_CONNECTION_FACTS = ("url_scheme", "url_backend_aliases", "install_extra", "sa_backend_names", "ds_type_aliases")


@pytest.mark.parametrize("fact", _CONNECTION_FACTS)
def test_athenas_driver_facts_name_nothing_of_prestos(fact: str) -> None:
    athena, presto = getattr(AthenaDialect(), fact), getattr(PrestoDialect(), fact)
    if isinstance(athena, frozenset):
        assert not athena & presto
        assert not athena & {"presto"}
    else:
        assert athena != presto
        assert "presto" not in str(athena)


def test_athena_extra_drivers_name_nothing_of_prestos() -> None:
    presto = set(PrestoDialect().extra_drivers) | set(PrestoDialect().extra_drivers.values())
    athena = set(AthenaDialect().extra_drivers) | set(AthenaDialect().extra_drivers.values())
    assert not presto & athena


@pytest.mark.parametrize(
    ("backend", "dialect"),
    [("presto", PrestoDialect), ("awsathena", AthenaDialect), ("impala", SparkDialect)],
)
def test_each_backend_name_resolves_to_its_dialect(backend: str, dialect: type) -> None:
    assert type(dialect_for_sa_backend(backend)) is dialect


def test_athena_keeps_prestos_sql_grammar() -> None:
    assert AthenaDialect().sqlglot_name == PrestoDialect().sqlglot_name == "presto"
    assert AthenaDialect().library_functions == PrestoDialect().library_functions


# ---------------------------------------------------------------------------
# Presto ingestion keeps column types
# ---------------------------------------------------------------------------


class _Rows:
    def __init__(self, rows: list[tuple[Any, ...]]) -> None:
        self._rows = rows

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self._rows


class _CatalogConnection:
    """Answers the one catalog query with ``(column, type name)`` rows; records what it was sent."""

    def __init__(self, rows: list[tuple[str, str]]) -> None:
        self.rows, self.sent = rows, []

    def exec_driver_sql(self, statement: str) -> _Rows:
        self.sent.append(statement)
        return _Rows(self.rows)

    def rollback(self) -> None:
        pass


class _UntypingInspector:
    """PyHive's Inspector: bounded strings, decimals and arrays come back as ``NullType``."""

    dialect = None

    def get_columns(self, table: str, schema: str | None = None) -> list[dict[str, Any]]:
        return [{"name": n, "type": sa.types.NullType(), "nullable": True} for n in ("v", "d", "a")]


def test_bounded_strings_decimals_and_arrays_are_typed() -> None:
    connection = _CatalogConnection([("v", "varchar(25)"), ("d", "decimal(12,2)"), ("a", "array(bigint)")])
    columns = {
        c.name: c for c in dialect_for_ds_type("presto").reflect_columns(
            connection=connection, inspector=_UntypingInspector(), table="t", schema="default", catalog="memory",
        )
    }
    assert columns["v"].narrowed_type is DataType.STRING
    assert columns["d"].narrowed_type is DataType.DECIMAL
    assert (columns["a"].type, columns["a"].element_type) == (DataType.ARRAY, DataType.INTEGER)
    sent, comments = connection.sent
    assert "comment" in comments.lower()
    lowered = sent.lower()
    for token in ("information_schema", "'t'", "'default'", "'memory'"):
        assert token in lowered


def _columns_relation(query: exp.Select | None) -> tuple[str, str, str]:
    """``(catalog, schema, table)`` of the one relation ``query`` reads."""
    assert query is not None
    (table,) = query.find_all(exp.Table)
    return table.catalog, table.db, table.name


_PRESTO_FAMILY = ["presto", "athena", "trino"]


@pytest.mark.parametrize("ds_type", _PRESTO_FAMILY)
def test_a_table_in_another_catalog_reads_that_catalogs_types(ds_type: str) -> None:
    location = TableLocation(name="t", schema_name="s", catalog="other")
    query = dialect_for_ds_type(ds_type).columns_query(location)
    assert _columns_relation(query) == ("other", "information_schema", "columns")
    assert "other.information_schema.columns" in query.sql(dialect="presto").replace('"', "").lower()


@pytest.mark.parametrize("ds_type", _PRESTO_FAMILY)
def test_a_table_with_no_catalog_given_reads_the_connections_catalog(ds_type: str) -> None:
    query = dialect_for_ds_type(ds_type).columns_query(TableLocation(name="t", schema_name="s"))
    assert _columns_relation(query) == ("", "information_schema", "columns")


@pytest.mark.parametrize("ds_type", ["presto", "athena"])
@pytest.mark.parametrize("catalog", ["other", None])
def test_the_declared_type_lookup_reads_the_tables_catalog(ds_type: str, catalog: str | None) -> None:
    location = TableLocation(name="t", schema_name="s", catalog=catalog)
    query = dialect_for_ds_type(ds_type).catalog_types_query(location)
    assert _columns_relation(query) == (catalog or "", "information_schema", "columns")


@pytest.mark.parametrize("ds_type", ["postgres", "mysql", "duckdb"])
def test_other_databases_keep_the_unqualified_lookup(ds_type: str) -> None:
    location = TableLocation(name="t", schema_name="s", catalog="other")
    assert _columns_relation(dialect_for_ds_type(ds_type).columns_query(location))[0] == ""


def test_a_presto_table_in_another_catalog_keeps_its_types() -> None:
    connection = _CatalogConnection([("v", "varchar(25)"), ("d", "decimal(12,2)"), ("a", "array(bigint)")])
    columns = {
        c.name: c for c in dialect_for_ds_type("presto").reflect_columns(
            connection=connection, inspector=_UntypingInspector(), table="t", schema="default", catalog="other",
        )
    }
    assert columns["v"].narrowed_type is DataType.STRING
    assert columns["d"].narrowed_type is DataType.DECIMAL
    assert (columns["a"].type, columns["a"].element_type) == (DataType.ARRAY, DataType.INTEGER)
    sent, comments = connection.sent
    assert "comment" in comments.lower()
    for statement in (sent, comments):
        assert "other.information_schema.columns" in statement.replace('"', "").lower()


# ---------------------------------------------------------------------------
# Oracle ingestion keeps column types
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("sa_type", "expected"),
    [
        (oracle_types.NUMBER(precision=10, scale=0), DataType.INTEGER),
        (oracle_types.NUMBER(precision=12, scale=2, asdecimal=True), DataType.DECIMAL),
    ],
    ids=["number-integer", "number-decimal"],
)
def test_oracle_numbers_are_typed(sa_type: sa.types.TypeEngine, expected: DataType) -> None:
    columns = dialect_for_ds_type("oracle").columns_from_inspector(
        [{"name": "n", "type": sa_type}], connection=None, inspector=_UntypingInspector(),
        location=TableLocation(name="t"),
    )
    assert columns[0].narrowed_type is expected
