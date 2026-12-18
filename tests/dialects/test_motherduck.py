"""The ``motherduck`` type: DuckDB's SQL and result types over a PostgreSQL driver (spec: database/execution)."""

from __future__ import annotations

from typing import Any

import duckdb
import pytest
from sqlalchemy.engine.url import make_url

from slayer.core.models import DatasourceConfig
from slayer.core.query import QueryDimension, QueryMetric, SlayerQuery
from slayer.sql.dialects import (
    DuckdbDialect,
    PostgresDialect,
    dialect_for_ds_type,
    dialect_for_sa_backend,
    get_dialect,
    ossie_token,
)
from tests._engine_helpers import _engine_generate
from tests._field_builders import public_orders
from tests._motherduck_fake import datasource


def _dialect() -> Any:
    return dialect_for_ds_type("motherduck")


# ---------------------------------------------------------------------------
# The type and its facts
# ---------------------------------------------------------------------------


def test_the_type_has_its_own_dialect_over_duckdbs() -> None:
    dialect = _dialect()
    assert isinstance(dialect, DuckdbDialect)
    assert type(dialect) is not DuckdbDialect
    assert dialect.sqlglot_name == "duckdb"
    assert dialect.ds_type_aliases == frozenset({"motherduck"})


def test_duckdb_and_postgres_keep_their_dialects() -> None:
    assert type(get_dialect("duckdb")) is DuckdbDialect
    assert type(dialect_for_ds_type("duckdb")) is DuckdbDialect
    assert type(dialect_for_sa_backend("duckdb")) is DuckdbDialect
    assert type(dialect_for_sa_backend("postgresql")) is PostgresDialect


def test_the_type_connects_through_psycopg() -> None:
    dialect = _dialect()
    assert dialect.url_scheme == "postgresql+psycopg"
    assert dialect.install_extra == "postgres"
    assert dialect.supported_drivers == frozenset({"psycopg"})
    postgres = dialect_for_ds_type("postgres")
    assert dialect.extra_drivers == postgres.extra_drivers
    assert dialect.refused_loops == postgres.refused_loops
    facts = dialect.driver_facts("motherduck")
    assert (facts.url_scheme, facts.install_extra, facts.default_driver) == ("postgresql+psycopg", "postgres", "psycopg")


def test_the_type_declares_no_sqlalchemy_backend() -> None:
    assert _dialect().sa_backend_names == frozenset()


def test_the_type_reads_its_own_connection_fields() -> None:
    assert _dialect().connection_fields == frozenset({
        "region", "password", "database", "schema_name", "ca_certificate", "connect_timeout",
    })


def test_its_ossie_token_is_duckdbs() -> None:
    assert ossie_token("motherduck") == "DUCKDB"


def test_duckdb_hooks_kept_on_probe_evidence() -> None:
    dialect = _dialect()
    assert dialect.enforces_unique_keys is True
    assert dialect.explain_prefix == "EXPLAIN ANALYZE"
    assert dialect.explain_statements("SELECT 1").statement == "EXPLAIN ANALYZE SELECT 1"


def test_duckdbs_local_file_hooks_are_off() -> None:
    dialect = _dialect()
    url = make_url(datasource().get_connection_string())
    assert dialect.local_database(url).kind == "remote"
    assert dialect.local_database(make_url("postgresql+psycopg://postgres:t@h/:memory:")).kind == "remote"
    assert dialect.missing_database_error(Exception("IO Error: database does not exist")) is False
    read_only = dialect.read_only_engine_args(url=url, datasource=datasource(), connect_args={})
    assert "read_only" not in read_only.connect_args


# ---------------------------------------------------------------------------
# MotherDuck generates DuckDB's SQL
# ---------------------------------------------------------------------------

_QUERIES = {
    "aggregates-by-dimension": SlayerQuery(
        population="orders",
        metrics=[QueryMetric(metric="count(orders.*)"), QueryMetric(metric="sum(orders.revenue)")],
        dimensions=[QueryDimension(field="orders.status")],
    ),
    "holistic-aggregates": SlayerQuery(
        population="orders",
        metrics=[QueryMetric(metric="median(orders.revenue)"), QueryMetric(metric="count_distinct(orders.status)")],
    ),
    "time-bucket": SlayerQuery.model_validate({
        "population": "orders", "metrics": [{"metric": "avg(orders.quantity)"}],
        "dimensions": [{"field": "month(orders.created_at)"}],
    }),
    "filtered": SlayerQuery.model_validate({
        "population": "orders", "metrics": [{"metric": "max(orders.revenue)"}],
        "filters": "orders.status = 'paid'",
    }),
}


@pytest.mark.parametrize("case", sorted(_QUERIES))
async def test_motherduck_generates_duckdbs_sql(case: str) -> None:
    dataset = public_orders()
    duck = await _engine_generate(query=_QUERIES[case], dataset=dataset, dialect="duckdb")
    mother = await _engine_generate(query=_QUERIES[case], dataset=dataset, dialect="motherduck")
    assert mother == duck


# ---------------------------------------------------------------------------
# Result types come from the statement's result
# ---------------------------------------------------------------------------

# column kind → (DuckDB expression, the Postgres type OID the endpoint reports for it)
_COLUMNS = {
    "integer": ("1::BIGINT", 20),
    "decimal": ("1.5::DECIMAL(18,3)", 1700),
    "text": ("'x'", 25),
    "boolean": ("true", 16),
    "date": ("DATE '2020-01-01'", 1082),
    "timestamp": ("TIMESTAMP '2020-01-01 00:00:00'", 1114),
    "zoned-timestamp": ("TIMESTAMPTZ '2020-01-01 00:00:00+00'", 1184),
    "list": ("[1, 2]", 1007),
    "json": ("'{\"a\": 1}'::JSON", 114),
}


def _duckdb_type(expression: str) -> Any:
    connection = duckdb.connect(":memory:")
    try:
        description = connection.execute(f"SELECT {expression} AS c").description
    finally:
        connection.close()
    return dialect_for_ds_type("duckdb").describe_cursor_column(description[0])


@pytest.mark.parametrize("kind", sorted(_COLUMNS))
def test_a_result_column_has_the_type_it_has_on_duckdb(kind: str) -> None:
    expression, oid = _COLUMNS[kind]
    on_duckdb = _duckdb_type(expression)
    on_motherduck = _dialect().describe_cursor_column(("c", oid, None, 0, None, None, None))
    assert on_motherduck is not None
    assert (on_motherduck.type, on_motherduck.element_type) == (on_duckdb.type, on_duckdb.element_type)


# ---------------------------------------------------------------------------
# Callers that choose a dialect by another name
# ---------------------------------------------------------------------------


def test_a_datasource_without_a_type_is_not_motherduck() -> None:
    untyped = DatasourceConfig(name="pg", connection_string="postgresql+psycopg://u@db.invalid/d")
    assert type(dialect_for_ds_type(untyped.type)) is PostgresDialect
