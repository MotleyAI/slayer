"""The dialect side of measure-relation sources: the canonical ``GRAPH_EXPAND`` form, the catalog read and the query
cache.

Spec: compatibility/measure-relation-sources › A BigQuery GRAPH_EXPAND source is the supported measure relation;
Source measures are discovered from the engine's catalog; GRAPH_EXPAND statements bypass the query cache.
"""

from __future__ import annotations

from typing import Any, cast
from unittest.mock import MagicMock

import pytest
import sqlalchemy as sa
import sqlalchemy_bigquery
import sqlglot
from google.cloud.bigquery.dbapi import Cursor
from sqlalchemy.engine.default import DefaultExecutionContext
from sqlglot import exp

from slayer.core.enums import DataType
from slayer.core.models import DatasourceConfig
from slayer.database.client import SlayerSQLClient
from slayer.sql.dialects import BigqueryDialect, dialect_for_ds_type
from tests._dev2399_fixtures import (
    ACCEPTED_FORM, COMPLIANCE_PAGE, GRAPH, ORDERS_CATALOG, catalog_columns, dialect_name, schema_json,
)

#: One datasource type per dialect class other than BigQuery.
OTHER_TYPES = ("athena", "clickhouse", "databricks", "duckdb", "mariadb", "motherduck", "mysql", "oracle", "postgres",
               "presto", "redshift", "snowflake", "spark", "sqlite", "sqlserver", "trino")


def _relation(text: str) -> Any:
    return BigqueryDialect().measure_relation(sqlglot.parse_one(text, dialect="bigquery"))


def _supported(text: str) -> Any:
    found = _relation(text)
    assert isinstance(found, dialect_name("MeasureRelation")), found
    return found


def _reason(text_or_tree: str | exp.Expr, *, ds_type: str = "bigquery") -> str:
    tree = sqlglot.parse_one(text_or_tree, dialect="bigquery") if isinstance(text_or_tree, str) else text_or_tree
    found = dialect_for_ds_type(ds_type).measure_relation(tree)
    assert isinstance(found, dialect_name("UnsupportedMeasureRelation")), found
    return cast(Any, found).reason


# --------------------------------------------------------------------------- #
# The canonical form
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(("text", "start_node"), [
    (f"SELECT * FROM GRAPH_EXPAND('{GRAPH}')", None),
    (f"select * from graph_expand('{GRAPH}')", None),
    (f"SELECT * FROM GRAPH_EXPAND('{GRAPH}', start_node => 'Orders')", "Orders"),
    (f"SELECT * FROM GRAPH_EXPAND('{GRAPH}', flatten_results => TRUE)", None),
    (f"SELECT * FROM GRAPH_EXPAND('{GRAPH}', start_node => 'Orders', flatten_results => TRUE)", "Orders"),
])
def test_the_accepted_forms_are_measure_relations(text: str, start_node: str | None) -> None:
    found = _supported(text)
    assert found == dialect_name("MeasureRelation")(graph=GRAPH, start_node=start_node, flatten=True)


def test_a_project_qualified_graph_keeps_its_name() -> None:
    assert _supported("SELECT * FROM GRAPH_EXPAND('proj.ds.g')").graph == "proj.ds.g"


@pytest.mark.parametrize(("text", "deviation"), [
    (f"SELECT * FROM GRAPH_EXPAND('{GRAPH}') WHERE Orders_amount > 15", "WHERE"),
    (f"WITH g AS (SELECT * FROM GRAPH_EXPAND('{GRAPH}')) SELECT * FROM g", "WITH"),
    (f"SELECT * FROM GRAPH_EXPAND('{GRAPH}') AS t", "alias"),
    (f"SELECT * FROM ds.GRAPH_EXPAND('{GRAPH}')", "qualifies"),
    (f"SELECT * FROM proj.ds.GRAPH_EXPAND('{GRAPH}')", "qualifies"),
    (f"SELECT * FROM GRAPH_EXPAND('{GRAPH}') UNION ALL SELECT * FROM GRAPH_EXPAND('{GRAPH}')", "UNION"),
    (f"SELECT Orders_region FROM GRAPH_EXPAND('{GRAPH}')", "projection"),
    (f"SELECT *, 1 AS one FROM GRAPH_EXPAND('{GRAPH}')", "projection"),
    (f"SELECT * EXCEPT (Orders_amount) FROM GRAPH_EXPAND('{GRAPH}')", "projection"),
    (f"SELECT * FROM GRAPH_EXPAND('{GRAPH}') GROUP BY Orders_region", "GROUP BY"),
    (f"SELECT * FROM GRAPH_EXPAND('{GRAPH}') JOIN ds.teams ON TRUE", "JOIN"),
    (f"SELECT * FROM GRAPH_EXPAND('{GRAPH}', depth => 2)", "depth"),
    (f"SELECT * FROM GRAPH_EXPAND('{GRAPH}', 'Orders')", "start_node"),
    ("SELECT * FROM GRAPH_EXPAND(CONCAT('ds', '.g'))", "string literal"),
    (f"SELECT * FROM GRAPH_EXPAND('{GRAPH}', flatten_results => FALSE)", "flatten_results => FALSE"),
    (f"SELECT DISTINCT * FROM GRAPH_EXPAND('{GRAPH}')", "DISTINCT"),
    (f"SELECT * FROM GRAPH_EXPAND('{GRAPH}') LIMIT 5", "LIMIT"),
    (f"SELECT * FROM (SELECT * FROM GRAPH_EXPAND('{GRAPH}'))", "subquery"),
    ("SELECT *", "FROM"),
])
def test_each_deviation_is_named_with_the_accepted_form(text: str, deviation: str) -> None:
    reason = _reason(text)
    assert deviation.casefold() in reason.casefold(), reason
    assert ACCEPTED_FORM in reason, reason


@pytest.mark.parametrize("source", [exp.to_table("ds.orders", dialect="bigquery"), "SELECT * FROM ds.orders"])
def test_a_table_source_is_not_a_graph_expand_relation(source: str | exp.Expr) -> None:
    reason = _reason(source)
    assert "GRAPH_EXPAND" in reason, reason
    assert ACCEPTED_FORM in reason, reason


@pytest.mark.parametrize("ds_type", OTHER_TYPES)
def test_every_other_engine_names_itself_and_the_compliance_page(ds_type: str) -> None:
    dialect = dialect_for_ds_type(ds_type)
    reason = _reason(f"SELECT * FROM GRAPH_EXPAND('{GRAPH}')", ds_type=ds_type)
    assert dialect.database_name in reason, reason
    assert COMPLIANCE_PAGE in reason, reason
    assert "measure relation" in reason, reason


# --------------------------------------------------------------------------- #
# The catalog read
# --------------------------------------------------------------------------- #
def _statement(**kwargs: object) -> str:
    relation = dialect_name("MeasureRelation")(graph=GRAPH, **kwargs)
    built = BigqueryDialect().measure_catalog_statement(relation)
    assert isinstance(built, exp.Command), built
    return built.sql(dialect="bigquery")


def test_the_catalog_statement_calls_show_graph_expand_schema() -> None:
    text = _statement()
    assert f"CALL BQ.SHOW_GRAPH_EXPAND_SCHEMA('{GRAPH}'," in text, text
    assert text.lstrip().upper().startswith("DECLARE"), text
    assert text.rstrip().rstrip(";").split(";")[-1].strip().upper().startswith("SELECT"), text


def test_the_catalog_statement_passes_the_start_node() -> None:
    text = _statement(start_node="Orders")
    assert f"BQ.SHOW_GRAPH_EXPAND_SCHEMA('{GRAPH}', 'Orders'," in text, text


@pytest.mark.parametrize("field", ["graph", "start_node"])
def test_the_catalog_statement_escapes_its_literals(field: str) -> None:
    hostile = "ds.g'); DROP TABLE x; --"
    relation = dialect_name("MeasureRelation")(**{"graph": GRAPH, field: hostile})
    text = BigqueryDialect().measure_catalog_statement(relation).sql(dialect="bigquery")
    assert exp.Literal.string(hostile).sql(dialect="bigquery") in text, text
    assert "g'); DROP" not in text, text


def test_the_catalog_reads_names_types_and_measures() -> None:
    read = BigqueryDialect().measure_catalog_columns(schema_json(ORDERS_CATALOG))
    assert read == catalog_columns(ORDERS_CATALOG)
    assert [c.name for c in read if c.is_measure] == ["Orders_total_revenue", "Orders_order_count"]
    assert {c.name: c.datatype for c in read}["Orders_order_id"] is DataType.INTEGER


@pytest.mark.parametrize(("bq_type", "expected"), [
    ("INT64", DataType.INTEGER), ("FLOAT64", DataType.FLOAT), ("NUMERIC", DataType.DECIMAL),
    ("BOOL", DataType.BOOLEAN), ("TIMESTAMP", DataType.DATETIME_TZ), ("DATETIME", DataType.DATETIME),
])
def test_the_catalog_reads_standard_type_names(bq_type: str, expected: DataType) -> None:
    [column] = BigqueryDialect().measure_catalog_columns(schema_json([("m", bq_type, True)]))
    assert column.datatype is expected


# --------------------------------------------------------------------------- #
# The query cache
# --------------------------------------------------------------------------- #
def _options(sql: str) -> dict:
    return BigqueryDialect().statement_execution_options(sqlglot.parse_one(sql, dialect="bigquery"))


@pytest.mark.parametrize("sql", [
    f"SELECT * FROM GRAPH_EXPAND('{GRAPH}')",
    f"SELECT t.r, AGG(t.Orders_total_revenue) FROM (SELECT * FROM GRAPH_EXPAND('{GRAPH}')) AS t GROUP BY 1",
    f"WITH a AS (SELECT * FROM (SELECT * FROM GRAPH_EXPAND('{GRAPH}')) AS t) SELECT COUNT(*) FROM a",
])
def test_a_graph_expand_statement_disables_the_query_cache(sql: str) -> None:
    job_config = _options(sql)["job_config"]
    assert job_config.use_query_cache is False


def test_another_statement_keeps_the_query_cache() -> None:
    assert "job_config" not in _options("SELECT SUM(amount) FROM ds.orders")


@pytest.mark.parametrize("ds_type", ["duckdb", "snowflake", "postgres"])
def test_other_dialects_add_no_execution_options(ds_type: str) -> None:
    dialect = dialect_for_ds_type(ds_type)
    tree = sqlglot.parse_one("SELECT 1", dialect=dialect.sqlglot_name)
    assert dialect.statement_execution_options(tree) == {}


def _driver_options(engine: MagicMock, sql: str) -> dict:
    calls = [c for c in engine.mock_calls if c[0].endswith("exec_driver_sql") and c.args and c.args[0] == sql]
    assert len(calls) == 1, engine.mock_calls
    return calls[0].kwargs["execution_options"]


@pytest.mark.parametrize("with_config", [True, False])
def test_a_statement_without_parameters_keeps_its_job_config(with_config: bool) -> None:
    """sqlalchemy-bigquery forwards ``job_config`` only to a statement with parameters; SLayer runs every statement
    without them (verbatim)."""
    sa_dialect = sqlalchemy_bigquery.BigQueryDialect()
    BigqueryDialect().forward_execution_options(sa_dialect)
    job_config = _options(f"SELECT * FROM GRAPH_EXPAND('{GRAPH}')")["job_config"]
    cursor, context = MagicMock(spec=Cursor), MagicMock(spec=DefaultExecutionContext)
    context.execution_options = {"job_config": job_config} if with_config else {}
    sa_dialect.do_execute_no_params(cursor, "SELECT 1", context)
    if with_config:
        cursor.execute.assert_called_once_with("SELECT 1", job_config=job_config)
    else:
        cursor.execute.assert_called_once_with("SELECT 1")


def test_a_statement_without_a_job_config_keeps_the_dialects_own_method() -> None:
    sa_dialect = sqlalchemy_bigquery.BigQueryDialect()
    own = MagicMock()
    sa_dialect.do_execute_no_params = own
    BigqueryDialect().forward_execution_options(sa_dialect)
    cursor, context = MagicMock(spec=Cursor), MagicMock(spec=DefaultExecutionContext)
    context.execution_options = {}
    sa_dialect.do_execute_no_params(cursor, "SELECT 1", context)
    own.assert_called_once_with(cursor, "SELECT 1", context)
    cursor.execute.assert_not_called()


async def test_the_client_runs_a_graph_expand_statement_uncached() -> None:
    engine = MagicMock(spec=sa.engine.Engine)
    ds = DatasourceConfig(name="bq", type="bigquery", connection_string="bigquery://proj/ds")
    engine.url = sa.engine.make_url("bigquery://proj/ds")
    client = SlayerSQLClient(datasource=ds, sa_engine=engine)
    graph_sql = f"SELECT COUNT(*) AS n FROM (SELECT * FROM GRAPH_EXPAND('{GRAPH}')) AS t"
    plain_sql = "SELECT COUNT(*) AS n FROM ds.orders"
    try:
        await client.execute(graph_sql)
        await client.execute(plain_sql)
    finally:
        client.close()
    graph_options = _driver_options(engine, graph_sql)
    assert graph_options["no_parameters"] is True
    assert graph_options["job_config"].use_query_cache is False
    assert "job_config" not in _driver_options(engine, plain_sql)
