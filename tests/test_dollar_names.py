"""A live name holding ``$`` on Oracle / Snowflake reads back as its live object, and every name SLayer builds reads
back as SLayer's identifier rule reads it (spec: models/table-names)."""

from __future__ import annotations

import warnings
from pathlib import Path
from typing import Any, cast

import pytest
import sqlglot
from snowflake.sqlalchemy.snowdialect import SnowflakeDialect as SnowflakeSA
from sqlalchemy.dialects import oracle as sa_oracle
from sqlalchemy.engine import Dialect as SaDialect
from sqlalchemy.sql.elements import quoted_name
from sqlglot import exp
from sqlglot.errors import SqlglotError

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.database.client import ResultColumnType
from slayer.importers import column_types
from slayer.importers.column_types import LiveDatasource, LiveSource, _query_labels
from slayer.importers.physical import PhysicalIndex
from slayer.live_schema.ingestion import IntrospectedColumn
from slayer.live_schema.schema_scope import SchemaRef, read_sql_table, sql_table_parts, table_live_parts
from slayer.sql.dialects import SQLGLOT_NAMES, SqlDialect, dialect_for_ds_type, get_dialect
from slayer.sql.dialects.schema_names import (
    denoted_identifier, denoted_live, persisted_schema_location, read_schema_location, schema_spelling,
    spelled_live_name,
)
from slayer.sql.naming import denoted_live_name, render_table_name
from slayer.sql.ossie_source import source_table as ossie_source_table
from slayer.sql.render.parse import parse_table
from slayer.sql.schema_spelling import read_schema_spelling
from tests._dev2171_fixtures import collect_over_engine
from tests._engine_helpers import _engine_generate, disposable_engine
from tests._tier2_connect import FIELDS

ORACLE, SNOWFLAKE = get_dialect("oracle"), get_dialect("snowflake")


def _q(name: str) -> str:
    return quoted_name(name, True)


def _quoted(name: str) -> bool:
    return getattr(name, "quote", None) is True


def _plain(name: str) -> exp.Identifier:
    return exp.Identifier(this=name, quoted=False)


# ── SQLAlchemy's spelling of a live name, which the reader relies on ──────

@pytest.mark.parametrize(("sa_dialect", "held", "reported", "flagged"), [
    (sa_oracle.dialect(), "ORDERS$HIST", "orders$hist", False),
    (SnowflakeSA(), "ORDERS$HIST", "orders$hist", False),
    (sa_oracle.dialect(), "orders$hist", "orders$hist", True),
    (SnowflakeSA(), "orders$hist", "orders$hist", True),
    (sa_oracle.dialect(), "_X", "_X", False),
    (SnowflakeSA(), "_X", "_x", False),
    (sa_oracle.dialect(), "A#B", "A#B", False),
], ids=lambda v: v if isinstance(v, str) else None)
def test_sqlalchemy_reports_a_live_name(sa_dialect: SaDialect, held: str, reported: str, flagged: bool) -> None:
    found = sa_dialect.normalize_name(held)
    assert (str(found), _quoted(found)) == (reported, flagged)


# ── the one reader and the one writer ─────────────────────────────────────

@pytest.mark.parametrize(("dialect", "live", "denoted", "stored", "spelled"), [
    ("oracle", "orders$hist", "ORDERS$HIST", "sales.orders$hist", "orders$hist"),
    ("snowflake", "orders$hist", "ORDERS$HIST", "sales.orders$hist", "orders$hist"),
    ("oracle", _q("orders$hist"), "orders$hist", 'sales."orders$hist"', '"orders$hist"'),
    ("snowflake", _q("orders$hist"), "orders$hist", 'sales."orders$hist"', '"orders$hist"'),
    ("oracle", "_X", "_X", 'sales."_X"', '"_X"'),
    ("snowflake", "_X", "_X", "sales._X", "_X"),
    ("snowflake", "_x", "_X", "sales._x", "_x"),
    ("oracle", "A#B", "A#B", "sales.A#B", "A#B"),
    ("snowflake", "A#B", "A#B", 'sales."A#B"', '"A#B"'),
    ("postgres", "orders$hist", "orders$hist", 'sales."orders$hist"', '"orders$hist"'),
])
def test_a_live_name_is_read_and_stored_as_the_database_holds_it(
    dialect: str, live: str, denoted: str, stored: str, spelled: str,
) -> None:
    sql_dialect = get_dialect(dialect)
    assert denoted_live_name(live, dialect=sql_dialect) == denoted
    assert render_table_name(parts=["sales", live], dialect=sql_dialect) == stored
    assert schema_spelling([live], dialect=sql_dialect) == spelled


@pytest.mark.parametrize("dialect", ["oracle", "snowflake"])
def test_a_reported_schema_holding_a_dollar_sign_is_its_folded_name(dialect: str) -> None:
    sql_dialect = get_dialect(dialect)
    assert denoted_live("sys$umf", dialect=sql_dialect) == "SYS$UMF"
    assert render_table_name(parts=["app$data", "orders"], dialect=sql_dialect) == "app$data.orders"


# ── every name SLayer builds reads back as SLayer's identifier rule reads it ──

_SPELLINGS = ["app$data", '"app$data"', "APP$DATA", "_x", '"_X"', '"_x"', "sales", "Sales", '"sales.v1"',
              '"Sales Data"', "a#b", 'shop."app$data"', "shop.app$data", "shop._x"]
_SQL_TABLES = ["sales.orders$hist", 'sales."orders$hist"', "SALES.ORDERS$HIST", "sales._x", 'sales."_X"',
               'sales."_x"', '"sales.v1".orders', "Sales.OrderItems", "shop.app$data.orders", "sales.A#B"]


def _reading(text: str, *, quoted: bool, dialect: SqlDialect) -> str:
    """SLayer's identifier-rule reading of one spelled part."""
    return denoted_identifier(exp.Identifier(this=text, quoted=quoted), dialect=dialect)


@pytest.mark.parametrize("dialect", SQLGLOT_NAMES)
@pytest.mark.parametrize("text", _SPELLINGS)
def test_a_typed_schema_spelling_reads_back_as_slayer_reads_it(text: str, dialect: str) -> None:
    sql_dialect = get_dialect(dialect)
    parts = read_schema_spelling(text)
    assert parts is not None
    current = _reading("shop", quoted=False, dialect=sql_dialect)
    with warnings.catch_warnings():
        warnings.simplefilter("error", FutureWarning)
        location = read_schema_location(text, dialect=sql_dialect, current_catalog=current).location
    *catalog, name = parts
    assert denoted_live(location.name, dialect=sql_dialect) == _reading(name.text, quoted=name.quoted,
                                                                        dialect=sql_dialect)
    if catalog:
        assert location.catalog is not None
        assert denoted_live(location.catalog, dialect=sql_dialect) == _reading(
            catalog[0].text, quoted=catalog[0].quoted, dialect=sql_dialect)


@pytest.mark.parametrize("dialect", SQLGLOT_NAMES)
@pytest.mark.parametrize("text", _SPELLINGS)
def test_a_spelled_part_is_its_text_only_when_that_reads_back(text: str, dialect: str) -> None:
    sql_dialect = get_dialect(dialect)
    parts = read_schema_spelling(text)
    assert parts is not None
    for part in parts:
        reading = _reading(part.text, quoted=part.quoted, dialect=sql_dialect)
        found = spelled_live_name(part, dialect=sql_dialect)
        folded_quoted = part.quoted and sql_dialect.reads_unquoted(part.text) and (
            sql_dialect.unquoted_identifier(part.text) != part.text)
        if denoted_live(part.text, dialect=sql_dialect) == reading and not folded_quoted:
            assert (str(found), _quoted(found)) == (part.text, False)
        else:
            assert (str(found), _quoted(found)) == (reading, True)


@pytest.mark.parametrize("dialect", ["oracle", "snowflake"])
def test_a_quoted_lower_case_dollar_spelling_stays_a_quoted_name(dialect: str) -> None:
    location = read_schema_location('"app$data"', dialect=get_dialect(dialect), current_catalog=None).location
    assert (str(location.name), _quoted(location.name)) == ("app$data", True)


@pytest.mark.parametrize("dialect", SQLGLOT_NAMES)
@pytest.mark.parametrize("text", ["app$data", '"app$data"', "_x", "Sales", '"sales.v1"'])
def test_a_printed_schema_spelling_reads_back_as_the_same_schema(text: str, dialect: str) -> None:
    sql_dialect = get_dialect(dialect)
    name = read_schema_location(text, dialect=sql_dialect, current_catalog=None).location.name
    printed = schema_spelling([name], dialect=sql_dialect)
    again = read_schema_location(printed, dialect=sql_dialect, current_catalog=None).location.name
    assert denoted_live(again, dialect=sql_dialect) == denoted_live(name, dialect=sql_dialect)


def _parsed_readings(sql_table: str, *, dialect: SqlDialect) -> list[str] | None:
    try:
        table = parse_table(name=sql_table, dialect=dialect)
    except SqlglotError:
        return None
    return [denoted_identifier(p, dialect=dialect) for p in table.parts if isinstance(p, exp.Identifier)]


@pytest.mark.parametrize("dialect", SQLGLOT_NAMES)
@pytest.mark.parametrize("sql_table", _SQL_TABLES)
def test_a_stored_sql_table_reads_back_as_slayer_reads_it(sql_table: str, dialect: str) -> None:
    sql_dialect = get_dialect(dialect)
    readings = _parsed_readings(sql_table, dialect=sql_dialect)
    parts = sql_table_parts(sql_table, dialect=sql_dialect)
    if readings is None:
        assert parts == [sql_table]
        return
    assert [denoted_live(p, dialect=sql_dialect) for p in parts] == readings
    at = read_sql_table(sql_table, dialect=sql_dialect)
    assert at is not None
    located = [at.catalog, at.schema_name, at.name][-len(readings):]
    assert [denoted_live(cast(str, p), dialect=sql_dialect) for p in located] == readings


@pytest.mark.parametrize("dialect", ["oracle", "snowflake"])
def test_a_quoted_sql_table_part_stays_a_quoted_name(dialect: str) -> None:
    *_, name = sql_table_parts('sales."orders$hist"', dialect=get_dialect(dialect))
    assert (str(name), _quoted(name)) == ("orders$hist", True)


def test_table_parts_read_by_the_dialect() -> None:
    table = parse_table(name="sales._x", dialect=ORACLE)
    assert [denoted_live(p, dialect=ORACLE) for p in table_live_parts(table, dialect=ORACLE)] == ["SALES", "_X"]


# ── catalog-qualified Snowflake spellings ─────────────────────────────────

class _Cursor:
    def __init__(self, sent: list[str]) -> None:
        self._sent = sent

    def execute(self, statement: str, *_parameters: Any) -> None:
        self._sent.append(statement)

    def close(self) -> None:
        pass

    def __enter__(self) -> _Cursor:
        return self

    def __exit__(self, *_exc: object) -> bool:
        return False


class _Connection:
    """Records the statements a session hook sends."""

    def __init__(self) -> None:
        self.sent: list[str] = []

    def cursor(self) -> _Cursor:
        return _Cursor(self.sent)


def _session_statement(ds: DatasourceConfig, *, prefix: str) -> str:
    connection = _Connection()
    dialect_for_ds_type(ds.type).apply_session_overrides(dbapi_connection=connection, datasource=ds)
    (statement,) = [s for s in connection.sent if " ".join(s.upper().split()).startswith(prefix)]
    return statement


def _use_schema(schema_name: str, *, database: str) -> str:
    ds = DatasourceConfig(name="sf", type="snowflake", host="acct", database=database, schema_name=schema_name)
    return _session_statement(ds, prefix="USE SCHEMA")


def _ref(spelling: str) -> SchemaRef:
    spelled = read_schema_location(spelling, dialect=SNOWFLAKE, current_catalog="DB$1")
    return SchemaRef(location=spelled.location, explicit=True, typed_catalog=spelled.typed_catalog)


async def _emitted_table(sql_table: str) -> list[str]:
    """The names the table of a query over a model stored with ``sql_table`` denotes, as Snowflake reads them."""
    dataset = SlayerDataset(name="h", source=sql_table, data_source="ds",
                            fields=[DatasetField(name="id", expression="id", datatype=DataType.INTEGER)])
    sql = await _engine_generate(query=SlayerQuery.model_validate({"population": "h", "dimensions": ["h.id"]}),
                                 dataset=dataset, dialect="snowflake")
    (table,) = sqlglot.parse_one(sql, read="snowflake").find_all(exp.Table)
    return [denoted_identifier(p, dialect=SNOWFLAKE) for p in table.parts if isinstance(p, exp.Identifier)]


async def test_a_catalog_qualified_quoted_dollar_schema_on_snowflake() -> None:
    spelling = 'DB$1."app$data"'
    location = read_schema_location(spelling, dialect=SNOWFLAKE, current_catalog="DB$1").location
    assert persisted_schema_location(spelling, dialect=SNOWFLAKE, catalog="DB$1") == location
    assert location.catalog is not None
    assert denoted_live(location.catalog, dialect=SNOWFLAKE) == "DB$1"
    assert (str(location.name), _quoted(location.name)) == ("app$data", True)
    stored = _ref(spelling).qualify("orders$hist", dialect=SNOWFLAKE)
    assert stored == 'DB$1."app$data".orders$hist'
    assert await _emitted_table(stored) == ["DB$1", "app$data", "ORDERS$HIST"]
    assert _use_schema(spelling, database="DB$1") == 'USE SCHEMA DB$1."app$data"'


@pytest.mark.parametrize("spelling", ["DB$1.APP$DATA", "db$1.app$data"])
async def test_a_catalog_qualified_plain_dollar_schema_on_snowflake(spelling: str) -> None:
    location = persisted_schema_location(spelling, dialect=SNOWFLAKE, catalog="DB$1")
    assert location is not None
    assert location.catalog is not None
    assert [denoted_live(location.catalog, dialect=SNOWFLAKE), denoted_live(location.name, dialect=SNOWFLAKE)] == [
        "DB$1", "APP$DATA"]
    stored = _ref(spelling).qualify("orders$hist", dialect=SNOWFLAKE)
    at = read_sql_table(stored, dialect=SNOWFLAKE)
    assert at is not None
    assert [denoted_live(cast(str, p), dialect=SNOWFLAKE) for p in (at.catalog, at.schema_name, at.name)] == [
        "DB$1", "APP$DATA", "ORDERS$HIST"]
    assert "orders$hist" in stored
    assert '"' not in stored
    assert await _emitted_table(stored) == ["DB$1", "APP$DATA", "ORDERS$HIST"]
    assert await _emitted_table("DB$1.APP$DATA.ORDERS$HIST") == ["DB$1", "APP$DATA", "ORDERS$HIST"]


# ── a persisted default schema holding a dollar sign ──────────────────────

def test_snowflake_uses_a_persisted_dollar_schema_unquoted() -> None:
    assert _use_schema("app$data", database="SHOP") == "USE SCHEMA app$data"


@pytest.mark.parametrize(("schema_name", "target"), [('"Sales"', '"Sales"'), ("Sales", "Sales"), ('"SALES"', "SALES")])
def test_snowflake_uses_a_quoted_mixed_case_schema_exactly(schema_name: str, target: str) -> None:
    assert _use_schema(schema_name, database="SHOP") == f"USE SCHEMA {target}"


@pytest.mark.parametrize(("schema_name", "operand"), [
    ("app$data", "app$data"), ("_x", '"_X"'), ('"_X"', '"_X"'), ('"Sales"', '"Sales"'), ("Sales", "Sales"),
    ('"SALES"', "SALES")])
def test_oracle_sets_a_persisted_schema_as_slayer_reads_it(schema_name: str, operand: str) -> None:
    ds = DatasourceConfig(name="ora", **{**FIELDS["oracle"], "schema_name": schema_name})
    statement = _session_statement(ds, prefix="ALTER SESSION SET CURRENT_SCHEMA")
    assert statement.split("=", 1)[1].strip() == operand


# ── importer column typing with a reflected ``$`` column ──────────────────

@pytest.mark.parametrize("dialect", ["oracle", "snowflake"])
def test_a_reflected_dollar_column_is_the_one_its_identifier_names(dialect: str) -> None:
    index = PhysicalIndex([], dialect=dialect, live=["a$b"])
    assert index.live_names(_plain("a$b")) == ["A$B"]
    assert index.live_names(_plain("A$B")) == ["A$B"]
    assert index.live_names(exp.to_identifier("a$b", quoted=True)) == []
    assert index.problem(_plain("a$b")) is None


@pytest.mark.parametrize("dialect", ["oracle", "snowflake"])
def test_folded_and_exact_dollar_columns_are_ambiguous(dialect: str) -> None:
    index = PhysicalIndex([], dialect=dialect, live=["a$b", _q("a$b")])
    problem = index.problem(_plain("a$b"))
    assert problem is not None
    assert "ambiguous" in problem
    assert index.problem(exp.to_identifier("a$b", quoted=True)) is None


def _live_source(dialect: SqlDialect, found: list[tuple[str, ResultColumnType]],
                 labels: list[exp.Identifier] | None = None) -> LiveSource:
    owner = LiveDatasource(offline_reason=None, data_source="ds", db_type=dialect.sqlglot_name,
                           dialect=dialect.sqlglot_name)
    return LiveSource(owner=owner, key=("t", None), relation=exp.to_table("t"), found=found, target=dialect,
                      source=dialect, labels=labels)


@pytest.mark.parametrize("dialect", [ORACLE, SNOWFLAKE], ids=["oracle", "snowflake"])
def test_a_reflected_dollar_column_types_its_field(dialect: SqlDialect) -> None:
    source = _live_source(dialect, [("a$b", ResultColumnType(type=DataType.INTEGER)),
                                    (_q("c$d"), ResultColumnType(type=DataType.STRING))])
    assert source.field(_plain("a$b")) == (DataType.INTEGER, None)
    assert source.field(_plain("A$B")) == (DataType.INTEGER, None)
    assert source.field(exp.to_identifier("c$d", quoted=True)) == (DataType.STRING, None)
    assert source.field(exp.to_identifier("C$D", quoted=True)) is None


def _reflecting(monkeypatch: pytest.MonkeyPatch, *columns: IntrospectedColumn) -> list[dict[str, Any]]:
    seen: list[dict[str, Any]] = []

    async def record(**kwargs: Any) -> list[IntrospectedColumn]:
        seen.append(kwargs)
        return list(columns)

    monkeypatch.setattr(column_types, "introspect_table_columns", record)
    return seen


@pytest.mark.parametrize("dialect", [ORACLE, SNOWFLAKE], ids=["oracle", "snowflake"])
@pytest.mark.parametrize(("column", "duplicated"), [
    (IntrospectedColumn(name="a$b", type=DataType.INTEGER), True),
    (IntrospectedColumn(name="a$b", type=DataType.INTEGER, quoted=True), False),
])
async def test_star_expansion_reads_a_reflected_dollar_column(monkeypatch: pytest.MonkeyPatch, dialect: SqlDialect,
                                                             column: IntrospectedColumn, duplicated: bool) -> None:
    _reflecting(monkeypatch, column)
    query = sqlglot.parse_one("SELECT *, a$b FROM sales.t", read=dialect.sqlglot_name)
    assert isinstance(query, exp.Select)
    labels = await _query_labels(client=cast(Any, None), query=query, dialect=dialect)
    assert len(labels) == 2
    source = _live_source(dialect, [], labels=labels)
    assert source.duplicated(_plain("a$b")) is duplicated


@pytest.mark.parametrize(("dialect", "sql_table", "denoted", "stored"), [
    ("oracle", "sales.orders$hist", "ORDERS$HIST", "sales.orders$hist"),
    ("snowflake", "sales.orders$hist", "ORDERS$HIST", "sales.orders$hist"),
    ("oracle", "sales._x", "_X", 'sales."_X"'),
    ("snowflake", "sales._x", "_X", "sales._x"),
])
def test_the_importer_reads_a_dollar_table_as_its_live_table(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                            dialect: str, sql_table: str, denoted: str,
                                                            stored: str) -> None:
    seen = _reflecting(monkeypatch, IntrospectedColumn(name="x", type=DataType.INTEGER))
    datasource = LiveDatasource(offline_reason=None, data_source="ds", db_type=dialect, dialect=dialect)
    with disposable_engine(f"sqlite:///{tmp_path / 'live.db'}") as engine:
        collect_over_engine(collect=lambda client: datasource.collect(
            client=client, convert=lambda: datasource.source(sql_table=sql_table)), engine=engine)
    (call,) = seen
    sql_dialect = dialect_for_ds_type(dialect)
    assert denoted_live(call["table_name"], dialect=sql_dialect) == denoted
    assert denoted_live(call["ref"].location.name, dialect=sql_dialect) == "SALES"
    assert call["ref"].qualify(call["table_name"], dialect=sql_dialect) == stored


# ── one rule for what a database reads unquoted ───────────────────────────

@pytest.mark.parametrize(("name", "emitted"), [
    ("$x", '"$x"'), ("#x", '"#x"'), ("élan", '"élan"'), ("1x", '"1x"'), ("a$b", "a$b"), ("_x", "_x"), ("ab", "ab"),
])
def test_snowflake_quotes_a_name_it_cannot_read_unquoted(name: str, emitted: str) -> None:
    assert exp.Identifier(this=name, quoted=False).sql(dialect="snowflake") == emitted


@pytest.mark.parametrize("name", ["$x", "#x", "élan"])
def test_postgres_emission_is_unchanged(name: str) -> None:
    assert exp.Identifier(this=name, quoted=False).sql(dialect="postgres") == name


@pytest.mark.parametrize(("dialect", "source", "sql_table"), [
    ("oracle", 'sales."_X"', 'sales."_X"'),
    ("oracle", 'sales."ORDERS$HIST"', 'sales."ORDERS$HIST"'),
    ("snowflake", 'sales."_X"', "sales._X"),
    ("postgres", 'sales."_X"', "sales._X"),
])
def test_a_stored_source_reads_back_as_its_sql_table(dialect: str, source: str, sql_table: str) -> None:
    dataset = SlayerDataset(name="t", source=source, data_source="ds",
                            fields=[DatasetField(name="id", expression="id", datatype=DataType.INTEGER)])
    assert dataset.source_table(get_dialect(dialect)) == sql_table


@pytest.mark.parametrize(("dialect", "parts", "sql_table"), [
    ("oracle", ["SALES", "_X"], 'SALES."_X"'),
    ("snowflake", ["SALES", "_X"], "SALES._X"),
])
def test_a_structured_source_reads_back_as_its_sql_table(dialect: str, parts: list[str], sql_table: str) -> None:
    assert ossie_source_table({"kind": "table", "identifier": parts}, dialect=get_dialect(dialect)) == sql_table
