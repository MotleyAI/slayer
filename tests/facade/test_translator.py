"""The wire's statement routing, and the SQL shapes BI tools send, run over both wires as SLayer SQL.

Specs: facade/statements, facade/projection.
"""

from __future__ import annotations

import datetime as dt
import logging
import time
from typing import Any

import pytest
import sqlglot.expressions as exp
from pydantic import BaseModel

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, SlayerDataset
from slayer.facade.catalog import FacadeCatalog, build_catalog
from slayer.facade.rows import FacadeColumn, RowBatch
from slayer.facade.translator import (
    InfoSchemaResult,
    NoOpResult,
    ProbeMatcherOutcome,
    ProbeResult,
    READ_ONLY_MESSAGE,
    ResetSettingOp,
    SetSettingOp,
    TranslationError,
    _classify_transaction_open,
    bound,
    parse_routed,
    translate,
)
from slayer.facade.statements import object_identifier_arrays_as_uint
from tests._dev2172_fixtures import Servers
from tests._wire_fixtures import flight_run, pg_run
from tests.facade._wire import JAFFLE, ORDERS, jaffle_fixture, pg_sqlstate

servers = jaffle_fixture()


@pytest.fixture(params=[None, "postgres"])
def dialect(request):
    """Both the dialect-less (Flight) and Postgres parse modes — routing must match."""
    return request.param


def _catalog() -> FacadeCatalog:
    orders = SlayerDataset(
        name="orders", data_source="jaffle", source="orders",
        fields=[DatasetField(name="id", datatype=DataType.INTEGER),
                DatasetField(name="status", datatype=DataType.STRING)], primary_key=['id'],
    )
    return build_catalog(datasets_by_datasource={"jaffle": [orders]})


# --- result-type dispatch ----------------------------------------------------


def test_probe_query_returns_probe_result(dialect) -> None:
    result = translate(sql="SELECT 1", catalog=_catalog(), dialect=dialect)
    assert isinstance(result, ProbeResult)
    assert result.batch.rows == [{"1": 1}]


def test_info_schema_returns_info_schema_result(dialect) -> None:
    result = translate(
        sql="SELECT * FROM INFORMATION_SCHEMA.TABLES", catalog=_catalog(),
        dialect=dialect,
    )
    assert isinstance(result, InfoSchemaResult)
    assert len(result.batch.rows) > 0


@pytest.mark.parametrize(
    ("sql", "expected_tag"),
    [
        ("BEGIN", "BEGIN"),
        ("START TRANSACTION", "START TRANSACTION"),
        # Forms sqlglot can't parse; the facade recognises them pre-parse.
        ("BEGIN READ ONLY", "BEGIN"),
        ("BEGIN TRANSACTION READ ONLY", "BEGIN"),
        ("START TRANSACTION READ ONLY", "START TRANSACTION"),
        ("START TRANSACTION ISOLATION LEVEL SERIALIZABLE", "START TRANSACTION"),
        ("COMMIT", "COMMIT"),
        ("ROLLBACK", "ROLLBACK"),
        ("SET timezone = 'UTC'", "SET"),
        # pgjdbc setTransactionIsolation() — parses only as a Command fallback.
        (
            "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ UNCOMMITTED",
            "SET",
        ),
    ],
)
def test_no_op_statements_carry_command_tag(sql: str, expected_tag: str, dialect) -> None:
    result = translate(sql=sql, catalog=_catalog(), dialect=dialect)
    assert isinstance(result, NoOpResult)
    assert result.command_tag == expected_tag


def test_show_statement_is_noop_with_tag(dialect) -> None:
    result = translate(sql="SHOW search_path", catalog=_catalog(), dialect=dialect)
    assert isinstance(result, NoOpResult)
    assert result.command_tag == "SHOW"


def test_transaction_open_shim_does_not_over_match() -> None:
    assert _classify_transaction_open("BEGINNER") is None
    assert _classify_transaction_open("SELECT * FROM begin_events") is None
    assert _classify_transaction_open("COMMIT") is None
    # A ``BEGIN`` followed by a second statement is NOT a transaction-open.
    assert _classify_transaction_open("BEGIN; SELECT 1") is None
    assert _classify_transaction_open("START TRANSACTION READ ONLY; SELECT 1") is None


def test_transaction_open_regex_is_linear_on_pathological_input() -> None:
    """ReDoS guard: the tx-open regex must match linearly, not O(n²)."""
    evil = "BEGIN" + " " * 200_000 + ";" + "x" * 5
    start = time.perf_counter()
    result = _classify_transaction_open(evil)
    elapsed = time.perf_counter() - start
    assert result is None  # not a valid single tx-open (junk after ;)
    assert elapsed < 1.0, f"tx-open regex too slow ({elapsed:.2f}s) — ReDoS regression"


def test_command_fallback_warning_suppressed_during_translate(dialect, caplog) -> None:
    # The generic-Command parse is expected for facade traffic; don't leak a warning.
    with caplog.at_level(logging.WARNING, logger="sqlglot"):
        result = translate(
            sql="SHOW TRANSACTION ISOLATION LEVEL", catalog=_catalog(), dialect=dialect
        )
    assert isinstance(result, NoOpResult)
    assert not [r for r in caplog.records if "Falling back" in r.getMessage()]


@pytest.mark.parametrize(
    "sql",
    [
        "INSERT INTO orders VALUES (1)",
        "UPDATE orders SET id = 2",
        "DELETE FROM orders",
        "CREATE TABLE x (a INT)",
        "DROP TABLE orders",
        "ALTER TABLE orders ADD COLUMN foo INT",
    ],
)
def test_dml_ddl_rejected_read_only(sql: str, dialect) -> None:
    catalog = _catalog()
    with pytest.raises(TranslationError) as exc_info:
        translate(sql=sql, catalog=catalog, dialect=dialect)
    assert READ_ONLY_MESSAGE in str(exc_info.value)



def test_a_catalog_executor_is_built_only_for_a_catalog_query() -> None:
    built = {"n": 0}

    class _Executor:
        def execute(self, *, parsed, sql):
            return RowBatch(columns=[FacadeColumn(name="x", type=DataType.INTEGER)], rows=[{"x": 1}])

    def factory():
        built["n"] += 1
        return _Executor()

    translate("SELECT 1", _catalog(), dialect="postgres", catalog_sql_executor=factory)
    assert built["n"] == 0
    translate("SELECT * FROM pg_catalog.pg_namespace", _catalog(), dialect="postgres", catalog_sql_executor=factory)
    assert built["n"] == 1


# --- SET / RESET capture on NoOpResult, set_config mutation tunneling ---


@pytest.mark.parametrize(
    ("sql", "expected_name", "expected_value"),
    [
        ("SET application_name = 'foo'", "application_name", "foo"),
        ("SET application_name TO 'foo'", "application_name", "foo"),
        # Unquoted RHS parses as a Var, not a Literal; must round-trip.
        ("SET client_encoding TO UTF8", "client_encoding", "UTF8"),
        ("SET SESSION application_name = 'foo'", "application_name", "foo"),
        # LOCAL is captured but treated as session-scope (per spec).
        ("SET LOCAL application_name = 'foo'", "application_name", "foo"),
        ("SET Application_Name = 'foo'", "application_name", "foo"),
        # DEFAULT is captured as the literal string "DEFAULT".
        ("SET application_name = DEFAULT", "application_name", "DEFAULT"),
        ("SET application_name = ''", "application_name", ""),
    ],
)
def test_classify_set_populates_set_setting(
    sql: str, expected_name: str, expected_value: str, dialect,
) -> None:
    result = translate(sql=sql, catalog=_catalog(), dialect=dialect)
    assert isinstance(result, NoOpResult)
    assert result.command_tag == "SET"
    assert result.set_setting == SetSettingOp(name=expected_name, value=expected_value)
    assert result.reset_setting is None


def test_classify_multi_item_set_does_not_capture(dialect) -> None:
    """Multi-item `SET a = 1, b = 2` is not a recognized shape (set_setting=None)."""
    result = translate(
        sql="SET application_name = 'x', search_path = 'y'",
        catalog=_catalog(), dialect=dialect,
    )
    assert isinstance(result, NoOpResult)
    assert result.command_tag == "SET"
    # Too uncertain which mutation to apply — silently no-op'd.
    assert result.set_setting is None
    assert result.reset_setting is None


def test_classify_command_form_set_does_not_capture(dialect) -> None:
    """Command-form SET (`SET TIME ZONE`, `SET SESSION CHARACTERISTICS`) captures nothing."""
    for sql in [
        "SET TIME ZONE 'UTC'",
        "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ UNCOMMITTED",
    ]:
        result = translate(sql=sql, catalog=_catalog(), dialect=dialect)
        assert isinstance(result, NoOpResult)
        assert result.command_tag == "SET"
        assert result.set_setting is None
        assert result.reset_setting is None


@pytest.mark.parametrize(
    ("sql", "expected_name", "expected_value"),
    [
        # Comma-separated values fall back to exp.Command but keep a clean shape.
        ("SET search_path = public, extensions", "search_path", "public, extensions"),
        ("SET search_path TO public, extensions", "search_path", "public, extensions"),
        ("SET search_path TO 'public', 'extensions'", "search_path", "'public', 'extensions'"),
        ("SET Search_Path = public, extensions", "search_path", "public, extensions"),
    ],
)
def test_classify_command_form_set_with_comma_values_captures(
    sql: str, expected_name: str, expected_value: str,
) -> None:
    """`SET search_path = a, b` (Command-form comma-list) still captures (name, value)."""
    # Postgres dialect: the dialect-less parser yields a different shape here.
    result = translate(sql=sql, catalog=_catalog(), dialect="postgres")
    assert isinstance(result, NoOpResult)
    assert result.command_tag == "SET"
    assert result.set_setting == SetSettingOp(name=expected_name, value=expected_value)
    assert result.reset_setting is None


@pytest.mark.parametrize(
    ("sql", "expected_name", "expected_value"),
    [
        # Dotted GUC names (myapp.user_id) are reconstructed so SHOW round-trips.
        ("SET myapp.user_id = '42'", "myapp.user_id", "42"),
        ("SET myapp.User_Id = '42'", "myapp.user_id", "42"),  # lowercased
        # 3-part dotted name walks Column.parts.
        ("SET my.app.user_id = '42'", "my.app.user_id", "42"),
    ],
)
def test_classify_set_dotted_custom_name_captures(
    sql: str, expected_name: str, expected_value: str, dialect,
) -> None:
    """`SET myapp.user_id = '42'` preserves the dotted form so SHOW round-trips."""
    result = translate(sql=sql, catalog=_catalog(), dialect=dialect)
    assert isinstance(result, NoOpResult)
    assert result.set_setting == SetSettingOp(
        name=expected_name, value=expected_value,
    )


def test_classify_set_cast_wrapped_rhs_captures(dialect) -> None:
    """`SET name = 'foo'::text` — peer through one exp.Cast level on the rhs."""
    result = translate(
        sql="SET application_name = 'foo'::text",
        catalog=_catalog(), dialect=dialect,
    )
    assert isinstance(result, NoOpResult)
    assert result.set_setting == SetSettingOp(
        name="application_name", value="foo",
    )


@pytest.mark.parametrize(
    ("sql", "expected_name", "expected_value"),
    [
        ("SET extra_float_digits = -1", "extra_float_digits", "-1"),
        ("SET seq_page_cost = -0.5", "seq_page_cost", "-0.5"),
        ("SET x = +5", "x", "5"),
    ],
)
def test_classify_set_signed_numeric_value_captures(
    sql: str, expected_name: str, expected_value: str, dialect,
) -> None:
    """Signed numeric SET values (`-1`, `-0.5`) parse as `exp.Neg(Literal)`."""
    result = translate(sql=sql, catalog=_catalog(), dialect=dialect)
    assert isinstance(result, NoOpResult)
    assert result.set_setting == SetSettingOp(
        name=expected_name, value=expected_value,
    )


def test_classify_command_form_set_dotted_name_captures() -> None:
    """Command-form SET with a dotted name + comma-list value still captures."""
    result = translate(
        sql="SET myapp.user_id = public, extensions",
        catalog=_catalog(), dialect="postgres",
    )
    assert isinstance(result, NoOpResult)
    assert result.set_setting == SetSettingOp(
        name="myapp.user_id", value="public, extensions",
    )


def test_classify_command_form_set_preserves_quoted_internal_whitespace() -> None:
    """Internal whitespace inside a quoted SET value must survive normalisation."""
    result = translate(
        sql='SET search_path = "foo   bar", public',
        catalog=_catalog(), dialect="postgres",
    )
    assert isinstance(result, NoOpResult)
    assert result.set_setting is not None
    assert result.set_setting.name == "search_path"
    assert "foo   bar" in result.set_setting.value


def test_classify_command_form_set_with_tab_whitespace_captures() -> None:
    """Tab-separated `SET search_path\\tTO\\tpublic` must still capture."""
    result = translate(
        sql="SET search_path\tTO\tpublic, extensions",
        catalog=_catalog(), dialect="postgres",
    )
    assert isinstance(result, NoOpResult)
    assert result.set_setting == SetSettingOp(
        name="search_path", value="public, extensions",
    )


def test_classify_command_form_set_to_keyword_captures(dialect) -> None:
    """`SET <name> TO <values>` (TO instead of =) — same Command-form extraction."""
    result = translate(
        sql="SET search_path TO public, extensions",
        catalog=_catalog(), dialect="postgres",
    )
    assert isinstance(result, NoOpResult)
    assert result.set_setting == SetSettingOp(
        name="search_path", value="public, extensions",
    )


@pytest.mark.parametrize(
    ("sql", "expected_name", "expected_reset_all"),
    [
        ("RESET application_name", "application_name", False),
        ("RESET Application_Name", "application_name", False),  # lowercased
        ("RESET ALL", None, True),
        ("RESET all", None, True),  # case-insensitive ALL keyword
    ],
)
def test_classify_reset_populates_reset_setting(
    sql: str, expected_name, expected_reset_all: bool,
) -> None:
    """RESET only parses to exp.Command under the postgres dialect."""
    result = translate(sql=sql, catalog=_catalog(), dialect="postgres")
    assert isinstance(result, NoOpResult)
    assert result.command_tag == "RESET"
    assert result.set_setting is None
    assert result.reset_setting == ResetSettingOp(
        name=expected_name, reset_all=expected_reset_all,
    )


def test_classify_bare_reset_has_no_setting_capture() -> None:
    """`RESET` with no argument acknowledges silently with no setting capture."""
    result = translate(sql="RESET", catalog=_catalog(), dialect="postgres")
    assert isinstance(result, NoOpResult)
    assert result.command_tag == "RESET"
    assert result.set_setting is None
    assert result.reset_setting is None


def test_classify_begin_commit_rollback_have_no_setting_capture(dialect) -> None:
    """Transaction control commands populate command_tag but not set/reset fields."""
    for sql, tag in [
        ("BEGIN", "BEGIN"),
        ("COMMIT", "COMMIT"),
        ("ROLLBACK", "ROLLBACK"),
    ]:
        result = translate(sql=sql, catalog=_catalog(), dialect=dialect)
        assert isinstance(result, NoOpResult)
        assert result.command_tag == tag
        assert result.set_setting is None
        assert result.reset_setting is None


def _row_batch(name: str, value: str) -> RowBatch:
    return RowBatch(
        columns=[FacadeColumn(name=name, type=DataType.STRING)],
        rows=[{name: value}],
    )


def test_probe_matcher_can_return_outcome_with_settings_mutation(dialect) -> None:
    """A ``ProbeMatcherOutcome`` tunnels its mutation to ``ProbeResult.settings_mutation``."""
    captured = {"name": "application_name", "value": "foo"}

    def matcher(parsed) -> ProbeMatcherOutcome | None:
        return ProbeMatcherOutcome(
            batch=_row_batch("set_config", captured["value"]),
            settings_mutation=SetSettingOp(
                name=captured["name"], value=captured["value"],
            ),
        )

    result = translate(
        sql="SELECT set_config('application_name', 'foo', false)",
        catalog=_catalog(), dialect=dialect, probe_matcher=matcher,
    )
    assert isinstance(result, ProbeResult)
    assert result.batch.rows == [{"set_config": "foo"}]
    assert result.settings_mutation == SetSettingOp(
        name="application_name", value="foo",
    )


def test_probe_matcher_returning_bare_row_batch_still_works(dialect) -> None:
    """A matcher returning a bare ``RowBatch`` (Flight default) yields no mutation."""
    def matcher(parsed) -> RowBatch | None:
        return _row_batch("ok", "1")

    result = translate(
        sql="SELECT 1", catalog=_catalog(), dialect=dialect, probe_matcher=matcher,
    )
    assert isinstance(result, ProbeResult)
    assert result.batch.rows == [{"ok": "1"}]
    assert result.settings_mutation is None


def test_probe_result_settings_mutation_defaults_none(dialect) -> None:
    """The default probe matcher (Flight) attaches no mutation."""
    result = translate(sql="SELECT 1", catalog=_catalog(), dialect=dialect)
    assert isinstance(result, ProbeResult)
    assert result.settings_mutation is None


def test_set_setting_op_is_pydantic_model() -> None:
    """SetSettingOp must be a Pydantic BaseModel (equal by value)."""
    assert issubclass(SetSettingOp, BaseModel)
    assert SetSettingOp(name="x", value="y") == SetSettingOp(name="x", value="y")
    assert SetSettingOp(name="x", value="y") != SetSettingOp(name="x", value="z")


def test_reset_setting_op_is_pydantic_model() -> None:
    assert issubclass(ResetSettingOp, BaseModel)
    assert ResetSettingOp(reset_all=True) == ResetSettingOp(reset_all=True)
    assert (
        ResetSettingOp(name="x", reset_all=False)
        != ResetSettingOp(reset_all=True)
    )

# --- data statements over the wires ------------------------------------------

WIRES = ("pg", "flight")


def _run(servers: Servers, wire: str, sql: str) -> tuple[list[str], list[tuple[Any, ...]]]:
    if wire == "pg":
        result = pg_run(servers.pg_port, sql, dbname=JAFFLE)
        return result.columns, result.rows
    table = flight_run(servers.flight_port, sql)
    return table.column_names, [tuple(row[name] for name in table.column_names) for row in table.to_pylist()]


def _approx(rows: list[tuple[Any, ...]]) -> list[tuple[Any, ...]]:
    return [tuple(pytest.approx(v) if isinstance(v, float) else v for v in row) for row in rows]


def _month(month: int) -> dt.datetime:
    return dt.datetime(2024, month, 1)


def _day(month: int, day: int, year: int = 2024) -> dt.date:
    return dt.date(year, month, day)


BY_STATUS = [("open", 30.0), ("paid", 80.0), ("void", 40.0)]
ORDER_FIELDS = ["id", "customer_id", "store_id", "revenue", "status", "ordered_at", "delivered_at", "is_paid"]

#: statement, result column names, rows
RESOLUTION = [
    pytest.param("SELECT SUM(revenue) AS s FROM jaffle.orders", ["s"], [(150.0,)], id="model schema"),
    pytest.param('SELECT SUM(revenue) AS s FROM "public"."orders"', ["s"], [(150.0,)], id="earlier schema name"),
    pytest.param("SELECT SUM(revenue) AS s FROM orders", ["s"], [(150.0,)], id="bare name"),
    pytest.param('SELECT status, COUNT(*) FROM "public"."orders" WHERE "public"."orders"."status" = \'paid\' '
                 "GROUP BY status", ["status", "COUNT(*)"], [("paid", 3)], id="three-part column"),
]

PROJECTIONS = [
    pytest.param("SELECT status, SUM(revenue) FROM orders GROUP BY status ORDER BY status",
                 ["status", "SUM(revenue)"], BY_STATUS, id="aggregate and field"),
    pytest.param("SELECT COUNT(*) FROM orders", ["COUNT(*)"], [(5,)], id="count star"),
    pytest.param("SELECT aov, status FROM orders ORDER BY status", ["aov", "status"],
                 [(30.0, "open"), (80.0 / 3, "paid"), (40.0, "void")], id="saved metric"),
    pytest.param("SELECT SUM(revenue), customers.region FROM orders GROUP BY customers.region ORDER BY 2",
                 ["SUM(revenue)", "region"], [(80.0, "north"), (70.0, "south")], id="relationship path"),
    pytest.param("SELECT SUM(revenue) AS rs FROM orders", ["rs"], [(150.0,)], id="alias"),
    pytest.param("SELECT COUNT(status), COUNT(DISTINCT status), AVG(revenue), MIN(revenue), MAX(revenue) FROM orders",
                 ["COUNT(status)", "COUNT(DISTINCT status)", "AVG(revenue)", "MIN(revenue)", "MAX(revenue)"],
                 [(5, 3, 30.0, 10.0, 50.0)], id="every plain aggregate"),
    pytest.param("SELECT AGG(COUNT(customers.region)) AS n FROM orders", ["n"], [(3,)], id="aggregate over a path"),
    pytest.param("SELECT SUM(revenue + revenue) AS s FROM orders", ["s"], [(300.0,)], id="aggregate of an expression"),
    pytest.param("SELECT COUNT(CASE WHEN status = 'paid' THEN 1 END) AS n FROM orders", ["n"], [(3,)],
                 id="count of an expression"),
    pytest.param("SELECT status, SUM(aov) AS s FROM orders GROUP BY status ORDER BY status", ["status", "s"],
                 [("open", 30.0), ("paid", 80.0 / 3), ("void", 40.0)], id="aggregate over a saved metric"),
    pytest.param("SELECT id FROM orders ORDER BY id LIMIT 2 OFFSET 1", ["id"], [(2,), (3,)], id="limit and offset"),
]

PREDICATES = [
    pytest.param("SELECT status, SUM(revenue) AS s FROM orders GROUP BY status HAVING SUM(revenue) > 35 "
                 "ORDER BY status", [("paid", 80.0), ("void", 40.0)], id="having"),
    pytest.param("SELECT status, SUM(revenue) AS s FROM orders GROUP BY status HAVING 35 < SUM(revenue) "
                 "ORDER BY status", [("paid", 80.0), ("void", 40.0)], id="having, literal first"),
    pytest.param('SELECT status, COUNT(*) AS "count" FROM orders WHERE "count" > 1 GROUP BY status', [("paid", 3)],
                 id="where on an aggregate alias"),
    pytest.param('SELECT status, COUNT(*) AS "count" FROM orders WHERE 1 < "count" GROUP BY status', [("paid", 3)],
                 id="where on an aggregate alias, literal first"),
    pytest.param('SELECT status, COUNT(DISTINCT customer_id) AS "uniq" FROM orders WHERE "uniq" > 1 GROUP BY status',
                 [("paid", 2)], id="where on a distinct-count alias"),
    pytest.param('SELECT status, SUM(revenue) AS "rev" FROM orders GROUP BY status HAVING "rev" > 35 ORDER BY status',
                 [("paid", 80.0), ("void", 40.0)], id="having on an aggregate alias"),
    pytest.param('SELECT status, COUNT(*) AS "count", SUM(revenue) AS "rev" FROM orders WHERE "count" < "rev" '
                 "GROUP BY status ORDER BY status", [("open", 1, 30.0), ("paid", 3, 80.0), ("void", 1, 40.0)],
                 id="two aggregate aliases compared"),
    pytest.param('SELECT status AS "count" FROM orders WHERE "count" = \'open\'', [("open",)],
                 id="where on a field alias"),
    pytest.param('SELECT status, COUNT(*) AS n FROM orders WHERE "status" = \'paid\' GROUP BY status', [("paid", 3)],
                 id="a quoted name is a column, not text"),
    pytest.param("SELECT status FROM orders WHERE aov > 35 ORDER BY status", [("void",)],
                 id="a saved metric in where groups"),
    pytest.param("SELECT status FROM orders WHERE aov BETWEEN 28 AND 35", [("open",)], id="a saved metric in between"),
    pytest.param("SELECT status FROM orders GROUP BY status HAVING aov > 35", [("void",)],
                 id="a saved metric in having"),
    pytest.param("SELECT status, SUM(revenue) AS s FROM orders WHERE status::text = 'paid' GROUP BY status",
                 [("paid", 80.0)], id="double-colon cast"),
    pytest.param("SELECT status, SUM(revenue) AS s FROM orders WHERE status ILIKE 'PA%' GROUP BY status",
                 [("paid", 80.0)], id="ilike"),
    pytest.param("SELECT status, SUM(revenue) AS s FROM orders WHERE status != 'void' GROUP BY status ORDER BY status",
                 [("open", 30.0), ("paid", 80.0)], id="not equal"),
]

ORDERING = [
    pytest.param("SELECT status, SUM(revenue) AS s FROM orders GROUP BY status ORDER BY SUM(revenue) DESC",
                 [("paid", 80.0), ("void", 40.0), ("open", 30.0)], id="by the aggregate"),
    pytest.param('SELECT status, COUNT(*) AS "count" FROM orders GROUP BY status ORDER BY "count" DESC, status',
                 [("paid", 3), ("open", 1), ("void", 1)], id="by the aggregate alias"),
    pytest.param("SELECT status, SUM(revenue) AS s FROM orders GROUP BY 1 ORDER BY 1", BY_STATUS, id="by ordinal"),
    pytest.param("SELECT status, SUM(revenue) AS s FROM orders GROUP BY status, customers.region ORDER BY status",
                 BY_STATUS, id="a group key outside the select list"),
]

WEEK = ('CAST((CAST(date_trunc(\'week\', ("orders"."ordered_at" + INTERVAL \'1 day\')) AS DATE) '
        "+ INTERVAL '-1 day') AS DATE)")
MONTH = 'CAST(date_trunc(\'month\', "orders"."ordered_at") AS DATE)'

TIME = [
    pytest.param("SELECT month(ordered_at) AS m, SUM(revenue) AS s FROM orders GROUP BY 1 ORDER BY 1",
                 [(1, 30.0), (2, 70.0), (3, 50.0)], id="month extraction"),
    pytest.param("SELECT date_trunc('month', ordered_at) AS m, SUM(revenue) AS s FROM orders GROUP BY 1 ORDER BY 1",
                 [(_month(1), 30.0), (_month(2), 70.0), (_month(3), 50.0)], id="month bucket"),
    pytest.param("SELECT CAST(date_trunc('month', ordered_at) AS DATE) AS m, SUM(revenue) AS s FROM orders "
                 "GROUP BY 1 ORDER BY 1", [(_day(1, 1), 30.0), (_day(2, 1), 70.0), (_day(3, 1), 50.0)],
                 id="month bucket cast to a date"),
    pytest.param(f'SELECT {MONTH} AS "ordered_at", "orders"."status", COUNT(*) AS "count" FROM "orders" '
                 f'GROUP BY {MONTH}, "orders"."status" ORDER BY {MONTH} ASC, "orders"."status" ASC',
                 [(_day(1, 1), "paid", 2), (_day(2, 1), "open", 1), (_day(2, 1), "void", 1), (_day(3, 1), "paid", 1)],
                 id="Metabase month bucket, grouped and ordered by its expression"),
    pytest.param(f'SELECT {WEEK} AS "ordered_at", COUNT(*) AS "count" FROM "orders" GROUP BY {WEEK} ORDER BY 1',
                 [(_day(12, 31, 2023), 1), (_day(1, 14), 1), (_day(1, 28), 1), (_day(2, 11), 1), (_day(3, 10), 1)],
                 id="Metabase Sunday week"),
    pytest.param("SELECT date_trunc('month', (\"orders\".\"ordered_at\" + INTERVAL '1 day')) AS m, COUNT(*) AS n "
                 'FROM "orders" GROUP BY 1 ORDER BY 1', [(_month(1), 2), (_month(2), 2), (_month(3), 1)],
                 id="a shifted bucket is computed as written"),
]

CASTS = [
    pytest.param("SELECT CAST(delivered_at AS TIMESTAMP) AS ts FROM orders ORDER BY id LIMIT 1",
                 [(dt.datetime(2024, 1, 7),)], id="date to timestamp"),
    pytest.param("SELECT delivered_at::TIMESTAMP AS ts FROM orders ORDER BY ts LIMIT 1", [(dt.datetime(2024, 1, 7),)],
                 id="double-colon, ordered by its alias"),
    pytest.param("SELECT CAST(customers.region AS TEXT) AS r FROM orders ORDER BY id LIMIT 1", [("north",)],
                 id="a path"),
    pytest.param("SELECT CAST(id AS TEXT) AS x, CAST(delivered_at AS TEXT) AS d, CAST(status AS VARCHAR(255)) AS s "
                 "FROM orders ORDER BY id LIMIT 1", [("1", "2024-01-07", "paid")], id="to text"),
    pytest.param("SELECT CAST(id AS DOUBLE) AS f, CAST(revenue AS INTEGER) AS i, CAST(ordered_at AS DATE) AS d, "
                 "CAST(id AS BIGINT) AS b FROM orders ORDER BY id LIMIT 1", [(1.0, 10, _day(1, 5), 1)],
                 id="between numbers and to a date"),
    pytest.param("SELECT CAST(SUM(revenue) AS INTEGER) AS s FROM orders", [(150,)], id="of an aggregate"),
    pytest.param("SELECT CAST(id AS TEXT) AS x FROM orders ORDER BY CAST(id AS TEXT) LIMIT 2", [("1",), ("2",)],
                 id="ordered by its expression"),
    pytest.param("SELECT CAST(ordered_at AS DATE) AS d, COUNT(*) AS n FROM orders GROUP BY CAST(ordered_at AS DATE) "
                 "ORDER BY 1 LIMIT 2", [(_day(1, 5), 1), (_day(1, 20), 1)], id="grouped by its expression"),
    pytest.param("SELECT CAST(ordered_at AS DATE) AS d, COUNT(*) AS n FROM orders GROUP BY d ORDER BY d LIMIT 2",
                 [(_day(1, 5), 1), (_day(1, 20), 1)], id="grouped by its alias"),
    pytest.param("SELECT id, CAST(id AS TEXT) AS x FROM orders ORDER BY id LIMIT 2", [(1, "1"), (2, "2")],
                 id="beside its column"),
    pytest.param("SELECT CAST(id AS TEXT) AS x, status FROM orders ORDER BY id LIMIT 2", [("1", "paid"), ("2", "paid")],
                 id="ordered by a column outside the select list"),
    pytest.param("SELECT CAST(SUBSTRING(status, 1, 1) AS TEXT) AS c FROM orders ORDER BY id LIMIT 1", [("p",)],
                 id="of a function call"),
]


def _stores(columns: str = '"public"."stores"."id" AS "id", "public"."stores"."name" AS "name", '
                           '"public"."stores"."tax_rate" AS "tax_rate"', *, alias: str = "Stores",
            kind: str = "LEFT", on: str | None = None) -> str:
    """Metabase's join of ``orders`` to a subquery over ``stores``."""
    on = on or f'"public"."orders"."store_id" = "{alias}"."id"'
    return f'FROM "public"."orders" {kind} JOIN (SELECT {columns} FROM "public"."stores") AS "{alias}" ON {on}'


REVERSED = '"Stores"."id" = "orders"."store_id"'
RENAMED = '"public"."stores"."id" AS "id", "public"."stores"."tax_rate" AS "rate"'
COMPOSITE = '"public"."orders"."store_id" = "Stores"."id" AND "public"."orders"."id" = "Stores"."id"'
GREATER = '"public"."orders"."store_id" > "Stores"."id"'
UNKNOWN_ON = '"public"."orders"."nope" = "Stores"."id"'
BY_ID = 'ORDER BY "public"."orders"."id"'
STORE_NAMES = [("Acme",), ("Acme",), ("Bolt",), (None,), ("Bolt",)]

JOINS = [
    pytest.param(f'SELECT "Stores"."name" AS "Stores__name" {_stores()} {BY_ID} LIMIT 5', STORE_NAMES,
                 id="Metabase left join"),
    pytest.param(f'SELECT "Stores"."name" AS n {_stores(on=REVERSED)} {BY_ID}', STORE_NAMES,
                 id="ON written the other way round, parent unqualified"),
    pytest.param(f'SELECT "S"."name" AS "S__name" {_stores(alias="S")} {BY_ID} LIMIT 2 OFFSET 3',
                 [(None,), ("Bolt",)], id="any alias, limit and offset"),
    pytest.param(f'SELECT "public"."orders"."status", COUNT(*) AS "count" {_stores()} '
                 'WHERE "Stores"."name" = \'Acme\' GROUP BY "public"."orders"."status"', [("paid", 2)],
                 id="filter on a joined column"),
    pytest.param(f'SELECT "Stores"."name" AS "Stores__name", COUNT(*) AS "count" {_stores()} '
                 'GROUP BY "Stores"."name" ORDER BY "Stores"."name" ASC', [("Acme", 2), ("Bolt", 2), (None, 1)],
                 id="grouped and ordered by a joined column"),
    pytest.param(f'SELECT AVG("Stores"."tax_rate") AS "avg" {_stores()}', [(0.15,)],
                 id="aggregate over a joined column"),
    pytest.param(f'SELECT "public"."orders"."status", AVG("Stores"."tax_rate") AS "avg" {_stores()} '
                 'GROUP BY "public"."orders"."status" HAVING AVG("Stores"."tax_rate") > 0.15 ORDER BY 1',
                 [("open", 0.2)], id="having on an aggregate over a joined column"),
    pytest.param(f'SELECT "Stores"."rate" {_stores(RENAMED)} {BY_ID} LIMIT 1', [(0.1,)],
                 id="a column the subquery renames"),
    pytest.param('SELECT "Stores"."name" FROM "public"."orders" '
                 'LEFT JOIN (SELECT * FROM "public"."stores" WHERE "tax_rate" > 0.15) AS "Stores" '
                 f'ON "public"."orders"."store_id" = "Stores"."id" {BY_ID}',
                 [(None,), (None,), ("Bolt",), (None,), ("Bolt",)], id="a filtered subquery"),
    pytest.param('SELECT "Stores"."name", "Customers"."region" FROM "public"."orders" '
                 'LEFT JOIN (SELECT * FROM "public"."stores") AS "Stores" ON "public"."orders"."store_id" = "Stores"."id" '
                 'LEFT JOIN (SELECT * FROM "public"."customers") AS "Customers" '
                 f'ON "public"."orders"."customer_id" = "Customers"."id" {BY_ID}',
                 [("Acme", "north"), ("Acme", "north"), ("Bolt", "south"), (None, "south"), ("Bolt", "north")],
                 id="two joins"),
    pytest.param(f'SELECT "Stores"."name" {_stores("*", kind="INNER")} {BY_ID}',
                 [("Acme",), ("Acme",), ("Bolt",), ("Bolt",)], id="inner join"),
    pytest.param(f'SELECT "Stores"."name" {_stores("*", kind="RIGHT")} {BY_ID}',
                 [("Acme",), ("Acme",), ("Bolt",), ("Bolt",)], id="right join"),
    pytest.param(f'SELECT "public"."orders"."id", "Stores"."name" {_stores("*", kind="FULL")} ORDER BY 1',
                 [(1, "Acme"), (2, "Acme"), (3, "Bolt"), (4, None), (5, "Bolt")], id="full join"),
    pytest.param('SELECT COUNT(*) AS n FROM "public"."orders" CROSS JOIN (SELECT * FROM "public"."stores") AS "Stores"',
                 [(10,)], id="cross join"),
    pytest.param('SELECT "Stores"."name" FROM "public"."orders" LEFT JOIN "public"."stores" AS "Stores" '
                 f'ON "public"."orders"."store_id" = "Stores"."id" {BY_ID} LIMIT 1', [("Acme",)],
                 id="a table on the right"),
    pytest.param(f'SELECT "Stores"."name" {_stores("*", on=COMPOSITE)} {BY_ID}',
                 [("Acme",), (None,), (None,), (None,), (None,)], id="a composite ON"),
    pytest.param(f'SELECT "Stores"."name" {_stores("*", on=GREATER)} {BY_ID}',
                 [(None,), (None,), ("Acme",), (None,), ("Acme",)], id="a non-equality ON"),
]


@pytest.mark.parametrize("wire", WIRES)
@pytest.mark.parametrize(("sql", "columns", "rows"), [*RESOLUTION, *PROJECTIONS])
def test_a_statement_returns_its_named_columns(servers: Servers, wire: str, sql: str, columns: list[str],
                                               rows: list[tuple[Any, ...]]) -> None:
    got_columns, got_rows = _run(servers, wire, sql)
    assert got_columns == columns
    assert got_rows == _approx(rows)


@pytest.mark.parametrize("wire", WIRES)
@pytest.mark.parametrize(("sql", "rows"), [*PREDICATES, *ORDERING, *TIME, *CASTS, *JOINS])
def test_a_statement_returns_its_rows(servers: Servers, wire: str, sql: str, rows: list[tuple[Any, ...]]) -> None:
    assert _run(servers, wire, sql)[1] == _approx(rows)


@pytest.mark.parametrize("wire", WIRES)
def test_a_star_lists_the_relation_s_own_fields(servers: Servers, wire: str) -> None:
    columns, rows = _run(servers, wire, "SELECT * FROM orders ORDER BY id")
    assert columns == [*ORDER_FIELDS, "aov"]
    assert [row[0] for row in rows] == [order[0] for order in ORDERS]
    columns, rows = _run(servers, wire, "SELECT * FROM customers")
    assert columns == ["id", "region", "name", "email"]
    assert len(rows) == 3


@pytest.mark.parametrize("wire", WIRES)
def test_a_leading_comment_is_skipped(servers: Servers, wire: str) -> None:
    sql = ('-- Metabase:: userID: 1 queryType: MBQL queryHash: a54de39466cbf3e8\n'
           'SELECT COUNT(*) AS "count" FROM "public"."orders"')
    assert _run(servers, wire, sql) == (["count"], [(5,)])


#: statement → SQLSTATE
REFUSALS = [
    pytest.param("SELECT FROM WHERE", "42601", id="not a statement"),
    pytest.param("SELECT 1 FROM nope", "42P01", id="unknown relation"),
    pytest.param("SELECT id FROM elsewhere.jaffle.orders", "42P01", id="unknown catalog"),
    pytest.param("SELECT bogus FROM orders", "42703", id="unknown column"),
    pytest.param("SELECT revenue_sum FROM orders", "42703", id="generated metric name"),
    pytest.param("SELECT row_count FROM orders", "42703", id="row_count"),
    pytest.param("SELECT status, SUM(revenue) FROM orders GROUP BY status ORDER BY missing", "42703",
                 id="unknown order key"),
    pytest.param(f'SELECT "public"."orders"."status" {_stores()} WHERE "Stores"."opened_at" IS NULL', "42703",
                 id="a column the join subquery does not return"),
    pytest.param(f'SELECT "Stores"."name" {_stores("*", on=UNKNOWN_ON)}', "42703", id="unknown ON column"),
    pytest.param('SELECT "Stores"."name" FROM "public"."orders" LEFT JOIN (SELECT * FROM "public"."nope") AS "Stores" '
                 'ON "public"."orders"."store_id" = "Stores"."id"', "42P01", id="unknown joined relation"),
    pytest.param("SELECT SUM(status) FROM orders", "42000", id="aggregate the field's type does not allow"),
    pytest.param("SELECT date_trunc('month', status) FROM orders", "42000", id="time bucket of a text column"),
]


@pytest.mark.parametrize(("sql", "sqlstate"), REFUSALS)
def test_a_refused_statement_carries_its_sqlstate(servers: Servers, sql: str, sqlstate: str) -> None:
    assert pg_sqlstate(servers, sql) == sqlstate


# --- object-identifier arrays --------------------------------------------------


@pytest.mark.parametrize("spelling", ["$1::oid[]", "CAST($1 AS oid [])", "$1::regtype[]"])
def test_an_object_identifier_array_cast_is_read_as_unsigned_32_bit(spelling: str) -> None:
    """asyncpg's type introspection reads ``ti.oid = any($1::oid[])``."""
    parsed = parse_routed(f"SELECT typname FROM pg_type WHERE oid = any({spelling})", dialect="postgres")
    assert parsed is not None
    cast = parsed.find(exp.Cast)
    assert cast is not None
    assert cast.to.is_type(exp.DataType.Type.ARRAY)
    assert cast.to.expressions[0].this is exp.DataType.Type.UINT


def test_an_object_identifier_array_spelling_in_a_string_stays() -> None:
    parsed = parse_routed("SELECT 'x::oid[]' AS s", dialect="postgres")
    literal = parsed.find(exp.Literal) if parsed is not None else None
    assert literal is not None
    assert literal.this == "x::oid[]"


def test_a_bound_list_is_an_array_literal() -> None:
    parsed = parse_routed("SELECT 1 WHERE 2 = any($1::oid[])", dialect="postgres")
    assert parsed is not None
    array = bound(parsed, [[1, None]]).find(exp.Array)
    assert array is not None
    assert [e.sql() for e in array.expressions] == ["1", "NULL"]


@pytest.mark.parametrize(("sql", "respelled"), [
    ("SELECT x::oid[], y::REGTYPE [ ]", "SELECT x::UINT[], y::UINT[]"),
    ("SELECT 'x::oid[]', $$oid[]$$ -- oid[]\n", "SELECT 'x::oid[]', $$oid[]$$ -- oid[]\n"),
    ('SELECT "oid"[], a[1], b::int[]', 'SELECT "oid"[], a[1], b::int[]'),
], ids=["respelled", "strings and comments", "quoted name, subscript, other array"])
def test_only_an_object_identifier_array_of_the_code_is_respelled(sql: str, respelled: str) -> None:
    assert object_identifier_arrays_as_uint(sql) == respelled


def test_a_statement_sqlglot_reads_is_not_respelled() -> None:
    """Respelling is the parse-failure retry only: ``pg_catalog.oid[]`` already parses."""
    parsed = parse_routed("SELECT x::pg_catalog.oid[] FROM t", dialect="postgres")
    assert parsed is not None
    assert "UINT" not in parsed.sql(dialect="postgres").upper()
