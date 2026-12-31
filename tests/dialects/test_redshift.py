"""RedshiftDialect as a Tier-1 dialect: static facts, ``SUPER`` as JSON and as native lists (spec: queries/json,
queries/list-functions, queries/list-children, models/list-columns, aggregations/collect, aggregations/array-agg,
results/value-encoding)."""

from __future__ import annotations

import datetime
import re
from decimal import Decimal
from typing import Any, Optional

import pytest
import sqlglot
from redshift_connector.utils.type_utils import numeric_in_binary
from sqlglot import exp as sqlglot_exp

from slayer.core.enums import DataType
from slayer.core.format import JsonText
from slayer.core.errors import (
    IdentifierCollisionError,
    ListTypeError,
    UnsupportedServerFunctionError,
    WindowFunctionError,
)
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.core.regex_pattern import parse_regex
from slayer.sql.dialects import _ALL_DIALECTS, _DS_TYPE_ONLY_DIALECTS
from slayer.sql.dialects.redshift import RedshiftDialect
from tests._array_agg_fixtures import body as array_agg_body
from tests._array_agg_fixtures import orders_dataset as array_agg_orders
from tests._dev2101_fixtures import emit
from tests._dev2120_fixtures import contractors_dataset, emit_contractors, emit_lib, lib_dataset, lib_query
from tests._dev2137_fixtures import all_datasets

_SUPER_OID = 4000
#: A table's own PartiQL navigation: ``FROM t AS r, r.col AS e [AT i]``.
_NAVIGATION = re.compile(r",\s*\"?\w+\"?\.\"?\w+\"?\s+AS\s+\"?\w+\"?(\s+AT\s+\"?\w+\"?)?", re.IGNORECASE)
_FOREIGN_LIST_SQL = re.compile(r"\b(LATERAL|UNNEST|ARRAY_AGG|JSON_ARRAYAGG|GENERATE_SERIES)\b", re.IGNORECASE)


def _q(**body: Any) -> SlayerQuery:
    return SlayerQuery.model_validate({"population": "contractors", **body})


def _flat(sql: str) -> str:
    return " ".join(sql.split())


def _most_contractors_scans(sql: str) -> int:
    """The most scans of ``contractors`` within any one SELECT."""
    tree = sqlglot.parse_one(sql, read="redshift")
    return max(sum(1 for t in tree.find_all(sqlglot_exp.Table)
                   if t.name == "contractors" and t.find_ancestor(sqlglot_exp.Select) is s)
               for s in tree.find_all(sqlglot_exp.Select))


def _assert_redshift_lists(sql: str) -> None:
    assert not _FOREIGN_LIST_SQL.search(sql), sql


# ---------------------------------------------------------------------------
# Static facts
# ---------------------------------------------------------------------------


def test_redshift_explain_prefix() -> None:
    assert RedshiftDialect().explain_prefix == "EXPLAIN"


def test_redshift_log_native_flags() -> None:
    d = RedshiftDialect()
    assert d.should_use_native_log(10) is False  # compute nodes run neither LOG10 nor the two-argument LOG
    assert d.should_use_native_log(2) is False


def test_redshift_explain_statements() -> None:
    assert RedshiftDialect().explain_statements("SELECT 1").statement == "EXPLAIN SELECT 1"


def test_super_is_the_native_json_type_and_lists_are_native() -> None:
    d = RedshiftDialect()
    assert "SUPER" in d.json_db_types
    assert d.native_lists is True


def test_a_super_result_column_is_described_as_super() -> None:
    described = RedshiftDialect().describe_cursor_column(("c", _SUPER_OID, None, None, None, None, None))
    assert described is not None
    assert (described.db_type or "").upper() == "SUPER"


# ---------------------------------------------------------------------------
# JSON over SUPER (spec: queries/json › Redshift SUPER)
# ---------------------------------------------------------------------------


def _json_dataset(db_type: str | None) -> SlayerDataset:
    base = lib_dataset()
    columns = [c for c in base.fields if c.name != "payload"]
    return base.model_copy(update={"fields": [*columns, DatasetField(name="payload", datatype=DataType.STRING,
                                                                       db_type=db_type)]})


@pytest.mark.parametrize("expr", ["json_value(lib.payload, '$.a')", "lib.payload ->> 'a'",
                                  "json_value(lib.payload, '$.a' RETURNING INT)"])
async def test_a_super_column_is_read_natively(expr: str) -> None:
    native = await emit_lib(lib_query(expr), dialect="redshift", datasets=[_json_dataset("SUPER")])
    assert 'lib.payload."a"' in native, native
    assert "JSONB" not in native.upper(), native


@pytest.mark.parametrize("expr", ["json_value(lib.payload, '$.a')", "lib.payload ->> 'a'",
                                  "json_value(lib.payload, '$.a' RETURNING INT)"])
async def test_json_text_is_refused(expr: str) -> None:
    """Spec: queries/json › Redshift JSON text is refused."""
    query, datasets = lib_query(expr), [_json_dataset(None)]
    with pytest.raises(UnsupportedServerFunctionError) as raised:
        await emit_lib(query, dialect="redshift", datasets=datasets)
    assert "json_value" in str(raised.value)
    assert "Redshift" in str(raised.value)


@pytest.mark.parametrize("expr", ["json_value(lib.payload, '$.orderId')", "json_value(lib.payload, '$.a.B')"])
async def test_a_key_with_an_upper_case_letter_is_refused(expr: str) -> None:
    """Redshift folds a SUPER key to lower case: the key would read NULL."""
    query, datasets = lib_query(expr), [_json_dataset("SUPER")]
    with pytest.raises(UnsupportedServerFunctionError) as raised:
        await emit_lib(query, dialect="redshift", datasets=datasets)
    assert "json_value" in str(raised.value)
    assert "Redshift" in str(raised.value)


# ---------------------------------------------------------------------------
# Element reads, positions and list functions via PartiQL
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("body", [
    {"dimensions": ["contractors.skills.value"], "metrics": [{"metric": "count(contractors.*)", "alias": "n"}]},
    {"dimensions": ["contractors.id"], "filters": ["contractors.skills.value = 'go'"]},
    {"metrics": [{"metric": "count(contractors.skills.*)", "alias": "n"}]},
], ids=["element-dimension", "element-filter", "element-count"])
async def test_elements_are_read_by_partiql_navigation(body: dict[str, Any]) -> None:
    sql = await emit_contractors(_q(**body), dialect="redshift")
    _assert_redshift_lists(sql)
    assert _NAVIGATION.search(sql) or re.search(r"\bAT\s+\"?\w+\"?", sql, re.IGNORECASE), sql
    assert _most_contractors_scans(sql) <= 1, sql  # no SELECT joins contractors to itself


@pytest.mark.parametrize("flt", [
    "contains(contractors.skills, 'go')", "contains_any(contractors.skills, ['go', 'sql'])",
    "contains_all(contractors.skills, contractors.required)", "length(contractors.skills) = 2",
    "contains_any(contractors.skills, [])",
])
async def test_list_functions_and_literals_render(flt: str) -> None:
    sql = await emit_contractors(_q(dimensions=["contractors.id"], filters=[flt]), dialect="redshift")
    _assert_redshift_lists(sql)


async def test_the_elements_per_assignment_query_numbers_positions_without_a_self_join() -> None:
    """Spec: queries/list-children › The position renders on every native-list dialect."""
    query = SlayerQuery.model_validate({"population": "assignments", "dimensions": ["assignments.id"],
                                        "metrics": [{"metric": "count(contractors.skills.*)", "alias": "n"}]})
    sql = await emit(query, dialect="redshift", datasets=all_datasets())
    _assert_redshift_lists(sql)
    assert re.search(r"\bAT\s+\"?\w+\"?", sql, re.IGNORECASE), sql


def _derived_list_contractors() -> SlayerDataset:
    base = contractors_dataset()
    derived = DatasetField(name="a_skills", expression="CASE WHEN team = 'A' THEN skills END",
                           datatype=DataType.ARRAY, element_type=DataType.STRING)
    return base.model_copy(update={"fields": [*base.fields, derived]})


async def test_a_derived_list_columns_elements_are_refused() -> None:
    """Spec: queries/list-children › A derived list column on Redshift (decision 41)."""
    query = _q(dimensions=["contractors.a_skills.value"], metrics=[{"metric": "count(contractors.*)", "alias": "n"}])
    datasets = [_derived_list_contractors()]
    with pytest.raises(ListTypeError, match="Redshift"):
        await emit_contractors(query, dialect="redshift", datasets=datasets)


async def test_a_list_function_over_a_derived_list_renders() -> None:
    sql = await emit_contractors(_q(dimensions=["contractors.id"], filters=["contains(contractors.a_skills, 'go')"]),
                                 dialect="redshift", datasets=[_derived_list_contractors()])
    assert "ARRAY_CONTAINS(" in sql.upper(), sql


# ---------------------------------------------------------------------------
# Lists built from rows: JSON_PARSE over LISTAGG
# ---------------------------------------------------------------------------

_LISTAGG = re.compile(r"JSON_PARSE\s*\(.*LISTAGG\s*\(", re.IGNORECASE | re.DOTALL)


async def test_collect_builds_a_distinct_ordered_listagg() -> None:
    sql = await emit_contractors(_q(dimensions=["contractors.team"],
                                    metrics=[{"metric": "collect(contractors.city)", "alias": "c"}]),
                                 dialect="redshift")
    _assert_redshift_lists(sql)
    assert _LISTAGG.search(sql), sql
    assert re.search(r"LISTAGG\s*\(\s*DISTINCT\b", sql, re.IGNORECASE), sql
    assert re.search(r"WITHIN\s+GROUP\s*\(\s*ORDER\s+BY", sql, re.IGNORECASE), sql


async def test_grouping_by_a_list_keys_on_its_element_set() -> None:
    sql = await emit_contractors(_q(dimensions=["contractors.skills"],
                                    metrics=[{"metric": "count(contractors.*)", "alias": "n"}]), dialect="redshift")
    _assert_redshift_lists(sql)
    assert re.search(r"ARRAY_SORT\s*\(\s*ARRAY_DISTINCT\s*\(", sql, re.IGNORECASE), sql  # decision 40


async def test_comparing_lists_renders() -> None:
    sql = await emit_contractors(_q(dimensions=["contractors.id"],
                                    filters=["contractors.skills = contractors.required"]), dialect="redshift")
    _assert_redshift_lists(sql)


@pytest.mark.parametrize("measure", ["ARRAY_AGG(DISTINCT orders.status ORDER BY orders.status)",
                                     "ARRAY_AGG(orders.status)",
                                     "ARRAY_AGG(orders.status) FILTER (WHERE orders.amount > 45)"])
async def test_array_agg_builds_a_listagg(measure: str) -> None:
    sql = await emit(SlayerQuery.model_validate(array_agg_body(measure)), dialect="redshift",
                     datasets=[array_agg_orders()])
    _assert_redshift_lists(sql)
    assert _LISTAGG.search(sql), sql


async def test_array_agg_keeps_null_elements_and_yields_null_for_no_rows() -> None:
    sql = _flat(await emit(SlayerQuery.model_validate(array_agg_body("ARRAY_AGG(orders.status)")),
                           dialect="redshift", datasets=[array_agg_orders()]))
    assert not re.search(r"LISTAGG\s*\(\s*DISTINCT\b", sql, re.IGNORECASE), sql
    assert "'null'" in sql.lower() or "json_serialize" in sql.lower(), sql
    assert not re.search(r"COALESCE\s*\(\s*LISTAGG", sql, re.IGNORECASE), sql  # '[' || NULL is NULL over no rows


def _events() -> SlayerDataset:
    return SlayerDataset(name="ev", source="ev", data_source="test", primary_key=["id"], fields=[
        DatasetField(name="id", datatype=DataType.INTEGER), DatasetField(name="team", datatype=DataType.STRING),
        DatasetField(name="day", datatype=DataType.DATE), DatasetField(name="at", datatype=DataType.DATETIME),
    ])


@pytest.mark.parametrize("column", ["day", "at"])
async def test_date_and_timestamp_elements_travel_as_iso_text_ordered_by_value(column: str) -> None:
    sql = _flat(await emit(SlayerQuery.model_validate({
        "population": "ev", "dimensions": ["ev.team"], "metrics": [{"metric": f"collect(ev.{column})", "alias": "c"}],
    }), dialect="redshift", datasets=[_events()]))
    assert _LISTAGG.search(sql), sql
    assert not re.search(rf"CAST\s*\(\s*[\w\".]*\b{column}\"?\s+AS\s+SUPER\s*\)", sql, re.IGNORECASE), sql
    order = re.search(r"WITHIN GROUP \(ORDER BY ([^)]*)\)", sql, re.IGNORECASE)
    assert order is not None, sql
    assert column in order.group(1), sql
    assert "SERIALIZE" not in order.group(1).upper(), sql


# ---------------------------------------------------------------------------
# Refusal texts name every list database, from the registry
# ---------------------------------------------------------------------------


async def test_the_list_refusal_names_every_list_database() -> None:
    query = _q(dimensions=["contractors.id"], filters=["contains(contractors.skills, 'go')"])
    datasets = [contractors_dataset()]
    with pytest.raises(ListTypeError) as raised:
        await emit_contractors(query, dialect="sqlite", datasets=datasets)
    message = str(raised.value)
    listing = {d.database_name for d in (*_ALL_DIALECTS, *_DS_TYPE_ONLY_DIALECTS) if d.native_lists}
    assert "Redshift" in listing
    assert all(name in message for name in listing), (sorted(listing), message)


# ---------------------------------------------------------------------------
# What Redshift cannot run as written: rewritten exactly
# ---------------------------------------------------------------------------


def _metric(expression: str) -> SlayerQuery:
    return SlayerQuery.model_validate({"population": "orders", "dimensions": ["orders.id"],
                                       "metrics": [{"metric": expression, "alias": "v"}]})


def _row_window(expression: str) -> SlayerQuery:
    return SlayerQuery.model_validate({"population": "orders",
                                       "dimensions": ["orders.id", {"field": expression, "alias": "v"}]})


@pytest.mark.parametrize("expression", [
    "SUM(orders.amount) OVER (ORDER BY orders.created_at)",
    "SUM(orders.amount) OVER (ORDER BY orders.created_at RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
    "LAST_VALUE(orders.amount) OVER (ORDER BY orders.created_at)",
    "FIRST_VALUE(orders.amount) OVER (ORDER BY orders.created_at RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)",
])
async def test_a_peer_frame_reads_its_boundary_row(expression: str) -> None:
    """Redshift has no RANGE frames: the running value over a ROW_NUMBER, read at each peer group's boundary row."""
    sql = await emit(_row_window(expression), dialect="redshift")
    assert "RANGE" not in sql.upper(), sql
    assert "ROW_NUMBER()" in sql.upper(), sql
    assert "FIRST_VALUE(" in sql.upper(), sql


@pytest.mark.parametrize("expression", [
    "SUM(orders.amount) OVER (ORDER BY orders.created_at RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)",
    "SUM(orders.amount) OVER (ORDER BY orders.created_at RANGE BETWEEN CURRENT ROW AND CURRENT ROW)",
    "SUM(orders.amount) OVER (RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
])
async def test_a_whole_partition_or_peer_frame_is_one_rows_window(expression: str) -> None:
    sql = await emit(_row_window(expression), dialect="redshift")
    assert "RANGE" not in sql.upper(), sql
    assert "ROW_NUMBER()" not in sql.upper(), sql


async def test_an_orderless_rows_frame_is_kept() -> None:
    sql = await emit(_row_window("SUM(orders.amount) OVER (ROWS BETWEEN CURRENT ROW AND CURRENT ROW)"),
                     dialect="redshift")
    assert re.search(r"ROWS\s+BETWEEN\s+CURRENT\s+ROW\s+AND\s+CURRENT\s+ROW", sql, re.IGNORECASE), sql


def test_regexp_extract_keeps_only_its_group_capturing() -> None:
    """``REGEXP_SUBSTR``'s ``e`` reads the first capturing group: every other group stops capturing."""
    sql = RedshiftDialect().build_regexp_extract(
        sqlglot_exp.column("c"), parse_regex("(a)(b)"), 2, False).sql(dialect="redshift")
    assert "(?:a)(b)" in sql, sql


async def test_a_range_offset_is_refused() -> None:
    query = _row_window("SUM(orders.amount) OVER (ORDER BY orders.amount RANGE BETWEEN 1 PRECEDING AND CURRENT ROW)")
    with pytest.raises(WindowFunctionError, match="RANGE"):
        await emit(query, dialect="redshift")


@pytest.mark.parametrize("function", ["LAG", "LEAD"])
async def test_an_offset_default_reads_the_row_number(function: str) -> None:
    """Redshift's LAG / LEAD take no default: a missing row is told from a NULL one by its row number."""
    sql = await emit(_row_window(f"{function}(orders.amount, 1, 0) OVER (ORDER BY orders.id)"), dialect="redshift")
    calls = re.findall(rf"{function}\(([^()]*)\)", sql, re.IGNORECASE)
    assert calls, sql
    assert all(c.count(",") == 1 for c in calls), sql
    assert "ROW_NUMBER()" in sql.upper(), sql


@pytest.mark.parametrize("metric", ["percentile_disc(orders.amount, 0.5)", "median(orders.amount)",
                                    "corr(orders.amount, other=orders.quantity)",
                                    "covar_samp(orders.amount, other=orders.quantity)"])
async def test_percentiles_and_covariance_run_over_a_window_subquery(metric: str) -> None:
    """No exact PERCENTILE_DISC; PERCENTILE_CONT runs beside no DISTINCT aggregate; VAR_SAMP sums squares."""
    sql = (await emit(_metric(metric), dialect="redshift")).upper()
    assert not any(f in sql for f in ("PERCENTILE_DISC", "PERCENTILE_CONT", "CORR(", "COVAR_", "VAR_SAMP(")), sql
    assert " OVER (" in sql, sql


async def test_no_integer_division_is_div() -> None:
    sql = await emit(_metric("max(date_diff('minute', orders.created_at, orders.created_at))"), dialect="redshift")
    assert "DIV(" not in sql.upper(), sql


def test_a_text_try_cast_to_decimal_reaches_redshift_only_as_bounded_digits() -> None:
    """Redshift's TRY_CAST raises past 38 digits and on other text: the cast reads a rebuilt digit string, and the
    guard reads the text a bounded number of times."""
    d = RedshiftDialect()
    for text in (sqlglot_exp.Literal.string("1e38"), sqlglot_exp.column("code", table="orders")):
        out = d.build_decimal_cast(text, sqlglot_exp.DataType.build("DECIMAL(38,0)"), precision=38, scale=0,
                                   source=None, try_=True)
        casts = [c for c in out.find_all(sqlglot_exp.TryCast) if c.to.this is sqlglot_exp.DataType.Type.DECIMAL]
        assert casts, out.sql(dialect="redshift")
        assert all(isinstance(c.this, sqlglot_exp.DPipe) for c in casts), out.sql(dialect="redshift")
        assert len(out.sql(dialect="redshift")) < 60_000


def test_a_text_try_cast_to_decimal_refuses_only_text_that_is_no_number() -> None:
    """As Redshift reads the SQL back: the NULL branch negates the whole check, plain or exponent text."""
    out = RedshiftDialect().build_decimal_cast(sqlglot_exp.Literal.string("12.345"),
                                               sqlglot_exp.DataType.build("DECIMAL(10,2)"), precision=10, scale=2,
                                               source=None, try_=True)
    read = sqlglot.parse_one(f"SELECT {out.sql(dialect='redshift')}", read="redshift").find(sqlglot_exp.Case)
    assert read is not None
    guard = read.args["ifs"][0].this
    assert isinstance(guard, sqlglot_exp.Not), guard.sql(dialect="redshift")
    assert guard.sql(dialect="redshift").upper().count("REGEXP_INSTR") == 2, guard.sql(dialect="redshift")


def test_a_number_try_cast_to_decimal_reads_the_number() -> None:
    """Through text, an overflow fails instead of yielding NULL."""
    out = RedshiftDialect().build_decimal_cast(sqlglot_exp.column("amount"), sqlglot_exp.DataType.build("DECIMAL(38,0)"),
                                               precision=38, scale=0, source=DataType.DECIMAL, try_=True)
    assert isinstance(out, sqlglot_exp.TryCast)
    assert isinstance(out.this, sqlglot_exp.Column)


def test_a_varchar_cast_is_sized_in_bytes() -> None:
    sql = RedshiftDialect().build_varchar_cast(sqlglot_exp.column("name"), 2).sql(dialect="redshift")
    assert "VARCHAR(8)" in sql, sql


def test_results_decode_every_decimal_digit() -> None:
    """redshift_connector scales binary numerics in the current decimal context (28 digits by default)."""
    nines = 10 ** 38 - 1
    raw = nines.to_bytes(16, byteorder="big", signed=True)
    with RedshiftDialect().reading_results():
        assert numeric_in_binary(raw, 0, 16, 0) == Decimal(nines)


def test_a_lower_cased_result_key_is_its_alias() -> None:
    """Decision 38: with enable_case_sensitive_identifier off, quoted aliases come back lower-cased."""
    d = RedshiftDialect()
    rows = d.decode_result_keys([{"orders_mixed.status": "a", "total_qty": 1}],
                                aliases=["Orders_Mixed.Status", "Total_Qty"])
    assert rows == [{"Orders_Mixed.Status": "a", "Total_Qty": 1}]
    assert d.decode_result_keys([{"Total_Qty": 1}], aliases=["Total_Qty"]) == [{"Total_Qty": 1}]
    with pytest.raises(IdentifierCollisionError):
        d.decode_result_keys([{"qty": 1}], aliases=["Qty", "QTY"])


class TestListCells:
    """A ``SUPER`` list cell's JSON text reads as its list, by its element type."""

    @pytest.mark.parametrize(("element", "cell", "expected"), [
        (DataType.STRING, JsonText('["go","sql"]'), ["go", "sql"]),
        (DataType.INTEGER, JsonText("[]"), []),
        (DataType.DATE, JsonText('["2024-01-02", null]'), [datetime.date(2024, 1, 2), None]),
        (DataType.DATETIME, JsonText('["2024-01-02 03:04:05.5"]'), [datetime.datetime(2024, 1, 2, 3, 4, 5, 500000)]),
        (DataType.DECIMAL, JsonText("[0.1, 2]"), [Decimal("0.1"), 2]),
        (None, JsonText('[{"k": 1}]'), [{"k": 1}]),
    ])
    def test_json_text_reads_as_a_typed_list(self, element: Optional[DataType], cell: str, expected: list[Any]) -> None:
        rows = RedshiftDialect().list_cells([{"c": cell, "o": "x"}], columns={"c": element})
        assert rows == [{"c": expected, "o": "x"}]

    def test_a_driver_list_and_null_are_kept(self) -> None:
        rows = [{"c": ["a"]}, {"c": None}]
        assert RedshiftDialect().list_cells(rows, columns={"c": DataType.STRING}) == rows
