"""RedshiftDialect as a Tier-1 dialect: static facts, ``SUPER`` as JSON and as native lists (spec: queries/json,
queries/list-functions, queries/list-children, models/list-columns, aggregations/collect, aggregations/array-agg,
results/value-encoding)."""

from __future__ import annotations

import re
from typing import Any

import pytest

from slayer.core.enums import DataType
from slayer.core.errors import ListTypeError, UnsupportedServerFunctionError
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.query import SlayerQuery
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


def _assert_redshift_lists(sql: str) -> None:
    assert not _FOREIGN_LIST_SQL.search(sql), sql


# ---------------------------------------------------------------------------
# Static facts
# ---------------------------------------------------------------------------


def test_redshift_explain_prefix() -> None:
    assert RedshiftDialect().explain_prefix == "EXPLAIN"


def test_redshift_log_native_flags() -> None:
    d = RedshiftDialect()
    assert d.should_use_native_log(10) is True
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
    with pytest.raises(UnsupportedServerFunctionError) as raised:
        await emit_lib(lib_query(expr), dialect="redshift", datasets=[_json_dataset(None)])
    assert "json_value" in str(raised.value) and "Redshift" in str(raised.value)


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
    assert len(re.findall(r"\bcontractors\b(?!\.)", _flat(sql), re.IGNORECASE)) <= 2, sql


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
    assert re.search(r"LISTAGG\s*\(\s*DISTINCT\b", sql, re.IGNORECASE), sql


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
    assert "COUNT(" in sql.upper() or "CASE WHEN" in sql.upper(), sql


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
    assert column in order.group(1) and "SERIALIZE" not in order.group(1).upper(), sql


# ---------------------------------------------------------------------------
# Refusal texts name every list database, from the registry
# ---------------------------------------------------------------------------


async def test_the_list_refusal_names_every_list_database() -> None:
    with pytest.raises(ListTypeError) as raised:
        await emit_contractors(_q(dimensions=["contractors.id"], filters=["contains(contractors.skills, 'go')"]),
                               dialect="sqlite", datasets=[contractors_dataset()])
    message = str(raised.value)
    listing = {d.database_name for d in (*_ALL_DIALECTS, *_DS_TYPE_ONLY_DIALECTS) if d.native_lists}
    assert "Redshift" in listing
    assert all(name in message for name in listing), (sorted(listing), message)
