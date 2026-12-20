"""Spec: database/execution › A MotherDuck datasource behaves as a DuckDB datasource — a STRUCT, MAP or nested list
the endpoint sends as text reads as the value DuckDB returns."""

from __future__ import annotations

import asyncio
import datetime
import uuid
from decimal import Decimal
from collections.abc import Generator
from typing import Any

import duckdb
import pytest

from slayer.core.errors import UnreadableResultValueError
from slayer.database import engine_factory
from slayer.database.client import SlayerSQLClient
from slayer.sql import dialects
from slayer.sql.dialects._motherduck_cells import (
    ENUM_ARRAY_OID, FLOAT_ARRAY_OID, FLOAT_OID, MAP_ARRAY_OID, MAP_OID, NESTED_LIST_OID, STRUCT_ARRAY_OID, STRUCT_OID,
    UNION_ARRAY_OID, UNION_OID, cell_reader, nested_reader, parse_type, read_value,
)
from slayer.sql.dialects.base import SqlDialect as SqlDialectBase
from slayer.sql.dialects.motherduck import MotherDuckDialect
from tests import _motherduck_fake as fake

#: Nested literals whose display text in-process DuckDB renders as the endpoint sends it.
LITERALS = [
    "[[1, 2], [3]]", "[[]]::INTEGER[][]", "[NULL::INTEGER[]]", "[['a', NULL], ['b']]::VARCHAR[][]", "[['1', '2']]",
    "[['NULL']]", "[['']]", "[[' a', 'b ']]", "[['x,y', '[z]', '{w}', 'k=v', 'a:b']]", "[['it''s', 'back\\slash']]",
    "{'a': 1, 'b': 'x'}", "{'a': 'it''s, {x}'}", "{'a': [1, 2]}", "{'a': {'b': 1}}", "{'a': NULL, 'b': [NULL]}",
    "{'k y': 1}", "{'a': '1'}", "{'a': true, 'b': false}", "{'a': 1.5::DOUBLE}", "{'a': 'nan'::DOUBLE}",
    "{'a': DATE '2024-01-02'}", "{'a': TIMESTAMP '2024-01-02 03:04:05.123456'}", "{'a': TIME '01:02:03.5'}",
    "{'a': UUID '00000000-0000-0000-0000-000000000001'}", "{'a': 123456789012345678901234567890::HUGEINT}",
    "MAP {'k': 1}", "MAP {'k=v': 'x, y'}", "MAP {'k': NULL}", "MAP {1: 'x'}", "MAP {'k': [1]}",
    "[[1.5::DECIMAL(4,2)]]", "[[1e300::DOUBLE]]", "{'a': [{'b': MAP {'x': [1]}}]}", "[[{'a': 1}], NULL]",
    "{'a': 1.2::FLOAT}", "[[0.1::FLOAT, NULL]]", "MAP {[1, 2]: 3}", "MAP {{'x': 1}: 3}", "MAP {MAP {1: 2}: 3}",
    "MAP([]::INTEGER[][], []::INTEGER[])", "{'m': MAP {[1]: 'x'}}",
]


def _duckdb(literal: str) -> tuple[str, str, Any]:
    with duckdb.connect() as connection:
        row = connection.sql(f"SELECT ({literal})::VARCHAR, typeof({literal}), {literal}").fetchone()
    assert row is not None
    return row


@pytest.mark.parametrize("literal", LITERALS)
def test_the_display_text_reads_as_duckdbs_value(literal: str) -> None:
    text, type_text, value = _duckdb(literal)
    assert repr(read_value(text, parse_type(type_text))) == repr(value)  # repr: NaN equals itself, types show


def test_the_same_text_reads_by_its_type() -> None:
    assert read_value("[[1, 2]]", parse_type("INTEGER[][]")) == [[1, 2]]
    assert read_value("[[1, 2]]", parse_type("VARCHAR[][]")) == [["1", "2"]]


@pytest.mark.parametrize(("text", "type_text", "expected"), [
    ("{k=1}", "MAP(VARCHAR, INTEGER)", {"k": 1}),
    ("{'a': 2024-01-02}", "STRUCT(a DATE)", {"a": datetime.date(2024, 1, 2)}),
    ("[[00000000-0000-0000-0000-000000000001]]", "UUID[][]", [[uuid.UUID(int=1)]]),
    ("[[1.50]]", "DECIMAL(4,2)[][]", [[Decimal("1.50")]]),
    ("{'a': x}", 'STRUCT("a" ENUM(\'x\', \'y\'))', {"a": "x"}),
    ("[[1], [2]]", "INTEGER[1][]", [[1], [2]]),
])
def test_a_probed_wire_form_reads(text: str, type_text: str, expected: Any) -> None:
    assert read_value(text, parse_type(type_text)) == expected


def test_a_list_of_structs_reads_from_its_postgres_array() -> None:
    read = nested_reader(STRUCT_ARRAY_OID, "STRUCT(a VARCHAR)[]")
    assert read('{"{\'a\': 1}",NULL,"{\'a\': \'x, \\"y\\"\'}"}') == [{"a": "1"}, None, {"a": 'x, "y"'}]
    assert read("{}") == []


def test_a_list_of_maps_reads_from_its_postgres_array() -> None:
    assert nested_reader(MAP_ARRAY_OID, "MAP(INTEGER, INTEGER)[]")('{"{1=2}",NULL}') == [{1: 2}, None]
    assert nested_reader(MAP_ARRAY_OID, "MAP(INTEGER[], INTEGER)[]")('{"{[1]=2}"}') == [{"key": [[1]], "value": [2]}]


def test_an_enum_list_reads_each_label_verbatim() -> None:
    read = cell_reader(ENUM_ARRAY_OID, None)
    assert read is not None
    assert read('{a,"NULL",NULL,"x, y","it\'s"}') == ["a", "NULL", None, "x, y", "it's"]


@pytest.mark.parametrize(("oid", "text"), [(UNION_OID, "1"), (UNION_ARRAY_OID, "{1}")])
def test_a_union_fails_closed(oid: int, text: str) -> None:
    read = cell_reader(oid, None)
    assert read is not None
    with pytest.raises(UnreadableResultValueError, match="UNION"):
        read(text)


def test_a_float_widens_as_duckdb_returns_it() -> None:
    duckdbs = _duckdb("[1.2::FLOAT, 0.1::FLOAT]")[2]
    read, read_list = cell_reader(FLOAT_OID, None), cell_reader(FLOAT_ARRAY_OID, None)
    assert read is not None
    assert read_list is not None
    widened = [read(1.2), read(0.1)]
    assert widened == duckdbs
    assert read_list([1.2, None, 0.1]) == [duckdbs[0], None, duckdbs[1]]


def test_only_a_nested_type_costs_a_describe() -> None:
    dialect = MotherDuckDialect()
    for oid in (ENUM_ARRAY_OID, UNION_OID, UNION_ARRAY_OID, FLOAT_OID, FLOAT_ARRAY_OID):
        assert not dialect.result_types_needed([("c", oid)])
    assert dialect.result_types_needed([("c", MAP_ARRAY_OID)])
    assert set(dialect.result_readers([("a", 23), ("b", FLOAT_OID), ("c", ENUM_ARRAY_OID)])) == {1, 2}


@pytest.mark.parametrize("text", ['{"{\'a\': 1}",NULL,}', '{"{\'a\': 1}"x}', '{"{\'a\': 1}', "{,}", '{NULL,,NULL}'])
def test_a_malformed_postgres_array_fails_closed(text: str) -> None:
    read = nested_reader(STRUCT_ARRAY_OID, "STRUCT(a INTEGER)[]")
    with pytest.raises(UnreadableResultValueError):
        read(text)


@pytest.mark.parametrize("type_text", [
    "INTERVAL[][]", "BLOB[][]", "JSON[][]", "TIMESTAMP WITH TIME ZONE[][]", "STRUCT(a INTERVAL)", "MAP(VARCHAR, BLOB)",
])
def test_an_unreadable_element_type_fails_closed(type_text: str) -> None:
    read = nested_reader(NESTED_LIST_OID, type_text)
    text = "[[x]]" if type_text.endswith("[][]") else "{'a': x}"
    with pytest.raises(UnreadableResultValueError):
        read(text)


@pytest.mark.parametrize(("text", "type_text"), [
    ("[[1, 2]", "INTEGER[][]"), ("[[x]]", "INTEGER[][]"), ("{'b': 1}", "STRUCT(a INTEGER)"),
    ("{'a': 1, 'b': 2}", "STRUCT(a INTEGER)"), ("[[1]] tail", "INTEGER[][]"), ("[['a]]", "VARCHAR[][]"),
    ("{k}", "MAP(VARCHAR, INTEGER)"), ("[[maybe]]", "BOOLEAN[][]"),
])
def test_malformed_text_fails_closed(text: str, type_text: str) -> None:
    kind = parse_type(type_text)
    with pytest.raises(UnreadableResultValueError):
        read_value(text, kind)


@pytest.mark.parametrize("type_text", ["STRUCT(a INTEGER", "MAP(VARCHAR)", "INTEGER[", "STRUCT(a)", '"unterminated'])
def test_an_unreadable_type_fails_closed(type_text: str) -> None:
    with pytest.raises(UnreadableResultValueError):
        parse_type(type_text)


@pytest.mark.parametrize("oid", [NESTED_LIST_OID, STRUCT_OID, MAP_OID])
def test_without_its_type_a_nested_cell_fails_closed(oid: int) -> None:
    read = nested_reader(oid, None)
    with pytest.raises(UnreadableResultValueError):
        read("[[1]]")


# --------------------------------------------------------------------------- #
# Through the client: the types are read on the statement's own connection, only when a cell needs them
# --------------------------------------------------------------------------- #
_NESTED_SQL = "SELECT [[1, 2]] AS a, [['1']] AS b, {'x': 1} AS c, 7 AS n"


@pytest.fixture
def server(monkeypatch: pytest.MonkeyPatch) -> Generator[fake.FakeServer]:
    engine_factory.reset_cache()
    server = fake.install(monkeypatch)
    server.answers(f"DESCRIBE {_NESTED_SQL}", columns=[("column_name", 25), ("column_type", 25)], rows=[
        ("a", "INTEGER[][]"), ("b", "VARCHAR[][]"), ("c", "STRUCT(x INTEGER)"), ("n", "INTEGER")])
    server.answers(_NESTED_SQL, columns=[("a", NESTED_LIST_OID), ("b", NESTED_LIST_OID), ("c", STRUCT_OID),
                                         ("n", fake.BIGINT_OID)], rows=[(b"[[1, 2]]", b"[[1]]", b"{'x': 1}", 7)])
    yield server
    engine_factory.reset_cache()


@pytest.mark.parametrize("path", ["sync", "async"])
def test_a_nested_result_reads_its_types_in_the_same_read_only_transaction(server: fake.FakeServer,
                                                                           path: str) -> None:
    client = SlayerSQLClient(fake.datasource())
    try:
        result = client.execute_sync(_NESTED_SQL) if path == "sync" else _run_async(client)
    finally:
        client.close()
    assert result.rows == [{"a": [[1, 2]], "b": [["1"]], "c": {"x": 1}, "n": 7}]
    [statement] = server.of(_NESTED_SQL)
    [describe] = server.of(f"DESCRIBE {_NESTED_SQL}")
    assert describe.connection == statement.connection
    assert describe.in_read_only_transaction
    assert describe.at >= statement.at


def _run_async(client: SlayerSQLClient) -> Any:
    return asyncio.run(client.execute(_NESTED_SQL))


def test_types_describing_other_columns_fail_closed(server: fake.FakeServer) -> None:
    server.answers("DESCRIBE SELECT [[1]] AS m", columns=[("column_name", 25), ("column_type", 25)],
                   rows=[("other", "INTEGER[][]")])
    server.answers("SELECT [[1]] AS m", columns=[("m", NESTED_LIST_OID)], rows=[(b"[[1]]",)])
    client = SlayerSQLClient(fake.datasource())
    try:
        with pytest.raises(UnreadableResultValueError):
            client.execute_sync("SELECT [[1]] AS m")
    finally:
        client.close()


def test_a_flat_result_reads_no_types(server: fake.FakeServer) -> None:
    client = SlayerSQLClient(fake.datasource())
    try:
        assert client.execute_sync("SELECT 1 AS x").rows == [{"x": 1}]
    finally:
        client.close()
    assert not [s for s in server.texts() if s.startswith("DESCRIBE")]


@pytest.mark.parametrize("dialect", [*dialects._ALL_DIALECTS, *dialects._DS_TYPE_ONLY_DIALECTS],
                         ids=lambda d: type(d).__name__)
def test_every_dialect_takes_the_result_column_types(dialect: SqlDialectBase) -> None:
    """The client passes the types the result-types statement read to every dialect's ``result_readers``."""
    assert isinstance(dialect.result_readers([], column_types=("INTEGER",)), dict)
