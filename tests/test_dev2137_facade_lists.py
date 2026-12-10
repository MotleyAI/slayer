"""List columns and list results over the BI wire protocols: catalogs keep them, values travel as JSON text
(spec: facade/list-values)."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Iterator
from datetime import date, datetime
from decimal import Decimal
from typing import Any

import pyarrow as pa
import pytest

from slayer.core.enums import DataType
from slayer.core.models import Aggregation, DatasetMetric
from slayer.facade.datatypes import datatype_to_jdbc
from slayer.flight.types import datatype_to_arrow
from slayer.pg_facade import protocol as proto
from slayer.pg_facade.types import datatype_to_oid, value_to_binary, value_to_text
from tests._dev2120_fixtures import CONTRACTOR_COLUMNS, CONTRACTORS, LIST_COLUMNS
from tests._dev2172_fixtures import DS, FacadeStore, Servers, build_store, flight_query, pg_query, serve
from tests._wire_fixtures import flight_tables

CONTRACTORS_UPDATE = {"contractors": {
    "metrics": [DatasetMetric(name="cities", expression="collect(city)")],
    "aggregations": [Aggregation(name="my_agg", expression="SUM({value})")],
}}
#: ``samples`` column → its DuckDB type, its one value as SQL, and the JSON array it must become.
SAMPLE_COLUMNS: dict[str, tuple[str, str, list[Any] | None]] = {
    "strs": ("VARCHAR[]", "['Oslo', 'Rome']", ["Oslo", "Rome"]),
    "quoted": ("VARCHAR[]", "['a \"b\" \\c']", ['a "b" \\c']),
    "flags": ("BOOLEAN[]", "[true, false]", [True, False]),
    "nums": ("INTEGER[]", "[1, 2]", [1, 2]),
    "days": ("DATE[]", "[DATE '2024-02-29']", ["2024-02-29"]),
    "stamps": ("TIMESTAMP[]", "[TIMESTAMP '2024-02-29 10:30:00']", ["2024-02-29T10:30:00"]),
    "none": ("VARCHAR[]", "[]::VARCHAR[]", []),
    "missing": ("VARCHAR[]", "NULL", None),
}
EXTRA = [
    "CREATE TABLE samples (id INTEGER PRIMARY KEY, "
    + ", ".join(f"{name} {kind}" for name, (kind, _, _) in SAMPLE_COLUMNS.items()) + ")",
    "INSERT INTO samples VALUES (1, " + ", ".join(sql for _, sql, _ in SAMPLE_COLUMNS.values()) + ")",
]
CITIES = sorted({c["city"] for c in CONTRACTORS if c["city"] is not None})


@pytest.fixture(scope="module")
def store(tmp_path_factory: pytest.TempPathFactory) -> FacadeStore:
    return asyncio.run(build_store(tmp_path_factory.mktemp("facade-lists"), extra=EXTRA, updates=CONTRACTORS_UPDATE))


@pytest.fixture(scope="module")
def servers(store: FacadeStore) -> Iterator[Servers]:
    with serve(store) as running:
        yield running


def _pg(servers: Servers, sql: str) -> list[tuple[Any, ...]]:
    return pg_query(servers.pg_port, sql).rows


def _flight(servers: Servers, sql: str) -> list[tuple[Any, ...]]:
    return [tuple(r.values()) for r in flight_query(servers.flight_port, sql).to_pylist()]


WIRES = {"pg": _pg, "flight": _flight}


class TestCatalogs:
    def test_catalog_keeps_list_models(self, servers: Servers) -> None:
        rows = _pg(servers, "SELECT column_name, data_type, column_kind FROM information_schema.columns "
                            f"WHERE table_schema = '{DS}' AND table_name = 'contractors'")
        assert [(c, k) for c, _, k in rows] == [*((c, "FIELD") for c, _ in CONTRACTOR_COLUMNS), ("cities", "MEASURE")]
        types = {c: d for c, d, _ in rows}
        assert {c: types[c] for c in LIST_COLUMNS} == dict.fromkeys(LIST_COLUMNS, "text")
        assert types["cities"] == "text MEASURE"

    def test_pg_catalog_keeps_list_models(self, servers: Servers) -> None:
        rows = _pg(servers, "SELECT n.nspname, c.relname FROM pg_class c JOIN pg_namespace n ON c.relnamespace = n.oid")
        assert (DS, "contractors") in rows

    def test_flight_catalog_keeps_list_models(self, servers: Servers) -> None:
        schema = flight_tables(servers.flight_port)[(DS, "contractors")]
        assert [f.name for f in schema] == [*(c for c, _ in CONTRACTOR_COLUMNS), "cities"]
        assert {schema.field(c).type for c in LIST_COLUMNS} == {pa.utf8()}

    def test_lists_are_text_on_every_wire(self) -> None:
        assert datatype_to_jdbc(DataType.ARRAY) == "VARCHAR"
        assert datatype_to_oid(DataType.ARRAY) == proto.OID_TEXT
        assert datatype_to_arrow(DataType.ARRAY) == pa.utf8()


@pytest.mark.parametrize("wire", WIRES)
class TestAggregatesOverAList:
    def test_count_and_distinct_count_are_selectable(self, servers: Servers, wire: str) -> None:
        (row,) = WIRES[wire](servers, "SELECT COUNT(skills), COUNT(DISTINCT skills) FROM contractors")
        lists = [c["skills"] for c in CONTRACTORS if c["skills"] is not None]
        sets = {frozenset(e for e in s if e is not None) for s in lists}
        assert (int(row[0]), int(row[1])) == (len(lists), len(sets))

    @pytest.mark.parametrize("sql", ["SELECT my_agg(skills) FROM contractors", "SELECT MAX(skills) FROM contractors"])
    def test_no_other_aggregation_over_a_list(self, servers: Servers, wire: str, sql: str) -> None:
        with pytest.raises(Exception, match=r"(?i)\blist\b"):
            WIRES[wire](servers, sql)

    def test_a_custom_aggregation_over_a_scalar_runs(self, servers: Servers, wire: str) -> None:
        (row,) = WIRES[wire](servers, "SELECT my_agg(rate) FROM contractors")
        assert int(row[0]) == sum(c["rate"] for c in CONTRACTORS)


#: A list value → the JSON array it must become.
SAMPLES: list[tuple[list[Any], list[Any]]] = [
    (["Oslo", "Rome"], ["Oslo", "Rome"]),
    (['a "b" \\c'], ['a "b" \\c']),
    ([True, False], [True, False]),
    ([1, 2], [1, 2]),
    ([date(2024, 2, 29)], ["2024-02-29"]),
    ([datetime(2024, 2, 29, 10, 30)], ["2024-02-29T10:30:00"]),
    ([], []),
]


class TestPgWireValues:
    @pytest.mark.parametrize(("value", "expected"), SAMPLES)
    def test_text_is_json(self, value: list[Any], expected: list[Any]) -> None:
        raw = value_to_text(value, proto.OID_TEXT)
        assert raw is not None
        assert json.loads(raw.decode()) == expected

    def test_escaping(self) -> None:
        raw = value_to_text(['a "b" \\c'], proto.OID_TEXT)
        assert raw is not None
        assert '\\"b\\"' in raw.decode(), raw
        assert "\\\\c" in raw.decode(), raw

    def test_booleans_are_json_literals(self) -> None:
        raw = value_to_text([True, False], proto.OID_TEXT)
        assert raw is not None
        assert raw.decode().replace(" ", "") == "[true,false]"

    def test_null_list_is_sql_null(self) -> None:
        assert value_to_text(None, proto.OID_TEXT) is None

    def test_decimals_are_exact(self) -> None:
        raw = value_to_text([Decimal("12345678901234567890.123"), Decimal("5.00")], proto.OID_TEXT)
        assert raw is not None
        assert raw.decode() == "[12345678901234567890.123, 5.00]"

    def test_non_finite_numbers_are_null(self) -> None:
        raw = value_to_text([float("nan"), float("inf"), Decimal("NaN"), 1.5], proto.OID_TEXT)
        assert raw is not None
        assert json.loads(raw.decode()) == [None, None, None, 1.5]

    def test_binary_format_carries_the_same_text(self) -> None:
        assert value_to_binary(["Oslo", "Rome"], proto.OID_TEXT) == value_to_text(["Oslo", "Rome"], proto.OID_TEXT)

    def test_a_collected_list_over_the_postgres_wire(self, servers: Servers) -> None:
        result = pg_query(servers.pg_port, "SELECT cities FROM contractors")
        assert result.type_codes == [proto.OID_TEXT]
        ((text,),) = result.rows
        assert text.startswith("["), text
        assert sorted(json.loads(text)) == CITIES

    @pytest.mark.parametrize("column", SAMPLE_COLUMNS)
    def test_a_stored_list_is_json_text(self, servers: Servers, column: str) -> None:
        result = pg_query(servers.pg_port, f"SELECT {column} FROM samples")
        assert result.type_codes == [proto.OID_TEXT]
        ((text,),) = result.rows
        expected = SAMPLE_COLUMNS[column][2]
        assert (None if text is None else json.loads(text)) == expected


class TestFlightValues:
    def test_flight_parity(self, servers: Servers) -> None:
        table = flight_query(servers.flight_port, "SELECT cities FROM contractors")
        assert table.schema.field("cities").type == pa.utf8()
        assert sorted(json.loads(table.to_pylist()[0]["cities"])) == CITIES

    @pytest.mark.parametrize("column", SAMPLE_COLUMNS)
    def test_same_text_as_the_postgres_wire(self, servers: Servers, column: str) -> None:
        sql = f"SELECT {column} FROM samples"
        table = flight_query(servers.flight_port, sql)
        assert table.schema.field(column).type == pa.utf8()
        ((text,),) = _pg(servers, sql)
        assert table.to_pylist()[0][column] == text
        expected = SAMPLE_COLUMNS[column][2]
        assert (None if text is None else json.loads(text)) == expected
