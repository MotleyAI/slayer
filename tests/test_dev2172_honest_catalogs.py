"""Every column a wire catalog lists is selectable under each conformance with its listed type: a field alone, a
measure through ``AGG`` and, under ``slayer``, bare (specs: facade/discovery, facade/projection; protocols
principle 1)."""

from __future__ import annotations

import asyncio
from collections import Counter
from collections.abc import Callable, Iterator
from typing import Any

import pyarrow as pa
import pytest
from pydantic import BaseModel, ConfigDict

from tests._dev2172_fixtures import DS, PARTS, THINGS, FacadeStore, Servers, build_store, serve
from tests._ossie_gate_fixtures import QUERY_DS
from tests._wire_fixtures import (
    EMP_FIELDS,
    EMP_MEASURES,
    MODEL,
    OSSIE_L2,
    SLAYER,
    TYPE_NAME_KEY,
    field_metadata,
    flight_rows,
    flight_run,
    flight_tables,
    pg_run,
    scott_servers,
)

CONFORMANCES = (SLAYER, OSSIE_L2)
THING_FIELDS = ("id", "team_id", "name", "tags", "payload", "uid", "price", "blob", "span", "ts")
THING_MEASURES = ("uids", "prices")


class Served(BaseModel):
    """Both wire servers over one store, and the one schema its relations are listed under."""

    model_config = ConfigDict(frozen=True)

    servers: Servers
    dbname: str
    schema_name: str
    #: Every table holds a row, so a field selection returns one.
    populated: bool
    table: str
    fields: tuple[str, ...]
    measures: tuple[str, ...]


class Listed(BaseModel):
    """One listed column; ``type`` is a Postgres type OID or an Arrow type."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    table: str
    column: str
    type: Any
    measure: bool


@pytest.fixture(scope="module")
def store(tmp_path_factory: pytest.TempPathFactory) -> FacadeStore:
    return asyncio.run(build_store(tmp_path_factory.mktemp("honest-catalogs")))


@pytest.fixture(scope="module")
def mixed(store: FacadeStore) -> Iterator[Served]:
    with serve(store) as running:
        yield Served(servers=running, dbname=DS, schema_name=DS, populated=True, table="things",
                     fields=THING_FIELDS, measures=THING_MEASURES)


@pytest.fixture(scope="module")
def scott(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Served]:
    with scott_servers(tmp_path_factory.mktemp("honest-scott")) as running:
        yield Served(servers=running, dbname=QUERY_DS, schema_name=MODEL, populated=False, table="emp",
                     fields=EMP_FIELDS, measures=EMP_MEASURES)


@pytest.fixture(params=["mixed", "scott"])
def served(request: pytest.FixtureRequest) -> Served:
    return request.getfixturevalue(request.param)


# --------------------------------------------------------------------------- #
# What each door lists
# --------------------------------------------------------------------------- #
def _pg(served: Served, sql: str, *, conformance: str = SLAYER) -> Any:
    return pg_run(served.servers.pg_port, sql, conformance=conformance, dbname=served.dbname)


def _kinds(served: Served) -> dict[tuple[str, str], tuple[str, str]]:
    """(table, column) → (``udt_name``, ``column_kind``) of ``information_schema.columns``."""
    rows = _pg(served, "SELECT table_name, column_name, udt_name, column_kind FROM information_schema.columns "
                       f"WHERE table_schema = '{served.schema_name}' ORDER BY table_name, ordinal_position").rows
    return {(t, c): (u, k) for t, c, u, k in rows}


def _type_oids(served: Served) -> dict[str, int]:
    return dict(_pg(served, "SELECT typname, oid FROM pg_type").rows)


def _information_schema(served: Served) -> list[Listed]:
    oids = _type_oids(served)
    return [Listed(table=t, column=c, type=oids[udt], measure=kind == "MEASURE")
            for (t, c), (udt, kind) in _kinds(served).items()]


def _pg_attribute(served: Served) -> list[Listed]:
    kinds = _kinds(served)
    rows = _pg(served, "SELECT c.relname, a.attname, a.atttypid FROM pg_attribute a "
                       "JOIN pg_class c ON a.attrelid = c.oid JOIN pg_namespace n ON c.relnamespace = n.oid "
                       f"WHERE a.attnum > 0 AND c.relkind <> 'i' AND n.nspname = '{served.schema_name}' "
                       "ORDER BY c.relname, a.attnum").rows
    return [Listed(table=t, column=c, type=oid, measure=kinds[(t, c)][1] == "MEASURE") for t, c, oid in rows]


def _flight_tables(served: Served) -> list[Listed]:
    return [Listed(table=table, column=field.name, type=field.type,
                   measure=(field_metadata(field, TYPE_NAME_KEY) or "").endswith(" MEASURE"))
            for (schema, table), fields in flight_tables(served.servers.flight_port).items()
            if schema == served.schema_name for field in fields]


def _flight_information_schema(served: Served) -> list[Listed]:
    """``information_schema.columns`` read over Flight; each column's Arrow type is its ``GetTables`` one."""
    types = {(c.table, c.column): c.type for c in _flight_tables(served)}
    rows = flight_run(served.servers.flight_port, "SELECT * FROM information_schema.columns").to_pylist()
    return [Listed(table=r["table_name"], column=r["column_name"], type=types[(r["table_name"], r["column_name"])],
                   measure=r["column_kind"] == "MEASURE")
            for r in rows if r["table_schema"] == served.schema_name]


# --------------------------------------------------------------------------- #
# Selecting what is listed
# --------------------------------------------------------------------------- #
def _selections(served: Served, listed: Listed) -> list[tuple[str, str]]:
    """Each (statement, conformance) ``listed`` must answer."""
    relation = f'{served.schema_name}.{listed.table}'
    bare = f'SELECT "{listed.column}" FROM {relation}'
    if not listed.measure:
        return [(bare, conformance) for conformance in CONFORMANCES]
    return [*((f'SELECT AGG("{listed.column}") FROM {relation}', conformance) for conformance in CONFORMANCES),
            (bare, SLAYER)]


def _select_pg(served: Served, listed: Listed, sql: str, conformance: str) -> str | None:
    result = _pg(served, sql, conformance=conformance)
    if not result.rows and (served.populated or listed.measure):
        return "no rows"
    if result.type_codes != [listed.type]:
        return f"OID {result.type_codes} != listed {listed.type}"
    return None


def _select_flight(served: Served, listed: Listed, sql: str, conformance: str) -> str | None:
    result = flight_run(served.servers.flight_port, sql, conformance=conformance)
    if result.num_rows == 0 and (served.populated or listed.measure):
        return "no rows"
    got: pa.DataType = result.schema.field(0).type
    return None if got == listed.type else f"Arrow {got} != listed {listed.type}"


def _check_all(served: Served, advertised: list[Listed],
               select: Callable[[Served, Listed, str, str], str | None]) -> None:
    """Every listed column answers each of its selections; every failure is reported together."""
    listed = [c.column for c in advertised if c.table == served.table]
    assert listed == [*served.fields, *served.measures], f"{served.table} lists {listed}"
    assert [c.column for c in advertised if c.table == served.table and c.measure] == list(served.measures)
    failures = []
    for column in advertised:
        for sql, conformance in _selections(served, column):
            try:
                problem = select(served, column, sql, conformance)
            except Exception as exc:  # noqa: BLE001 — every failure is reported together
                problem = f"{type(exc).__name__}: {str(exc)[:300]}"
            if problem is not None:
                failures.append(f"[{conformance}] {sql}: {problem}")
    assert not failures, "\n".join(failures)


class TestEveryListedColumnIsSelectable:
    def test_pg_information_schema_columns(self, served: Served) -> None:
        _check_all(served, _information_schema(served), _select_pg)

    def test_pg_attribute(self, served: Served) -> None:
        _check_all(served, _pg_attribute(served), _select_pg)

    def test_flight_get_tables_schemas(self, served: Served) -> None:
        _check_all(served, _flight_tables(served), _select_flight)

    def test_flight_information_schema_columns(self, served: Served) -> None:
        _check_all(served, _flight_information_schema(served), _select_flight)

    def test_a_measure_is_listed_with_its_base_type(self, scott: Served) -> None:
        kinds = _kinds(scott)
        assert kinds[("emp", "emp_count")] == ("int8", "MEASURE")
        assert kinds[("emp", "deptno")][1] == "FIELD"


# --------------------------------------------------------------------------- #
# Fields of a joined dataset
# --------------------------------------------------------------------------- #
#: Per-record rows of ``SELECT teams.label FROM things``: a to-one column once per thing.
TEAM_LABELS = Counter({1: "red", 2: "blue"}[t["team_id"]] for t in THINGS)
LISTINGS = {"information_schema": _information_schema, "pg_attribute": _pg_attribute,
            "flight GetTables": _flight_tables}


def _flight(served: Served, sql: str) -> list[tuple[Any, ...]]:
    return flight_rows(flight_run(served.servers.flight_port, sql))


class TestFanningAndToOneDimensions:
    def test_pg_returns_one_row_per_thing_for_a_to_one_column(self, mixed: Served) -> None:
        assert Counter(r[0] for r in _pg(mixed, "SELECT teams.label FROM things").rows) == TEAM_LABELS

    def test_flight_returns_one_row_per_thing_for_a_to_one_column(self, mixed: Served) -> None:
        assert Counter(r[0] for r in _flight(mixed, "SELECT teams.label FROM things")) == TEAM_LABELS

    @pytest.mark.parametrize("listing", LISTINGS)
    def test_a_joined_dataset_s_fields_are_not_listed(self, mixed: Served, listing: str) -> None:
        columns = [c.column for c in LISTINGS[listing](mixed) if c.table == "things"]
        assert columns == [*THING_FIELDS, *THING_MEASURES]

    def test_pg_refuses_a_fanning_column_as_raw_rows(self, mixed: Served) -> None:
        with pytest.raises(Exception, match="DistinctDimensionValuesError"):
            _pg(mixed, "SELECT parts.qty FROM things")

    def test_flight_refuses_a_fanning_column_as_raw_rows(self, mixed: Served) -> None:
        with pytest.raises(Exception, match="DistinctDimensionValuesError"):
            _flight(mixed, "SELECT parts.qty FROM things")

    @pytest.mark.parametrize("wire", ["pg", "flight"])
    def test_a_fanning_column_still_groups(self, mixed: Served, wire: str) -> None:
        sql = "SELECT parts.qty, COUNT(*) FROM things GROUP BY parts.qty"
        rows = _pg(mixed, sql).rows if wire == "pg" else _flight(mixed, sql)
        assert sorted(rows, key=str) == sorted([(qty, 1) for _, _, qty in PARTS] + [(None, 1)], key=str)

    def test_select_star_returns_the_relation_s_own_fields(self, mixed: Served) -> None:
        result = _pg(mixed, "SELECT * FROM things")
        assert result.columns == [*THING_FIELDS, *THING_MEASURES]
        assert len(result.rows) == len(THINGS)

    @pytest.mark.parametrize("schema", ["public", DS])
    def test_metabase_left_join_subquery(self, mixed: Served, schema: str) -> None:
        sql = (f'SELECT "Teams"."label" AS "Teams__label" FROM "{schema}"."things" '
               f'LEFT JOIN (SELECT * FROM "{schema}"."teams") AS "Teams" '
               f'ON "{schema}"."things"."team_id" = "Teams"."id"')
        result = _pg(mixed, sql)
        assert result.columns == ["Teams__label"]
        assert Counter(r[0] for r in result.rows) == TEAM_LABELS


class TestListColumnsInTheCatalog:
    def test_list_column_is_listed_as_text(self, mixed: Served) -> None:
        rows = _pg(mixed, "SELECT table_name, column_name, data_type FROM information_schema.columns "
                          f"WHERE table_schema = '{DS}'").rows
        advertised = {(t, c): d for t, c, d in rows}
        assert advertised[("contractors", "skills")] == "text"
        assert advertised[("things", "tags")] == "text"

    def test_flight_lists_a_list_column_as_text(self, mixed: Served) -> None:
        types = {(c.table, c.column): c.type for c in _flight_tables(mixed)}
        assert types[("contractors", "skills")] == pa.utf8()
        assert types[("things", "tags")] == pa.utf8()
