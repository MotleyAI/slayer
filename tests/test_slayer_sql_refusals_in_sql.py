"""Spec: lang/entry-point › A refusal of a statement names its place and its fix in SQL."""

from __future__ import annotations

import asyncio
import re
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import psycopg
import pyarrow as pa
import pytest
from pydantic import BaseModel

from slayer.core.errors import SlayerError
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.engine.slayer_sql import describe_slayer_sql
from tests._dev2172_fixtures import Servers
from tests._ossie_l3_binding_fixtures import retail_store
from tests._slayer_sql_doors import DOORS, door_refusal
from tests._slayer_sql_fixtures import MODULE_LOOP, OSSIE, OSSIE_L2_ERROR, error, run, scott_fixtures, seal_database
from tests._slayer_sql_surfaces import open_store, scott_store
from tests._wire_fixtures import flight_run, flight_schema, pg_describe, pg_error, scott_servers

backend, scott = scott_fixtures()

#: The keys of a query object a statement does not spell; ``order`` only as a word of its own, not ``ORDER BY``.
JSON_KEYS = re.compile(r"\b(dimensions|time_dimensions|metrics|filters|population|distinct_dimension_values|"
                       r"source_queries)\b|(?<!in )\border\b(?! by)")
#: A native location: a part kind of the query object, then its name.
NATIVE_PLACE = re.compile(r"^(metric|dimension|time dimension|transform|filter|order item|stage)\b")

TIME_AXIS_SUMMARY = "TimeAxisError: The transform requires an unambiguous time dimension."
PARTITION_SUMMARY = "PartitionKeyError: The partition_by field 'job' is not a query dimension."
POSITION_SUMMARY = ("PositionTypingError: This metric references row-level sal, not available at the query grain "
                    "(not among the query dimensions).")
TIME_AXIS_FIX = ("date_trunc(", "GROUP BY", "main_time_dimension")
TRANSFORM = "SELECT deptno, cumsum(sum_sal) FROM scott_model.emp GROUP BY deptno"


class Case(BaseModel):
    """A refused statement, its native summary line, the part it is placed at and the words its fix holds."""

    text: str
    summary: str
    place: str
    fix: tuple[str, ...]


CASES = {
    "a transform with no time axis": Case(text=TRANSFORM, summary=TIME_AXIS_SUMMARY, place="cumsum(sum_sal)",
                                          fix=TIME_AXIS_FIX),
    "a partition key not in GROUP BY": Case(
        text="SELECT deptno, sum(sal, partition_by=job) AS x FROM scott_model.emp GROUP BY deptno",
        summary=PARTITION_SUMMARY, place="x", fix=("GROUP BY", "job", "deptno")),
    "a row-level reference beside a measure": Case(
        text="SELECT deptno, AGG(sum_sal) + sal FROM scott_model.emp GROUP BY deptno", summary=POSITION_SUMMARY,
        place="AGG(sum_sal) + sal", fix=("GROUP BY", "sal", "aggregate")),
    "a refusal inside a CTE": Case(
        text="WITH t AS (SELECT deptno, cumsum(sum_sal) AS c FROM scott_model.emp GROUP BY deptno) SELECT * FROM t",
        summary=TIME_AXIS_SUMMARY, place="c", fix=TIME_AXIS_FIX),
    "a refusal inside a subquery": Case(
        text="SELECT * FROM (SELECT deptno, cumsum(sum_sal) AS c FROM scott_model.emp GROUP BY deptno) t",
        summary=TIME_AXIS_SUMMARY, place="c", fix=TIME_AXIS_FIX),
    "a refusal in a set operation's input": Case(
        text="SELECT deptno, cumsum(sum_sal) AS c FROM scott_model.emp GROUP BY deptno "
             "UNION ALL SELECT deptno, 1 AS c FROM scott_model.dept",
        summary=TIME_AXIS_SUMMARY, place="c", fix=TIME_AXIS_FIX),
    "a WHERE condition": Case(
        text="SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp WHERE cumsum(sal) > 0 GROUP BY deptno",
        summary=TIME_AXIS_SUMMARY, place="cumsum(sal) > 0", fix=TIME_AXIS_FIX),
    "a HAVING condition": Case(
        text="SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno HAVING cumsum(sum_sal) > 0",
        summary=TIME_AXIS_SUMMARY, place="cumsum(sum_sal) > 0", fix=TIME_AXIS_FIX),
    "an ORDER BY item": Case(
        text="SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno ORDER BY cumsum(sum_sal)",
        summary=TIME_AXIS_SUMMARY, place="cumsum(sum_sal)", fix=TIME_AXIS_FIX),
}

#: Each native refusal's text today, byte for byte.
NATIVE = {
    "a transform with no time axis": (
        {"population": "emp", "dimensions": ["emp.deptno"], "metrics": ["cumsum(emp.sum_sal)"]},
        f"{TIME_AXIS_SUMMARY}\n  at transform 'cumsum'\n  suggestion: Add a single time_dimensions entry, or set "
        "main_time_dimension to select among multiple time dimensions."),
    "a partition key not in the dimensions": (
        {"population": "emp", "dimensions": ["emp.deptno"],
         "metrics": [{"metric": "sum(emp.sal, partition_by=emp.job)", "alias": "x"}]},
        f"{PARTITION_SUMMARY}\n  at metric 'x'\n  suggestion: Add it to dimensions/time_dimensions, or choose one of: "
        "deptno."),
    "a row-level reference beside a measure": (
        {"population": "emp", "dimensions": ["emp.deptno"], "metrics": ["AGG(emp.sum_sal) + emp.sal"]},
        f"{POSITION_SUMMARY}\n  at metric 'emp.sum_sal_sal'\n  suggestion: Add the row-level reference to the query "
        "dimensions, or aggregate it."),
    "a joined population's partition key not in the dimensions": (
        {"population": {"dataset": "dept", "alias": "d",
                        "joins": [{"type": "inner", "dataset": "emp", "alias": "e", "on": "e.deptno = d.deptno"}]},
         "dimensions": ["d.dname"], "metrics": [{"metric": "sum(e.sal, partition_by=e.job)", "alias": "x"}]},
        "PartitionKeyError: The partition_by field 'e__job' is not a query dimension.\n  at metric 'x'\n  suggestion: "
        "Add it to dimensions/time_dimensions, or choose one of: d__dname."),
}
OSSIE_L2_TEXT = ("OssieL2RefusalError: sum_sal: a bare measure is evaluated as AGG of it only under the slayer "
                 "conformance\n  at SELECT\n  suggestion: AGG(sum_sal)")
OSSIE_L3_TEXT = ("OssieQueryError: E_NAME_NOT_FOUND: 'orders.no_such_metric' names no field or metric of the model "
                 "'wide_table'\n  suggestion: reference a field or metric as dataset.name, or a model-scoped metric by "
                 "its bare name")


class Parts(BaseModel):
    """A refusal's summary line, place (after ``at``) and fix (after ``suggestion:``)."""

    summary: str
    place: str | None
    fix: str | None

    def key(self) -> tuple[str, str | None, str | None]:
        return self.summary, self.place, self.fix


def parts_of(text: str) -> Parts:
    lines = text.splitlines()
    return Parts(summary=lines[0],
                 place=next((line.removeprefix("  at ") for line in lines if line.startswith("  at ")), None),
                 fix=next((line.removeprefix("  suggestion: ") for line in lines if line.startswith("  suggestion: ")),
                          None))


def _from(text: str, summary: str) -> Parts:
    """The refusal ``summary`` heads, inside a door's wider message (Flight's transport detail cut)."""
    start = text.find(summary.split(":", 1)[0] + ":")
    assert start >= 0, text
    return parts_of(text[start:].split(". Detail: ", 1)[0])


def assert_in_sql(parts: Parts, case: Case) -> None:
    assert parts.summary == case.summary, parts.summary
    assert parts.place is not None, parts.summary
    assert re.search(rf"(?<![\w.]){re.escape(case.place)}(?![\w(])", parts.place), parts.place
    assert NATIVE_PLACE.match(parts.place) is None, parts.place
    assert "sum_sal_sal" not in parts.place
    assert parts.fix is not None
    for token in case.fix:
        assert token in parts.fix, (token, parts.fix)
    for line in (parts.place, parts.fix):
        assert JSON_KEYS.search(line) is None, line


async def _engine_refusal(engine: SlayerQueryEngine, text: str, **kwargs: Any) -> str:
    with pytest.MonkeyPatch.context() as patch:
        seal_database(patch)
        with pytest.raises(SlayerError) as raised:
            await run(engine, text, **kwargs)
    return str(raised.value)


# --------------------------------------------------------------------------- #
# The engine: run, dry run, explain, describe
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("path", ["run", "dry run", "explain"])
@pytest.mark.parametrize("name", CASES)
async def test_a_refusal_names_its_place_and_fix_in_sql(scott: SlayerQueryEngine, name: str, path: str) -> None:
    case = CASES[name]
    kwargs = {"dry_run": True} if path == "dry run" else {"explain": True} if path == "explain" else {}
    assert_in_sql(parts_of(await _engine_refusal(scott, case.text, **kwargs)), case)


#: Refused statements and the select item each refusal is placed at.
PLACED = {
    "an aliased time bucket of a text field": (
        "SELECT date_trunc('month', ename) AS m, AGG(emp_count) AS n FROM scott_model.emp GROUP BY 1", "m"),
    "an unaliased time bucket of a text field": (
        "SELECT date_trunc('month', ename), AGG(emp_count) AS n FROM scott_model.emp GROUP BY 1",
        "date_trunc('month', ename)"),
    "a partition bucket not grouped by": (
        "SELECT deptno, cumsum(sum(sal, partition_by=plus(date_trunc('year', hiredate), "
        "date_trunc('month', hiredate)))) AS c FROM scott_model.emp GROUP BY 1", "c"),
    "a ranking partition key not grouped by": (
        "SELECT deptno, rank(sum_sal, partition_by=job, direction='desc') AS r FROM scott_model.emp GROUP BY 1", "r"),
    "a refusal inside a CTE with no FROM": (
        "WITH c AS (SELECT dept.dname, change(AGG(emp.sum_sal)) AS ch GROUP BY 1) SELECT * FROM c", "ch"),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", PLACED)
async def test_a_refusal_is_placed_at_its_select_item(scott: SlayerQueryEngine, name: str) -> None:
    text, place = PLACED[name]
    parts = parts_of(await _engine_refusal(scott, text))
    assert parts.place is not None, parts.summary
    assert parts.place == place, parts.place


#: A joined statement whose partition key is not grouped by, each fix naming the fields as the statement wrote them.
JOINED_FROM = ("WITH c AS (SELECT deptno, job, sal FROM scott_model.emp WHERE sal > 0) SELECT d.dname, {item} "
               "FROM scott_model.dept d JOIN c ON c.deptno = d.deptno GROUP BY 1")
JOINED_FIXES = {
    "an aggregate": ("sum(c.sal, partition_by=c.job) AS x", "Add c.job to GROUP BY, or partition by one of: d.dname."),
    "a ranking": ("SUM(c.sal) AS s, rank(SUM(c.sal), partition_by=c.job, direction='desc') AS r",
                  "Add c.job to GROUP BY, or partition by one of: d.dname."),
    "a row-level reference beside an aggregate": ("SUM(c.sal) + c.sal AS x",
                                                  "Add c.sal to GROUP BY, or aggregate it."),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", JOINED_FIXES)
async def test_a_joined_statements_fix_names_fields_as_written(scott: SlayerQueryEngine, name: str) -> None:
    item, fix = JOINED_FIXES[name]
    assert parts_of(await _engine_refusal(scott, JOINED_FROM.format(item=item))).fix == fix


@MODULE_LOOP
@pytest.mark.parametrize("name", CASES)
async def test_a_described_statement_is_refused_in_sql(scott: SlayerQueryEngine, name: str) -> None:
    case = CASES[name]
    with pytest.MonkeyPatch.context() as patch:
        seal_database(patch)
        with pytest.raises(SlayerError) as raised:
            await describe_slayer_sql(scott, case.text, data_source=None, conformance="slayer")
    assert_in_sql(parts_of(str(raised.value)), case)


@MODULE_LOOP
@pytest.mark.parametrize("name", CASES)
async def test_the_error_type_is_the_native_refusals(scott: SlayerQueryEngine, name: str) -> None:
    case = CASES[name]
    with pytest.raises(error(case.summary.split(":", 1)[0])):
        await run(scott, case.text)


@MODULE_LOOP
@pytest.mark.parametrize("name", NATIVE)
async def test_a_native_querys_refusal_is_unchanged(scott: SlayerQueryEngine, name: str) -> None:
    query, text = NATIVE[name]
    with pytest.raises(SlayerError) as raised:
        await scott.execute(query)
    assert str(raised.value) == text


@MODULE_LOOP
async def test_an_ossie_l2_refusal_is_unchanged(scott: SlayerQueryEngine) -> None:
    with pytest.raises(error(OSSIE_L2_ERROR)) as raised:
        await run(scott, "SELECT deptno, sum_sal FROM scott_model.emp", conformance=OSSIE)
    assert str(raised.value) == OSSIE_L2_TEXT


async def test_an_ossie_query_error_is_unchanged(tmp_path: Path) -> None:
    engine = SlayerQueryEngine(storage=await retail_store(tmp_path))
    with pytest.raises(SlayerError) as raised:
        await engine.execute({"metrics": ["orders.no_such_metric"]}, conformance=OSSIE)
    assert str(raised.value) == OSSIE_L3_TEXT


# --------------------------------------------------------------------------- #
# Every door: MCP, REST, the CLI, the Python client
# --------------------------------------------------------------------------- #
@pytest.fixture(scope="module")
def scott_base(tmp_path_factory: pytest.TempPathFactory) -> Path:
    base = tmp_path_factory.mktemp("refusals_in_sql")
    asyncio.run(scott_store(base))
    return base


def _flat(text: str) -> str:
    return " ".join(text.split())


@pytest.mark.parametrize("dry_run", [False, True], ids=["run", "dry run"])
@pytest.mark.parametrize("door", DOORS)
async def test_every_door_carries_the_same_place_and_fix(scott_base: Path, monkeypatch: pytest.MonkeyPatch,
                                                         door: str, dry_run: bool) -> None:
    case = CASES["a transform with no time axis"]
    engine = SlayerQueryEngine(storage=open_store(scott_base))
    try:
        expected = await _engine_refusal(engine, case.text)
    finally:
        engine.close()
    assert_in_sql(parts_of(expected), case)
    refused = await door_refusal(door, scott_base, case.text, monkeypatch=monkeypatch, dry_run=dry_run)
    assert refused.error == "TimeAxisError"
    assert _flat(expected) in _flat(refused.text)


# --------------------------------------------------------------------------- #
# The Postgres wire and Flight SQL
# --------------------------------------------------------------------------- #
@pytest.fixture(scope="module")
def servers(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Servers]:
    with scott_servers(tmp_path_factory.mktemp("refusals_in_sql_wire")) as running:
        yield running


def test_both_wires_carry_the_same_place_and_fix(servers: Servers) -> None:
    case = CASES["a transform with no time axis"]
    simple = pg_error(servers.pg_port, case.text).diag.message_primary or ""
    with pytest.raises(psycopg.Error) as described:
        pg_describe(servers.pg_port, case.text)
    with pytest.raises(pa.ArrowInvalid) as flown:
        flight_run(servers.flight_port, case.text)
    with pytest.raises(pa.ArrowInvalid) as schema:
        flight_schema(servers.flight_port, case.text)
    found = [simple, described.value.diag.message_primary or "", str(flown.value), str(schema.value)]
    keys = set()
    for text in found:
        parts = _from(text, case.summary)
        assert_in_sql(parts, case)
        keys.add(parts.key())
    assert len(keys) == 1, keys
