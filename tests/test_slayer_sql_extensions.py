"""Spec: lang/extensions › settings, item metadata, ``WITH EXTEND``, ``NULLS DEFAULT``, root-less statements,
``native_names``, value literals, and where a ``WITH (…)`` attaches."""

from __future__ import annotations

import contextlib
import datetime
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

import pytest
import sqlglot

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.errors import NoRowSourceError, SlayerSqlSyntaxError, SlayerSqlValueError
from slayer.core.field_expression import OSSIE_SQL
from slayer.core.models import DatasetField, DatasetRelationship, DatasourceConfig, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.engine.slayer_sql import convert
from slayer.storage.yaml_storage import YAMLStorage
from tests._dev2243_fixtures import store_document
from tests._engine_helpers import owned_query_engine
from tests._ossie_gate_fixtures import QUERY_DS, Placement, model_text
from tests._slayer_sql_fixtures import (
    BASE_ERROR,
    MODULE_LOOP,
    SYNTAX_ERROR,
    Backend,
    assert_rows,
    converted,
    error,
    parse_statement,
    refused,
    result_rows,
    run,
    scott_engine,
    scott_fixtures,
)
from tests._tier2_connect import minimal_fields

backend, scott = scott_fixtures()
COUNT = "AGG(emp.emp_count) AS n"


async def _key_refusal(engine: SlayerQueryEngine, text: str) -> str:
    """The message of ``text``'s typed refusal, which is no syntax error."""
    raised = await refused(engine, text, BASE_ERROR)
    assert not isinstance(raised, error(SYNTAX_ERROR)), raised
    return str(raised)


async def _rows(engine: SlayerQueryEngine, native: Any) -> list[tuple[Any, ...]]:
    return result_rows(await engine.execute(native))


# --------------------------------------------------------------------------- #
# Trailing settings set a query's settings
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_settings_convert_to_their_fields(scott: SlayerQueryEngine) -> None:
    [query] = await converted(scott, f"SELECT {COUNT} FROM scott_model.emp WITH (name = 'headcount', "
                                     "time_zone = 'UTC', whole_periods_only = TRUE, to_many_handling = 'error', "
                                     "variables = (d = 10))")
    assert query["name"] == "headcount"
    assert query["time_zone"] == "UTC"
    assert query["whole_periods_only"] is True
    assert query["to_many_handling"] == "error"
    assert query["variables"] == {"d": 10}


@MODULE_LOOP
@pytest.mark.parametrize(("select", "setting", "field", "value"), [
    (f"emp.hiredate, {COUNT}", "main_time_dimension = 'emp.hiredate'", "main_time_dimension", "emp.hiredate"),
    ("emp.job", "distinct_dimension_values = FALSE", "distinct_dimension_values", False),
    (COUNT, "population_inferred = TRUE", "population_inferred", True),
], ids=["main_time_dimension", "distinct_dimension_values", "population_inferred"])
async def test_every_setting_sets_its_field(scott: SlayerQueryEngine, select: str, setting: str, field: str,
                                            value: Any) -> None:
    query = (await converted(scott, f"SELECT {select} FROM scott_model.emp WITH ({setting})"))[-1]
    assert query[field] == value


@MODULE_LOOP
async def test_a_setting_applies_as_its_native_field_does(scott: SlayerQueryEngine, backend: str) -> None:
    text = f"SELECT {COUNT} FROM scott_model.emp WHERE emp.deptno = {{d}} WITH (variables = (d = 10))"
    assert_rows(await run(scott, text), [(3,)], backend=backend)
    assert_rows(await run(scott, text, variables={"d": 20}), [(5,)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize(("text", "key"), [
    (f"SELECT {COUNT} FROM scott_model.emp WITH (nosuch = 1)", "nosuch"),
    (f"SELECT {COUNT} FROM scott_model.emp WITH (time_zone = 'UTC', time_zone = 'UTC')", "time_zone"),
    (f"SELECT {COUNT} FROM scott_model.emp WITH (whole_periods_only = 'yes')", "whole_periods_only"),
    ("WITH s AS (SELECT emp.deptno FROM scott_model.emp WITH (name = 's')) SELECT s.deptno FROM s", "name"),
], ids=["unknown", "repeated", "wrong type", "name in a cte"])
async def test_refused_settings(scott: SlayerQueryEngine, text: str, key: str) -> None:
    assert key in await _key_refusal(scott, text)


# --------------------------------------------------------------------------- #
# Item metadata sets an entry's metadata
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_metadata_on_each_kind(scott: SlayerQueryEngine) -> None:
    [query] = await converted(scott, (
        "SELECT emp.deptno WITH (label = 'Department'), date_trunc('year', emp.hiredate) AS y "
        "WITH (date_range = ['1981', '1982']), AGG(emp.sum_sal) AS s WITH (label = 'Payroll', type = 'Float', "
        "meta = (unit = 'USD')) FROM scott_model.emp GROUP BY 1, 2"))
    [dimension] = query["dimensions"]
    [time_dimension] = query["time_dimensions"]
    [metric] = query["metrics"]
    assert dimension["label"] == "Department"
    assert time_dimension["date_range"] == ["1981", "1982"]
    assert (metric["label"], metric["datatype"], metric["meta"]) == ("Payroll", "Float", {"unit": "USD"})


@MODULE_LOOP
async def test_a_date_trunc_item_kept_as_a_dimension(scott: SlayerQueryEngine) -> None:
    [query] = await converted(scott, "SELECT date_trunc('quarter', emp.hiredate) AS q WITH (dimension = TRUE), "
                                     "AGG(emp.emp_count) AS n FROM scott_model.emp GROUP BY 1")
    assert query["dimensions"] == [{"field": "date_trunc('quarter', emp.hiredate)", "alias": "q"}]
    assert "time_dimensions" not in query


@MODULE_LOOP
async def test_a_dimension_takes_no_date_range(scott: SlayerQueryEngine) -> None:
    message = await _key_refusal(scott, "SELECT date_trunc('quarter', emp.hiredate) AS q WITH (dimension = TRUE, "
                                        "date_range = '1981'), AGG(emp.emp_count) AS n FROM scott_model.emp GROUP BY 1")
    assert "date_range" in message


@MODULE_LOOP
async def test_metric_description(scott: SlayerQueryEngine) -> None:
    [query] = await converted(scott, f"SELECT {COUNT} WITH (description = 'Staff') FROM scott_model.emp")
    assert query["metrics"][0]["description"] == "Staff"


@MODULE_LOOP
async def test_date_range_restricts_the_buckets(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, "SELECT date_trunc('year', emp.hiredate) AS y WITH (date_range = '1981'), "
                                f"{COUNT} FROM scott_model.emp GROUP BY 1")
    assert_rows(response, [(datetime.datetime(1981, 1, 1), 10)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize(("text", "item"), [
    ("SELECT emp.deptno WITH (date_range = '1981') FROM scott_model.emp", "emp.deptno"),
    ("SELECT AGG(emp.sum_sal) WITH (date_range = '1981') FROM scott_model.emp", "AGG(emp.sum_sal)"),
    ("SELECT emp.deptno WITH (meta = (a = 1)) FROM scott_model.emp", "emp.deptno"),
    ("SELECT emp.deptno WITH (nosuch = 1) FROM scott_model.emp", "emp.deptno"),
    ("SELECT emp.deptno WITH (label = 'a', label = 'b') FROM scott_model.emp", "emp.deptno"),
], ids=["date_range on a dimension", "date_range on a metric", "meta on a dimension", "unknown", "repeated"])
async def test_a_key_the_item_does_not_take(scott: SlayerQueryEngine, text: str, item: str) -> None:
    message = await _key_refusal(scott, text)
    key = text.split("WITH (")[1].split(" =")[0]
    assert key in message
    assert item in message


# --------------------------------------------------------------------------- #
# WITH EXTEND adds query-scoped metrics and relationships
# --------------------------------------------------------------------------- #
TOP_SAL = [(10, 5000), (20, 3000), (30, 2850)]
TOP_SAL_QUERY = "SELECT emp.deptno, AGG(emp.top_sal) AS t FROM scott_model.emp GROUP BY 1 ORDER BY 1"


@MODULE_LOOP
async def test_a_query_scoped_metric(scott: SlayerQueryEngine, backend: str) -> None:
    text = f"WITH EXTEND emp (METRIC top_sal AS max(sal)) {TOP_SAL_QUERY}"
    assert_rows(await run(scott, text), TOP_SAL, backend=backend)
    [query] = await converted(scott, text)
    [extension] = query["extensions"]
    [metric] = extension["metrics"]
    assert (extension["dataset"], metric["name"], metric["expression"]) == ("emp", "top_sal", "max(sal)")


@MODULE_LOOP
async def test_extension_metric_metadata(scott: SlayerQueryEngine) -> None:
    [query] = await converted(scott, "WITH EXTEND emp (METRIC top_sal AS max(sal) WITH (label = 'Top', "
                                     "description = 'Highest', type = 'Float', meta = (k = 1))) " + TOP_SAL_QUERY)
    [metric] = query["extensions"][0]["metrics"]
    assert {k: metric[k] for k in ("label", "description", "datatype", "meta")} == {
        "label": "Top", "description": "Highest", "datatype": "Float", "meta": {"k": 1}}


#: Each object form of an extension metric's expression → the expression it converts to.
EXPRESSIONS = {
    "shorthand": ("AS max(sal)", "max(sal)"),
    "sql only": ("WITH (expression = (sql = 'max(sal)'))", {"sql": "max(sal)"}),
    "sql plus dialects": (
        "WITH (expression = (sql = 'max(sal)', nonportable_dialects = [(dialect = 'ORACLE', expression = 'MAX(sal)')]))",
        {"sql": "max(sal)", "nonportable_dialects": [{"dialect": "ORACLE", "expression": "MAX(sal)"}]}),
    "the deprecated dialects key": (
        "WITH (expression = (sql = 'max(sal)', dialects = [(dialect = 'ORACLE', expression = 'MAX(sal)')]))",
        {"sql": "max(sal)", "nonportable_dialects": [{"dialect": "ORACLE", "expression": "MAX(sal)"}]}),
}


# An OSSIE_SQL_2026 entry is opaque: a query's own metric with no portable sql is refused like any non-native entry.
WITHOUT_PORTABLE_SQL = {
    "an ossie-only dialect entry":
        f"WITH (expression = (nonportable_dialects = [(dialect = '{OSSIE_SQL}', expression = 'max(sal)')]))",
    "a foreign dialect plus ossie":
        "WITH (expression = (nonportable_dialects = [(dialect = 'ORACLE', expression = 'MAX(sal)'), "
        f"(dialect = '{OSSIE_SQL}', expression = 'max(sal)')]))",
}


@MODULE_LOOP
@pytest.mark.parametrize("form", sorted(WITHOUT_PORTABLE_SQL))
async def test_an_extension_metric_with_no_portable_sql_is_refused(scott: SlayerQueryEngine, form: str) -> None:
    text = f"WITH EXTEND emp (METRIC top_sal {WITHOUT_PORTABLE_SQL[form]}) {TOP_SAL_QUERY}"
    with pytest.raises(SlayerSqlValueError, match="only sql is evaluated"):
        await run(scott, text)


@MODULE_LOOP
@pytest.mark.parametrize("form", sorted(EXPRESSIONS))
async def test_an_extension_metric_expression(scott: SlayerQueryEngine, backend: str, form: str) -> None:
    spelling, expression = EXPRESSIONS[form]
    text = f"WITH EXTEND emp (METRIC top_sal {spelling}) {TOP_SAL_QUERY}"
    [query] = await converted(scott, text)
    assert query["extensions"][0]["metrics"][0]["expression"] == expression
    assert_rows(await run(scott, text), TOP_SAL, backend=backend)


@MODULE_LOOP
async def test_a_query_scoped_relationship(scott: SlayerQueryEngine, backend: str) -> None:
    text = ("WITH EXTEND emp (RELATIONSHIP home TO dept ON (deptno) = (deptno)) SELECT emp.ename, "
            "emp.home.dname AS home FROM scott_model.emp WHERE emp.ename = 'SMITH'")
    assert_rows(await run(scott, text), [("SMITH", "RESEARCH")], backend=backend)
    [query] = await converted(scott, text)
    [relationship] = query["extensions"][0]["relationships"]
    assert {k: relationship[k] for k in ("name", "to", "from_columns", "to_columns")} == {
        "name": "home", "to": "dept", "from_columns": ["deptno"], "to_columns": ["deptno"]}


async def test_an_extended_dataset_follows_a_relationship_another_model_declares(backend: Backend,
                                                                                 tmp_path: Path) -> None:
    solo = SlayerDataset(
        name="solo", data_source=QUERY_DS, source=Placement(engine=backend).source("scott", "dept"),
        fields=[DatasetField(name="deptno", datatype=DataType.INTEGER)], primary_key=["deptno"],
        relationships=[DatasetRelationship(to="dept", from_columns=["deptno"], to_columns=["deptno"],
                                           cardinality=RelationshipCardinality.MANY_TO_ONE)])
    async with scott_engine(backend, tmp_path) as engine:
        await engine.storage.save_dataset(solo, _validate=False)
        response = await run(engine, "WITH EXTEND dept (METRIC n AS count(dept.*)) SELECT d.deptno, COUNT(*) AS k "
                                     "FROM scott_model.dept d CROSS JOIN UNNEST(d.solo) AS s GROUP BY 1 ORDER BY 1")
    assert_rows(response, [(10, 1), (20, 1), (30, 1), (40, 1)], backend=backend)


@MODULE_LOOP
async def test_a_query_scoped_relationship_in_a_limited_derived_table(scott: SlayerQueryEngine) -> None:
    # A new edge: a same-keys one is named after the existing edge in a stage (DEV-2569).
    text = ("SELECT d.dname FROM (WITH EXTEND emp (RELATIONSHIP odd TO dept ON (empno) = (deptno)) "
            "SELECT e.odd.dname FROM scott_model.emp e LIMIT 2) d")
    assert [tuple(r.values()) for r in (await run(scott, text)).data] == [(None,), (None,)]
    stage, _final = await converted(scott, text)
    assert [r["name"] for r in stage["extensions"][0]["relationships"]] == ["odd"]


@MODULE_LOOP
async def test_settings_of_a_limited_cte_carrying_measures(scott: SlayerQueryEngine) -> None:
    text = ("WITH s AS (SELECT * FROM scott_model.emp ORDER BY empno LIMIT 3 WITH (time_zone = 'UTC')) "
            "SELECT AGG(s.sum_sal) AS t FROM s")
    stage, _final = await converted(scott, text)
    assert (stage["name"], stage["time_zone"]) == ("s", "UTC")
    assert [tuple(r.values()) for r in (await run(scott, text)).data] == [(3650,)]


@MODULE_LOOP
async def test_a_query_scoped_relationship_in_a_limited_correlated_subquery(scott: SlayerQueryEngine) -> None:
    text = ("SELECT d.dname FROM scott_model.dept d WHERE EXISTS (WITH EXTEND emp (RELATIONSHIP odd TO dept ON "
            "(empno) = (deptno)) SELECT e.odd.dname FROM scott_model.emp e WHERE e.deptno = d.deptno ORDER BY e.ename "
            "LIMIT 1) ORDER BY d.dname")
    stages = await converted(scott, text)
    names = [r["name"] for s in stages for e in s.get("extensions", []) if e["dataset"] == "emp"
             for r in e["relationships"]]
    assert names == ["odd"]
    assert [tuple(r.values()) for r in (await run(scott, text)).data] == [("ACCOUNTING",), ("RESEARCH",), ("SALES",)]


@MODULE_LOOP
async def test_relationship_settings(scott: SlayerQueryEngine) -> None:
    [query] = await converted(scott, (
        "WITH EXTEND emp (RELATIONSHIP TO dept ON (deptno) = (deptno) WITH (join_type = 'inner', "
        "cardinality = 'many_to_one', trusted = TRUE, description = 'Home', meta = (k = 'v'))) "
        "SELECT emp.ename FROM scott_model.emp"))
    [relationship] = query["extensions"][0]["relationships"]
    assert "name" not in relationship
    assert {k: relationship[k] for k in ("join_type", "trusted", "description", "meta")} == {
        "join_type": "inner", "trusted": True, "description": "Home", "meta": {"k": "v"}}
    assert relationship["cardinality"] == "many_to_one"


@MODULE_LOOP
async def test_an_extend_reaches_each_alias_of_its_dataset_in_a_join(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, "WITH EXTEND emp (METRIC top_sal AS max(sal)) SELECT d.dname, AGG(e.top_sal) AS t "
                                "FROM scott_model.emp e JOIN scott_model.dept d ON e.deptno = d.deptno "
                                "GROUP BY d.dname ORDER BY d.dname")
    assert_rows(response, [("ACCOUNTING", 5000), ("RESEARCH", 3000), ("SALES", 2850)], backend=backend)


@MODULE_LOOP
async def test_an_extend_in_a_cte_extends_that_stage_only(scott: SlayerQueryEngine, backend: str) -> None:
    text = ("WITH s AS (WITH EXTEND emp (METRIC top_sal AS max(sal)) SELECT emp.deptno, AGG(emp.top_sal) AS t "
            "FROM scott_model.emp GROUP BY 1) SELECT s.deptno, s.t FROM s ORDER BY 1")
    assert_rows(await run(scott, text), TOP_SAL, backend=backend)
    *stages, final = await converted(scott, text)
    assert [s["extensions"][0]["dataset"] for s in stages] == ["emp"]
    assert "extensions" not in final
    await _key_refusal(scott, "WITH s AS (WITH EXTEND emp (METRIC top_sal AS max(sal)) SELECT emp.deptno "
                              "FROM scott_model.emp) SELECT AGG(emp.top_sal) FROM scott_model.emp")


@MODULE_LOOP
@pytest.mark.parametrize(("text", "entry"), [
    ("WITH EXTEND emp (METRIC a AS max(sal)), EXTEND emp (METRIC b AS min(sal)) " + TOP_SAL_QUERY, "emp"),
    ("WITH EXTEND emp (METRIC m WITH (expression = ())) " + TOP_SAL_QUERY, "m"),
    ("WITH EXTEND emp (METRIC m AS max(sal) WITH (expression = (sql = 'max(sal)'))) " + TOP_SAL_QUERY, "m"),
], ids=["extended twice", "an empty expression map", "both spellings"])
async def test_refused_extensions(scott: SlayerQueryEngine, text: str, entry: str) -> None:
    assert entry in await _key_refusal(scott, text)


@MODULE_LOOP
async def test_an_entry_the_native_extension_refuses_fails_with_the_native_error(scott: SlayerQueryEngine) -> None:
    text = "WITH EXTEND emp (METRIC sum_sal AS max(sal)) " + TOP_SAL_QUERY
    native = {"population": "emp", "extensions": [{"dataset": "emp", "metrics": [{"name": "sum_sal",
                                                                                   "expression": "max(sal)"}]}],
              "metrics": ["emp.sum_sal"]}
    with pytest.raises(Exception) as want:
        await scott.execute(native)
    with pytest.raises(Exception) as got:
        await run(scott, text)
    assert type(got.value) is type(want.value)


# --------------------------------------------------------------------------- #
# NULLS DEFAULT leaves the NULL placement to the native default
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_nulls_default_converts_to_no_placement(scott: SlayerQueryEngine) -> None:
    text = "SELECT emp.deptno, AGG(emp.sum_comm) AS c FROM scott_model.emp GROUP BY 1 ORDER BY c DESC NULLS DEFAULT"
    [query] = await converted(scott, text)
    [order] = query["order"]
    assert "nulls" not in order
    deptnos = [row[0] for row in result_rows(await run(scott, text))]
    assert deptnos[0] == 30
    assert sorted(deptnos[1:]) == [10, 20]


@MODULE_LOOP
async def test_an_omitted_placement_keeps_layer1s(scott: SlayerQueryEngine) -> None:
    [query] = await converted(scott, "SELECT emp.deptno, AGG(emp.sum_comm) AS c FROM scott_model.emp GROUP BY 1 "
                                     "ORDER BY c DESC, emp.deptno NULLS LAST")
    assert [o["nulls"] for o in query["order"]] == ["first", "last"]


# --------------------------------------------------------------------------- #
# A statement with no FROM is a root-less query
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_root_less_metrics(scott: SlayerQueryEngine, backend: str) -> None:
    text = f"SELECT {COUNT}, count(dept.*) AS d"
    assert_rows(await run(scott, text), [(14, 4)], backend=backend)
    [query] = await converted(scott, text)
    assert "population" not in query


@MODULE_LOOP
async def test_a_root_less_literal_is_one_row_in_sql_only(scott: SlayerQueryEngine, backend: str) -> None:
    with pytest.raises(NoRowSourceError):
        await scott.execute({"metrics": [{"metric": "1", "alias": "one"}]})
    assert_rows(await run(scott, "SELECT 1 AS one"), [(1,)], backend=backend)


@MODULE_LOOP
async def test_root_less_dimension_and_metric(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, f"SELECT emp.deptno, {COUNT} GROUP BY 1 ORDER BY 1")
    assert_rows(response, [(10, 3), (20, 5), (30, 6)], backend=backend)


#: Root-less statement → the native query with no population it equals.
ROOT_LESS = {
    "inferred dimension-only": ("SELECT DISTINCT emp.deptno ORDER BY 1", {
        "dimensions": ["emp.deptno"], "order": [{"field": "emp.deptno"}]}),
    "metric-only": ("SELECT AGG(emp.sum_sal) AS s", {"metrics": [{"metric": "AGG(emp.sum_sal)", "alias": "s"}]}),
    "mixed datasets": ("SELECT dept.dname, AGG(emp.emp_count) AS n ORDER BY 1", {
        "dimensions": ["dept.dname"], "metrics": [{"metric": "AGG(emp.emp_count)", "alias": "n"}],
        "order": [{"field": "dept.dname"}]}),
    "a literal beside dataset references": ("SELECT 1 AS one, AGG(emp.emp_count) AS n", {
        "metrics": [{"metric": "1", "alias": "one"}, {"metric": "AGG(emp.emp_count)", "alias": "n"}]}),
    # A dataset metric read by its dotted name is evaluated, as a native query reads it.
    "a dataset metric in an expression": ("SELECT emp.deptno, emp.sum_sal * 2 AS d ORDER BY 1", {
        "dimensions": ["emp.deptno"], "metrics": [{"metric": "emp.sum_sal * 2", "alias": "d"}],
        "order": [{"field": "emp.deptno"}]}),
    "an EXTEND metric of a dataset": ("WITH EXTEND dept (METRIC n AS count(dept.*)) SELECT dept.loc, dept.n * 1 AS k "
                                      "ORDER BY 1", {
        "extensions": [{"dataset": "dept", "metrics": [{"name": "n", "expression": "count(dept.*)"}]}],
        "dimensions": ["dept.loc"], "metrics": [{"metric": "dept.n * 1", "alias": "k"}],
        "order": [{"field": "dept.loc"}]}),
    "a dataset metric in another letter case": ("SELECT emp.deptno, EMP.SUM_SAL * 2 AS d ORDER BY 1", {
        "dimensions": ["emp.deptno"], "metrics": [{"metric": "EMP.SUM_SAL * 2", "alias": "d"}],
        "order": [{"field": "emp.deptno"}]}),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", sorted(ROOT_LESS))
async def test_a_root_less_statement_returns_the_native_rows(scott: SlayerQueryEngine, backend: str, name: str) -> None:
    text, native = ROOT_LESS[name]
    want = await _rows(scott, native)
    assert want
    assert_rows(await run(scott, text), want, backend=backend)
    assert "population" not in (await converted(scott, text))[-1]


#: A root-less subquery is the stage of its inferred rows.
ROOT_LESS_SUBQUERIES = {
    "exists": ("SELECT d.dname FROM scott_model.dept d WHERE EXISTS (SELECT emp.ename) ORDER BY d.dname",
               [("ACCOUNTING",), ("OPERATIONS",), ("RESEARCH",), ("SALES",)]),
    "in": ("SELECT d.dname FROM scott_model.dept d WHERE d.deptno IN (SELECT emp.deptno) ORDER BY d.dname",
           [("ACCOUNTING",), ("RESEARCH",), ("SALES",)]),
    "scalar": ("SELECT d.dname, (SELECT max(emp.sal)) AS m FROM scott_model.dept d ORDER BY d.dname",
               [("ACCOUNTING", 5000), ("OPERATIONS", 5000), ("RESEARCH", 5000), ("SALES", 5000)]),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", sorted(ROOT_LESS_SUBQUERIES))
async def test_a_root_less_subquery(scott: SlayerQueryEngine, backend: str, name: str) -> None:
    text, want = ROOT_LESS_SUBQUERIES[name]
    assert_rows(await run(scott, text), want, backend=backend)


# --------------------------------------------------------------------------- #
# A WITH attaches by its position, and after the last select item by its keys
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("text", [
    f"SELECT {COUNT} WITH (label = 'Headcount') FROM scott_model.emp WITH (time_zone = 'UTC')",
    f"SELECT {COUNT} WITH (label = 'Headcount') WITH (time_zone = 'UTC')",
], ids=["with from", "root-less"])
async def test_metadata_and_settings_in_one_statement(scott: SlayerQueryEngine, text: str) -> None:
    [query] = await converted(scott, text)
    assert query["metrics"][0]["label"] == "Headcount"
    assert query["time_zone"] == "UTC"


@MODULE_LOOP
async def test_metadata_on_several_items(scott: SlayerQueryEngine) -> None:
    [query] = await converted(scott, "SELECT emp.deptno AS d WITH (label = 'Dept'), emp.job WITH (label = 'Job'), "
                                     f"{COUNT} WITH (label = 'Staff') FROM scott_model.emp GROUP BY 1, 2")
    assert [d["label"] for d in query["dimensions"]] == ["Dept", "Job"]
    assert query["metrics"][0]["label"] == "Staff"


ITEM_KEYS = {"label": ("'x'", "x"), "description": ("'x'", "x"), "type": ("'Float'", "Float"),
             "meta": ("(a = 1)", {"a": 1})}
SETTINGS_KEYS = {"name": ("'q'", "q"), "main_time_dimension": ("'emp.hiredate'", "emp.hiredate"),
                 "whole_periods_only": ("TRUE", True), "distinct_dimension_values": ("FALSE", False),
                 "to_many_handling": ("'error'", "error"), "time_zone": ("'UTC'", "UTC"),
                 "variables": ("(d = 1)", {"d": 1}), "population_inferred": ("TRUE", True),
                 "native_names": ("TRUE", None)}


def test_the_item_and_settings_keys_are_disjoint() -> None:
    assert not set(ITEM_KEYS) & set(SETTINGS_KEYS)


@MODULE_LOOP
@pytest.mark.parametrize("key", sorted(ITEM_KEYS))
async def test_a_last_with_of_item_keys_is_metadata(scott: SlayerQueryEngine, key: str) -> None:
    value, want = ITEM_KEYS[key]
    [query] = await converted(scott, f"SELECT {COUNT} WITH ({key} = {value})")
    assert query["metrics"][0]["datatype" if key == "type" else key] == want


@MODULE_LOOP
async def test_a_last_with_of_date_range_is_time_dimension_metadata(scott: SlayerQueryEngine) -> None:
    [query] = await converted(scott, f"SELECT {COUNT}, date_trunc('year', emp.hiredate) AS y WITH (date_range = '1981')")
    assert query["time_dimensions"][0]["date_range"] == ["1981"]


@MODULE_LOOP
@pytest.mark.parametrize("key", sorted(SETTINGS_KEYS))
async def test_a_last_with_of_settings_keys_is_the_settings(scott: SlayerQueryEngine, key: str) -> None:
    value, want = SETTINGS_KEYS[key]
    text = f"SELECT emp.hiredate, {COUNT} WITH ({key} = {value})"
    [query] = (await convert(scott, text, conformance="slayer", data_source=None)).queries
    assert not set(query["metrics"][0]) - {"metric", "alias"}
    if want is not None:
        assert query[key] == want


@MODULE_LOOP
@pytest.mark.parametrize("text", [
    f"SELECT {COUNT} WITH (label = 'x', time_zone = 'UTC')",
    f"SELECT {COUNT} WITH ()",
], ids=["mixed keys", "empty"])
async def test_a_last_with_that_is_neither_is_refused(scott: SlayerQueryEngine, text: str) -> None:
    await _key_refusal(scott, text)


@MODULE_LOOP
async def test_an_alias_named_with(scott: SlayerQueryEngine) -> None:
    text = 'SELECT emp.deptno AS "with" WITH (label = \'x\') FROM scott_model.emp'
    assert (await run(scott, text)).columns == ["with"]
    [query] = await converted(scott, text)
    assert query["dimensions"][0]["label"] == "x"


@pytest.mark.parametrize("text", [
    "SELECT emp.deptno with FROM scott_model.emp",
    "SELECT emp.deptno AS with FROM scott_model.emp",
    "SELECT emp.deptno FROM scott_model.emp with",
], ids=["bare alias", "as alias", "relation alias"])
def test_a_bare_with_alias_is_a_syntax_error(text: str) -> None:
    with pytest.raises(SlayerSqlSyntaxError) as raised:
        parse_statement(text)
    assert raised.value.position >= text.lower().index(" with") - 1
    assert '"with"' in str(raised.value)


#: Malformed text → the token at or after which the syntax error must point.
MALFORMED = {
    "unclosed metadata": (f"SELECT {COUNT} WITH (label = 'x' FROM scott_model.emp", "FROM"),
    "unparenthesised metadata": (f"SELECT {COUNT} WITH label = 'x' FROM scott_model.emp", "label"),
    "doubled parentheses": (f"SELECT {COUNT} WITH ((label = 'x')) FROM scott_model.emp", "(label"),
    "unclosed settings": (f"SELECT {COUNT} FROM scott_model.emp WITH (time_zone = 'UTC'", "'UTC'"),
    "missing equals": (f"SELECT {COUNT} FROM scott_model.emp WITH (time_zone 'UTC')", "'UTC'"),
    "unclosed map": (f"SELECT {COUNT} FROM scott_model.emp WITH (variables = (d = 1)", "1)"),
    "mismatched list": (f"SELECT {COUNT} FROM scott_model.emp WITH (variables = [1, 2)", "2)"),
    "unparenthesised extend": ("WITH EXTEND emp METRIC m AS max(sal) SELECT 1 FROM scott_model.emp", "METRIC"),
    "unclosed extend": ("WITH EXTEND emp (METRIC m AS max(sal) SELECT 1 FROM scott_model.emp", "SELECT"),
}


@pytest.mark.parametrize("name", sorted(MALFORMED))
def test_malformed_parentheses_are_syntax_errors(name: str) -> None:
    text, at = MALFORMED[name]
    with pytest.raises(SlayerSqlSyntaxError) as raised:
        parse_statement(text)
    assert raised.value.position >= text.index(at), raised.value


# --------------------------------------------------------------------------- #
# native_names reads a SELECT as a native query
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_bare_alias_reads_as_the_native_query_reads_it(scott: SlayerQueryEngine, backend: str) -> None:
    text = ("SELECT emp.deptno, sum(emp.sal) AS total FROM scott_model.emp GROUP BY 1 HAVING total > 9000 ORDER BY 1 "
            "WITH (native_names = TRUE)")
    native = {"population": "emp", "dimensions": ["emp.deptno"], "metrics": [{"metric": "sum(emp.sal)", "alias": "total"}],
              "filters": ["total > 9000"], "order": [{"field": "emp.deptno"}]}
    assert_rows(await run(scott, text), [(20, 10875), (30, 9400)], backend=backend)
    assert_rows(await run(scott, text), await _rows(scott, native), backend=backend)


@pytest.mark.parametrize(("where", "filters"), [
    ("CASE WHEN emp.job = 'CLERK' AND emp.sal > 1000 THEN 1 ELSE 0 END = 1 AND emp.deptno > 0",
     ["CASE WHEN emp.job = 'CLERK' AND emp.sal > 1000 THEN 1 ELSE 0 END = 1", "emp.deptno > 0"]),
    ("emp.job = 'CLERK' OR emp.sal > 1000 AND emp.deptno > 0",
     ["emp.job = 'CLERK' OR emp.sal > 1000 AND emp.deptno > 0"]),
    ("emp.sal BETWEEN 1000 AND 2000 AND emp.deptno > 0", ["emp.sal BETWEEN 1000 AND 2000", "emp.deptno > 0"]),
], ids=["case", "or", "between"])
@MODULE_LOOP
async def test_native_names_keeps_each_written_conjunct(scott: SlayerQueryEngine, where: str,
                                                        filters: list[str]) -> None:
    [query] = await converted(scott, f"SELECT emp.deptno, count(emp.*) AS n FROM emp WHERE {where} GROUP BY 1 "
                                     "WITH (native_names = TRUE)")
    assert query["filters"] == filters


@MODULE_LOOP
async def test_a_bare_name_colliding_with_a_field_reads_as_native(scott: SlayerQueryEngine, backend: str) -> None:
    text = ("SELECT emp.deptno, sum(emp.comm) AS sal FROM scott_model.emp GROUP BY 1 ORDER BY sal DESC "
            "WITH (native_names = TRUE)")
    native = {"population": "emp", "dimensions": ["emp.deptno"], "metrics": [{"metric": "sum(emp.comm)", "alias": "sal"}],
              "order": [{"field": "sal", "direction": "desc"}]}
    assert_rows(await run(scott, text), await _rows(scott, native), backend=backend)


@MODULE_LOOP
async def test_a_stage_column_by_its_native_name(scott: SlayerQueryEngine, backend: str) -> None:
    text = ("WITH s AS (SELECT emp.deptno, sum(emp.sal) FROM scott_model.emp GROUP BY 1 WITH (native_names = TRUE)) "
            "SELECT max(s.sal_sum) AS m FROM s WITH (native_names = TRUE)")
    assert_rows(await run(scott, text), [(10875,)], backend=backend)


@MODULE_LOOP
async def test_a_measure_carried_through_a_cte_is_refused_under_native_names(scott: SlayerQueryEngine) -> None:
    text = ("WITH s AS (SELECT deptno, sum_sal FROM scott_model.emp) SELECT s.deptno, AGG(s.sum_sal) AS t FROM s "
            "GROUP BY 1 WITH (native_names = TRUE)")
    assert "sum_sal" in await _key_refusal(scott, text)


# --------------------------------------------------------------------------- #
# Values are literals, lists and maps
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_nested_values(scott: SlayerQueryEngine) -> None:
    [query] = await converted(scott, (
        f"SELECT {COUNT} FROM scott_model.emp WITH (variables = (regions = ['EU', 'US'], n = 2, x = 2.0, "
        "flag = FALSE, none = NULL, \"odd key\" = (a = [1, NULL])))"))
    variables = query["variables"]
    assert variables == {"regions": ["EU", "US"], "n": 2, "x": 2.0, "flag": False, "none": None,
                         "odd key": {"a": [1, None]}}
    assert type(variables["n"]) is int
    assert type(variables["x"]) is float


@MODULE_LOOP
@pytest.mark.parametrize(("literal", "want"), [
    ("'it''s'", "it's"), ("1e3", 1000.0), ("-4", -4), ("0.5", 0.5), ("[]", []), ("TRUE", True),
    ("1" + "0" * 309, 10 ** 309),
], ids=["quote escape", "exponent", "negative", "fraction", "empty list", "true", "a large integer"])
async def test_a_value_literal(scott: SlayerQueryEngine, literal: str, want: Any) -> None:
    [query] = await converted(scott, f"SELECT {COUNT} FROM scott_model.emp WITH (variables = (v = {literal}))")
    assert query["variables"]["v"] == want
    assert type(query["variables"]["v"]) is type(want)


# --------------------------------------------------------------------------- #
# NULLS DEFAULT on SQL Server, the one database where an unset placement differs from Layer 1's
# --------------------------------------------------------------------------- #
@contextlib.asynccontextmanager
async def _sqlserver_engine(base: Path) -> AsyncGenerator[SlayerQueryEngine]:
    storage = YAMLStorage(base_dir=str(base))
    datasource = DatasourceConfig.model_validate({"name": QUERY_DS, "type": "tsql", **minimal_fields("tsql")})
    async with owned_query_engine(storage=storage, datasources=[datasource]) as engine:
        await store_document(storage, model_text("scott_model"), data_source=QUERY_DS)
        yield engine


def _order_by(sql: str) -> str:
    order = sqlglot.parse_one(sql, dialect="tsql").args.get("order")
    assert order is not None, sql
    return order.sql(dialect="tsql")


async def test_nulls_default_emits_the_native_unset_order_on_sqlserver(tmp_path: Path) -> None:
    statement = ("SELECT emp.deptno, AGG(emp.sum_comm) AS c FROM scott_model.emp GROUP BY 1 ORDER BY c DESC NULLS "
                 "{}")
    native = {"population": "emp", "dimensions": ["emp.deptno"], "metrics": [{"metric": "AGG(emp.sum_comm)", "alias": "c"}],
              "order": [{"field": "c", "direction": "desc"}]}
    async with _sqlserver_engine(tmp_path) as engine:
        unset = _order_by((await engine.execute(native, dry_run=True)).sql or "")
        default = _order_by((await run(engine, statement.format("DEFAULT"), dry_run=True)).sql or "")
        last = _order_by((await run(engine, statement.format("LAST"), dry_run=True)).sql or "")
    assert default == unset
    assert last != unset
