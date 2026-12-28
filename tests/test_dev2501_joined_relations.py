"""Spec: queries/joined-relations and queries/population › a query's population as a joined relation, natively, on
SQLite and DuckDB (semantics Axiom 16, Principle 1)."""

from __future__ import annotations

import re
import warnings
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from fastapi.testclient import TestClient
from pydantic import ValidationError

from slayer.api.server import create_app
from slayer.core.errors import SlayerError
from slayer.core.models import SlayerDataset
from slayer.core.policy import ColumnFilterRuleset, SessionPolicy
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.mcp.server import create_mcp_server
from slayer.storage.yaml_storage import YAMLStorage
from tests._dev2501_fixtures import (
    BONUS2, DUP, IDS, JOINED_RELATION_ERROR, dept_emp, error, extra_datasets, join, joined, query_class,
    raise_inside, self_join,
)
from tests._ossie_gate_fixtures import QUERY_DS, Placement
from tests._query_input_fixtures import refusal
from tests._slayer_sql_fixtures import (
    MODULE_LOOP, Backend, assert_rows, result_rows, scott_engine, scott_fixtures, seal_database,
)

backend, scott = scott_fixtures()


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def wide(backend: Backend, tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    """The scott engine plus ``bonus2`` and the keyless ``dup``."""
    async with scott_engine(backend, tmp_path_factory.mktemp(f"wide_{backend}"), tables=[BONUS2, DUP, IDS],
                            datasets=extra_datasets()) as engine:
        yield engine


def _q(population: dict[str, Any], **rest: Any) -> dict[str, Any]:
    return {"population": population, **rest}


def _asc(*fields: str) -> list[dict[str, str]]:
    return [{"field": f, "direction": "asc"} for f in fields]


def _rounded(response: SlayerResponse, places: int = 2) -> list[tuple[Any, ...]]:
    return [tuple(round(float(v), places) if isinstance(v, (int, float)) and not isinstance(v, bool) else v
                  for v in row) for row in result_rows(response)]


# --------------------------------------------------------------------------- #
# A population may be a joined relation — construction
# --------------------------------------------------------------------------- #
ORDERS_CUSTOMERS = {"dataset": "orders", "alias": "o",
                    "joins": [{"type": "left", "dataset": "customers", "alias": "c", "on": "o.customer_id = c.id"}]}


def test_a_joined_relation_validates_typed_without_a_deprecation() -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("error", FutureWarning)
        q = SlayerQuery.model_validate({"population": ORDERS_CUSTOMERS, "metrics": ["c.n"]})
    assert isinstance(q.population, query_class("JoinedRelation"))
    population: Any = q.population
    assert (population.dataset, population.alias) == ("orders", "o")
    (step,) = population.joins
    assert isinstance(step, query_class("RelationJoin"))
    assert (str(step.type), step.dataset, step.alias, step.on) == ("left", "customers", "c", "o.customer_id = c.id")
    assert not q.extensions


@pytest.mark.parametrize(("population", "named"), [
    (joined("emp", "e", join("inner", "dept", "e", on="e.deptno = e.deptno")), "e"),
    (joined("emp", "e", join("inner", "emp", "E", on="e.mgr = E.empno")), "E"),
    (joined("emp", "e", join("inner", "dept", "d")), "d"),
    (joined("emp", "e", join("cross", "dept", "d", on="e.deptno = d.deptno")), "d"),
    (joined("emp", "m", join("inner", "emp", "x", on="x.mgr = e.empno"),
            join("inner", "emp", "e", on="e.sal > m.sal")), "e"),
    (joined("emp", "e", join("inner", "emp", "m", on="e.sal > m.sal"),
            join("inner", "dept", "d", on="d.deptno = q.deptno")), "q"),
    (joined("emp", "e", join("inner", "emp", "m", on="sum(e.sal) > 0")), "m"),
    (joined("emp", "e", join("left", "dept", "d", on="e.deptno = d.deptno", using=["deptno"])), "d"),
    (joined("emp", "e", join("left", "dept", "d", using=[])), "d"),
    (joined("emp", "e", join("sideways", "dept", "d", on="e.deptno = d.deptno")), "d"),
], ids=["duplicate alias", "duplicate alias up to case", "no condition", "cross with on", "an alias to the right", "an unknown alias",
        "an aggregate in on", "on and using", "empty using", "unknown type"])
def test_a_malformed_joined_relation_is_refused_at_construction(population: dict[str, Any], named: str) -> None:
    with pytest.raises((ValidationError, SlayerError)) as raised:
        SlayerQuery.model_validate({"population": population, "metrics": ["e.emp_count"]})
    refused = raise_inside(raised.value, JOINED_RELATION_ERROR)
    assert re.search(rf"\b{named}\b", str(refused)), str(refused)


def test_a_join_entry_takes_both_an_operand_and_a_nested_relation_never() -> None:
    nested = joined("pet", "p", join("inner", "emp", "o", on="p.empno = o.empno"))
    step = {**join("left", "dept", "d", on="e.empno = o.empno"), "relation": nested}
    population = joined("emp", "e", step)
    with pytest.raises((ValidationError, SlayerError)) as raised:
        SlayerQuery.model_validate({"population": population})
    raise_inside(raised.value, JOINED_RELATION_ERROR)


def test_an_unknown_joined_relation_key_is_named() -> None:
    with pytest.raises(ValidationError) as raised:
        SlayerQuery.model_validate({"population": {"dataset": "orders", "joins": [],
                                                   "metrics": [{"name": "m", "expression": "sum(amount)"}]}})
    assert refusal(raised.value)[0].key == "metrics"


def test_a_legacy_extension_with_relationships_under_joins_stays_an_extension() -> None:
    legacy = {"dataset": "orders", "joins": [{"target_model": "customers", "join_pairs": [["customer_id", "id"]]}]}
    with pytest.warns(FutureWarning, match="extensions"):
        q = SlayerQuery.model_validate({"population": legacy})
    assert q.population == "orders"
    assert q.extensions
    assert q.extensions[0].relationships


def test_a_joins_list_mixing_joins_and_relationships_is_refused_naming_the_entry() -> None:
    mixed = {"dataset": "orders", "joins": [join("left", "customers", "c", on="orders.customer_id = c.id"),
                                            {"to": "regions", "from_columns": ["region_id"], "to_columns": ["id"]}]}
    with pytest.raises((ValidationError, SlayerError)) as raised:
        SlayerQuery.model_validate({"population": mixed})
    assert "regions" in str(raise_inside(raised.value, JOINED_RELATION_ERROR))


NESTED = joined("emp", "e", {"type": "left", "relation": joined("pet", "p", join("inner", "emp", "o",
                                                                                  on="p.empno = o.empno")),
                             "on": "e.empno = o.empno"})


@pytest.mark.parametrize("population", [ORDERS_CUSTOMERS, NESTED, joined("emp", None, join("left", "dept", using=["deptno"])),
                                        joined("emp", "e", join("cross", "emp", "m")),
                                        joined("emp", "e", join("inner", "dept", "d", natural=True))],
                         ids=["aliased", "nested", "defaults", "cross", "natural"])
@pytest.mark.parametrize("mode", ["python", "json"])
def test_a_joined_relation_round_trips_and_dumps_as_authored(population: dict[str, Any], mode: str) -> None:
    q = SlayerQuery.model_validate({"population": population, "metrics": ["count(*)"]})
    again = SlayerQuery.model_validate(q.model_dump(mode=mode))
    assert again == q
    assert q.model_dump(mode="json", exclude_none=True)["population"] == population


def test_the_schema_advertises_a_name_a_joined_relation_or_null() -> None:
    schema = SlayerQuery.model_json_schema()
    branches = schema["properties"]["population"]["anyOf"]
    assert {b.get("type") for b in branches if "type" in b} == {"string", "null"}
    assert {"$ref": "#/$defs/JoinedRelation"} in branches
    relation = schema["$defs"]["JoinedRelation"]
    assert relation["additionalProperties"] is False
    assert {"dataset", "alias", "joins"} <= set(relation["properties"])
    step = schema["$defs"]["RelationJoin"]
    assert step["additionalProperties"] is False
    assert {"type", "dataset", "alias", "relation", "on", "using", "natural"} <= set(step["properties"])
    assert "SlayerDataset" not in schema["$defs"]


async def test_the_mcp_query_tool_carries_the_joined_relation(tmp_path: Path) -> None:
    server = create_mcp_server(storage=YAMLStorage(base_dir=str(tmp_path)))
    tools = {t.name: t for t in await server.list_tools()}
    assert "JoinedRelation" in tools["query"].input_schema.get("$defs", {})


# --------------------------------------------------------------------------- #
# Every surface runs a joined population
# --------------------------------------------------------------------------- #
SELF_BY_JOB = _q(self_join("inner"), dimensions=["e.job"], metrics=["e.emp_count", "m.emp_count", "m.sum_sal"],
                 order=_asc("e.job"))
SELF_BY_JOB_ROWS = [("ANALYST", 2, 1, 2975), ("CLERK", 4, 4, 11300), ("MANAGER", 3, 1, 5000), ("SALESMAN", 4, 1, 2850)]


@MODULE_LOOP
async def test_a_self_join(scott: SlayerQueryEngine, backend: str) -> None:
    assert_rows(await scott.execute(SELF_BY_JOB), SELF_BY_JOB_ROWS, backend=backend)


async def test_rest_runs_a_joined_population_and_refuses_a_malformed_one(backend: Backend, tmp_path: Path) -> None:
    async with scott_engine(backend, tmp_path) as engine:
        client = TestClient(create_app(storage=engine.storage))
        ok = client.post("/query", json=SELF_BY_JOB)
        assert ok.status_code == 200, ok.text
        assert "SALESMAN" in ok.text
        bad = client.post("/query", json=_q(joined("emp", "e", join("inner", "emp", "e", on="e.mgr = e.empno")),
                                            metrics=["e.emp_count"]))
        assert bad.status_code == 422, bad.text


async def test_mcp_runs_a_joined_population(backend: Backend, tmp_path: Path) -> None:
    async with scott_engine(backend, tmp_path) as engine:
        server = create_mcp_server(storage=engine.storage)
        result = await server.call_tool(name="query", arguments={"query": SELF_BY_JOB})
    assert "SALESMAN" in str(result)


# --------------------------------------------------------------------------- #
# Refusals before any database is read
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize(("population", "named"), [
    (joined("emp", "e", join("inner", "emp", "m", using=["sum_sal"])), "sum_sal"),
    (joined("emp", "e", join("inner", "nosuch", "x", on="e.deptno = x.deptno")), "nosuch"),
    (joined("emp", "e", join("inner", "emp", "m", on="e.sum_sal = m.sum_sal")), "sum_sal"),
], ids=["a metric as a join key", "an unknown operand", "a metric in on"])
async def test_a_bad_operand_or_key_fails_before_any_database_is_read(scott: SlayerQueryEngine, population: dict,
                                                                      named: str) -> None:
    with pytest.MonkeyPatch.context() as patch:
        seal_database(patch)
        query = _q(population, metrics=["e.emp_count"])
        with pytest.raises(SlayerError) as raised:
            await scott.execute(query)
    assert named in str(raised.value)


@MODULE_LOOP
async def test_an_ambiguous_bare_metric_names_the_aliases(scott: SlayerQueryEngine) -> None:
    with pytest.MonkeyPatch.context() as patch:
        seal_database(patch)
        query = _q(self_join("inner"), metrics=["sum_sal"])
        with pytest.raises(SlayerError) as raised:
            await scott.execute(query)
    text = str(raised.value)
    assert re.search(r"\be\b", text), text
    assert re.search(r"\bm\b", text), text


# --------------------------------------------------------------------------- #
# A joined relation's rows are SQL's rows
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize(("kind", "count"), [("inner", 13), ("left", 14), ("right", 21), ("full", 22),
                                             ("cross", 196)])
async def test_raw_rows_of_each_join_type(scott: SlayerQueryEngine, kind: str, count: int) -> None:
    response = await scott.execute(_q(self_join(kind), dimensions=["e.ename", "m.ename"],
                                      distinct_dimension_values=False))
    assert len(response.data) == count


@MODULE_LOOP
async def test_a_join_reading_only_fields(scott: SlayerQueryEngine, backend: str) -> None:
    response = await scott.execute(_q(joined("emp", None, join("left", "dept", on="emp.deptno = dept.deptno")),
                                      dimensions=["emp.ename", "dept.dname"], filter=["emp.sal > 2900"],
                                      order=_asc("emp.ename")))
    assert_rows(response, [("FORD", "RESEARCH"), ("JONES", "RESEARCH"), ("KING", "ACCOUNTING"),
                           ("SCOTT", "RESEARCH")], backend=backend)


@MODULE_LOOP
async def test_using(scott: SlayerQueryEngine, backend: str) -> None:
    response = await scott.execute(_q(joined("emp", "e", join("inner", "dept", "d", using=["deptno"])),
                                      dimensions=["d.dname"], metrics=["e.emp_count"], order=_asc("d.dname")))
    assert_rows(response, [("ACCOUNTING", 3), ("RESEARCH", 5), ("SALES", 6)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("condition", [{"using": ["deptno"]}, {"natural": True}], ids=["using", "natural"])
async def test_a_join_key_stays_alias_qualified(scott: SlayerQueryEngine, backend: str, condition: dict) -> None:
    """OPERATIONS has no employee: its row keeps ``d.deptno`` and pads ``e.deptno``."""
    response = await scott.execute(_q(joined("dept", "d", join("left", "emp", "e", **condition)),
                                      dimensions=["d.deptno", "e.deptno"], distinct_dimension_values=False,
                                      filter=["d.dname = 'OPERATIONS'"]))
    assert_rows(response, [(40, None)], backend=backend)


@MODULE_LOOP
async def test_natural_joins_on_every_shared_field_name(scott: SlayerQueryEngine, backend: str) -> None:
    """``emp`` and ``dept`` share only ``deptno``."""
    response = await scott.execute(_q(joined("emp", "e", join("inner", "dept", "d", natural=True)),
                                      dimensions=["d.dname"], metrics=["e.emp_count"], order=_asc("d.dname")))
    assert_rows(response, [("ACCOUNTING", 3), ("RESEARCH", 5), ("SALES", 6)], backend=backend)


@MODULE_LOOP
async def test_a_parenthesised_join(scott: SlayerQueryEngine, backend: str) -> None:
    assert_rows(await scott.execute(_q(NESTED, metrics=["e.emp_count", "p.pet_count"])), [(14, 7)], backend=backend)


# --------------------------------------------------------------------------- #
# An alias's measures count their own source rows once
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize(("kind", "row"), [
    ("inner", (13, 24025, 6, 19275)), ("left", (14, 29025, 6, 19275)), ("right", (13, 24025, 14, 29025)),
    ("full", (14, 29025, 14, 29025)), ("cross", (14, 29025, 14, 29025)),
])
async def test_each_join_type_of_a_self_join(scott: SlayerQueryEngine, backend: str, kind: str, row: tuple) -> None:
    response = await scott.execute(_q(self_join(kind), metrics=["e.emp_count", "e.sum_sal", "m.emp_count",
                                                                 "m.sum_sal"]))
    assert_rows(response, [row], backend=backend)


@MODULE_LOOP
async def test_a_many_to_many_join_on_both_sides(scott: SlayerQueryEngine, backend: str) -> None:
    population = joined("bonus", "b", join("inner", "emp", "e", on="b.ename = e.ename"),
                        join("left", "pet", "p", on="p.empno = e.empno"))
    response = await scott.execute(_q(population, dimensions=["e.ename"],
                                      metrics=["e.sum_sal", "b.bonus_count", "b.sum_bonus", "p.pet_count"],
                                      order=_asc("e.ename")))
    assert_rows(response, [("JONES", 2975, 2, 500, 3), ("KING", 5000, 1, 1000, 0)], backend=backend)


@MODULE_LOOP
async def test_a_range_join(scott: SlayerQueryEngine, backend: str) -> None:
    population = joined("emp", "e", join("inner", "salgrade", "s", on="e.sal BETWEEN s.losal AND s.hisal"))
    response = await scott.execute(_q(population, dimensions=["e.deptno"], metrics=["e.emp_count", "s.grade_count"],
                                      order=_asc("e.deptno")))
    assert_rows(response, [(10, 3, 3), (20, 5, 2), (30, 6, 4)], backend=backend)


@MODULE_LOOP
async def test_an_empty_group_keeps_the_empty_value(scott: SlayerQueryEngine) -> None:
    response = await scott.execute(_q(dept_emp(), dimensions=["d.dname"],
                                      metrics=["e.emp_count", "e.sum_sal", "e.avg_sal"], order=_asc("d.dname")))
    assert _rounded(response) == [("ACCOUNTING", 3, 8750, 2916.67), ("OPERATIONS", 0, None, None),
                                  ("RESEARCH", 5, 10875, 2175), ("SALES", 6, 9400, 1566.67)]


@MODULE_LOOP
async def test_a_filter_on_another_alias_restricts_the_measure(scott: SlayerQueryEngine, backend: str) -> None:
    population = joined("emp", "e", join("inner", "dept", "d", on="e.deptno = d.deptno"))
    response = await scott.execute(_q(population, dimensions=["e.job"], metrics=["e.sum_sal", "e.emp_count"],
                                      filter=["d.loc = 'NEW YORK'"], order=_asc("e.job")))
    assert_rows(response, [("CLERK", 1300, 1), ("MANAGER", 2450, 1), ("PRESIDENT", 5000, 1)], backend=backend)


@MODULE_LOOP
async def test_filters_restrict_jointly(scott: SlayerQueryEngine, backend: str) -> None:
    response = await scott.execute(_q(self_join("inner"), metrics=["m.emp_count"],
                                      filter=["e.deptno = 30", "e.sal > 2900"]))
    assert_rows(response, [(0,)], backend=backend)


# --------------------------------------------------------------------------- #
# An aggregation counts the rows of the aliases it reads once
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize(("kind", "metrics", "row"), [
    ("inner", ["sum(m.sal)", "m.sum_sal"], (19275, 19275)),
    ("cross", ["sum(e.sal)", "e.sum_sal"], (29025, 29025)),
], ids=["beside a metric", "a cross join"])
async def test_a_plain_aggregate_counts_its_aliases_rows_once(scott: SlayerQueryEngine, backend: str, kind: str,
                                                              metrics: list[str], row: tuple) -> None:
    assert_rows(await scott.execute(_q(self_join(kind), metrics=metrics)), [row], backend=backend)


@MODULE_LOOP
async def test_count_star_counts_the_joined_rows(scott: SlayerQueryEngine, backend: str) -> None:
    assert_rows(await scott.execute(_q(self_join("full"), metrics=["count(*)"])), [(22,)], backend=backend)


# --------------------------------------------------------------------------- #
# References into a joined relation
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_path_beyond_an_alias(scott: SlayerQueryEngine, backend: str) -> None:
    """KING manages 3 and CLARK 1 (ACCOUNTING); JONES 2, SCOTT 1, FORD 1 (RESEARCH); BLAKE 5 (SALES)."""
    response = await scott.execute(_q(self_join("inner"), dimensions=["m.dept.dname"], metrics=["e.emp_count"],
                                      order=_asc("m.dept.dname")))
    assert_rows(response, [("ACCOUNTING", 4), ("RESEARCH", 4), ("SALES", 5)], backend=backend)


@MODULE_LOOP
async def test_a_bare_metric_one_alias_has_resolves_to_it(scott: SlayerQueryEngine, backend: str) -> None:
    population = joined("emp", "e", join("inner", "dept", "d", on="e.deptno = d.deptno"))
    assert_rows(await scott.execute(_q(population, metrics=["dept_count", "sum_sal"])), [(3, 29025)], backend=backend)


# --------------------------------------------------------------------------- #
# An alias's row identity
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_key_with_a_null_component(wide: SlayerQueryEngine, backend: str) -> None:
    population = joined("emp", "e", join("left", "bonus2", "b", on="b.ename = e.ename"))
    response = await wide.execute(_q(population, dimensions=["e.ename"], metrics=["b.bonus_count"],
                                     filter=["e.ename = 'JONES'"]))
    assert_rows(response, [("JONES", 3)], backend=backend)


@MODULE_LOOP
async def test_aliases_whose_columns_would_spell_alike_keep_apart(wide: SlayerQueryEngine, backend: str) -> None:
    """``e``'s identity and ``e_``'s ``id`` both spell ``e___id`` as ``alias__field``."""
    population = joined("emp", "e", join("inner", "ids", "e_", on="e.deptno = e_.deptno"))
    response = await wide.execute(_q(population, dimensions=["e_.id"], metrics=["e.emp_count"], order=_asc("e_.id")))
    assert_rows(response, [(1, 3), (2, 5)], backend=backend)


@MODULE_LOOP
async def test_an_alias_never_reads_a_field_of_an_alias_it_prefixes(scott: SlayerQueryEngine) -> None:
    """``e.m__sal`` names no field of ``e``; it never reaches alias ``e__m``'s ``sal``."""
    query = _q(joined("emp", "e", join("inner", "emp", "e__m", on="e.mgr = e__m.empno")), dimensions=["e.m__sal"])
    with pytest.raises(SlayerError):
        await scott.execute(query)


@MODULE_LOOP
@pytest.mark.parametrize("kind", ["inner", "full"])
async def test_a_composite_key_holding_null_is_kept_under_each_join(wide: SlayerQueryEngine, backend: str,
                                                                     kind: str) -> None:
    """Presence, not a NULL key component, decides whether a row counts."""
    population = joined("bonus2", "b", join(kind, "emp", "e", on="b.ename = e.ename"))
    response = await wide.execute(_q(population, metrics=["b.bonus_count", "e.emp_count"]))
    assert_rows(response, [(3, 1 if kind == "inner" else 14)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("run", [1, 2])
async def test_a_keyless_operand_under_a_full_self_join(wide: SlayerQueryEngine, backend: str, run: int) -> None:
    del run
    response = await wide.execute(_q(joined("dup", "a", join("full", "dup", "b", on="a.k = b.k")),
                                     metrics=["a.n", "b.n", "count(*)"]))
    assert_rows(response, [(2, 2, 4)], backend=backend)


@MODULE_LOOP
async def test_a_keyless_operand_is_numbered_once_per_statement(wide: SlayerQueryEngine) -> None:
    sql = (await wide.execute(_q(joined("dup", "a", join("full", "dup", "b", on="a.k = b.k")),
                                 metrics=["a.n", "b.n"]), dry_run=True)).sql or ""
    assert 1 <= sql.upper().count("ROW_NUMBER()") <= 2, sql


@MODULE_LOOP
async def test_a_keyless_operands_identity_holds_for_a_later_reader(wide: SlayerQueryEngine, backend: str) -> None:
    """A raw-row stage over the keyless self-join carries each alias's measure to the next query object."""
    stage = {"name": "s", "population": joined("dup", "a", join("full", "dup", "b", on="a.k = b.k")),
             "dimensions": [{"field": "a.k", "alias": "ak"}], "distinct_dimension_values": False}
    response = await wide.execute([stage, {"population": "s", "metrics": ["s.a.n", "s.b.n", "count(*)"]}])
    assert_rows(response, [(2, 2, 4)], backend=backend)


# --------------------------------------------------------------------------- #
# Measures never change a joined query's rows
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_same_groups_with_different_measures(scott: SlayerQueryEngine) -> None:
    names = ["ACCOUNTING", "OPERATIONS", "RESEARCH", "SALES"]
    outcomes = []
    for metrics in (["e.emp_count"], ["d.dept_count"], []):
        response = await scott.execute(_q(dept_emp(), dimensions=["d.dname"], metrics=metrics, order=_asc("d.dname")))
        outcomes.append([row[0] for row in result_rows(response)])
    assert outcomes == [names, names, names]


@MODULE_LOOP
async def test_adding_a_measure_keeps_the_other_measures_values(scott: SlayerQueryEngine) -> None:
    base = _q(dept_emp(), dimensions=["d.dname"], metrics=["d.dept_count"], order=_asc("d.dname"))
    both = {**base, "metrics": ["d.dept_count", "e.sum_sal"]}
    assert [r[:2] for r in result_rows(await scott.execute(both))] == result_rows(await scott.execute(base))


# --------------------------------------------------------------------------- #
# Dataset filters and row-level policy apply to every alias
# --------------------------------------------------------------------------- #
async def test_a_policy_under_a_self_join(backend: Backend, tmp_path: Path) -> None:
    policy = SessionPolicy(ruleset=ColumnFilterRuleset(column="deptno", value=20))
    async with scott_engine(backend, tmp_path, policy=policy) as engine:
        response = await engine.execute(_q(self_join("left"), metrics=["e.emp_count", "m.emp_count"]))
    assert_rows(response, [(5, 3)], backend=backend)


async def test_a_policy_under_a_self_join_reads_no_unadmitted_row(backend: Backend, tmp_path: Path) -> None:
    """Raw rows: JONES's manager KING is not admitted, so JONES's row is null-padded."""
    policy = SessionPolicy(ruleset=ColumnFilterRuleset(column="deptno", value=20))
    async with scott_engine(backend, tmp_path, policy=policy) as engine:
        response = await engine.execute(_q(self_join("left"), dimensions=["e.ename", "m.ename"],
                                           distinct_dimension_values=False, order=_asc("e.ename")))
    assert result_rows(response) == [("ADAMS", "SCOTT"), ("FORD", "JONES"), ("JONES", None), ("SCOTT", "JONES"),
                                     ("SMITH", "FORD")]


async def test_a_dataset_filter_applies_to_every_alias(backend: Backend, tmp_path: Path) -> None:
    clerks = SlayerDataset.model_validate({
        "name": "clerk", "source": Placement(engine=backend).source("scott", "emp"), "data_source": QUERY_DS, "filters": ["job = 'CLERK'"],
        "fields": [{"name": "empno", "datatype": "Integer"},
                   {"name": "mgr", "datatype": "Integer"}, {"name": "sal", "datatype": "Decimal"}], "primary_key": ['empno'],
        "metrics": [{"name": "n", "expression": "count(*)"}]})
    async with scott_engine(backend, tmp_path, datasets=[clerks]) as engine:
        population = joined("clerk", "a", join("cross", "clerk", "b"))
        assert_rows(await engine.execute(_q(population, metrics=["a.n", "b.n", "count(*)"])), [(4, 4, 16)],
                    backend=backend)


# --------------------------------------------------------------------------- #
# Stages as operands
# --------------------------------------------------------------------------- #
TOP2 = {"name": "t", "population": "emp", "dimensions": ["emp.deptno"], "metrics": ["emp.sum_sal"],
        "order": [{"field": "emp.sum_sal", "direction": "desc"}], "limit": 2}
SALESMEN = {"name": "t", "population": "emp", "dimensions": ["emp.deptno"], "distinct_dimension_values": False,
            "filter": ["emp.job = 'SALESMAN'"]}


@MODULE_LOOP
@pytest.mark.parametrize(("stage", "rows"), [
    (TOP2, [("ANALYST", 6000), ("CLERK", 2850), ("MANAGER", 5825), ("SALESMAN", 5600)]),
    (SALESMEN, [("CLERK", 950), ("MANAGER", 2850), ("SALESMAN", 5600)]),
], ids=["a top-n stage as a filter", "a stage with repeated rows"])
async def test_a_stage_operand(scott: SlayerQueryEngine, backend: str, stage: dict, rows: list) -> None:
    population = joined("emp", "e", join("inner", "t", on="e.deptno = t.deptno"))
    response = await scott.execute([stage, _q(population, dimensions=["e.job"], metrics=["e.sum_sal"],
                                              order=_asc("e.job"))])
    assert_rows(response, rows, backend=backend)


@MODULE_LOOP
async def test_a_stage_operand_counts_its_own_rows(scott: SlayerQueryEngine, backend: str) -> None:
    """A raw-row stage's four rows of 30 join each of department 30's six employees."""
    population = joined("emp", "e", join("inner", "t", on="e.deptno = t.deptno"))
    response = await scott.execute([SALESMEN, _q(population, metrics=["count(*)", "e.emp_count"])])
    assert_rows(response, [(24, 6)], backend=backend)


def _keys(name: str, where: str, *, alias: str = "k", raw: bool = False) -> dict[str, Any]:
    """A stage of department numbers as ``alias``; ``raw`` keeps its rows, carrying ``dept``'s other fields hidden."""
    return {"name": name, "population": "dept", "dimensions": [{"field": "dept.deptno", "alias": alias}],
            "filter": [where], **({"distinct_dimension_values": False} if raw else {})}


@MODULE_LOOP
async def test_a_using_key_after_a_full_join_is_its_merged_value(scott: SlayerQueryEngine, backend: str) -> None:
    """``b``'s 20 meets ``c``'s 20 though ``a``'s side of the merged key is NULL there."""
    population = joined("s1", "a", join("full", "s2", "b", using=["k"]), join("inner", "s3", "c", using=["k"]))
    response = await scott.execute([_keys("s1", "dept.deptno = 10"), _keys("s2", "dept.deptno = 20"),
                                    _keys("s3", "dept.deptno = 20"), _q(population, dimensions=["b.k", "c.k"])])
    assert_rows(response, [(20, 20)], backend=backend)


@MODULE_LOOP
async def test_an_outer_natural_join_with_no_shared_field_keeps_its_rows(scott: SlayerQueryEngine,
                                                                         backend: str) -> None:
    population = joined("s1", "a", join("left", "s2", "b", natural=True))
    response = await scott.execute([_keys("s1", "dept.deptno > 0", alias="x"),
                                    _keys("s2", "dept.deptno < 0", alias="y"),
                                    _q(population, dimensions=["a.x"], order=_asc("a.x"))])
    assert_rows(response, [(10,), (20,), (30,), (40,)], backend=backend)


@MODULE_LOOP
async def test_natural_matches_field_names_ignoring_case(scott: SlayerQueryEngine, backend: str) -> None:
    population = joined("s1", "a", join("inner", "s2", "b", natural=True))
    response = await scott.execute([_keys("s1", "dept.deptno > 0", alias="Dk"), _keys("s2", "dept.deptno = 20", alias="dk"),
                                    _q(population, metrics=["count(*)"])])
    assert_rows(response, [(1,)], backend=backend)


@MODULE_LOOP
async def test_natural_reads_no_column_a_stage_carries(scott: SlayerQueryEngine, backend: str) -> None:
    """Two raw-row stages share only their hidden carried columns: the join is a product."""
    population = joined("s1", "a", join("inner", "s2", "b", natural=True))
    response = await scott.execute([_keys("s1", "dept.deptno > 0", alias="x", raw=True),
                                    _keys("s2", "dept.deptno > 0", alias="y", raw=True),
                                    _q(population, metrics=["count(*)"])])
    assert_rows(response, [(16,)], backend=backend)


# --------------------------------------------------------------------------- #
# An extension applies to every alias of its dataset
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_an_extension_metric_through_two_aliases(scott: SlayerQueryEngine, backend: str) -> None:
    response = await scott.execute(_q(self_join("inner"), metrics=["e.max_sal", "m.max_sal"],
                                      extensions=[{"dataset": "emp",
                                                   "metrics": [{"name": "max_sal", "expression": "max(sal)"}]}]))
    assert_rows(response, [(3000, 5000)], backend=backend)


# --------------------------------------------------------------------------- #
# A stored query with a joined population
# --------------------------------------------------------------------------- #
async def test_a_stored_query_keeps_its_joined_population(backend: Backend, tmp_path: Path) -> None:
    stage = SlayerQuery.model_validate({"name": "managers", **_q(self_join("inner"), dimensions=["e.job"],
                                                                  metrics=["m.emp_count"])})
    async with scott_engine(backend, tmp_path) as engine:
        await engine.storage.save_dataset(SlayerDataset(name="managers", data_source=QUERY_DS, source_queries=[stage]))
        stored = await engine.storage.get_dataset("managers", data_source=QUERY_DS)
        assert stored is not None
        (loaded,) = stored.source_queries or []
    assert isinstance(loaded, SlayerQuery)
    assert loaded.population == stage.population


@pytest.mark.parametrize(("population", "named"), [
    (joined("emp", "e", join("inner", "nosuch", "x", on="e.deptno = x.deptno")), "nosuch"),
    (joined("emp", "e", join("inner", "emp", "m", using=["sum_sal"])), "sum_sal"),
], ids=["an unknown operand", "a metric as a join key"])
async def test_a_stored_query_with_a_bad_joined_population_is_refused_at_save(backend: Backend, tmp_path: Path,
                                                                              population: dict, named: str) -> None:
    stage = SlayerQuery.model_validate({"name": "bad", **_q(population, metrics=["e.emp_count"])})
    dataset = SlayerDataset(name="bad", data_source=QUERY_DS, source_queries=[stage])
    async with scott_engine(backend, tmp_path) as engine:
        with pytest.raises(SlayerError) as raised:
            await engine.storage.save_dataset(dataset)
        assert named in str(raised.value)
        assert await engine.storage.get_dataset("bad", data_source=QUERY_DS) is None


def test_the_typed_errors_are_slayer_errors() -> None:
    assert issubclass(error(JOINED_RELATION_ERROR), SlayerError)
