"""Spec: lang/printer › a printed query converts back to a query generating the same SQL."""

from __future__ import annotations

import importlib
import os
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from hypothesis import HealthCheck, assume, example, find, given, settings
from hypothesis import strategies as st
from pydantic import ValidationError

from slayer.core.errors import SlayerError
from slayer.core.field_expression import OSSIE_SQL
from slayer.core.query import SetQuery, SlayerQuery, query_list_entry
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.engine.slayer_sql import convert
from slayer.storage.yaml_storage import YAMLStorage
from tests._doc_examples import DocQuery, in_scope_pages, load_page
from tests._engine_helpers import owned_query_engine
from tests._slayer_sql_fixtures import MODULE_LOOP, result_rows, scott_fixtures
from tests._slayer_sql_harvest import harvesting
from tests._slayer_sql_roundtrip import round_trip_problem, to_slayer_sql
from tests._slayer_sql_shop import shop_engine
from tests.test_slayer_sql_printer import SET_GOLDENS, A, B, C, set_query
from tests.test_slayer_sql_set_operations import DISTINCT_FORMS, PARENTHESISED

backend, scott = scott_fixtures()


@pytest_asyncio.fixture(scope="module", loop_scope="module", name="shop")
async def shop(tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with shop_engine(tmp_path_factory.mktemp("shop")) as engine:
        yield engine


# --------------------------------------------------------------------------- #
# The spec's scenarios
# --------------------------------------------------------------------------- #
FILTERS = ["emp.job = 'CLERK' and emp.sal > 1000", ["emp.job = 'CLERK'", "emp.sal > 1000"],
           ["emp.sal > 1000", "emp.job = 'CLERK'"]]


@MODULE_LOOP
@pytest.mark.parametrize("shape", range(len(FILTERS)), ids=["one string", "a list", "a reordered list"])
async def test_filter_shape_and_order(scott: SlayerQueryEngine, shape: int) -> None:
    query = {"population": "emp", "dimensions": ["emp.deptno"], "metrics": [{"metric": "sum(emp.sal)", "alias": "s"}],
             "filters": FILTERS[shape]}
    assert await round_trip_problem(scott, query) is None


@MODULE_LOOP
async def test_an_alias_equal_to_a_field_name(scott: SlayerQueryEngine) -> None:
    query = {"population": "emp", "dimensions": ["emp.deptno"], "metrics": [{"metric": "sum(emp.comm)", "alias": "sal"}],
             "order": [{"field": "sal", "direction": "desc"}]}
    assert await round_trip_problem(scott, query) is None
    back: list[SlayerQuery | dict[str, Any]] = [
        *(await convert(scott, to_slayer_sql(query), conformance="slayer", data_source=None)).queries]
    assert result_rows(await scott.execute(back)) == result_rows(await scott.execute(query))


#: Shapes the canonical form singles out, each round-tripped on the shop catalog.
SHAPES: dict[str, Any] = {
    "a metric with one time dimension": {
        "population": "orders", "time_dimensions": [{"field": "orders.created_at", "granularity": "month"}],
        "metrics": ["orders.revenue"]},
    "mixed dimensions and time dimensions": {
        "population": "orders", "dimensions": ["orders.status", "customers.region"],
        "time_dimensions": [{"field": "orders.created_at", "granularity": "month"}], "metrics": ["count(orders.*)"]},
    "a custom granularity": {
        "population": "orders", "time_dimensions": [{"field": "orders.created_at", "granularity": "fortnight"}],
        "metrics": ["orders.revenue"]},
    "several time dimensions": {
        "population": "orders", "dimensions": ["orders.status"],
        "time_dimensions": [{"field": "orders.created_at", "granularity": "year"},
                            {"field": "orders.created_at", "granularity": "month", "alias": "m"}],
        "metrics": ["count(orders.*)"]},
    "an order key the query does not return": {
        "population": "orders", "dimensions": ["orders.status"], "metrics": ["orders.revenue"],
        "order": [{"field": "count(orders.*)", "direction": "desc"}]},
    "a partition-by aggregate": {
        "population": "orders", "dimensions": [{"field": "iif(sum(orders.amount, partition_by=orders.status) > 100, "
                                                         "'h', 'l')", "alias": "band"}], "metrics": ["count(orders.*)"]},
    "a transform": {
        "population": "orders", "time_dimensions": [{"field": "orders.created_at", "granularity": "month"}],
        "metrics": ["cumsum(sum(orders.amount))"]},
    "an inferred population": {"dimensions": ["customers.region"], "metrics": ["count(orders.*)"]},
    "a model-scoped metric": {"population": "orders", "dimensions": ["orders.status"],
                              "metrics": ["revenue_per_customer"]},
    "a relationship path": {"population": "orders", "dimensions": ["orders.orders_to_customers.tier"],
                            "metrics": ["count(orders.*)"]},
    "a stage list": [
        {"name": "s", "population": "orders", "dimensions": ["orders.status"],
         "metrics": [{"metric": "sum(orders.amount)", "alias": "total"}]},
        {"population": "s", "dimensions": ["s.status"], "metrics": [{"metric": "max(s.total)", "alias": "m"}]}],
    "extensions": {
        "population": "orders", "extensions": [{"dataset": "orders", "metrics": [
            {"name": "big", "expression": {"sql": "sum(iif(amount > 50, amount, 0))"}, "label": "Big"}],
            "relationships": [{"name": "buyer", "to": "customers", "from_columns": ["customer_id"],
                               "to_columns": ["id"]}]}],
        "dimensions": ["orders.buyer.tier"], "metrics": ["orders.big"]},
    "every setting": {
        "name": "q", "population": "orders",
        "time_dimensions": [{"field": "orders.created_at", "granularity": "month", "date_range": ["2024-02", "2024-04"]}],
        "metrics": [{"metric": "count(orders.*)", "alias": "n", "label": "N"}], "filters": ["orders.amount > {m}"],
        "variables": {"m": 10}, "time_zone": "Europe/Berlin", "whole_periods_only": True,
        "main_time_dimension": "orders.created_at", "to_many_handling": "error",
        "order": [{"field": "n", "nulls": "first"}], "limit": 3, "offset": 1},
    "dimension-only, not distinct": {"population": "orders", "dimensions": ["orders.status"],
                                     "distinct_dimension_values": False},
    "a literal metric": {"population": "orders", "metrics": [{"metric": "1", "alias": "one"}]},
    "a placeholder IN list": {"population": "orders", "dimensions": ["orders.status"],
                              "filters": ["orders.id IN (1, {b}, {c})"], "variables": {"b": 2, "c": 5}},
    "a placeholder unit": {"population": "orders", "metrics": ["count(orders.*)"],
                           "filters": ["date_diff('{u}', orders.created_at, orders.created_at) > -1"],
                           "variables": {"u": "day"}},
    "a placeholder interval count": {"population": "orders", "metrics": ["count(orders.*)"], "time_dimensions": [
        {"field": "orders.created_at + INTERVAL '{days}' DAY", "granularity": "month"}], "variables": {"days": 30}},
    "a date_trunc kept a dimension": {"population": "orders", "metrics": ["count(orders.*)"], "dimensions": [
        {"field": "date_trunc('month', orders.created_at)", "alias": "m"}]},
    "a stage reading a later stage": [{"name": "a", "population": "b", "metrics": ["avg(b.amount_sum)"]},
                                   {"name": "b", "population": "orders", "dimensions": ["orders.customer_id"],
                                    "metrics": ["sum(orders.amount)"]},
                                   {"population": "a", "metrics": ["max(a.amount_sum_avg)"]}],
    "an escaped brace in a string": {"population": "orders", "metrics": ["count(orders.*)"],
                                     "filters": ["orders.status = '{{x}}'"]},
    "a dimension-only partitioned transform": {
        "population": "orders",
        "dimensions": [{"field": "rank(sum(orders.amount, partition_by=orders.status), direction='desc')",
                        "alias": "r"}]},
    "a dimension-only partitioned transform with an unselected order field": {
        "population": "orders",
        "dimensions": [{"field": "rank(sum(orders.amount, partition_by=orders.status), direction='desc')",
                        "alias": "r"}],
        "order": [{"field": "orders.id"}]},
}


@MODULE_LOOP
@pytest.mark.parametrize("name", sorted(SHAPES))
async def test_a_shape_round_trips(shop: SlayerQueryEngine, name: str) -> None:
    assert await round_trip_problem(shop, SHAPES[name]) is None


# --------------------------------------------------------------------------- #
# Set queries
# --------------------------------------------------------------------------- #
#: The printer's set-query scenarios (an unnamed stage converts back named), and a set query read by a set query.
SET_LISTS: dict[str, list[Any]] = {
    **{name: golden.stages for name, golden in SET_GOLDENS.items() if name != "an unnamed set query stage"},
    "a set query whose input is a set query stage": [
        A, B, C, set_query("union", "a", "b", name="ab"), set_query("except", "ab", "c", order=[{"field": "deptno"}])],
}


def _names(entries: list[Any]) -> list[str]:
    return sorted(query_list_entry(e).name or "" for e in entries)


def _set_queries(entries: list[Any]) -> list[dict[str, Any]]:
    dumps = [q.model_dump(mode="json") for q in map(query_list_entry, entries) if isinstance(q, SetQuery)]
    return sorted(dumps, key=repr)


def _same_rows(want: list[tuple[Any, ...]], got: list[tuple[Any, ...]], *, ordered: bool) -> bool:
    return want == got if ordered else sorted(want, key=repr) == sorted(got, key=repr)


@MODULE_LOOP
@pytest.mark.parametrize("name", sorted(SET_LISTS))
async def test_a_set_query_list_round_trips(scott: SlayerQueryEngine, name: str) -> None:
    stages = SET_LISTS[name]
    assert await round_trip_problem(scott, stages) is None
    back: list[Any] = [*(await convert(scott, to_slayer_sql(stages), conformance="slayer", data_source=None)).queries]
    assert _names(back) == _names(stages)
    assert _set_queries(back) == _set_queries(stages)
    want, got = result_rows(await scott.execute(stages)), result_rows(await scott.execute(back))
    assert _same_rows(want, got, ordered=bool(query_list_entry(stages[-1]).order)), (want, got)


#: Statements of lang/set-operations' and lang/grouping-sets' scenarios.
SET_STATEMENTS = [
    *sorted(DISTINCT_FORMS), *sorted(PARENTHESISED),
    "SELECT deptno, AGG(emp_count) AS emp_count FROM scott_model.emp GROUP BY ROLLUP (deptno) ORDER BY deptno NULLS LAST",
    "SELECT deptno, job, AGG(emp_count) AS n FROM scott_model.emp GROUP BY CUBE (deptno, job)",
    "SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp GROUP BY GROUPING SETS ((deptno), ()) "
    "ORDER BY n DESC LIMIT 2",
]


@MODULE_LOOP
@pytest.mark.parametrize("text", SET_STATEMENTS)
async def test_the_set_queries_a_statement_converts_to_round_trip(scott: SlayerQueryEngine, text: str) -> None:
    queries: list[Any] = [*(await convert(scott, text, conformance="slayer", data_source=None)).queries]
    assert any(isinstance(query_list_entry(q), SetQuery) for q in queries)
    assert await round_trip_problem(scott, queries) is None


# --------------------------------------------------------------------------- #
# Generated queries
# --------------------------------------------------------------------------- #
#: The query fields the strategy below sets; every field but ``version``.
GENERATED_FIELDS = {"name", "population", "population_inferred", "extensions", "metrics", "dimensions",
                    "time_dimensions", "main_time_dimension", "filters", "variables", "order", "limit", "offset",
                    "whole_periods_only", "distinct_dimension_values", "to_many_handling", "time_zone"}
DIMENSIONS = ["orders.status", "customers.region", "orders.orders_to_customers.tier",
              "iif(orders.amount > 50, 'big', 'small')",
              "iif(sum(orders.amount, partition_by=orders.status) > 100, 'h', 'l')"]
METRICS = ["orders.revenue", "count(orders.*)", "sum(orders.amount)", "AGG(orders.order_count)",
           "revenue_per_customer", "avg(orders.discount)", "max(customers.tier)"]
FILTERS_POOL = ["orders.amount > 10", "orders.status <> 'void'", "customers.region = 'EU'", "orders.amount > {m}"]
BIG = "sum(iif(amount > 50, amount, 0))"
#: The forms of an extension metric's expression.
BIG_EXPRESSIONS = [BIG, {"sql": BIG}, {"dialects": [{"dialect": OSSIE_SQL, "expression": BIG}]},
                   {"sql": BIG, "dialects": [{"dialect": "ORACLE", "expression": BIG}]}]
#: Item metadata a metric may carry.
METRIC_METADATA = [{}, {"label": "L"}, {"description": "D", "datatype": "Float"}, {"meta": {"unit": "EUR", "k": [1]}}]
#: Aliases, two of them equal to field names; each query draws them without repeats.
ALIAS_NAMES = ["x", "amount", "status", "n", "y", "z"]


def test_the_strategy_sets_every_field() -> None:
    # A concept query's round trip is tested over an ontology (tests/test_dev2476_stored_and_surfaces.py).
    assert GENERATED_FIELDS == set(SlayerQuery.model_fields) - {"version", "ontology"}


def _entry(key: str, value: str, alias: str | None, **extra: Any) -> Any:
    return {key: value, "alias": alias, **extra} if alias is not None or extra else value


@st.composite
def queries(draw: st.DrawFn) -> dict[str, Any]:
    names = iter(draw(st.permutations(ALIAS_NAMES)))

    def alias() -> str | None:
        return next(names) if draw(st.booleans()) else None

    extended = draw(st.booleans())
    dimensions = draw(st.lists(st.sampled_from(DIMENSIONS + (["orders.buyer.region"] if extended else [])),
                               max_size=2, unique=True))
    granularities = draw(st.lists(st.sampled_from(["day", "month", "year", "fortnight"]), max_size=2, unique=True))
    metric_pool = METRICS + (["orders.big"] if extended else []) + (["cumsum(sum(orders.amount))"] if granularities else [])
    metrics = draw(st.lists(st.sampled_from(metric_pool), max_size=3, unique=True))
    query: dict[str, Any] = {
        "dimensions": [_entry("field", d, alias(), **({"label": "D"} if draw(st.booleans()) else {}))
                       for d in dimensions],
        "time_dimensions": [
            {"field": "orders.created_at", "granularity": g, "alias": alias() if i == 0 else f"t{i}",
             "date_range": draw(st.sampled_from([None, ["2024-01-01", "2024-03-31"], ["2024-02"], ["2024-02", None]]))}
            for i, g in enumerate(granularities)],
        "metrics": [_entry("metric", m, alias(), **draw(st.sampled_from(METRIC_METADATA))) for m in metrics],
    }
    if draw(st.booleans()):
        query["population"] = "orders"
        query["population_inferred"] = draw(st.booleans())
    if extended:
        query["extensions"] = [{
            "dataset": "orders",
            "metrics": [{"name": "big", "expression": draw(st.sampled_from(BIG_EXPRESSIONS)),
                         **draw(st.sampled_from(METRIC_METADATA))}],
            "relationships": [{"name": "buyer", "to": "customers", "from_columns": ["customer_id"],
                               "to_columns": ["id"], **draw(st.sampled_from(
                                   [{}, {"join_type": "inner"}, {"description": "R", "meta": {"k": "v"}}]))}]}]
    filters = draw(st.lists(st.sampled_from(FILTERS_POOL + (["sum(orders.amount) > 0"] if metrics else [])),
                            max_size=3, unique=True))
    if filters:
        query["filters"] = " and ".join(filters) if draw(st.booleans()) else filters
    if any("{m}" in f for f in filters):
        query["variables"] = {"m": draw(st.sampled_from([5, 20.5]))}
    keys = [e["alias"] if isinstance(e, dict) and e.get("alias") else (e["field"] if isinstance(e, dict) else e)
            for e in query["dimensions"]] + [m["alias"] if isinstance(m, dict) and m.get("alias") else
                                             (m["metric"] if isinstance(m, dict) else m) for m in query["metrics"]]
    order_pool = keys + ["count(orders.*)", "orders.status"]
    query["order"] = [{"field": f, "direction": draw(st.sampled_from(["asc", "desc"])),
                       "nulls": draw(st.sampled_from([None, "first", "last"]))}
                      for f in draw(st.lists(st.sampled_from(order_pool), max_size=2, unique=True))]
    query["limit"] = draw(st.sampled_from([None, 3]))
    query["offset"] = draw(st.sampled_from([None, 1]))
    query["name"] = draw(st.sampled_from([None, "q"]))
    query["time_zone"] = draw(st.sampled_from([None, "UTC", "Europe/Berlin"]))
    query["whole_periods_only"] = draw(st.booleans())
    query["to_many_handling"] = draw(st.sampled_from([None, "error"]))
    if len(granularities) == 1 and draw(st.booleans()):
        query["main_time_dimension"] = "orders.created_at"
    if not metrics:
        query["distinct_dimension_values"] = draw(st.booleans())
    return {k: v for k, v in query.items() if v not in (None, [])}


SET_INPUT_FILTERS = ["orders.amount > 10", "orders.amount > 50", "customers.region = 'EU'", "orders.status <> 'void'"]


@st.composite
def set_lists(draw: st.DrawFn) -> list[dict[str, Any]]:
    """Two or three input stages and set queries over them: the final entry, a population, or another's input."""
    filters = draw(st.lists(st.sampled_from(SET_INPUT_FILTERS), min_size=2, max_size=3, unique=True))
    raw = draw(st.booleans())
    inputs = [{"name": f"i{k}", "population": "orders", "dimensions": [{"field": "orders.status", "alias": "status"}],
               "filters": [f], **({"distinct_dimension_values": False} if raw else {})} for k, f in enumerate(filters)]
    names = [i["name"] for i in inputs]

    def combined(over: list[str], **extra: Any) -> dict[str, Any]:
        entry: dict[str, Any] = {"operation": draw(st.sampled_from(["union", "intersect", "except"])),
                                 "all": draw(st.booleans()), "inputs": over, **extra}
        if draw(st.booleans()):
            entry["order"] = [{"field": "status", "direction": draw(st.sampled_from(["asc", "desc"])),
                               "nulls": draw(st.sampled_from([None, "first", "last"]))}]
        entry["limit"] = draw(st.sampled_from([None, 0, 2]))
        entry["offset"] = draw(st.sampled_from([None, 1]))
        return {k: v for k, v in entry.items() if v is not None}

    shape = draw(st.sampled_from(["final", "population", "input"]))
    if shape == "final":
        entries, final = [], combined(names, name=draw(st.sampled_from([None, "u"])))
    elif shape == "population":
        entries = [combined(names, name="u")]
        final = {"population": "u", "dimensions": ["u.status"], "metrics": [{"metric": "count(*)", "alias": "n"}]}
    else:
        entries, final = [combined(names[:2], name="u")], combined(["u", names[-1]])
    return [*draw(st.permutations([*inputs, *entries])), final]


@st.composite
def stage_lists(draw: st.DrawFn) -> list[dict[str, Any]]:
    if draw(st.booleans()):
        return draw(set_lists())
    stage = draw(queries())
    assume(stage.get("dimensions") and stage.get("metrics") and not stage.get("name"))
    stage = {**stage, "name": "s"}
    final = {"population": "s", "metrics": [{"metric": "count(s.*)", "alias": "c"}]}
    return [stage, final]


def _sets(stages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [s for s in stages if "operation" in s]


#: Each set-query shape ``stage_lists`` must be able to draw.
DRAWN = {
    **{op: (lambda op: lambda ss: any(s["operation"] == op for s in _sets(ss)))(op)
       for op in ("union", "intersect", "except")},
    "all": lambda ss: any(s.get("all") for s in _sets(ss)),
    "not all": lambda ss: any(not s.get("all") for s in _sets(ss)),
    "two inputs": lambda ss: any(len(s["inputs"]) == 2 for s in _sets(ss)),
    "three inputs": lambda ss: any(len(s["inputs"]) == 3 for s in _sets(ss)),
    "a final set query": lambda ss: "operation" in ss[-1],
    "a set query population": lambda ss: ss[-1].get("population") in {s.get("name") for s in _sets(ss)},
    "a set query input": lambda ss: any(i in {s.get("name") for s in _sets(ss)} for s in _sets(ss)
                                        for i in s["inputs"]),
    "a set query declared before its inputs": lambda ss: "operation" in ss[0],
    "order": lambda ss: any(s.get("order") for s in _sets(ss)),
    "limit": lambda ss: any(s.get("limit") is not None for s in _sets(ss)),
    "offset": lambda ss: any(s.get("offset") is not None for s in _sets(ss)),
}


@pytest.mark.parametrize("shape", sorted(DRAWN))
def test_the_stage_list_strategy_draws_each_set_query_shape(shape: str) -> None:
    find(stage_lists(), DRAWN[shape], settings=settings(max_examples=5000, database=None, derandomize=True,
                                                        suppress_health_check=[HealthCheck.too_slow, HealthCheck.filter_too_much]))


async def _valid(engine: SlayerQueryEngine, query: Any) -> bool:
    """Whether ``query`` runs: a dry run passes and every query stage selects something (DEV-2563)."""
    stages = [s for s in (query if isinstance(query, list) else [query]) if "operation" not in s]
    if not all(s.get("dimensions") or s.get("time_dimensions") or s.get("metrics") for s in stages):
        return False
    try:
        await engine.execute(query, dry_run=True)
    except (SlayerError, ValidationError, ValueError):
        return False
    return True


#: Fixed examples in CI, so a PR fails only on what it changes; local and nightly runs explore new ones.
DERANDOMIZE = bool(os.environ.get("CI")) and os.environ.get("GITHUB_EVENT_NAME") != "schedule"
GENERATED = settings(max_examples=150, deadline=None, derandomize=DERANDOMIZE,
                     suppress_health_check=[HealthCheck.too_slow, HealthCheck.filter_too_much])


@MODULE_LOOP
@GENERATED
@example(query={
    "dimensions": ["orders.status", {"field": "customers.region", "alias": "status"}],
    "time_dimensions": [{"field": "orders.created_at", "granularity": "day"}],
    "metrics": ["cumsum(sum(orders.amount))", "max(customers.tier)"]})
@example(query={
    "dimensions": [{"field": "iif(sum(orders.amount, partition_by=orders.status) > 100, 'h', 'l')"}],
    "time_dimensions": [{"field": "orders.created_at", "granularity": "day", "date_range": ["2024-02"]}],
    "metrics": [{"metric": "revenue_per_customer"}],
    "extensions": [{"dataset": "orders", "relationships": [{"name": "buyer", "to": "customers",
                                                            "from_columns": ["customer_id"], "to_columns": ["id"],
                                                            "join_type": "inner"}]}]})
@given(query=st.one_of(queries(), stage_lists()))
async def test_a_generated_query_round_trips(shop: SlayerQueryEngine, query: Any) -> None:
    assume(await _valid(shop, query))
    assert await round_trip_problem(shop, query) is None


# --------------------------------------------------------------------------- #
# Every documented query, and every query of the golden-SQL fixtures
# --------------------------------------------------------------------------- #
DOC_QUERIES = [pytest.param(q, id=f"{page.path}:{q.line}")
               for page in (load_page(p) for p in in_scope_pages()) for q in page.checked_queries()]


@pytest.mark.parametrize("doc_query", DOC_QUERIES)
async def test_a_documented_query_round_trips(doc_demo_storage: YAMLStorage, doc_query: DocQuery) -> None:
    async with owned_query_engine(storage=doc_demo_storage) as engine:
        assert await round_trip_problem(engine, doc_query.query) is None


GOLDEN_MODULES = sorted(p.stem for p in Path(__file__).parent.glob("test_*golden*.py"))


def _golden(name: str) -> Any:
    module = importlib.import_module(f"tests.{name}")
    if not all(hasattr(module, a) for a in ("_cases", "_generate_one", "DIALECTS")):
        pytest.skip(f"{name} renders without SlayerQueryEngine.execute; the harvest covers it")
    return module


@pytest.mark.parametrize("name", GOLDEN_MODULES)
async def test_every_golden_fixture_query_round_trips(name: str) -> None:
    module = _golden(name)
    dialect = "duckdb" if "duckdb" in module.DIALECTS else module.DIALECTS[0]
    problems: list[str] = []
    with harvesting(problems.append):
        for case_id, query in module._cases().items():
            outcome = await module._generate_one(query, dialect)
            assert outcome is not None, case_id
    assert problems == []
