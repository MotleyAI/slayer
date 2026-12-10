"""Law: a name an entry declares reads alike in every position, as that entry's expression written in its place.

Each name binds to the value of its declaring entry (or the same typed error); an entry never reads its own name;
names never read through a cycle. Enforces ``architecture/semantics.arc42.md`` §4 Principle 1.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator, Callable
from typing import Any

import pytest
import pytest_asyncio
from pydantic import BaseModel

from slayer.core.errors import MetricCycleError
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2243_fixtures import document_engine
from tests._dev2420_fixtures import Outcome, assert_same_outcome, outcome
from tests._module_engines import MODULE_LOOP, checked
from tests._query_namespace_fixtures import BACKENDS, m, tpch_engine

SHARED = pytest_asyncio.fixture(scope="module", loop_scope="module", params=BACKENDS)
FRAME_TD = {"field": "orders.ordered_at", "granularity": "month"}
SHIP_TD = {"field": "orders.shipped_at", "granularity": "month", "alias": "ship_m"}

Query = dict[str, Any]


class Kind(BaseModel):
    """A declaring entry: the name it declares, its expression, and how a test reads it."""

    name: str
    #: The entries the kind adds to the query, keyed by query field.
    declares: dict[str, list[Any]]
    #: The declaring entry's expression, written in the name's place.
    expression: str
    #: What ``main_time_dimension`` names in the name's place.
    selector: str
    #: A filter predicate tail.
    predicate: str
    #: The result key the declaring entry projects.
    column: str
    has_axis: bool = False


KINDS: dict[str, Kind] = {
    "metric_alias": Kind(name="tot", declares={"metrics": [m("sum(orders.amount)", "tot")]},
                         expression="sum(orders.amount)", selector="sum(orders.amount)", predicate="> 50",
                         column="tot"),
    "typed_metric_alias": Kind(
        name="tq", declares={"metrics": [{"metric": "avg(orders.amount) / 7", "alias": "tq", "datatype": "Integer"}]},
        expression="cast(avg(orders.amount) / 7 as integer)", selector="cast(avg(orders.amount) / 7 as integer)",
        predicate="IN (3, 4)", column="tq"),
    "dimension_alias": Kind(name="st", declares={"dimensions": [{"field": "orders.status", "alias": "st"}]},
                            expression="orders.status", selector="orders.status", predicate="= 'ok'", column="st"),
    "computed_dimension_name": Kind(name="orders.upper_status", declares={"dimensions": ["upper(orders.status)"]},
                                    expression="upper(orders.status)", selector="upper(orders.status)",
                                    predicate="= 'OK'", column="orders.upper_status"),
    "time_dimension_name": Kind(name="m", declares={"time_dimensions": [{**FRAME_TD, "alias": "m"}]},
                                expression="date_trunc('month', orders.ordered_at)", selector="orders.ordered_at",
                                predicate=">= DATE '2024-02-01'", column="m", has_axis=True),
    "derived_result_key": Kind(name="orders.amount_sum", declares={"metrics": ["sum(orders.amount)"]},
                               expression="sum(orders.amount)", selector="sum(orders.amount)", predicate="> 50",
                               column="orders.amount_sum"),
}


def base(kind: Kind) -> Query:
    query: Query = {"population": "orders", "dimensions": [], "time_dimensions": [] if kind.has_axis else [FRAME_TD],
                    "metrics": [m("count(orders.*)", "n")]}
    for key, entries in kind.declares.items():
        query[key] = [*entries, *query[key]]
    return query


def _add(query: Query, key: str, *entries: Any) -> Query:
    return {**query, key: [*query.get(key, []), *entries]}


#: Reading position → ``(query, operand, kind) -> query``; the operand is the name or what it stands for.
POSITIONS: dict[str, Callable[[Query, str, Kind], Query]] = {
    "metric": lambda q, r, k: _add(q, "metrics", m(f"coalesce({r}, {r})", "r")),
    "metric_in_aggregation": lambda q, r, k: _add(q, "metrics", m(f"max({r})", "r")),
    "metric_in_transform": lambda q, r, k: _add(q, "metrics", m(f"lag({r})", "r")),
    "partition_by": lambda q, r, k: _add(q, "metrics", m(f"sum(orders.amount, partition_by={r})", "r")),
    "dimension": lambda q, r, k: _add(q, "dimensions", {"field": f"coalesce({r}, {r})", "alias": "r"}),
    "time_dimension": lambda q, r, k: _add(q, "time_dimensions", {"field": r, "granularity": "year", "alias": "r"}),
    "main_time_dimension": lambda q, r, k: {**_add(_add(q, "time_dimensions", SHIP_TD), "metrics",
                                                   m("cumsum(count(orders.*))", "r")), "main_time_dimension": r},
    "filter": lambda q, r, k: {**q, "filter": [f"{r} {k.predicate}"]},
    "order": lambda q, r, k: {**q, "order": [{"field": r, "direction": "desc"}]},
}


#: Positions where the typed alias's value is compared with the written cast unread through its column.
TRUNCATING_POSITIONS = frozenset({"metric", "metric_in_aggregation", "metric_in_transform"})


@SHARED
async def seed(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    async with checked(tpch_engine(request.param)) as engine:
        yield engine


@SHARED
async def sales(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    async with checked(document_engine(backend=request.param)) as engine:
        yield engine


def _column(o: Outcome, key: str) -> list[Any]:
    i = o.columns.index(key)
    return [r[i] for r in o.rows]


def assert_reads_alike(named: Outcome, longhand: Outcome, *, ordered_by: str | None) -> None:
    assert_same_outcome(named, longhand, same_sql=False)
    if ordered_by is not None and longhand.error is None:
        assert _column(named, ordered_by) == _column(longhand, ordered_by)


@MODULE_LOOP
@pytest.mark.parametrize("position", list(POSITIONS))
@pytest.mark.parametrize("kind", list(KINDS))
async def test_a_declared_name_reads_as_its_entry(seed: SlayerQueryEngine, kind: str, position: str,
                                                  request: pytest.FixtureRequest) -> None:
    if (request.node.callspec.params["seed"] == "sqlite" and kind == "typed_metric_alias"
            and position in TRUNCATING_POSITIONS):
        request.applymarker(pytest.mark.xfail(strict=True, reason=(
            "DEV-2624 will fix: on SQLite a declared Integer truncates, the written cast rounds")))
    k = KINDS[kind]
    written = k.selector if position == "main_time_dimension" else k.expression
    named = await outcome(seed, POSITIONS[position](base(k), k.name, k))
    longhand = await outcome(seed, POSITIONS[position](base(k), written, k))
    assert_reads_alike(named, longhand, ordered_by=k.column if position == "order" else None)


#: Positions inside an entry, where the entry could read its own name: ``(name read, name declared) -> query``.
ENTRY_POSITIONS: dict[str, Callable[[str, str], Query]] = {
    "metric": lambda r, a: base(KINDS["metric_alias"]) | {"metrics": [m(f"coalesce({r}, {r})", a)]},
    "metric_in_aggregation": lambda r, a: base(KINDS["metric_alias"]) | {"metrics": [m(f"max({r})", a)]},
    "metric_in_transform": lambda r, a: base(KINDS["metric_alias"]) | {"metrics": [m(f"lag({r})", a)]},
    "partition_by": lambda r, a: base(KINDS["metric_alias"]) | {
        "metrics": [m(f"sum(orders.amount, partition_by={r})", a)]},
    "dimension": lambda r, a: _add(base(KINDS["metric_alias"]), "dimensions", {"field": f"coalesce({r}, {r})",
                                                                                "alias": a}),
    "time_dimension": lambda r, a: _add(base(KINDS["metric_alias"]), "time_dimensions",
                                        {"field": r, "granularity": "year", "alias": a}),
    "main_time_dimension": lambda r, a: {**_add(base(KINDS["metric_alias"]), "time_dimensions",
                                                {"field": r, "granularity": "month", "alias": a}),
                                         "main_time_dimension": a},
}


@MODULE_LOOP
@pytest.mark.parametrize("position", list(ENTRY_POSITIONS))
async def test_an_entry_never_reads_its_own_name(seed: SlayerQueryEngine, position: str) -> None:
    own = await outcome(seed, ENTRY_POSITIONS[position]("zz_own", "zz_own"))
    undeclared = await outcome(seed, ENTRY_POSITIONS[position]("zz_undeclared", "zz_own"))
    assert undeclared.error is not None
    assert own.error is undeclared.error


@MODULE_LOOP
@pytest.mark.parametrize("position", list(ENTRY_POSITIONS))
async def test_names_never_read_through_a_cycle(seed: SlayerQueryEngine, position: str) -> None:
    cyclic = _add(ENTRY_POSITIONS[position]("b", "a"), "metrics", m("coalesce(a, a)", "b"))
    assert (await outcome(seed, cyclic)).error is MetricCycleError


#: Positions on the Appendix B model; it has no time field, so the transform compares refusals only.
SALES_POSITIONS = ("metric", "metric_in_aggregation", "metric_in_transform", "partition_by", "dimension", "filter",
                   "order")
RPC = "revenue_per_customer"
RPC_WRITTEN = "sum(orders.amount) / count(distinct customers.customer_id)"
SALES_KIND = Kind(name=RPC, declares={}, expression=RPC_WRITTEN, selector=RPC_WRITTEN, predicate="> 200", column=RPC)


def sales_base(*metrics: Any) -> Query:
    return {"dimensions": ["customers.region"], "metrics": [m("count(orders.*)", "n"), *metrics]}


@MODULE_LOOP
@pytest.mark.parametrize("position", SALES_POSITIONS)
async def test_a_model_scoped_metric_reads_as_its_expression(sales: SlayerQueryEngine, position: str) -> None:
    named = await outcome(sales, POSITIONS[position](sales_base(), RPC, SALES_KIND))
    longhand = await outcome(sales, POSITIONS[position](sales_base(), RPC_WRITTEN, SALES_KIND))
    assert_reads_alike(named, longhand, ordered_by=None)


@MODULE_LOOP
@pytest.mark.parametrize("position", SALES_POSITIONS)
async def test_a_sibling_alias_shadows_a_model_scoped_metric(sales: SlayerQueryEngine, position: str) -> None:
    shadow = sales_base(m("sum(orders.amount)", RPC))
    kind = SALES_KIND.model_copy(update={"expression": "sum(orders.amount)"})
    named = await outcome(sales, POSITIONS[position](shadow, RPC, kind))
    longhand = await outcome(sales, POSITIONS[position](shadow, "sum(orders.amount)", kind))
    assert_reads_alike(named, longhand, ordered_by=RPC if position == "order" else None)
