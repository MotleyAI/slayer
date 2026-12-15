"""Quoted text is never a reference, and reported variable demand is binding's (system §3.8)."""

from __future__ import annotations

import json
from typing import Any, Callable, Optional

import pytest

from slayer.core.errors import SlayerError, TimeSpineError, VariableError
from slayer.core.models import DatasetMetric, SlayerDataset
from slayer.core.query import (
    OrderItem,
    SlayerQuery,
    extract_placeholder_names,
)
from slayer.core.warnings import NormalizationWarning
from slayer.engine.plan import _StagePlanner
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.inspect.dataset_render import dataset_skeleton_fields, render_dataset_inspection

from tests._dev2187_fixtures import BACKENDS, assert_same, canonical_rows, orders_fields, orders_engine
from tests._slayer_sql_fixtures import run as run_sql
from tests._slayer_sql_fixtures import scott_engine
from tests._slayer_sql_harvest import harvesting_now


@pytest.fixture(params=BACKENDS)
async def engine(request):
    async with orders_engine(request.param) as eng:
        yield eng


def _orders(**body: Any) -> dict[str, Any]:
    return {"population": "orders", **body}


def _month(**extra: Any) -> dict[str, Any]:
    return {"field": "created_at", "granularity": "month", **extra}


SPINE_MONTHS = [{"field": "time_spine.timestamp", "granularity": "month",
                 "date_range": ["2025-01-01", "2025-03-31"]}]

# A Mode-B surface holding the boolean text ``t``.
SURFACES: dict[str, Callable[[str], dict[str, Any]]] = {
    "filter": lambda t: {"filter": [t], "metrics": ["count(orders.*)"]},
    "measure": lambda t: {"metrics": [{"metric": f"sum(iif({t}, amount, 0))", "alias": "m"}]},
    "computed-dimension": lambda t: {
        "dimensions": [{"field": f"iif({t}, 'y', 'n')", "alias": "flag"}], "metrics": ["count(orders.*)"]},
    "time-dimension": lambda t: {
        "time_dimensions": [{"field": f"iif({t}, created_at, shipped_at)", "granularity": "month", "alias": "d"}],
        "metrics": ["count(orders.*)"]},
    "order": lambda t: {"dimensions": ["orders.note"], "metrics": ["count(orders.*)"], "order": [{"field": f"iif({t}, 0, 1)"}]},
}


# --------------------------------------------------------------------------- #
# A literal naming the root keeps its text
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("surface", sorted(SURFACES))
async def test_a_literal_naming_the_root_reaches_the_database_verbatim(engine: SlayerQueryEngine, surface: str) -> None:
    resp = await engine.execute(_orders(**SURFACES[surface]("orders.note = 'see orders.x'")), dry_run=True)
    assert "'see orders.x'" in (resp.sql or "")


async def test_a_literal_naming_the_root_filters_on_its_text(engine: SlayerQueryEngine) -> None:
    resp = await engine.execute(_orders(dimensions=["orders.id"], filter=["orders.note = 'see orders.x'"]))
    assert [r["orders.id"] for r in resp.data] == [1]


async def test_a_literal_naming_the_root_inside_a_measure(engine: SlayerQueryEngine) -> None:
    resp = await engine.execute(_orders(metrics=[{"metric": "sum(iif(orders.note = 'see orders.x', orders.amount, 0))", "alias": "m"}]))
    assert float(resp.data[0]["m"]) == 10.0


async def test_a_literal_naming_the_root_inside_an_order_expression(engine: SlayerQueryEngine) -> None:
    resp = await engine.execute(_orders(
        dimensions=["orders.note"], metrics=["count(orders.*)"], order=[{"field": "iif(orders.note = 'see orders.x', 0, 1)"}],
    ))
    assert resp.data[0]["orders.note"] == "see orders.x"


# --------------------------------------------------------------------------- #
# A quoted identifier names exactly what it spells
# --------------------------------------------------------------------------- #
QUOTED_ROOT_SURFACES = {
    "filter": {"filter": ['orders."orders.x" = 1'], "metrics": ["count(orders.*)"]},
    "measure": {"metrics": ['sum(orders."orders.x")']},
    "computed-dimension": {"dimensions": [{"field": 'orders."orders.x" + 1', "alias": "q"}], "metrics": ["count(orders.*)"]},
    "order": {"dimensions": ["orders.status"], "metrics": ["count(orders.*)"], "order": [{"field": 'orders."orders.x" + 1'}]},
}


@pytest.mark.parametrize("surface", sorted(QUOTED_ROOT_SURFACES))
async def test_a_quoted_identifier_naming_the_root_is_one_identifier(engine: SlayerQueryEngine, surface: str) -> None:
    body = _orders(**QUOTED_ROOT_SURFACES[surface])
    with pytest.raises(SlayerError) as info:
        await engine.execute(body, dry_run=True)
    assert "orders.x" in str(info.value)


@pytest.mark.parametrize(("quoted", "bare"), [
    ({"filter": ['orders."status" = \'paid\''], "metrics": ["count(orders.*)"]}, {"filter": ["orders.status = 'paid'"], "metrics": ["count(orders.*)"]}),
    ({"metrics": ['sum(orders."amount")']}, {"metrics": ["sum(orders.amount)"]}),
], ids=["filter", "measure"])
async def test_a_quoted_identifier_names_its_column(engine: SlayerQueryEngine, quoted: dict, bare: dict) -> None:
    await assert_same(engine, _orders(**quoted), _orders(**bare))


async def test_a_quoted_time_dimension_names_its_column(engine: SlayerQueryEngine) -> None:
    quoted = await engine.execute(_orders(time_dimensions=["date_trunc('month', orders.\"created_at\")"], metrics=["count(orders.*)"]))
    bare = await engine.execute(_orders(time_dimensions=["date_trunc('month', orders.created_at)"], metrics=["count(orders.*)"]))
    assert quoted.columns == bare.columns
    assert canonical_rows(quoted) == canonical_rows(bare)


MAIN_TIME = {"time_dimensions": ["date_trunc('month', created_at)", "date_trunc('month', shipped_at)"],
             "metrics": [{"metric": "change(count(orders.*))", "alias": "c"}]}


async def test_a_quoted_main_time_dimension_names_its_column(engine: SlayerQueryEngine) -> None:
    await assert_same(engine, _orders(**MAIN_TIME, main_time_dimension='orders."created_at"'),
                      _orders(**MAIN_TIME, main_time_dimension="orders.created_at"))


async def test_a_quoted_main_time_dimension_naming_the_root_is_one_identifier(engine: SlayerQueryEngine) -> None:
    body = _orders(**MAIN_TIME, main_time_dimension='orders."orders.created_at"')
    with pytest.raises(SlayerError) as info:
        await engine.execute(body, dry_run=True)
    assert "orders.created_at" in str(info.value)


# --------------------------------------------------------------------------- #
# A literal naming the spine is not a spine query
# --------------------------------------------------------------------------- #
SPINE_LITERAL = {
    "filter": {"filter": ["orders.note = 'time_spine.x'"]},
    "computed-dimension": {"dimensions": [{"field": "iif(orders.note = 'time_spine.x', 'y', 'n')", "alias": "flag"}]},
    "time-dimension": {"time_dimensions": [
        _month(), {"field": "iif(orders.note = 'time_spine.x', orders.created_at, orders.shipped_at)", "granularity": "year", "alias": "y"},
    ]},
}


async def test_a_literal_naming_the_spine_is_not_a_spine_query(engine: SlayerQueryEngine) -> None:
    resp = await engine.execute(_orders(time_dimensions=[_month()], metrics=["count(orders.*)"],
                                        filter=["orders.note = 'time_spine.x'"]))
    assert [(str(r["orders.created_at"])[:10], str(r["orders._count"])) for r in resp.data] == [("2025-02-01", "1")]


@pytest.mark.parametrize("rooted", [True, False], ids=["root", "inferred"])
@pytest.mark.parametrize(("text", "variables"), [
    ("time_spine.timestamp >= date '2025-01-01' + interval '31 days'", {}),
    ("time_spine.timestamp >= date '2025-01-01' + interval '{n} days'", {"n": 31}),
], ids=["literal", "placeholder"])
async def test_a_spine_filter_reads_as_the_template_binding_parses(
    engine: SlayerQueryEngine, rooted: bool, text: str, variables: dict[str, Any],
) -> None:
    body = {"dimensions": ["orders.status"], "metrics": ["count(orders.id)"], "filter": [text]}
    body = _orders(**body) if rooted else body
    with pytest.raises(TimeSpineError, match="not a lower or upper bound"):
        await engine.execute(body, variables=variables)


@pytest.mark.parametrize("surface", sorted(SPINE_LITERAL))
async def test_spine_literals_leave_the_population_alone(engine: SlayerQueryEngine, surface: str) -> None:
    body = {"time_dimensions": [_month()], "metrics": ["count(orders.*)"], **SPINE_LITERAL[surface]}
    resp = await engine.execute(_orders(**body))
    assert {str(r["orders.created_at"])[:7] for r in resp.data} <= {"2025-01", "2025-02", "2025-03"}
    assert "time_spine" not in (resp.sql or "").replace("'time_spine.x'", "")


# --------------------------------------------------------------------------- #
# A literal naming a query-backed dataset does not splice it
# --------------------------------------------------------------------------- #
@pytest.fixture
def spliced(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    names: list[str] = []
    real = _StagePlanner._splice

    def spy(self: _StagePlanner, name: str, **kwargs: Any) -> None:
        if not harvesting_now():
            names.append(name)
        real(self, name, **kwargs)

    monkeypatch.setattr(_StagePlanner, "_splice", spy)
    return names


SPLICE_LITERAL: dict[str, Callable[[str], dict[str, Any]]] = {
    "filter": lambda lit: {"metrics": ["count(orders.id)"], "filter": [f"orders.note <> '{lit}'"]},
    "measure": lambda lit: {"metrics": [{"metric": f"sum(iif(orders.note = '{lit}', 1, 0))", "alias": "m"}]},
    "computed-dimension": lambda lit: {
        "metrics": ["count(orders.id)"],
        "dimensions": [{"field": f"iif(orders.note = '{lit}', 'y', 'n')", "alias": "flag"}]},
}


@pytest.mark.parametrize("surface", sorted(SPLICE_LITERAL))
async def test_a_literal_naming_a_query_backed_model_does_not_splice_it(
    engine: SlayerQueryEngine, spliced: list[str], surface: str,
) -> None:
    await engine.execute({"time_dimensions": SPINE_MONTHS, **SPLICE_LITERAL[surface]("zz")}, dry_run=True)
    neutral = list(spliced)
    spliced.clear()
    await engine.execute({"time_dimensions": SPINE_MONTHS, **SPLICE_LITERAL[surface]("qb.x")}, dry_run=True)
    assert spliced == neutral


async def test_a_filter_literal_naming_a_query_backed_model_splices_nothing(
    engine: SlayerQueryEngine, spliced: list[str],
) -> None:
    await engine.execute({"population": "orders", "time_dimensions": SPINE_MONTHS, **SPLICE_LITERAL["filter"]("qb.x")},
                         dry_run=True)
    assert "qb" not in spliced


async def test_a_query_backed_root_is_spliced(engine: SlayerQueryEngine, spliced: list[str]) -> None:
    await engine.execute({"population": "qb", "metrics": ["sum(qb.tot)"]}, dry_run=True)
    assert spliced == ["qb"]


# --------------------------------------------------------------------------- #
# Reported variable demand equals binding's lookups
# --------------------------------------------------------------------------- #
DEMANDS: dict[str, set[str]] = {
    "orders.note = '{x}'": {"x"},
    "orders.amount > {x}": {"x"},
    "orders.note = '{x}' AND orders.amount > {y}": {"x", "y"},
    "orders.note = '{{x}}'": set(),
    "regexp_like(orders.note, '[0-9]{3}')": set(),
    "orders.note = '{1, 2}'": set(),
}


@pytest.mark.parametrize("text", sorted(DEMANDS))
@pytest.mark.parametrize("surface", sorted(SURFACES))
async def test_reported_demand_is_what_binding_looks_up(engine: SlayerQueryEngine, surface: str, text: str) -> None:
    body = _orders(**SURFACES[surface](text))
    expected = DEMANDS[text]
    assert extract_placeholder_names(SlayerQuery.model_validate(body)) == expected
    await engine.execute({**body, "variables": dict.fromkeys(expected, 1)}, dry_run=True)
    for name in expected:
        missing = {**body, "variables": dict.fromkeys(expected - {name}, 1)}
        with pytest.raises(VariableError, match=f"'{name}'"):
            await engine.execute(missing, dry_run=True)


@pytest.mark.parametrize("surface", sorted(SURFACES))
async def test_a_quoted_identifier_placeholder_is_refused_and_never_demanded(
    engine: SlayerQueryEngine, surface: str,
) -> None:
    body = _orders(**SURFACES[surface]('"{x}" = 1'))
    try:
        query = SlayerQuery.model_validate(body)
    except ValueError:
        return
    assert extract_placeholder_names(query) == set()
    with pytest.raises(ValueError):
        await engine.execute({**body, "variables": {"x": 1}}, dry_run=True)


def _backing(filter_text: str) -> SlayerDataset:
    return SlayerDataset(name="qbv", data_source="test", source_queries=[SlayerQuery.model_validate(
        {"population": "orders", "metrics": ["count(orders.*)"], "filters": [filter_text]})])


@pytest.mark.parametrize(("filter_text", "required"), [
    ("status = '{s}' AND amount > {min}", ["min", "s"]),
    ("orders.status = '{{s}}' OR regexp_like(orders.status, '[0-9]{3}')", []),
    ('"{x}" = 1', []),
], ids=["looked-up", "not-looked-up", "quoted-identifier"])
async def test_inspection_reports_the_looked_up_variables(
    engine: SlayerQueryEngine, filter_text: str, required: list[str],
) -> None:
    rendered = await render_dataset_inspection(dataset=_backing(filter_text), storage=engine.storage, engine=None,
                                             format="json")
    assert json.loads(rendered)["backing_query"]["required_variables"] == required


async def test_text_binding_does_not_look_up_runs_without_variables(engine: SlayerQueryEngine) -> None:
    await engine.storage.save_dataset(_backing("orders.status = '{{s}}' OR regexp_like(orders.status, '[0-9]{3}')"))
    resp = await engine.execute({"population": "qbv", "metrics": ["count(qbv.*)"]})
    assert resp.data


@pytest.mark.parametrize(("filter_text", "needed"), [
    ("orders.note = '{x}'", {"x"}),
    ("orders.note = '{{x}}'", set()),
], ids=["looked-up", "doubled-brace"])
async def test_a_spliced_backing_query_looks_up_what_it_reports(
    engine: SlayerQueryEngine, filter_text: str, needed: set[str],
) -> None:
    await engine.storage.save_dataset(_backing(filter_text))
    body = {"population": "qbv", "metrics": ["count(qbv.*)"]}
    await engine.execute(body, variables=dict.fromkeys(needed, "a"), dry_run=True)
    for name in needed:
        with pytest.raises(VariableError, match=f"'{name}'"):
            await engine.execute(body, dry_run=True)


@pytest.mark.parametrize(("formula", "required"), [
    ("sum(iif(orders.note = '{x}', orders.amount, 0))", ["x"]),
    ("sum(iif(orders.note = '{{x}}', orders.amount, 0))", []),
    ("sum(iif(regexp_like(orders.note, '[0-9]{3}'), orders.amount, 0))", []),
    ('sum(iif("{x}" = 1, amount, 0))', []),
], ids=["looked-up", "doubled-brace", "digit-braces", "quoted-identifier"])
def test_saved_measure_formula_demand(formula: str, required: list[str]) -> None:
    model = SlayerDataset(name="m", sql_table="orders", data_source="test", fields=orders_fields(),
                        metrics=[DatasetMetric(name="v", expression=formula)])
    assert dataset_skeleton_fields(dataset=model)["variables"]["required"] == required


# --------------------------------------------------------------------------- #
# Parity pins: order coercion
# --------------------------------------------------------------------------- #
ORDER_PINS: dict[str, tuple[Optional[str], Optional[str]]] = {
    "status": ("status", None),
    "customers.name": ("customers.name", None),
    "orders.status": ("orders.status", None),
    "sum(revenue)": (None, "sum(revenue)"),
    "my_agg(price)": (None, "my_agg(price)"),
    "month(created_at)": (None, "month(created_at)"),
    "count(orders.*)": (None, "count(orders.*)"),
    "sum(orders.amount)": (None, "sum(orders.amount)"),
    'sum(orders."amount")': (None, 'sum(orders."amount")'),
    "change(sum(revenue))": (None, "change(sum(revenue))"),
    "rev / cnt": (None, "rev / cnt"),
    "amount::int": (None, "amount::int"),
    "orders.amount + 1": (None, "orders.amount + 1"),
}

ORDER_LITERALS = [
    "orders.status || 'a:b'", "iif(note = 'x:y', 1, 0)", "coalesce(note, 'a)b')", "coalesce(note, 'a(b')",
    "'a:b'", "upper(note) || ':'",
]


@pytest.mark.parametrize("entry", sorted(ORDER_PINS))
def test_order_coercion_pin(entry: str) -> None:
    column = OrderItem.model_validate({"field": entry})
    coerced = (column.ref.full_name if column.ref else None, column.raw_expression)
    assert coerced == ORDER_PINS[entry]


@pytest.mark.parametrize("entry", ORDER_LITERALS)
def test_an_order_literal_is_one_whole_expression(entry: str) -> None:
    column = OrderItem.model_validate({"field": entry})
    assert column.ref is None
    assert column.raw_expression == entry


@pytest.mark.parametrize(("entry", "expected"), [
    ("orders.status || 'a:b'", ["paid", "open"]),
    ("iif(orders.status || ':' = 'open:', 1, 0)", ["open", "paid"]),
], ids=["concat", "call"])
async def test_an_order_literal_sorts_by_the_whole_expression(
    engine: SlayerQueryEngine, entry: str, expected: list[str],
) -> None:
    resp = await engine.execute(_orders(dimensions=["orders.status"], metrics=["count(orders.*)"],
                                        order=[{"field": entry, "direction": "desc"}]))
    assert [r["orders.status"] for r in resp.data] == expected


# --------------------------------------------------------------------------- #
# Parity pins: functional time dimensions
# --------------------------------------------------------------------------- #
TD_PINS: dict[str, tuple[str, str]] = {
    "date_trunc('month', created_at)": ("created_at", "month"),
    "DATE_TRUNC('MONTH', created_at)": ("created_at", "month"),
    "date_trunc( 'month' , created_at )": ("created_at", "month"),
    "date_trunc('month', coalesce(shipped_at, created_at))": ("coalesce(shipped_at, created_at)", "month"),
    "date_trunc('month', iif(note = 'a)b', created_at, created_at))": ("iif(note = 'a)b', created_at, created_at)", "month"),
    "date_trunc('month', iif(note = 'a,b', created_at, created_at))": ("iif(note = 'a,b', created_at, created_at)", "month"),
    "date_trunc('month', iif(note = ')', created_at, created_at))": ("iif(note = ')', created_at, created_at)", "month"),
    "date_trunc('month', note || '(')": ("note || '('", "month"),
    "date_trunc('month', date_trunc('day', created_at))": ("date_trunc('day', created_at)", "month"),
    "date_trunc('month', created_at - -c)": ("created_at - -c", "month"),
}

TD_REFUSED = ["date_trunc('month', created_at, x=1)", "date_trunc('month', {x})", "date_trunc('{g}', created_at)",
              "date_trunc('month', created_at)::date"]


@pytest.mark.parametrize("field", ["time_dimensions", "dimensions"])
@pytest.mark.parametrize("entry", sorted(TD_PINS))
def test_functional_time_dimension_pin(entry: str, field: str) -> None:
    query = SlayerQuery.model_validate({"population": "orders", field: [entry]})
    assert [(td.field, str(td.granularity)) for td in query.time_dimensions or []] == [TD_PINS[entry]]
    assert not query.dimensions


def test_a_datasource_granularity_time_dimension_pin() -> None:
    query = SlayerQuery.model_validate({"population": "orders", "time_dimensions": ["date_trunc('fiscal_year', created_at)"]})
    assert [(td.field, str(td.granularity)) for td in query.time_dimensions or []] == [("created_at", "fiscal_year")]


@pytest.mark.parametrize("entry", TD_REFUSED)
def test_functional_time_dimension_refusal_pin(entry: str) -> None:
    with pytest.raises(ValueError):
        SlayerQuery.model_validate({"population": "orders", "time_dimensions": [entry]})


def test_a_non_granularity_call_stays_a_dimension() -> None:
    query = SlayerQuery.model_validate({"population": "orders", "dimensions": ["upper(status)"]})
    assert not query.time_dimensions
    assert [d.field for d in query.dimensions or [] if d.ref is None] == ["upper(status)"]


async def test_a_quoted_parenthesis_buckets_the_whole_expression(engine: SlayerQueryEngine) -> None:
    quoted = await engine.execute(_orders(time_dimensions=["date_trunc('month', iif(orders.note = 'a)b', orders.created_at, orders.created_at))"],
                                          metrics=["count(orders.*)"]))
    bare = await engine.execute(_orders(time_dimensions=["date_trunc('month', orders.created_at)"], metrics=["count(orders.*)"]))
    assert sorted(tuple(map(str, r.values())) for r in quoted.data) == sorted(
        tuple(map(str, r.values())) for r in bare.data)


# --------------------------------------------------------------------------- #
# Parity pins: the misplaced-metric check
# --------------------------------------------------------------------------- #
def _misplaced(resp: Any) -> list[str]:
    return [w.original for w in resp.warnings if isinstance(w, NormalizationWarning) and w.rule_id == "MISPLACED_METRIC"]


async def test_a_bare_column_measure_moves_to_dimensions(engine: SlayerQueryEngine) -> None:
    resp = await engine.execute(_orders(metrics=["status", "count(orders.*)"]))
    assert _misplaced(resp) == ["status"]
    assert "orders.status" in resp.columns


@pytest.mark.parametrize("measures", [["revenue"], ["sum(orders.amount)"]], ids=["saved", "call"])
async def test_a_measure_stays_a_measure(engine: SlayerQueryEngine, measures: list[str]) -> None:
    assert _misplaced(await engine.execute(_orders(metrics=measures))) == []


# --------------------------------------------------------------------------- #
# SLayer SQL statement text
# --------------------------------------------------------------------------- #
@pytest.fixture(params=BACKENDS)
async def scott(request: pytest.FixtureRequest, tmp_path: Any):
    async with scott_engine(request.param, tmp_path) as eng:
        yield eng


@pytest.mark.parametrize("literal", ["scott_model.dept", "FROM scott_model.dept", "emp.sum_sal", "{d}", "AGG(sum_sal)"])
async def test_a_literal_in_a_statement_is_never_a_reference(scott: SlayerQueryEngine, literal: str) -> None:
    response = await run_sql(scott, f"SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE ename = '{literal}'")
    assert [r["n"] for r in response.data] == [0]
    assert f"'{literal}'" in (response.sql or "")


async def test_a_quoted_identifier_in_a_statement_names_exactly_what_it_spells(scott: SlayerQueryEngine) -> None:
    with pytest.raises(SlayerError) as info:
        await run_sql(scott, 'SELECT "emp.deptno" FROM scott_model.emp', dry_run=True)
    assert "emp.deptno" in str(info.value)


async def test_a_statement_demands_exactly_its_placeholders(scott: SlayerQueryEngine) -> None:
    text = "SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE deptno = {d} AND ename <> '{{not_a_variable}}'"
    await run_sql(scott, text, variables={"d": 10}, dry_run=True)
    with pytest.raises(VariableError, match="'d'"):
        await run_sql(scott, text, dry_run=True)
