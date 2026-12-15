"""The gate's checks, shared by the in-process and the server test modules, and each wide-table case's state."""

from __future__ import annotations

import datetime
from collections.abc import Mapping, Sequence
from decimal import ROUND_HALF_UP, Decimal
from typing import Any, Protocol

import pytest

from sqlalchemy.exc import ProgrammingError

from slayer.core.errors import DuplicateMetricNameError, OssieQueryError, SlayerError
from slayer.engine.query_engine import SlayerResponse
from tests._dev2215_fixtures import q
from tests._dev2217_fixtures import STRICT
from tests._dev2446_required_manifest import Row
from tests._ossie_case_scripts import CaseScriptError as CaseScriptError
from tests._ossie_case_scripts import Cell
from tests._ossie_case_scripts import QueryCase as QueryCase
from tests._ossie_case_scripts import WideCase as WideCase
from tests._ossie_case_scripts import cases as cases
from tests._ossie_case_scripts import query_cases as query_cases
from tests._ossie_case_scripts import read_case as read_case
from tests._ossie_case_scripts import read_query_cases as read_query_cases
from tests._ossie_case_scripts import row_cases as row_cases
from tests._ossie_gate import (
    PASS, TIER1, Bracket, Declared, assert_logical, expand, gap, multiset_problem, passes, utc_now,
)
from tests._ossie_gate_fixtures import Provider, Table, gate_tables, select_statement


class QueryRunner(Protocol):
    async def execute(self, query: Any, *args: Any, **kwargs: Any) -> SlayerResponse: ...


# --------------------------------------------------------------------------- #
# Seeding
# --------------------------------------------------------------------------- #
def seeded_tables() -> list[Table]:
    return [t for group in gate_tables().values() for t in group]


def check_seeded(provider: Provider, table: Table, *, engine: str) -> None:
    """``table`` reads back with its canonical rows."""
    got = provider.fetch(select_statement(provider.placement, table))
    problem = multiset_problem(got, table.rows, engine=engine)
    assert problem is None, problem


# --------------------------------------------------------------------------- #
# Layer 1
# --------------------------------------------------------------------------- #
NULL_PLACEMENT = "DEFAULT NULL PLACEMENT"
#: ``RANK() OVER (ORDER BY orders.amount DESC)`` per order id: NULL sorts first for DESC (row 5's amount is NULL).
NULL_PLACEMENT_RANKS = {5: 1, 6: 2, 4: 3, 3: 4, 2: 5, 1: 6}


async def layer1_value(engine: QueryRunner, row: Row) -> tuple[Any, Bracket]:
    """``row`` evaluated: an aggregate over every order; a scalar, or a window over every order, at order 3."""
    if row.kind == "aggregate":
        query = q(metrics=[{"metric": row.expression, "alias": "v"}])
    elif row.kind == "window":
        query = q(dimensions=[{"field": "orders.id", "alias": "id"}, {"field": row.expression, "alias": "v"}])
    else:
        query = q(dimensions=[{"field": row.expression, "alias": "v"}], filter="orders.id = 3")
    start = utc_now()
    response = await engine.execute(query)
    end = utc_now()
    data = [r for r in response.data if r["id"] == 3] if row.kind == "window" else response.data
    assert len(data) == 1, response.data
    return data[0]["v"], Bracket(start=start, end=end)


async def check_layer1(engine: QueryRunner, row: Row, *, engine_name: str) -> None:
    """Ossie's value, or the declared refusal; a gap runs as a strict expected failure."""
    declared = row.state(engine_name)
    if row.kind == "reserved":
        with pytest.raises(SlayerError):
            await layer1_value(engine, row)
        return
    if declared.state == "refused":
        assert declared.error is not None
        with pytest.raises(declared.error):
            await layer1_value(engine, row)
        return
    if row.form == NULL_PLACEMENT:  # one row ranks 1 under any NULL order: rank every order
        response = await engine.execute(q(dimensions=[{"field": "orders.id", "alias": "id"},
                                                      {"field": row.expression, "alias": "v"}]))
        problem = multiset_problem([(r["id"], r["v"]) for r in response.data], list(NULL_PLACEMENT_RANKS.items()),
                                   engine=engine_name)
        assert problem is None, problem
        return
    await check_layer1_value(engine, row, engine_name=engine_name)


async def check_layer1_value(engine: QueryRunner, row: Row, *, engine_name: str) -> None:
    """Ossie's value, whatever the cell's declared state."""
    value, bracket = await layer1_value(engine, row)
    assert_logical(value, row.value, engine=engine_name, bracket=bracket)


# --------------------------------------------------------------------------- #
# Wide-table cases
# --------------------------------------------------------------------------- #
def translate(query: dict[str, Any]) -> dict[str, Any]:
    """Ossie's JSON binding (wide_table §3.7) as a root-less SLayer query under the default conformance."""
    out = {key: value for key, value in query.items() if key != "filter"}
    if "filter" in query:
        out["filters"] = [query["filter"]]
    return out


def result_keys(query: dict[str, Any]) -> list[str]:
    """Each entry's native result key, in Ossie's output order: dimensions, then metrics."""
    keys = []
    for kind, entries in (("field", query.get("dimensions") or []), ("metric", query.get("metrics") or [])):
        keys += [entry if isinstance(entry, str) else entry.get("alias") or entry[kind] for entry in entries]
    return keys


def rows_problem(response: SlayerResponse, keys: list[str], case: WideCase, *, engine: str) -> str | None:
    """Each written key reads the result column it names, ignoring case."""
    columns = {column.casefold(): column for column in response.columns}
    missing = [key for key in keys if key not in response.columns and key.casefold() not in columns]
    if missing:
        return f"no result column for {missing}: expected {keys}, got {response.columns}"
    resolved = [key if key in response.columns else columns[key.casefold()] for key in keys]
    got = [tuple(row[key] for key in resolved) for row in response.data]
    return multiset_problem(got, case.rows, engine=engine)


async def check_case_under_strict(engines: Mapping[str, QueryRunner], case: WideCase, *, engine_name: str) -> None:
    """Ossie's rows, header and order, or Ossie's error code."""
    engine = engines[case.model]
    if case.error is not None:
        with pytest.raises(OssieQueryError) as raised:
            await engine.execute(case.query, conformance=STRICT)
        assert raised.value.code == case.error, raised.value
        return
    response = await engine.execute(case.query, conformance=STRICT)
    assert response.columns == case.header
    problem = rows_problem(response, case.header, case, engine=engine_name)
    assert problem is None, f"{problem}\n{response.sql}"


async def check_row_case_under_the_default(engines: Mapping[str, QueryRunner], case: WideCase, *,
                                           engine_name: str) -> None:
    response = await engines[case.model].execute(translate(case.query))
    keys = result_keys(case.query)
    assert len(keys) == len(case.header)
    problem = rows_problem(response, keys, case, engine=engine_name)
    assert problem is None, f"{problem}\n{response.sql}"


_LAYER3 = "DEV-2666"
#: Every upstream wide-table case's state on every Tier-1 engine.
CASE_STATES: dict[str, tuple[Declared, ...]] = {
    **{name: (PASS,) for name in (
        "a01_shared_dimension", "a02_count_empty_input", "a03_three_branches", "a05_groups_from_orders",
        "a06_groups_from_returns", "a07_dimension_only", "a08_model_metric_components",
        "a16_shared_dimensions_stores", "a17_unmatched_home_null_group", "a18_anchor_with_metric", "a19_sales_by_year",
        "a21_single_path_on_ambiguous_model", "a22_step_from_to_side", "a23_unmatched_non_null_key",
        "e01_invalid_query_unknown_key", "e02_invalid_query_null", "e04_name_not_found", "e05_metric_in_dimensions",
        "e06_field_in_metrics", "e11_unaggregated_field_in_metric", "e12_windowed_metric",
        "e13_measure_grain_two_datasets", "e14_measure_grain_no_dataset", "e15_no_path",
        "e16_partial_dimension_reachability", "e17_no_anchor", "e20_order_invalid_before_name", "e22_no_path_stores",
        "e23_no_anchor_stores", "e24_ambiguous_path_dimension", "e26_no_step_from_one_side", "e29_json_name_collision",
        "e30_json_repeated_entry",
    )},
    # The filters list, and the SQL result binding's repeated names: strict raises E_INVALID_QUERY or E_NAME_COLLISION.
    **{name: (gap(_LAYER3, OssieQueryError, compile=AssertionError),) for name in (
        "a04_filter_on_dimension", "a10_filter_without_dimension", "a11_filter_on_home_dataset",
        "a12_anchor_from_dimensions", "a13_filter_false_with_dimension", "a14_filter_false_without_dimension",
        "a15_unconnected_filter_false", "a20_filter_on_sale_year", "a23_duplicate_output_names", "a24_empty_filters",
        "a25_duplicate_output_names", "a27_json_same_metric_name",
    )},
    **{name: (gap(_LAYER3, OssieQueryError, default=DuplicateMetricNameError, compile=AssertionError),) for name in (
        "a24_duplicate_names_across_branches", "a26_duplicate_names_across_branches",
    )},
    # SQL Server refuses a field ordered twice, as a09 selects it bare and aliased.
    "a09_aliases": (gap("DEV-2677", ProgrammingError, "tsql", default=ProgrammingError), passes(*(e for e in TIER1 if e != "tsql"))),
    # The JSON result binding names its columns by their references.
    "a28_json_aliases": (gap(_LAYER3, AssertionError),),
    # The filters list, and Section 8's new codes and order: strict raises another code.
    **{name: (gap(_LAYER3, AssertionError, compile=AssertionError),) for name in (
        "e03_empty_aggregation_query", "e07_aggregate_in_filter", "e08_window_in_filter", "e09_cross_dataset_filter",
        "e18_filter_path_from_metric", "e19_filter_path_from_anchor", "e21_order_name_before_filter",
        "e25_ambiguous_path_filter", "e27_deferred_multiple_filters", "e28_order_multiple_filters_before_name",
        "e31_json_errors_of_section_8_first",
    )},
}


def case_state(case: str, engine: str) -> Declared:
    """An undeclared case runs as pass; the declaration check reports it."""
    return expand(case, CASE_STATES.get(case, (PASS,)))[engine]


def compile_state(case: str) -> Declared:
    """The case's state for the compile check, which runs every dialect at once: its first engine's."""
    return case_state(case, TIER1[0])


def compile_problems() -> list[str]:
    """Cases whose Tier-1 declarations disagree on the compile check."""
    return [f"{c.name}: the compile check has more than one state" for c in cases()
            if len({(d.issue, d.compile_error) if d.compile_error else None
                    for d in (case_state(c.name, e) for e in TIER1)}) > 1]


# --------------------------------------------------------------------------- #
# Query cases (Layer 2)
# --------------------------------------------------------------------------- #
QUERY_CONFORMANCES = ("slayer", "ossie-l2")
#: Every upstream query case's state on every Tier-1 engine, by case name (``<script>`` or ``<script>.<n>``).
QUERY_CASE_STATES: dict[str, tuple[Declared, ...]] = {
    **{name: (PASS,) for name in (
        "a01_grand_total", "a02_measure_per_group", "a03_where_before_measure", "a04_having_on_unselected_measure",
        "a05_scalar_ops_on_measure_values", "a06_nulls_follow_aggregate", "a07_empty_input_set",
        "a08_group_by_all_skips_measures", "a09_rollup_not_average_of_averages", "a10_cte_passes_measures_through",
        "a11_agg_in_where_subquery", "a12_aggregate_over_agg_values", "a13_nested_ctes_pass_measures_through",
        "a14_agg_in_correlated_subquery", "a15_null_measure_propagates",
        "b01_many_to_one_no_fan_out", "b02_filter_on_joined_relation", "b03_top_n_join_as_filter",
        "b04_one_side_counted_once", "b05_manager_counted_once", "b05_manager_counted_once.2",
        "b06_range_join_fan_out", "b07_three_way_join_fan_out", "b08_many_to_many_chasm_trap",
        "b08_many_to_many_chasm_trap.2", "b08_many_to_many_chasm_trap.3", "b09_inner_join_matched_rows",
        "b09_inner_join_matched_rows.2", "b10_left_join_null_padding", "b10_left_join_null_padding.2",
        "b11_right_join_keeps_non_managers", "b11_right_join_keeps_non_managers.2", "b12_full_join_each_row_once",
        "b12_full_join_each_row_once.2", "b13_cross_join_no_inflation", "b13_cross_join_no_inflation.2",
        "b14_ratio_across_relations", "b15_left_join_changes_ratio", "b16_on_filter_keeps_left_rows",
        "b17_left_join_empty_group", "b18_filter_restricts_one_side_measure", "b19_nonunique_filter_no_fan_out",
        "b20_having_on_one_side_measure", "e01_semantic_model_not_a_relation",
        *(f"join_without_measures{suffix}" for suffix in ("", ".2", ".3", ".4", ".5", ".6", ".7", ".8")),
        *(f"dayofweek_iso{suffix}" for suffix in ("", ".2", ".3")),
        *(f"numeric_semantics{suffix}" for suffix in (".2", ".3", ".4")))},
    # MySQL's ROUND over a DOUBLE does not round a tie away from zero.
    "numeric_semantics": (gap("DEV-2664", AssertionError, "mysql"), passes(*(e for e in TIER1 if e != "mysql"))),
    **{name: (gap("DEV-2664", AssertionError),) for name in (
        "greatest_least_null", "greatest_least_null.2", "greatest_least_null.3")},
}
#: Each generated Layer 2 query family's state on every Tier-1 engine.
GENERATED_FAMILY_STATES: dict[str, tuple[Declared, ...]] = {
    family: (PASS,) for family in ("single", "inner", "left", "right", "full", "cross", "self", "range", "fan-out",
                                   "self-full", "inequality")}
#: Error cases of upstream's own expander that SLayer answers under ``slayer``: case → its rows there.
SLAYER_READINGS: dict[str, list[tuple[Any, ...]]] = {"join_without_measures.2": [(Decimal("29025.00"),)]}
#: Case → its approximate-numeric columns (upstream's query README, "Expected results").
APPROXIMATE_COLUMNS: dict[str, frozenset[str]] = {
    "a05_scalar_ops_on_measure_values": frozenset({"sal_per_emp", "avg_sal"}),
    "a06_nulls_follow_aggregate": frozenset({"avg_comm"}),
    "a07_empty_input_set": frozenset({"avg_sal"}),
    "a09_rollup_not_average_of_averages": frozenset({"avg_sal"}),
    "a12_aggregate_over_agg_values": frozenset({"amount"}),
    "b14_ratio_across_relations": frozenset({"sal_per_dept"}),
    "b15_left_join_changes_ratio": frozenset({"sal_per_dept"}),
    "b16_on_filter_keeps_left_rows": frozenset({"sal_per_dept"}),
    "b17_left_join_empty_group": frozenset({"avg_sal"}),
}
_CENT = Decimal("0.01")


def query_case_state(case: str, engine: str) -> Declared:
    """An undeclared case runs as pass; the declaration check reports it."""
    return expand(case, QUERY_CASE_STATES.get(case, (PASS,)))[engine]


def _cell_problem(got: Any, want: Cell, *, approximate: bool) -> str | None:
    """Why ``got`` is not upstream's expected cell ``want`` (query README, "Comparing results"), else None."""
    if want is None or got is None:
        return None if got is want else f"expected {want!r}, got {got!r}"
    if isinstance(want, Decimal):
        if isinstance(got, bool) or not isinstance(got, (int, float, Decimal)):
            return f"expected the number {want}, got {got!r}"
        exact = Decimal(repr(got)) if isinstance(got, float) else Decimal(got)
        if approximate:
            exact = exact.quantize(_CENT, rounding=ROUND_HALF_UP)
        return None if exact == want else f"expected {want}, got {got!r}"
    if isinstance(got, datetime.datetime) and got.time() == datetime.time(0):
        got = got.date()
    text = got.isoformat() if isinstance(got, datetime.date) else got
    return None if text == want else f"expected {want!r}, got {got!r}"


def query_result_problem(columns: Sequence[str], rows: Sequence[Sequence[Any]], case: QueryCase, *,
                         approximate: frozenset[str] = frozenset()) -> str | None:
    """Why a result is not ``case``'s expected table, else None: columns by position and case-insensitive name,
    rows as a multiset, in order when the query has ``ORDER BY``."""
    if len(columns) != len(case.header):
        return f"expected {len(case.header)} columns {case.header}, got {list(columns)}"
    if [c.lower() for c in columns] != [h.lower() for h in case.header]:
        return f"expected columns {case.header}, got {list(columns)}"
    loose = [h in approximate for h in case.header]

    def same(row: Sequence[Any], expected: Sequence[Cell]) -> bool:
        return len(row) == len(expected) and all(
            _cell_problem(g, w, approximate=a) is None for g, w, a in zip(row, expected, loose))

    if case.ordered:
        if len(rows) != len(case.rows) or not all(same(r, e) for r, e in zip(rows, case.rows)):
            return f"expected the rows {case.rows} in order, got {list(rows)}"
        return None
    unmatched = list(rows)
    for expected in case.rows:
        match = next((i for i, row in enumerate(unmatched) if same(row, expected)), None)
        if match is None:
            return f"missing row {expected}; got {list(rows)}"
        del unmatched[match]
    return f"unexpected rows {unmatched}" if unmatched else None


def inline_query_models() -> list[str]:
    """Every model a query script defines inline, once each."""
    return list({name: text for case in query_cases() for name, text in case.inline_models.items()}.values())


async def check_query_case(engine: Any, case: QueryCase, *, conformance: str) -> None:
    """The case's query returns its expected table through ``execute_slayer_sql``; an error case fails typed."""
    if conformance == "slayer" and case.name in SLAYER_READINGS:
        response = await engine.execute_slayer_sql(case.query, conformance=conformance)
        got = [tuple(row[column] for column in response.columns) for row in response.data]
        problem = multiset_problem(got, SLAYER_READINGS[case.name], engine="duckdb")
        assert problem is None, f"{problem}\n{response.sql}"
        return
    if case.error is not None:
        with pytest.raises(SlayerError):
            await engine.execute_slayer_sql(case.query, conformance=conformance)
        return
    response = await engine.execute_slayer_sql(case.query, conformance=conformance)
    rows = [tuple(row[column] for column in response.columns) for row in response.data]
    problem = query_result_problem(response.columns, rows, case,
                                   approximate=APPROXIMATE_COLUMNS.get(case.name, frozenset()))
    assert problem is None, f"{problem}\n{response.sql}"


# --------------------------------------------------------------------------- #
# A mixed-case source column read through a relationship
# --------------------------------------------------------------------------- #
MIXED_CASE_QUERY = {
    "population": "invoice", "dimensions": ["customer.externalId"],
    "metrics": [{"metric": "count(customer.externalId)", "alias": "n"},
                {"metric": "sum(invoice.totalAmount)", "alias": "total"}],
    "filter": "customer.externalId <> 'EXT-9'",
}
#: ``count`` runs over the customer rows, ``sum`` over the invoices.
MIXED_CASE_ROWS = [("EXT-1", 1, 15), ("EXT-2", 1, 7)]
ROOTED_QUERY = {"population": "customer", "dimensions": ["customer.externalId"],
                "metrics": [{"metric": "count(customer.externalId)", "alias": "n"}],
                "filter": "customer.externalId <> 'EXT-9'"}
ROOTED_ROWS = [("EXT-1", 1), ("EXT-2", 1)]


async def check_rows(engine: QueryRunner, query: dict[str, Any], want: list[tuple[Any, ...]], *,
                     engine_name: str) -> None:
    response = await engine.execute(query)
    got = [tuple(row[c] for c in response.columns) for row in response.data]
    problem = multiset_problem(got, want, engine=engine_name)
    assert problem is None, f"{problem}\n{response.sql}"
