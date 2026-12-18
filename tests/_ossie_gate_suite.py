"""The gate's checks, shared by the in-process and the server test modules, and each wide-table case's state."""

from __future__ import annotations

import datetime
from collections.abc import Mapping, Sequence
from decimal import ROUND_HALF_UP, Decimal
from typing import Any, Protocol

import pytest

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
    PASS,
    TIER1,
    Bracket,
    Declared,
    assert_logical,
    expand,
    multiset_problem,
    refused_by_default,
    utc_now,
)
from tests._ossie_gate_fixtures import EXACT_AMOUNTS, Provider, Table, gate_tables, read_back, select_statement


class QueryRunner(Protocol):
    async def execute(self, query: Any, *args: Any, **kwargs: Any) -> SlayerResponse: ...


# --------------------------------------------------------------------------- #
# Seeding
# --------------------------------------------------------------------------- #
def seeded_tables() -> list[Table]:
    return [t for group in gate_tables().values() for t in group]


def check_seeded(provider: Provider, table: Table, *, engine: str) -> None:
    """``table`` reads back with its canonical rows."""
    got = [read_back(table, row, engine=engine) for row in provider.fetch(select_statement(provider.placement, table))]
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
        query = q(dimensions=[{"field": row.expression, "alias": "v"}], filters=["orders.id = 3"])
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
def rows_problem(response: SlayerResponse, case: WideCase, *, engine: str) -> str | None:
    """The result's rows, read by position, against the case's expected rows."""
    if len(response.columns) != len(case.header):
        return f"expected {len(case.header)} columns {case.header}, got {response.columns}"
    got = [tuple(row[column] for column in response.columns) for row in response.data]
    return multiset_problem(got, case.rows, engine=engine)


def json_problem(response: SlayerResponse, case: WideCase, *, engine: str) -> str | None:
    """The JSON result binding: each column's name, expression and SQL name in order, rows keyed by every name."""
    want = [(c.name, c.expression, c.sql_name) for c in case.json_columns]
    got = [(c.name, c.expression, c.sql_name) for c in response.result_columns]
    if got != want:
        return f"expected the columns {want}, got {got}"
    if response.columns != case.header:
        return f"expected the column names {case.header}, got {response.columns}"
    if any(list(row) != case.header for row in response.data):
        return f"expected every row keyed by {case.header}, got {response.data}"
    return multiset_problem([tuple(row[n] for n in case.header) for row in response.data], case.rows, engine=engine)


async def check_case_under_strict(engines: Mapping[str, QueryRunner], case: WideCase, *, engine_name: str) -> None:
    """Ossie's error code, or through the binding its script reads: the SQL binding's header and positional rows,
    or the JSON binding's columns and keyed rows."""
    engine = engines[case.model]
    if case.error is not None:
        with pytest.raises(OssieQueryError) as raised:
            await engine.execute(case.query, conformance=STRICT, result_binding=case.binding)
        assert raised.value.code == case.error, raised.value
        return
    response = await engine.execute(case.query, conformance=STRICT, result_binding=case.binding)
    if case.binding == "json":
        problem = json_problem(response, case, engine=engine_name)
    else:
        assert response.columns == case.header
        assert response.data == []
        problem = multiset_problem([tuple(row) for row in response.rows], case.rows, engine=engine_name)
    assert problem is None, f"{problem}\n{response.sql}"


async def check_row_case_under_the_default(engines: Mapping[str, QueryRunner], case: WideCase, *,
                                           engine_name: str) -> None:
    """The case's query, verbatim, under the default conformance: its rows by position, or its declared refusal."""
    refusal = case_state(case.name, engine_name).default_refusal
    if refusal is not None:
        with pytest.raises(refusal):
            await engines[case.model].execute(case.query)
        return
    response = await engines[case.model].execute(case.query)
    problem = rows_problem(response, case, engine=engine_name)
    assert problem is None, f"{problem}\n{response.sql}"


#: Every upstream wide-table case's state on every Tier-1 engine.
CASE_STATES: dict[str, tuple[Declared, ...]] = {
    **{name: (PASS,) for name in (
        "a01_shared_dimension", "a02_count_empty_input", "a03_three_branches", "a04_filter_on_dimension",
        "a05_groups_from_orders", "a06_groups_from_returns", "a07_dimension_only", "a08_model_metric_components",
        "a09_aliases", "a10_filter_without_dimension", "a11_filter_on_home_dataset", "a12_anchor_from_dimensions",
        "a13_filter_false_with_dimension", "a14_filter_false_without_dimension", "a15_unconnected_filter_false",
        "a16_shared_dimensions_stores", "a17_unmatched_home_null_group", "a18_anchor_with_metric",
        "a19_sales_by_year", "a20_filter_on_sale_year", "a21_single_path_on_ambiguous_model",
        "a22_step_from_to_side", "a23_unmatched_non_null_key", "a24_empty_filters", "a25_duplicate_output_names",
        "a27_json_same_metric_name", "a28_json_aliases", "a29_cardinality_violated_by_group",
        "a30_cardinality_violated_by_filter", "a31_cardinality_violated_by_group_and_filter",
        "e01_invalid_query_unknown_key", "e02_invalid_query_null", "e03_empty_aggregation_query",
        "e04_name_not_found", "e05_metric_in_dimensions", "e06_field_in_metrics", "e07_aggregate_in_filter",
        "e08_window_in_filter", "e09_cross_dataset_filter", "e11_unaggregated_field_in_metric",
        "e12_windowed_metric", "e13_measure_grain_two_datasets", "e14_measure_grain_no_dataset", "e15_no_path",
        "e16_partial_dimension_reachability", "e17_no_anchor", "e18_filter_path_from_metric",
        "e19_filter_path_from_anchor", "e20_order_invalid_before_name", "e21_order_name_before_filter",
        "e22_no_path_stores", "e23_no_anchor_stores", "e24_ambiguous_path_dimension", "e25_ambiguous_path_filter",
        "e26_no_step_from_one_side", "e27_deferred_multiple_filters", "e28_order_multiple_filters_before_name",
        "e29_json_name_collision", "e30_json_repeated_entry", "e31_json_errors_of_section_8_first",
    )},
    # A native result keyed by name cannot hold two entries of one alias.
    **{name: (refused_by_default(DuplicateMetricNameError),) for name in (
        "a26_duplicate_names_across_branches",)},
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
        *(f"numeric_semantics{suffix}" for suffix in ("", ".2", ".3", ".4")),
        *(f"greatest_least_null{suffix}" for suffix in ("", ".2", ".3")))},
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
# Exact aggregates (Layer 2)
# --------------------------------------------------------------------------- #
EXACT_AGGREGATES = "exact-aggregates"
#: The exact-aggregates case's state on every Tier-1 engine, under its compliance-page id.
EXACT_AGGREGATE_STATES: dict[str, tuple[Declared, ...]] = {EXACT_AGGREGATES: (PASS,)}
EXACT_QUERY = "SELECT SUM(amount) AS s, MIN(amount) AS lo, MAX(amount) AS hi, AGG(total) AS t FROM ledger"
EXACT_ROW = (sum(EXACT_AMOUNTS, Decimal(0)), min(EXACT_AMOUNTS), max(EXACT_AMOUNTS), sum(EXACT_AMOUNTS, Decimal(0)))


def exact_aggregates_state(engine: str) -> Declared:
    return expand(EXACT_AGGREGATES, EXACT_AGGREGATE_STATES[EXACT_AGGREGATES])[engine]


def exact_problem(got: Sequence[Any], want: Sequence[Decimal]) -> str | None:
    """Why ``got`` is not ``want`` as decimals, else None; a float fails whatever its value."""
    if len(got) != len(want):
        return f"expected {len(want)} cells, got {list(got)}"
    for cell, expected in zip(got, want):
        if type(cell) is not Decimal:
            return f"expected the decimal {expected}, got the {type(cell).__name__} {cell!r}"
        if cell != expected:
            return f"expected {expected}, got {cell}"
    return None


async def check_exact_aggregates(engine: Any, *, conformance: str) -> None:
    """``SUM``, ``MIN``, ``MAX`` and ``AGG`` over the ledger's amounts, each a decimal with every digit."""
    response = await engine.execute_slayer_sql(EXACT_QUERY, conformance=conformance)
    assert len(response.data) == 1, response.data
    problem = exact_problem([response.data[0][column] for column in response.columns], EXACT_ROW)
    assert problem is None, f"{problem}\n{response.sql}"


# --------------------------------------------------------------------------- #
# A mixed-case source column read through a relationship
# --------------------------------------------------------------------------- #
MIXED_CASE_QUERY = {
    "population": "invoice", "dimensions": ["customer.externalId"],
    "metrics": [{"metric": "count(customer.externalId)", "alias": "n"},
                {"metric": "sum(invoice.totalAmount)", "alias": "total"}],
    "filters": ["customer.externalId <> 'EXT-9'"],
}
#: ``count`` runs over the customer rows, ``sum`` over the invoices.
MIXED_CASE_ROWS = [("EXT-1", 1, 15), ("EXT-2", 1, 7)]
ROOTED_QUERY = {"population": "customer", "dimensions": ["customer.externalId"],
                "metrics": [{"metric": "count(customer.externalId)", "alias": "n"}],
                "filters": ["customer.externalId <> 'EXT-9'"]}
ROOTED_ROWS = [("EXT-1", 1), ("EXT-2", 1)]

# --------------------------------------------------------------------------- #
# Names that are not regular identifiers, over columns that are not either
# --------------------------------------------------------------------------- #
ODD_NAMES_QUERY = {
    "dimensions": ['"Odd Orders"."select"'],
    "metrics": ['sum("Odd Orders"."Order Total")', '"Odd Orders"."Total Revenue"', 'max("Odd Orders"."x.y")'],
    "filters": ['"Odd Orders"."1st" > 0'],
}
ODD_NAMES_COLUMNS = ['"Odd Orders"."select"', '"Odd Orders"."Order Total_sum"', '"Odd Orders"."Total Revenue"',
                     '"Odd Orders"."x.y_max"']
#: ``1st > 0`` keeps o1, o3 (``a``) and o4 (``b``).
ODD_NAMES_ROWS = [("a", 17, 17, 20), ("b", 3, 3, 6)]


async def check_rows(engine: QueryRunner, query: dict[str, Any], want: list[tuple[Any, ...]], *,
                     engine_name: str) -> None:
    response = await engine.execute(query)
    got = [tuple(row[c] for c in response.columns) for row in response.data]
    problem = multiset_problem(got, want, engine=engine_name)
    assert problem is None, f"{problem}\n{response.sql}"


async def check_named_rows(engine: QueryRunner, query: dict[str, Any], columns: list[str],
                           want: list[tuple[Any, ...]], *, engine_name: str) -> None:
    """``query``'s result keys are ``columns`` and its rows ``want``."""
    response = await engine.execute(query)
    assert list(response.columns) == columns, response.sql
    await check_rows(engine, query, want, engine_name=engine_name)
