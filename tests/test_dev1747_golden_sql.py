"""Golden SQL baseline for the ordering / re-rooting / chain surfaces.

Same harness and same protocol as ``tests/test_dev1745_golden_sql.py`` (read its
module docstring for the four-step blessing loop); only the matrix differs. This
one targets exactly what PR 4 rewires and what PRs 5-6 will move next:

* every ORDER BY render path the single resolver replaced — host base, the
  hidden-slot outer trim wrap, the combined cross-dataset SELECT, the windowed
  CTE, and the transform chain's outer wrap;
* the host-grain (``locus="host"``) wrap in both directions, which is where a
  regression would silently sort every group by one global value;
* the re-rooted cross-dataset CTE with reachable / host-local / unreachable
  filters, since re-rooting is what PR 5 builds on;
* both transform chains, whose WITH clause is now assembled rather than
  spliced, across the dialects that mangle dotted aliases at emission.

The baseline is the state as of PR 4 — its purpose is to make any unintended
change in PRs 5 and 6 fail with a diff rather than pass silently.
"""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from slayer.core.query import SlayerQuery

from tests._dev1747_fixtures import dev1747_datasets
from tests._engine_helpers import _engine_generate
from tests._golden_harness import (
    GoldenSuite,
    load_or_regenerate,
    record_raise,
)


GOLDEN_PATH = Path(__file__).parent / "golden" / "dev1747_sql_baseline.json"

#: Postgres and SQLite for the common shapes; DuckDB for a third null-ordering
#: regime (``nulls_are_last``); BigQuery and T-SQL because both mangle dotted
#: aliases at emission, which is the corruption the AST-only chain prevents.
DIALECTS = ["postgres", "sqlite", "duckdb", "tsql", "bigquery"]

# ``<case_id>::<dialect>`` -> why this entry is allowed to change right now.
# A PENDING list, not a log: a committed state always has this empty.
ALLOWED_DELTAS: dict[str, str] = {}

_MONTH = [{"field": "orders.created_at", "granularity": "month"}]


def _q(**kw) -> SlayerQuery:
    kw.setdefault("population", "orders")
    return SlayerQuery(**kw)


def _cases() -> dict:
    """The matrix. Keys are stable ids — renaming one is a golden change."""
    rev = [{"metric": "sum(orders.amount)", "alias": "rev"}]
    return {
        # --- the five ORDER BY render paths ---
        "order/host_base_alias": _q(
            dimensions=["orders.status"], metrics=rev,
            order=[{"field": "rev", "direction": "desc"}],
        ),
        "order/hidden_slot_outer_trim": _q(
            dimensions=["orders.status"], metrics=rev,
            order=[{"field": "max(orders.amount)", "direction": "desc"}],
        ),
        "order/combined_cross_model": _q(
            to_many_handling="broadcast",
            dimensions=["orders.status"],
            metrics=[
                {"metric": "sum(orders.amount)", "alias": "rev"},
                {"metric": "sum(customers.spend)", "alias": "cs"},
            ],
            order=[{"field": "cs", "direction": "desc"}],
        ),
        "order/outer_composite": _q(
            to_many_handling="broadcast",
            dimensions=["orders.status"],
            metrics=[{"metric": "sum(customers.spend) + sum(orders.amount)", "alias": "mix"}],
            order=[{"field": "mix", "direction": "desc"}],
        ),
        "order/windowed_cte": _q(
            time_dimensions=_MONTH,
            metrics=[{"metric": "sum(orders.amount, window='90d')", "alias": "w"}],
            order=[{"field": "w", "direction": "desc"}],
        ),
        # A windowed metric WITH a well-formed date_range mints a
        # date-range filter routed via ``date_range_fids`` (the src-row-phase
        # gate the coupling re-derives). Pins the emitted BETWEEN so capturing
        # the minted fid set instead of re-deriving it stays byte-identical.
        "order/windowed_cte_date_range": _q(
            time_dimensions=[{
                "field": "orders.created_at", "granularity": "month",
                "date_range": ["2024-01-01", "2024-06-30"],
            }],
            metrics=[{"metric": "sum(orders.amount, window='90d')", "alias": "w"}],
            order=[{"field": "w", "direction": "desc"}],
        ),
        "order/transform_chain_wrap": _q(
            time_dimensions=_MONTH,
            metrics=[{"metric": "cumsum(sum(orders.amount))", "alias": "cs"}],
            order=[{"field": "cs", "direction": "asc"}],
        ),
        # --- D10: the wrap is direction-aware, so BOTH are pinned ---
        "order/grouped_local_row_asc": _q(
            dimensions=["orders.status"], metrics=rev,
            order=[{"field": "orders.created_at", "direction": "asc"}],
        ),
        "order/grouped_local_row_desc": _q(
            dimensions=["orders.status"], metrics=rev,
            order=[{"field": "orders.created_at", "direction": "desc"}],
        ),
        # --- D2: host-grain, where a target-rooted route would go scalar ---
        "order/grouped_joined_row_asc": _q(
            dimensions=["orders.status"], metrics=rev,
            order=[{"field": "customers.regions.name", "direction": "asc"}],
        ),
        "order/grouped_joined_row_desc": _q(
            dimensions=["orders.status"], metrics=rev,
            order=[{"field": "customers.regions.name", "direction": "desc"}],
        ),
        # --- D9: a derived field whose sql crosses, both groupings ---
        "order/grouped_derived_crossing": _q(
            dimensions=["orders.status"], metrics=rev,
            order=[{"field": "orders.cust_region", "direction": "asc"}],
        ),
        "order/ungrouped_derived_crossing": _q(
            dimensions=["orders.status"], distinct_dimension_values=False,
            order=[{"field": "orders.cust_region", "direction": "asc"}],
        ),
        # --- B6: re-rooting, per filter reachability ---
        "reroot/reachable_filter": _q(
            dimensions=["customers.regions.name"],
            metrics=[
                {"metric": "sum(orders.amount)", "alias": "rev"},
                {"metric": "sum(customers.spend)", "alias": "cs"},
            ],
            filters=["customers.regions.name == 'Alpha'"],
        ),
        # Both push into the producer by semi-join now (ids kept
        # stable; "unreachable" is historical — the inverted hop resolves now).
        "reroot/host_local_filter": _q(
            dimensions=["customers.regions.name"],
            metrics=[
                {"metric": "sum(orders.amount)", "alias": "rev"},
                {"metric": "sum(customers.spend)", "alias": "cs"},
            ],
            filters=["orders.status == 'A'"],
        ),
        "reroot/unreachable_filter": _q(
            dimensions=["customers.regions.name"],
            metrics=[
                {"metric": "sum(orders.amount)", "alias": "rev"},
                {"metric": "sum(customers.spend)", "alias": "cs"},
            ],
            filters=["order_tags.name == 'rush'"],
        ),
        # --- D8: both assembled WITH chains ---
        "chain/local_multi_step": _q(
            time_dimensions=_MONTH,
            metrics=[
                {"metric": "sum(orders.amount)", "alias": "rev"},
                {"metric": "cumsum(sum(orders.amount))", "alias": "cs"},
                {"metric": "change(sum(orders.amount))", "alias": "ch"},
            ],
        ),
        "chain/local_consecutive_periods": _q(
            time_dimensions=_MONTH,
            metrics=[
                {"metric": "sum(orders.amount)", "alias": "rev"},
                {"metric": "consecutive_periods(sum(orders.amount))", "alias": "streak"},
            ],
        ),
        "chain/cross_model_window": _q(
            to_many_handling="broadcast",
            time_dimensions=_MONTH,
            metrics=[
                {"metric": "sum(customers.spend)", "alias": "cs"},
                {"metric": "cumsum(sum(customers.spend))", "alias": "run"},
            ],
        ),
        # One transform key projected under TWO names — the
        # step CTE must surface both, not re-emit the first.
        "chain/transform_two_names": _q(
            time_dimensions=_MONTH,
            metrics=[
                {"metric": "cumsum(sum(orders.amount))", "alias": "run_a"},
                {"metric": "cumsum(sum(orders.amount))", "alias": "run_b"},
            ],
        ),
        # consecutive_periods (own cp_reset/cp_value CTE path) under
        # TWO names must surface both, not re-emit the first.
        "chain/consecutive_periods_two_names": _q(
            time_dimensions=_MONTH,
            metrics=[
                {"metric": "consecutive_periods(sum(orders.amount))", "alias": "streak_a"},
                {"metric": "consecutive_periods(sum(orders.amount))", "alias": "streak_b"},
            ],
        ),
        # Two aggregates of one field in the base CTE surface in
        # plan order, not hash-seed order.
        "chain/multi_agg_base_order": _q(
            time_dimensions=_MONTH,
            metrics=[
                {"metric": "cumsum(sum(orders.amount))", "alias": "c1"},
                {"metric": "cumsum(max(orders.amount))", "alias": "c2"},
            ],
        ),
        # --- Dependency-split step-CTE shapes. ---
        # A window over a window -> two dependent batches -> step1 then step2
        # (the dependency-split the extracted helper's ordering invariant guards).
        "chain/local_nested_window": _q(
            time_dimensions=_MONTH,
            metrics=[{"metric": "cumsum(cumsum(sum(orders.amount)))", "alias": "cc"}],
        ),
        "chain/cross_model_nested_window": _q(
            to_many_handling="broadcast",
            time_dimensions=_MONTH,
            metrics=[{"metric": "cumsum(cumsum(sum(customers.spend)))", "alias": "cc"}],
        ),
    }


async def _generate_one(query: SlayerQuery, dialect: str):
    """Emitted SQL, or a structured record of the raised error.

    The record keeps the COMPLETE message rather than the type alone: a type
    name lets any NEW failure in the same case pass unnoticed, which is the
    blind spot this harness exists to close.
    """
    models = dev1747_datasets()
    try:
        return await _engine_generate(
            query=query, dataset=models[0], extra_datasets=models[1:],
            dialect=dialect, validate=False,
        )
    except Exception as exc:  # noqa: BLE001 — the exception itself is contract
        return record_raise(exc)


async def _generate_for(case_id: str, dialect: str):
    return await _generate_one(_cases()[case_id], dialect)


def _suite() -> GoldenSuite:
    return GoldenSuite(
        case_ids=sorted(_cases()), dialects=DIALECTS, allowed=ALLOWED_DELTAS,
    )


@pytest.fixture(scope="module")
def baseline() -> dict:
    return load_or_regenerate(
        path=GOLDEN_PATH, case_ids=sorted(_cases()), dialects=DIALECTS,
        render=_generate_for, allowed=ALLOWED_DELTAS,
    )


@pytest.mark.parametrize("case_id", sorted(_cases()))
@pytest.mark.parametrize("dialect", DIALECTS)
def test_emitted_sql_matches_golden(case_id: str, dialect: str, baseline) -> None:
    _suite().assert_matches(
        key=f"{case_id}::{dialect}",
        actual=asyncio.run(_generate_one(_cases()[case_id], dialect)),
        baseline=baseline,
    )


def test_baseline_covers_every_case_and_dialect(baseline) -> None:
    _suite().assert_covers_every_case(baseline)


def test_baseline_has_no_orphan_entries(baseline) -> None:
    _suite().assert_no_orphans(baseline)


def test_allowed_deltas_name_real_keys() -> None:
    _suite().assert_allowed_deltas_name_real_keys()


def test_allowed_deltas_carry_a_reason() -> None:
    _suite().assert_allowed_deltas_carry_a_reason()


def test_ordering_cases_actually_emit_an_order_by(baseline) -> None:
    """Vacuity guard. Half this matrix exists to pin ORDER BY shapes; an entry
    that silently stopped emitting one would still "match golden" forever once
    the empty form was blessed."""
    for key, value in baseline.items():
        if not key.startswith("order/"):
            continue
        assert isinstance(value, str), f"{key} records an error, not SQL: {value}"
        assert "ORDER BY" in value.upper(), (
            f"{key} is an ordering case that emits no ORDER BY:\n{value}"
        )


def test_reroot_cases_actually_reroot(baseline) -> None:
    """Vacuity guard for the reroot half. ``_cm_`` marks a cross-dataset rerooted
    alias; its absence means the shape stopped re-rooting and the entry silently
    pins a forward plan instead."""
    for key, value in baseline.items():
        if not key.startswith("reroot/"):
            continue
        assert isinstance(value, str), f"{key} records an error, not SQL: {value}"
        assert "_cm_" in value, (
            f"{key} is a re-rooting case with no ``_cm_`` alias — it stopped "
            f"re-rooting:\n{value}"
        )


#: The step-CTE structure each
#: transform-chain case must still emit. ``step2`` distinguishes a dependency
#: split (a second Kahn batch, or a window followed by an unmaterialised POST)
#: from a single batch — the ``_emit_step_cte`` extraction must not collapse or
#: multiply batches. ``consecutive_periods`` layers its own ``cp_`` CTEs, not
#: ``step<n>``.
_CHAIN_STEP_EXPECTATIONS: dict[str, dict[str, bool]] = {
    "chain/local_multi_step": {"step1": True, "step2": True},
    "chain/transform_two_names": {"step1": True, "step2": False},
    "chain/consecutive_periods_two_names": {"cp": True},
    "chain/multi_agg_base_order": {"step1": True, "step2": False},
    "chain/local_consecutive_periods": {"cp": True},
    "chain/cross_model_window": {"step1": True, "step2": False},
    "chain/local_nested_window": {"step1": True, "step2": True},
    "chain/cross_model_nested_window": {"step1": True, "step2": False},
}


def test_chain_cases_emit_expected_step_ctes(baseline) -> None:
    """Vacuity guard for the transform-chain half. A case that silently stopped
    reaching a step block would still "match golden" forever once the step-less
    form was blessed; pin the presence/absence of ``step1`` / ``step2`` so a
    dropped or collapsed batch fails loudly."""
    seen = set()
    for key, value in baseline.items():
        if not key.startswith("chain/"):
            continue
        case_id = key.split("::", 1)[0]
        seen.add(case_id)
        expect = _CHAIN_STEP_EXPECTATIONS.get(case_id)
        assert expect is not None, (
            f"{case_id} has no step-CTE expectation — add one to "
            f"_CHAIN_STEP_EXPECTATIONS so the vacuity guard covers it"
        )
        assert isinstance(value, str), f"{key} records an error, not SQL: {value}"
        if expect.get("cp"):
            assert "cp_" in value, (
                f"{key} is a consecutive-periods case with no ``cp_`` CTE:\n{value}"
            )
            continue
        assert ("step1" in value) is expect["step1"], (
            f"{key} step1 presence != {expect['step1']}:\n{value}"
        )
        assert ("step2" in value) is expect["step2"], (
            f"{key} step2 presence != {expect['step2']} (batch collapsed or "
            f"multiplied):\n{value}"
        )
    unseen = set(_CHAIN_STEP_EXPECTATIONS) - seen
    assert not unseen, f"expectations name cases not in the matrix: {sorted(unseen)}"
