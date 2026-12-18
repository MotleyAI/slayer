"""Golden SQL baseline for every first/last emission shape.

Same harness and same four-step blessing loop as ``tests/test_dev1747_golden_sql.py``
(read its module docstring for the mechanics); only the matrix differs.

This one exists because B9 changes the emitted SQL for **every** first/last
query. ``tests/test_dev1748_first_last_matrix.py`` proves no ANSWER changes;
this proves exactly WHAT changed, as a diff a reviewer can read line by line
before approving it — which is what the per-test surfacing protocol
asks for. It also reaches where execution cannot: BigQuery and T-SQL mangle
dotted aliases at emission, and Snowflake-style null-safe equality never runs in
the SQLite/DuckDB integration suites.

The baseline was first recorded against the PRE-rewrite code; the B9 rewrite
moved all 170 entries, and they were re-blessed through ``ALLOWED_DELTAS`` and
the manifest emptied again. It now records the POST-rewrite emission, so a diff
here is a NEW change and goes through the same loop.
"""

from __future__ import annotations

from pathlib import Path

from slayer.core.query import SlayerQuery

from tests._dev1748_fixtures import BIG_AMOUNT_THRESHOLD, dev1748_datasets
from tests._engine_helpers import _engine_generate
from tests._golden_harness import bind_golden_tests, record_raise


GOLDEN_PATH = Path(__file__).parent / "golden" / "dev1748_first_last_baseline.json"

#: Postgres and SQLite for the common shapes; DuckDB for a third null-ordering
#: regime; BigQuery and T-SQL because both mangle dotted aliases at emission and
#: T-SQL additionally rejects a WITH nested inside a CTE body.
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
    last = [{"metric": "last(orders.amount)", "alias": "l"}]
    return {
        # --- the base shapes: what the host SELECT looks like at all ---
        "shape/grouped": _q(dimensions=["orders.status"], metrics=last),
        "shape/ungrouped_no_dims": _q(metrics=last),
        "shape/time_trunc_grain": _q(time_dimensions=_MONTH, metrics=last),
        "shape/joined_dim_grain": _q(
            dimensions=["customers.regions.name"], metrics=last,
        ),
        "shape/one_to_n_dim_grain": _q(
            dimensions=["order_tags.name"], metrics=last,
        ),
        "shape/first_and_last_together": _q(
            dimensions=["orders.status"],
            metrics=[
                {"metric": "first(orders.amount)", "alias": "f"},
                {"metric": "last(orders.amount)", "alias": "l"},
            ],
        ),
        # --- siblings: what stays in the host base ---
        "sibling/local_sum": _q(
            dimensions=["orders.status"],
            metrics=[
                {"metric": "last(orders.amount)", "alias": "l"},
                {"metric": "sum(orders.amount)", "alias": "s"},
            ],
        ),
        "sibling/star_count": _q(
            dimensions=["orders.status"],
            metrics=[
                {"metric": "last(orders.amount)", "alias": "l"},
                {"metric": "count(orders.*)", "alias": "n"},
            ],
        ),
        "sibling/cross_model_measure": _q(
            to_many_handling="broadcast",
            dimensions=["orders.status"],
            metrics=[
                {"metric": "last(orders.amount)", "alias": "l"},
                {"metric": "sum(customers.spend)", "alias": "cs"},
            ],
        ),
        # --- filtered variants: the sentinel-alias machinery B9 removes ---
        "filtered/local_column": _q(
            dimensions=["orders.status"],
            metrics=[{"metric": "last(orders.big_amount)", "alias": "l"}],
        ),
        "filtered/joined_column": _q(
            dimensions=["orders.status"],
            metrics=[{"metric": "last(orders.gold_amount)", "alias": "l"}],
        ),
        "filtered/derived_expression": _q(
            dimensions=["orders.status"],
            metrics=[{"metric": "last(orders.doubled_big)", "alias": "l"}],
        ),
        "filtered/two_filters_one_query": _q(
            dimensions=["orders.status"],
            metrics=[
                {"metric": "last(orders.big_amount)", "alias": "b"},
                {"metric": "last(orders.gold_amount)", "alias": "g"},
            ],
        ),
        # --- explicit time args: the rn-suffix scheme B9 removes ---
        "time_arg/explicit_column": _q(
            dimensions=["orders.status"],
            metrics=[{"metric": "last(orders.amount, orders.shipped_at)", "alias": "l"}],
        ),
        "time_arg/two_distinct_columns": _q(
            dimensions=["orders.status"],
            metrics=[
                {"metric": "last(orders.amount, orders.created_at)", "alias": "a"},
                {"metric": "last(orders.amount, orders.shipped_at)", "alias": "b"},
            ],
        ),
        "time_arg/local_derived_column": _q(
            dimensions=["orders.status"],
            metrics=[{"metric": "last(orders.amount, orders.created_alias)", "alias": "l"}],
        ),
        # The ranked-join remnant. Recorded a raise before B9 — the ranking ran
        # in the host base, which could not pull the residual join — and emits
        # real SQL now that the ranked CTE resolves its ranking key through its
        # own scope.
        "time_arg/joined_derived_column": _q(
            dimensions=["orders.status"],
            metrics=[
                {"metric": "last(orders.amount, customers.signup_alias)", "alias": "l"},
            ],
        ),
        # --- crossing inputs: already isolated today, so a parity anchor ---
        "crossing/derived_source": _q(
            dimensions=["orders.status"],
            metrics=[{"metric": "last(orders.cust_region)", "alias": "l"}],
        ),
        "crossing/grouped_by_the_value_it_ranks": _q(
            dimensions=["orders.cust_region"],
            metrics=[{"metric": "last(orders.cust_region)", "alias": "l"}],
        ),
        # --- cross-dataset: the second ranked-subquery instance ---
        "cross_model/target_default_time": _q(
            metrics=[{"metric": "last(customers.spend)", "alias": "l"}],
        ),
        "cross_model/explicit_target_time": _q(
            metrics=[
                {"metric": "last(customers.spend, customers.signup_at)", "alias": "l"},
            ],
        ),
        "cross_model/derived_target_time": _q(
            metrics=[
                {"metric": "last(customers.spend, customers.signup_alias)", "alias": "l"},
            ],
        ),
        "cross_model/time_arg_past_the_target": _q(
            metrics=[
                {"metric": "last(customers.spend, customers.deep_opened)", "alias": "l"},
            ],
        ),
        "cross_model/rerooted_by_a_target_side_dim": _q(
            dimensions=["customers.regions.name"],
            metrics=[{"metric": "last(customers.spend)", "alias": "l"}],
        ),
        # A row filter interns a HIDDEN row slot in the re-rooted sub-plan.
        # That used to stop the sub-plan collapsing to its ranked CTE, and the
        # statement came out with TWO CTEs named ``_base`` — invalid on every
        # dialect, and invisible to a reader looking for a nested ``WITH``.
        "cross_model/rerooted_with_a_row_filter": _q(
            dimensions=["customers.regions.name"],
            metrics=[{"metric": "last(customers.spend)", "alias": "l"}],
            filters=["customers.tier == 'gold'"],
        ),
        # --- composition ---
        "composite/arithmetic_of_two_ranked": _q(
            dimensions=["orders.status"],
            metrics=[{"metric": "last(orders.amount) - first(orders.amount)", "alias": "d"}],
        ),
        "composite/ranked_plus_local": _q(
            dimensions=["orders.status"],
            metrics=[{"metric": "last(orders.amount) + sum(orders.amount)", "alias": "m"}],
        ),
        "composite/c13_two_names_one_key": _q(
            dimensions=["orders.status"],
            metrics=[
                {"metric": "last(orders.amount)", "alias": "l1"},
                {"metric": "last(orders.amount)", "alias": "l2"},
            ],
        ),
        "composite/transform_chain": _q(
            time_dimensions=_MONTH,
            metrics=[{"metric": "cumsum(last(orders.amount))", "alias": "c"}],
        ),
        # --- filters and ordering that TARGET the ranked metric ---
        "route/having_on_ranked": _q(
            dimensions=["orders.status"], metrics=last,
            filters=[f"last(orders.amount) > {BIG_AMOUNT_THRESHOLD}"],
        ),
        "route/order_by_projected_ranked": _q(
            dimensions=["orders.status"], metrics=last,
            order=[{"field": "l", "direction": "desc"}],
        ),
        "route/order_by_hidden_ranked": _q(
            dimensions=["orders.status"],
            metrics=[{"metric": "sum(orders.amount)", "alias": "s"}],
            order=[{"field": "last(orders.amount)", "direction": "desc"}],
        ),
        "route/row_filter_and_ranked": _q(
            dimensions=["orders.status"], metrics=last,
            filters=["orders.status != 'paid'"],
        ),
        "route/joined_row_filter_and_ranked": _q(
            dimensions=["orders.status"], metrics=last,
            filters=["customers.tier == 'gold'"],
        ),
        "route/pagination": _q(
            dimensions=["orders.status"], metrics=last,
            order=[{"field": "l", "direction": "desc"}], limit=3, offset=1,
        ),
    }


async def _generate_one(query: SlayerQuery, dialect: str):
    """Emitted SQL, or a structured record of the raised error."""
    models = dev1748_datasets()
    try:
        return await _engine_generate(
            query=query, dataset=models[0], extra_datasets=models[1:],
            dialect=dialect, validate=False,
        )
    except Exception as exc:  # noqa: BLE001 — the exception itself is contract
        return record_raise(exc)


# The blessing-loop wiring (baseline fixture + the five shared guards) is bound
# once in the harness; this module keeps only its matrix, path, dialects, and the
# vacuity guard below.
bind_golden_tests(
    namespace=globals(),
    golden_path=GOLDEN_PATH,
    cases=_cases,
    dialects=DIALECTS,
    allowed=ALLOWED_DELTAS,
    generate_one=_generate_one,
)


def test_every_case_actually_ranks(baseline) -> None:
    """Vacuity guard. Every case in this matrix exists to pin a first/last
    emission; one that stopped emitting a ranking at all would still "match
    golden" forever once the degenerate form was blessed.

    NO entry is a recorded raise any more — the last one (the ranked-join remnant)
    started emitting SQL when B9 landed — so the check is unconditional. Stating
    that explicitly matters: a tolerated error arm would let a future shape
    degrade to a raise and be blessed as "one of the known ones"."""
    for key, value in baseline.items():
        assert not isinstance(value, dict), (
            f"{key} records a raise:\nEvery case in this "
            f"matrix emits SQL today; a new error entry is a regression, not a "
            f"baseline update."
        )
        assert "ROW_NUMBER" in value.upper(), (
            f"{key} emits no ranking at all:\n{value}"
        )
