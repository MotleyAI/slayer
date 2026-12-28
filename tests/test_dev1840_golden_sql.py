"""Golden SQL — EXISTS pushdown shapes plus the inline byte-identity
tripwires across seven Tier-1 dialects (ClickHouse is covered by the gating
suite, whose dry-runs need a mocked server version).

The baseline is blessed BEFORE the implementation, so every ``inline/`` case
pins today's bytes (the N:1 tripwire, including the composite-key shape the
corpus lacked). Each ``exists/`` case's flip to a semi-join is an approved
divergence: at implementation time it enters ALLOWED_DELTAS, is re-blessed,
and the manifest is emptied again. ``test_exists_cases_carry_an_exists`` is
this module's feature-missing failure until then.
"""

from __future__ import annotations

from pathlib import Path

from tests._dev1840_fixtures import (
    SPEND_BAND_170,
    ambiguity_datasets,
    dev1840_datasets,
    q,
    tq,
)
from tests._engine_helpers import _engine_generate
from tests._golden_harness import bind_golden_tests, record_raise
from slayer.core.query import QueryMetric

GOLDEN_PATH = Path(__file__).parent / "golden" / "dev1840_sql_baseline.json"
DIALECTS = ["postgres", "sqlite", "duckdb", "mysql", "tsql", "bigquery",
            "snowflake"]
ALLOWED_DELTAS: dict[str, str] = {}

_DATASET_SETS = {
    "default": lambda: dev1840_datasets(),
    "weak": lambda: dev1840_datasets(strong_plans=False),
    "rev": lambda: dev1840_datasets(declare_reverse=True),
    "amb": ambiguity_datasets,
}

M = QueryMetric(metric="sum(orders.amount)", alias="m")
CM = QueryMetric(metric="sum(customers.spend)", alias="cm")
RM = QueryMetric(metric="sum(stores.rent)", alias="rm")
SM = QueryMetric(metric="sum(agents.score)", alias="sm")


def _cases() -> dict:
    return {
        "exists/app_by_tier": {"models": "default", "query": q(
            dimensions=["customers.tier"], metrics=[M, CM],
            filters=["orders.channel = 'app'"])},
        "exists/same_branch_two_conjuncts": {"models": "default", "query": q(
            dimensions=["customers.tier"], metrics=[CM],
            filters=["orders.status = 'ok'", "orders.channel = 'app'"])},
        "exists/two_branches": {"models": "weak", "query": q(
            dimensions=["customers.tier"], metrics=[CM],
            filters=["orders.channel = 'web'", "customers.plans.level = 'basic'"])},
        "exists/composite_inverted_hop": {"models": "default", "query": q(
            to_many_handling="broadcast",
            dimensions=["orders.status"], metrics=[M, RM],
            filters=["orders.channel = 'app'"])},
        "exists/multi_hop_union_tree": {"models": "default", "query": q(
            to_many_handling="broadcast",
            dimensions=["orders.status"], metrics=[M, RM],
            filters=["orders.channel = 'app'", "customers.tier = 'gold'"])},
        "exists/correlated_outer_ref": {"models": "default", "query": q(
            dimensions=["customers.tier"], metrics=[CM],
            filters=["customers.spend > orders.amount"])},
        "exists/forward_unproven_hop": {"models": "weak", "query": q(
            dimensions=["customers.tier"], metrics=[CM],
            filters=["customers.plans.level = 'basic'"])},
        "exists/derived_deps_cust_tier": {"models": "default", "query": q(
            to_many_handling="broadcast",
            dimensions=["orders.status"], metrics=[CM],
            filters=["orders.cust_tier = 'gold'"])},
        "exists/derived_1n_last_status": {"models": "rev", "query": q(
            dimensions=["customers.tier"], metrics=[CM],
            filters=["customers.last_status = 'ok'"])},
        "exists/nested_band_producer": {"models": "default", "query": q(
            dimensions=[{"field": SPEND_BAND_170, "alias": "sband"}],
            metrics=[M], filters=["orders.channel = 'app'"])},
        "exists/declared_reverse": {"models": "rev", "query": q(
            dimensions=["customers.tier"], metrics=[CM],
            filters=["orders.channel = 'app'"])},
        "exists/negated_cross_path": {"models": "default", "query": q(
            dimensions=["customers.tier"], metrics=[CM],
            filters=["NOT (orders.channel = 'app')"])},
        "inline/safe_hop_regions": {"models": "default", "query": q(
            dimensions=["customers.tier"], metrics=[CM],
            filters=["customers.regions.name = 'North'"])},
        "inline/strong_plans_basic": {"models": "default", "query": q(
            dimensions=["customers.tier"], metrics=[CM],
            filters=["customers.plans.level = 'basic'"])},
        "inline/composite_n1_root_local": {"models": "default", "query": q(
            to_many_handling="broadcast",
            dimensions=["orders.status"], metrics=[M, RM],
            filters=["stores.city = 'NYC'"])},
        "excluded/mixed_or": {"models": "default", "query": q(
            dimensions=["customers.tier"], metrics=[CM],
            filters=["customers.tier = 'gold' OR orders.channel = 'app'"])},
        "excluded/ambiguous_inversion": {"models": "amb", "query": tq(
            metrics=[SM], filters=["tickets.effort > 2"])},
    }


async def _generate_one(case, dialect: str):
    models = _DATASET_SETS[case["models"]]()
    try:
        return await _engine_generate(
            query=case["query"], dataset=models[0], extra_datasets=models[1:],
            dialect=dialect, validate=False,
        )
    except Exception as exc:  # noqa: BLE001 — the exception itself is contract
        return record_raise(exc)


bind_golden_tests(
    namespace=globals(),
    golden_path=GOLDEN_PATH,
    cases=_cases,
    dialects=DIALECTS,
    allowed=ALLOWED_DELTAS,
    generate_one=_generate_one,
)


def test_exists_cases_carry_an_exists(baseline) -> None:
    """Feature-missing tripwire: every pushdown case must emit a semi-join (a correlated ``EXISTS``, or a keyed join);
    inline cases must not; the ambiguous case must be the recorded fail-closed
    raise (divergence class (d))."""
    for key, value in baseline.items():
        case_id = key.rsplit("::", 1)[0]
        if case_id == "excluded/ambiguous_inversion":
            assert isinstance(value, dict), f"{key} no longer fails closed"
            assert value.get("error") == "UnresolvableDimensionRelationshipError", value
            continue
        assert not isinstance(value, dict), f"{key} unexpectedly raised: {value}"
        assert "__regroup__" not in value, f"{key} leaked a placeholder"
        # The mixed disjunction pushes too (boolean-total pushdown).
        if case_id.startswith("exists/") or case_id == "excluded/mixed_or":
            assert "EXISTS" in value.upper() or "_SJ_KEYED" in value.upper(), f"{key} lacks the semi-join"
        else:
            assert "EXISTS" not in value.upper(), f"{key} grew an EXISTS"
            assert "_SJ_KEYED" not in value.upper(), f"{key} grew a keyed join"
