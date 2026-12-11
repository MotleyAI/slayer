"""The total-routing invariant (design D7, F9).

Spec: openspec …/specs/queries/cross-model-aggregates — "Every aggregate has
exactly one disposition"; …/specs/queries/computed-dimensions — "Grain
self-containment error surface", "Coexistence deferrals after cross-model
unification". A shape the planner cannot route fails with a clear planner
error — never a silently dropped or wrong value, never leaked internals.
"""

from __future__ import annotations

import pytest

from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.engine.plan import plan_query
from slayer.sql.generator import SQLGenerator

from slayer.core.query import QueryMetric

from tests._dev1836_fixtures import (
    dev1836_datasets,
    make_exec_engine,
    q,
)
from slayer.engine.compile import stages

LOCAL_BAND = {
    "field": "CASE WHEN sum(orders.amount, partition_by=orders.channel) > 30 THEN 1 ELSE 0 END",
    "alias": "band",
}


def _blind_discovery(*_args, **_kwargs):
    """Blind the one discovery walk so an undisposed aggregate must be caught by
    ``_assert_total_routing``."""
    return []


@pytest.fixture(params=["sqlite", "duckdb"])
async def exec_backend(request):
    async for engine in make_exec_engine(request):
        yield request.param, engine


def _bundle() -> ResolvedSourceBundle:
    models = dev1836_datasets()
    return ResolvedSourceBundle(
        dialect="postgres",
        population=models[0], referenced_datasets=list(models[1:]),
    )


class TestExplicitRejections:
    async def test_bare_aggregate_in_dimension_is_rejected(self, exec_backend):
        _, engine = exec_backend
        query = q(
            dimensions=[{"field": "sum(orders.amount)", "alias": "d"}],
            metrics=[QueryMetric(metric="sum(orders.amount)", alias="m")],
        )
        with pytest.raises(expected_exception=ValueError, match="partition_by") as ei:
            await engine.execute(query)
        assert not isinstance(ei.value, AssertionError)
        assert "__regroup__" not in str(ei.value)

    async def test_aggregate_over_attached_value_executes(self, exec_backend):
        """Legal (shape B): a metric partitioned by an
        attach-carrying computed dimension equals its band's group total."""
        _, engine = exec_backend
        query = q(
            dimensions=[LOCAL_BAND],
            metrics=[QueryMetric(metric="sum(orders.amount, partition_by=band)",
                                   alias="x"),
                      QueryMetric(metric="sum(orders.amount)", alias="s")],
        )
        resp = await engine.execute(query)
        assert resp.data
        for row in resp.data:
            assert float(row["x"]) == float(row["s"])

    def test_migrated_cm_still_renders_in_a_cte_body(self):
        """A plain cross-dataset metric renders inside a CTE body today; the
        migration onto the primitive must not drop it into the CTE-body arm."""
        bundle = _bundle()
        planned = plan_query(query=q(
            dimensions=["customers.tier"],
            metrics=[
                QueryMetric(metric="sum(orders.amount)", alias="m"),
                QueryMetric(metric="sum(customers.spend)", alias="cm"),
            ],
        ), bundle=bundle)
        generator = SQLGenerator(dialect="postgres")
        generator._gen_attached_types = planned.attached_types
        sql = generator._build_from_planned(
            planned, bundle=bundle, as_cte_body=True,
        ).sql(dialect="postgres")
        assert sql
        assert "__regroup__" not in sql


class TestTotalRoutingInvariant:
    """F9/D7 — a simulated discovery gap surfaces as an explicit planner
    error, never as a silently dropped value."""

    def test_unrouted_aggregate_raises_explicit_planner_error(self, monkeypatch: pytest.MonkeyPatch):
        """Blind the combined-producer discovery to every partitioned leaf: the
        post-discovery invariant must catch the now-undisposed aggregate."""
        monkeypatch.setattr(stages, "discover_roots", _blind_discovery)
        query = q(
            dimensions=["orders.status"],
            metrics=[QueryMetric(metric="sum(orders.amount, partition_by=orders.channel)",
                                   alias="pt")],
        )
        bundle = _bundle()
        # D7: a raise, not an assert — AssertionError must not be the vehicle.
        with pytest.raises(expected_exception=ValueError) as ei:
            plan_query(query=query, bundle=bundle)
        assert not isinstance(ei.value, AssertionError)
        message = str(ei.value).lower()
        assert "aggregat" in message or "pt" in message, message

    def test_blinded_cross_model_discovery_hits_the_dedicated_invariant(
        self, monkeypatch: pytest.MonkeyPatch,
    ):
        """Task 7.1 — the D7 invariant itself, not a coincidental backstop.
        Blind the CROSS-DATASET discovery: the un-desugared cross-dataset aggregate
        must be caught by ``_assert_total_routing`` with the explicit
        no-disposition error, not fall through to the legacy dispatch."""
        monkeypatch.setattr(stages, "discover_roots", _blind_discovery)
        query = q(
            dimensions=["orders.status"],
            metrics=[QueryMetric(metric="sum(customers.spend)", alias="cm")],
        )
        bundle = _bundle()
        with pytest.raises(expected_exception=ValueError, match="no routing disposition"):
            plan_query(query=query, bundle=bundle)

    @pytest.mark.parametrize("role_kwargs", [
        pytest.param(
            {"filter": ["sum(customers.spend) > 100"]}, id="filter-only",
        ),
        pytest.param(
            {"order": [{"field": "sum(customers.spend)", "direction": "desc"}]},
            id="order-only",
        ),
    ])
    def test_blinded_discovery_catches_filter_and_order_leaves(
        self, monkeypatch: pytest.MonkeyPatch, role_kwargs,
    ):
        """The invariant walks filters and orders too — a hidden cross-dataset
        leaf in either role must not survive blinded discovery."""
        monkeypatch.setattr(stages, "discover_roots", _blind_discovery)
        query = q(
            dimensions=["orders.status"],
            metrics=[QueryMetric(metric="sum(orders.amount)", alias="m")],
            **role_kwargs,
        )
        bundle = _bundle()
        with pytest.raises(expected_exception=ValueError, match="no routing disposition"):
            plan_query(query=query, bundle=bundle)


class TestNoSilentDrops:
    async def test_every_requested_measure_lands_in_the_result(self, exec_backend):
        """A discovery gap must never surface as a missing column."""
        _, engine = exec_backend
        resp = await engine.execute(q(
            dimensions=["customers.tier"],
            metrics=[
                QueryMetric(metric="sum(orders.amount)", alias="m"),
                QueryMetric(metric="sum(customers.spend)", alias="cm"),
                QueryMetric(metric="sum(customers.spend) / sum(orders.amount)",
                             alias="ratio"),
            ],
        ))
        for row in resp.data:
            for col in ("m", "cm", "ratio"):
                assert col in row, col
