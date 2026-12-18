"""The warning collector walks the regroup IR (design D6,
F7): one warning per distinct dropped filter / broadcast aggregate, across
producers, roles, and nesting.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from slayer.core.query import OrderItem, QueryMetric
from slayer.engine.query_engine import (
    _collect_broadcast_warnings,
)

from tests._dev1841_fixtures import pushed_filter_infos
from tests._dev1836_fixtures import (
    _seed_duckdb,
    _seed_sqlite,
    dev1836_datasets,
    AMOUNT_BY_BAND,
    SPEND_BAND,
    SPEND_BY_BAND,
    broadcast_warnings,
    make_exec_engine,
    q,
    rows_by,
)
from tests._engine_helpers import seeded_exec_engine
from tests._trusted import trusting_all


@pytest.fixture(params=["sqlite", "duckdb"])
async def exec_backend(request):
    async for engine in make_exec_engine(request):
        yield request.param, engine


@pytest.fixture(params=["sqlite", "duckdb"])
async def trusted_backend(request):
    """``exec_backend`` over trusted relationships: pins the lowering these tests were written for."""
    seed = _seed_duckdb if request.param == "duckdb" else _seed_sqlite
    async with seeded_exec_engine(dialect=request.param, seed=seed, datasets=trusting_all(dev1836_datasets())) as (engine, _db):
        yield request.param, engine


M = QueryMetric(metric="sum(orders.amount)", alias="m")
CM = QueryMetric(metric="sum(customers.spend)", alias="cm")
POP = QueryMetric(metric="sum(customers.regions.pop)", alias="pop")


#: Outside the conjunct pushdown scope for EVERY producer root here (the OR mixes
#: root-local with cross-path refs / spans branches), yet spine-equivalent to
#: ``channel = 'app'`` — no region is named ``__none__`` — so the value pins hold.
_EXCLUDED_APP = "orders.channel = 'app' OR customers.regions.name = '__none__'"


class TestPushedFilterEntryIdentity:
    """The mixed-OR host filter pushes into every producer; entries
    are keyed (location, metric, filter text) — one per metric, never one per
    consumer, nested producers included."""

    async def test_same_filter_pushed_into_two_producers_names_each_measure(
        self, exec_backend,
    ):
        _, engine = exec_backend
        resp = await engine.execute(q(
            dimensions=["customers.tier"], metrics=[M, CM, POP],
            filters=[_EXCLUDED_APP],
        ))
        assert sorted((w.metric, w.filter_text) for w in pushed_filter_infos(resp)) == [
            ("cm", _EXCLUDED_APP), ("pop", _EXCLUDED_APP),
        ]

    async def test_nested_producers_each_push_the_filter(self, trusted_backend):
        """The computed dimension's nested producer and the cross-dataset
        metric's producer both push the host conjunct — one entry each; the
        metric counts the customers with an app order (c1, c3), unfanned."""
        _, engine = trusted_backend
        resp = await engine.execute(q(
            dimensions=[{"field": SPEND_BAND, "alias": "sband"}],
            metrics=[M, CM],
            filters=[_EXCLUDED_APP],
        ))
        pushed = pushed_filter_infos(resp)
        assert {w.filter_text for w in pushed} == {_EXCLUDED_APP}
        assert len({w.metric for w in pushed}) == 2, pushed
        by = rows_by(resp, "sband")
        # Spine: app orders only (o2, o4, o5 — all gold customers → band hi).
        assert set(by) == {("hi",)}
        assert float(by[("hi",)]["m"]) == pytest.approx(30.0)
        assert float(by[("hi",)]["cm"]) == pytest.approx(160.0)

    async def test_entry_arising_only_in_a_nested_producer_surfaces(
        self, trusted_backend,
    ):
        """F7 traversal proof: the ONLY producer here is the computed
        dimension's (rooted at regions); the sole metric is local. A collector
        that never walks nested plans reports nothing."""
        _, engine = trusted_backend
        resp = await engine.execute(q(
            dimensions=[{
                "field": ("CASE WHEN sum(customers.regions.pop, "
                               "partition_by=customers.regions.name) > 150 "
                               "THEN 'hi' ELSE 'lo' END"),
                "alias": "pband",
            }],
            metrics=[M],
            filters=["customers.tier = 'gold' OR customers.regions.name = '__none__'"],
        ))
        (pushed,) = pushed_filter_infos(resp)
        assert "tier" in pushed.filter_text
        by = rows_by(resp, "pband")
        # Gold orders: o1/o2 (c1, North pop 100 → lo), o4/o5 (c3, South → hi).
        assert set(by) == {("hi",), ("lo",)}
        assert float(by[("lo",)]["m"]) == pytest.approx(30.0)
        assert float(by[("hi",)]["m"]) == pytest.approx(10.0)


class TestBroadcastDedup:
    async def test_roles_dedup_but_distinct_aggregates_do_not(self, exec_backend):
        """One broadcast warning per distinct aggregate: cm appears in three
        roles (metric, filter, order) and pop in one — two warnings total."""
        _, engine = exec_backend
        resp = await engine.execute(q(
            dimensions=["orders.status"], metrics=[M, CM, POP],
            filters=["sum(customers.spend) > 0"],
            order=[OrderItem.model_validate({"field": "sum(customers.spend)", "direction": "desc"})],
            to_many_handling="broadcast",
        ))
        warnings = broadcast_warnings(resp)
        assert len(warnings) == 2
        named = {w.metric for w in warnings}
        assert any("cm" in name for name in named), named
        assert any("pop" in name for name in named), named

    async def test_nested_and_outer_broadcasts_both_surface(self, exec_backend):
        """The collector walks nested producer plans: a broadcast inside the
        computed dimension's producer chain must not shadow the outer one."""
        _, engine = exec_backend
        resp = await engine.execute(q(
            dimensions=[{"field": SPEND_BAND, "alias": "sband"}, "orders.status"],
            metrics=[M, CM],
            to_many_handling="broadcast",
        ))
        # status is unattributable for cm → one broadcast for cm; the band
        # grain member itself is attributable (customers-rooted band).
        warnings = broadcast_warnings(resp)
        assert len(warnings) == 1
        (w,) = warnings
        assert "cm" in w.metric
        dims = {d.dimension for d in w.dimensions}
        assert any("status" in d for d in dims), dims
        assert not any("sband" in d for d in dims), dims

    async def test_solo_band_query_reference_values(self, exec_backend):
        """Anchor for the nested case: without status, nothing broadcasts."""
        _, engine = exec_backend
        resp = await engine.execute(q(
            dimensions=[{"field": SPEND_BAND, "alias": "sband"}],
            metrics=[M, CM],
        ))
        assert broadcast_warnings(resp) == []
        by = rows_by(resp, "sband")
        for band in ("hi", "lo"):
            assert float(by[(band,)]["m"]) == pytest.approx(
                AMOUNT_BY_BAND[band],
            )
            assert float(by[(band,)]["cm"]) == pytest.approx(
                SPEND_BY_BAND[band],
            )


def _attach(**overrides):
    empty = SimpleNamespace(regroup_attach_plans=[], cross_model_aggregate_plans=[])
    base = dict(
        broadcast_metric=None, broadcast_dimensions=[], producer_plan=empty,
        broadcast_call=None, broadcast_partition_by=[],
    )
    base.update(overrides)
    return SimpleNamespace(**base)


def _planned(attaches):
    return SimpleNamespace(
        regroup_attach_plans=list(attaches), cross_model_aggregate_plans=[],
    )


class TestCollectorIdentityUnits:
    """Direct collector unit for the identity rule the engine shapes above
    cannot isolate: per-stage broadcast identity."""

    def test_same_label_broadcasts_in_two_stages_stay_two_payloads(self):
        """D6 identity is per stage: same-labeled aggregates in different DAG
        stages are distinct — dimensions must not union across stages."""
        stage_one = _planned([_attach(
            broadcast_metric="cm", broadcast_dimensions=[("d1", "r1")],
        )])
        stage_two = _planned([_attach(
            broadcast_metric="cm", broadcast_dimensions=[("d2", "r2")],
        )])
        out = _collect_broadcast_warnings(
            planned_list=[stage_one, stage_two],
            stages=[SimpleNamespace(name="s1"), SimpleNamespace(name=None)],
        )
        assert len(out) == 2
        assert {w.location for w in out} == {"stage 's1'", "stages[1]"}
        by_location = {w.location: w for w in out}
        assert [d.dimension for d in by_location["stage 's1'"].dimensions] == ["d1"]
        assert [d.dimension for d in by_location["stages[1]"].dimensions] == ["d2"]

    def test_same_stage_same_measure_still_unions_dimensions(self):
        plans = _planned([
            _attach(broadcast_metric="cm",
                    broadcast_dimensions=[("d1", "r1")]),
            _attach(broadcast_metric="cm",
                    broadcast_dimensions=[("d1", "r1"), ("d2", "r2")]),
        ])
        (w,) = _collect_broadcast_warnings(
            planned_list=[plans], stages=[SimpleNamespace(name=None)],
        )
        assert [d.dimension for d in w.dimensions] == ["d1", "d2"]

    def test_broadcast_human_message_names_location_and_reasons(self):
        (w,) = _collect_broadcast_warnings(
            planned_list=[_planned([_attach(
                broadcast_metric="cm",
                broadcast_dimensions=[("status", "crosses an unproven join hop to x")],
            )])],
            stages=[SimpleNamespace(name=None)],
        )
        message = w.human_message()
        assert "'cm'" in message
        assert "stages[0]" in message
        assert "status (crosses an unproven join hop to x)" in message
