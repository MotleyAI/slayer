"""Typed producer kernels on ``RegroupAttachPlan`` (D4).

Unit pins for kernel synthesis: which attach carries which kernel, the
trailing-window field mapping (ex-``WindowedAggregatePlan`` homes per the
task-2.0 inventory), kernel participation in the D3 interning identity, and
the ranking-key precedence pins ported from the retired
``test_dev1748_ranked_plan`` (task 0.2 dispositions).
"""

from __future__ import annotations

import pytest

from slayer.core.enums import DataType, TimeGranularity
from slayer.core.keys import FieldKey, TimeTruncKey
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.query import QueryMetric, SlayerQuery, TimeDimension
from slayer.ir.planned import (
    PlainProducerKernel,
    RankedProducerKernel,
    RegroupAttachPlan,
    TrailingWindowProducerKernel,
)
from slayer.ir.source_bundle import ResolvedSourceBundle

from tests._dev1748_fixtures import dev1748_bundle
from tests._dev1838_fixtures import (
    BAND,
    dev1838_datasets,
    month_td,
    q,
)
from slayer.ir import planned
from slayer.engine import plan

M = QueryMetric(metric="sum(orders.amount)", alias="m")


def _bundle() -> ResolvedSourceBundle:
    models = dev1838_datasets()
    return ResolvedSourceBundle(
        dialect="postgres",
        population=models[0], referenced_datasets=models[1:],
    )


def _plan(query):
    return plan.plan_query(query=query, bundle=_bundle())


def _combined_attaches(planned):
    return [
        a for a in planned.regroup_attach_plans if a.attach_phase == "combined"
    ]


class TestKernelSynthesis:
    def test_bare_windowed_attach_carries_trailing_window_kernel(self) -> None:
        planned = _plan(q(
            dimensions=["orders.region"], time_dimensions=month_td(),
            metrics=[QueryMetric(metric="sum(orders.amount, window='90d')", alias="w")],
        ))
        (attach,) = _combined_attaches(planned)
        kern = attach.kernel
        assert isinstance(kern, TrailingWindowProducerKernel)
        assert kern.window_raw == "90d"
        assert kern.window_parts == [(90, "d")]
        assert kern.window_granularity == "month"
        producer = attach.producer_plan
        assert kern.bucket_slot_id == producer.active_time_dimension_slot_id
        bucket = next(s for s in producer.row_slots if s.id == kern.bucket_slot_id)
        assert isinstance(bucket.key, TimeTruncKey)
        assert bucket.key.granularity == "month"
        assert kern.src_where_filter_ids == []
        assert kern.src_filter_rewrites == []

    def test_plain_partitioned_attaches_default_to_plain_kernel(self) -> None:
        planned = _plan(q(
            dimensions=["orders.status", BAND],
            metrics=[M, QueryMetric(
                metric="sum(orders.amount, partition_by=orders.status)", alias="rm")],
        ))
        assert planned.regroup_attach_plans
        for attach in planned.regroup_attach_plans:
            assert isinstance(attach.kernel, PlainProducerKernel), attach.alias_hint

    def test_windowed_kernel_inherits_src_filters_minus_frame_bounds(self) -> None:
        """A wholly-frame-bound filter is excluded from the ``_src`` ids; a
        partly-frame-bound one keeps its id and gains the population residual."""
        planned = _plan(q(
            dimensions=["orders.region"], time_dimensions=month_td(),
            metrics=[QueryMetric(metric="sum(orders.amount, window='90d')", alias="w")],
            filters=["orders.ordered_at >= '2024-02-01' and orders.status = 'ok'"],
        ))
        (attach,) = _combined_attaches(planned)
        kern = attach.kernel
        assert isinstance(kern, TrailingWindowProducerKernel)
        assert len(kern.src_where_filter_ids) == 1
        (rewrite,) = kern.src_filter_rewrites
        assert rewrite.filter_id in kern.src_where_filter_ids

    def test_wholly_frame_bound_filter_is_excluded_from_src(self) -> None:
        planned = _plan(q(
            dimensions=["orders.region"], time_dimensions=month_td(),
            metrics=[QueryMetric(metric="sum(orders.amount, window='90d')", alias="w")],
            filters=["orders.ordered_at >= '2024-02-01'"],
        ))
        (attach,) = _combined_attaches(planned)
        assert attach.kernel.src_where_filter_ids == []
        assert attach.kernel.src_filter_rewrites == []

    def test_cross_model_windowed_attach_carries_trailing_window_kernel(self) -> None:
        planned = _plan(q(
            dimensions=["customers.tier"],
            time_dimensions=[TimeDimension(
                field="customers.signup_at",
                granularity=TimeGranularity.MONTH,
            )],
            metrics=[QueryMetric(
                metric="sum(customers.spend, window='1y')", alias="w")],
        ))
        (attach,) = _combined_attaches(planned)
        kern = attach.kernel
        assert isinstance(kern, TrailingWindowProducerKernel)
        assert attach.producer_root == "customers"
        assert kern.window_parts == [(1, "y")]
        assert kern.bucket_slot_id == (
            attach.producer_plan.active_time_dimension_slot_id
        )


class TestRankedKernelSynthesis:
    def test_bare_last_attach_carries_ranked_kernel(self) -> None:
        planned = _plan(q(
            dimensions=["orders.status"],
            metrics=[QueryMetric(metric="last(orders.amount)", alias="lb")],
        ))
        (attach,) = _combined_attaches(planned)
        kern = attach.kernel
        assert isinstance(kern, RankedProducerKernel)
        assert kern.agg == "last"
        # No temporal dimension in the grain — the dataset default wins.
        assert kern.ranking_time_key == FieldKey(path=(), leaf="ordered_at")

    def test_explicit_ranking_arg_lands_on_the_kernel(self) -> None:
        planned = _plan(q(
            dimensions=["orders.status"],
            metrics=[QueryMetric(
                metric="last(orders.amount, customers.signup_at)", alias="ls")],
        ))
        (attach,) = _combined_attaches(planned)
        kern = attach.kernel
        assert isinstance(kern, RankedProducerKernel)
        assert kern.ranking_time_key == FieldKey(
            path=("customers",), leaf="signup_at",
        )

    def test_cross_model_last_attach_carries_ranked_kernel(self) -> None:
        planned = _plan(q(
            dimensions=["customers.tier"],
            metrics=[QueryMetric(metric="last(customers.spend)", alias="sl")],
        ))
        (attach,) = _combined_attaches(planned)
        kern = attach.kernel
        assert isinstance(kern, RankedProducerKernel)
        assert attach.producer_root == "customers"
        # Producer-scope coordinates: the target's own default TD, path-free.
        assert kern.ranking_time_key == FieldKey(path=(), leaf="signup_at")


def _plan48(query):
    return plan.plan_query(query=query, bundle=dev1748_bundle())


def _q48(**kw) -> SlayerQuery:
    kw.setdefault("population", "orders")
    return SlayerQuery(**kw)


def _ranked_kernel_of(planned) -> RankedProducerKernel:
    (attach,) = [
        a for a in planned.regroup_attach_plans
        if isinstance(a.kernel, RankedProducerKernel)
    ]
    return attach.kernel


def _ranking_leaf(planned) -> str:
    key = _ranked_kernel_of(planned).ranking_time_key
    assert isinstance(key, FieldKey), key
    return key.leaf


class TestRankingKeyPrecedence:
    """Ported from ``test_dev1748_ranked_plan`` (retired): the per-scope
    ranking-field precedence, now pinned on the attach kernel."""

    def test_the_kernel_carries_an_explicit_ranking_time_key(self) -> None:
        planned = _plan48(_q48(
            dimensions=["orders.status"],
            metrics=[{"metric": "last(orders.amount, orders.shipped_at)", "alias": "l"}],
        ))
        assert _ranking_leaf(planned) == "shipped_at"

    def test_a_temporal_dimension_outranks_the_model_default(self) -> None:
        planned = _plan48(_q48(
            dimensions=["orders.shipped_at"],
            metrics=[{"metric": "last(orders.amount)", "alias": "l"}],
        ))
        assert _ranking_leaf(planned) == "shipped_at"

    def test_a_time_dimension_supplies_its_raw_column(self) -> None:
        """Never the truncated bucket — ranking within a month by the month
        ties every row in it."""
        planned = _plan48(_q48(
            time_dimensions=[{"field": "orders.shipped_at", "granularity": "month"}],
            metrics=[{"metric": "last(orders.amount)", "alias": "l"}],
        ))
        assert _ranking_leaf(planned) == "shipped_at"

    def test_the_model_default_is_the_last_resort(self) -> None:
        planned = _plan48(_q48(
            dimensions=["orders.status"],
            metrics=[{"metric": "last(orders.amount)", "alias": "l"}],
        ))
        ranking = _ranked_kernel_of(planned).ranking_time_key
        assert isinstance(ranking, FieldKey)
        assert ranking.leaf == "created_at"

    def test_no_resolvable_ranking_column_raises_the_host_message(self) -> None:
        model = SlayerDataset(
            name="untimed", sql_table="untimed", data_source="test",
            fields=[
                DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                DatasetField(name="status", datatype=DataType.STRING),
                DatasetField(name="amount", datatype=DataType.FLOAT),
            ],
        )
        bundle = ResolvedSourceBundle(dialect="postgres", population=model, referenced_datasets=[])
        query = SlayerQuery.model_validate({
            "population": "untimed",
            "dimensions": ["untimed.status"],
            "metrics": [{"metric": "last(untimed.amount)", "alias": "l"}],
        })
        with pytest.raises(ValueError) as excinfo:
            plan.plan_query(query=query, bundle=bundle)
        assert str(excinfo.value) == (
            "first/last aggregation requires a ranking time field "
            "(a time_dimension, a DATE/TIMESTAMP dimension, or the "
            "dataset's default_time_dimension); none is resolvable for "
            "dataset 'untimed'."
        )

    def test_a_target_rooted_kernel_ignores_the_host_time_dimension(self) -> None:
        """Precedence is per-scope: a cross-dataset ranked kernel ranks TARGET
        rows, so a host time dimension is never a candidate."""
        planned = _plan48(_q48(
            time_dimensions=[{"field": "orders.created_at", "granularity": "month"}],
            metrics=[{"metric": "last(customers.spend)", "alias": "l"}],
            to_many_handling="broadcast",
        ))
        (attach,) = [
            a for a in planned.regroup_attach_plans
            if a.producer_root == "customers"
        ]
        assert isinstance(attach.kernel, RankedProducerKernel)
        assert isinstance(attach.kernel.ranking_time_key, FieldKey)
        assert attach.kernel.ranking_time_key.leaf == "signup_at"

    def test_a_host_column_as_a_target_ranking_key_is_rejected(self) -> None:
        query = _q48(metrics=[
            {"metric": "last(customers.spend, orders.created_at)", "alias": "l"},
        ])
        with pytest.raises(ValueError) as excinfo:
            _plan48(query)
        message = str(excinfo.value)
        assert "created_at" in message
        assert "customers" in message
        assert "not attributable from" in message


class TestRankedKernelGrain:
    """Ported from ``test_dev1748_ranked_plan``: the attach join grain IS the
    partition, structurally."""

    def test_one_join_pair_per_query_dimension(self) -> None:
        planned = _plan48(_q48(
            dimensions=["orders.status"],
            time_dimensions=[{"field": "orders.created_at", "granularity": "month"}],
            metrics=[{"metric": "last(orders.amount)", "alias": "l"}],
        ))
        (attach,) = planned.regroup_attach_plans
        assert isinstance(attach.kernel, RankedProducerKernel)
        assert len(attach.join_pairs) == 2
        producer_row_ids = {s.id for s in attach.producer_plan.row_slots}
        assert {sid for _, sid in attach.join_pairs} <= producer_row_ids

    def test_a_scalar_ranked_kernel_has_an_empty_grain(self) -> None:
        planned = _plan48(_q48(
            metrics=[{"metric": "last(orders.amount)", "alias": "l"}],
        ))
        (attach,) = planned.regroup_attach_plans
        assert isinstance(attach.kernel, RankedProducerKernel)
        assert attach.join_pairs == []

    def test_an_order_only_ranked_measure_stays_hidden(self) -> None:
        planned = _plan48(_q48(
            dimensions=["orders.status"],
            metrics=[{"metric": "sum(orders.amount)", "alias": "s"}],
            order=[{"field": "last(orders.amount)", "direction": "desc"}],
        ))
        (attach,) = planned.regroup_attach_plans
        assert isinstance(attach.kernel, RankedProducerKernel)
        (sub,) = attach.substitutions
        ph = next(
            s for s in planned.row_slots if s.key == sub.placeholder
        )
        assert ph.hidden is True
        assert ph.public_name is None
        assert ph.id not in planned.projection
        assert any(e.slot_id == ph.id for e in planned.order)

    def test_a_rerooted_cross_model_last_is_a_target_rooted_kernel(self) -> None:
        planned = _plan48(_q48(
            dimensions=["customers.regions.name"],
            metrics=[{"metric": "last(customers.spend)", "alias": "l"}],
        ))
        (attach,) = [
            a for a in planned.regroup_attach_plans
            if a.producer_root == "customers"
        ]
        assert isinstance(attach.kernel, RankedProducerKernel)


class TestKernelIdentity:
    def test_kernel_differences_separate_interning_identities(self) -> None:
        def windowed_attach(window: str):
            planned = _plan(q(
                dimensions=["orders.region"], time_dimensions=month_td(),
                metrics=[QueryMetric(
                    metric=f"sum(orders.amount, window='{window}')", alias="w")],
            ))
            (attach,) = _combined_attaches(planned)
            return attach

        a, b = windowed_attach("90d"), windowed_attach("45d")
        assert (
            planned.regroup_producer_identity(a)
            != planned.regroup_producer_identity(b)
        )


class TestKernelModel:
    def test_default_kernel_is_plain(self) -> None:
        planned = _plan(q(dimensions=["orders.status"], metrics=[M, QueryMetric(
            metric="sum(orders.amount, partition_by=orders.status)", alias="rm")]))
        (attach,) = _combined_attaches(planned)
        assert isinstance(attach.kernel, PlainProducerKernel)

    def test_trailing_window_kernel_round_trips(self) -> None:
        kern = TrailingWindowProducerKernel(
            window_raw="90d", window_parts=[(90, "d")],
            window_granularity=TimeGranularity.MONTH, bucket_slot_id="s1",
        )
        payload = {"producer_plan": {"source_relation": "orders", "render_source_dataset": SlayerDataset(
                       name="orders", sql_table="orders", data_source="test")},
                   "alias_hint": "w", "kernel": kern.model_dump()}
        clone = RegroupAttachPlan.model_validate(payload)
        assert isinstance(clone.kernel, TrailingWindowProducerKernel)
        assert clone.kernel.window_parts == [(90, "d")]


