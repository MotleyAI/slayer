"""The local partitioned-metric join-back migrates onto the regroup
primitive's ``attach_phase="combined"`` arm.

Plan-level contracts (fail on the current tree, which still routes a local
partitioned metric through the retired cross-dataset plan):

* a local partitioned METRIC yields ``RegroupAttachPlan(attach_phase="combined")``
  and NO cross-dataset plan; its producer is a host-rooted single SELECT;
  the consumer keeps no partitioned aggregate slot (substituted to a placeholder);
* same-partition-set interning — N distinct aggregates share ONE producer;
* combined-attach coexistence with an isolated family (cross-dataset / windowed /
  ranked / transform metric) plans and renders;
* row+combined coexistence (a computed dimension over one partition set plus a
  partitioned metric over another) plans both attach phases and renders.
"""

from __future__ import annotations

import re

from slayer.core.keys import AggregateKey, AttachedKey, FieldKey, Grain, Phase
from slayer.core.query import QueryMetric, SlayerQuery
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.engine.plan import plan_query
from slayer.ir.planned import slots_in_phase

from tests._dev1739_fixtures import dev1739_datasets, gen, month_td


def _bundle() -> ResolvedSourceBundle:
    models = dev1739_datasets()
    return ResolvedSourceBundle(dialect="postgres", population=models[0], referenced_datasets=models[1:])


def _q(**kw) -> SlayerQuery:
    kw.setdefault("population", "orders")
    return SlayerQuery(**kw)


def _count_isolated_ctes(sql: str) -> int:
    return len({m.group(1) for m in re.finditer(r"(_cm_\w+)\s+AS\s*\(", sql)})


def _consumer_partition_agg_slots(planned) -> list:
    """Consumer aggregate slots that still carry a partition_by — must be empty
    once the metric is desugared into a combined regroup producer."""
    return [
        s for s in slots_in_phase(planned.slots, phase=Phase.AGGREGATE)
        if isinstance(s.key, AggregateKey) and s.key.partition_keys is not None
    ]


class TestCombinedAttachReplacesCrossModelPlan:
    def test_local_partitioned_measure_yields_combined_attach(self) -> None:
        planned = plan_query(
            query=_q(
                dimensions=["orders.region", "orders.city"],
                metrics=[QueryMetric(
                    metric="sum(orders.amount, partition_by=orders.region)", alias="region_rev",
                )],
            ),
            bundle=_bundle(),
        )
        assert len(planned.regroup_attach_plans) == 1
        assert planned.regroup_attach_plans[0].attach_phase == "combined"
        # The partitioned aggregate no longer reaches the consumer aggregate loop.
        assert _consumer_partition_agg_slots(planned) == []

    def test_producer_is_host_rooted_single_select(self) -> None:
        planned = plan_query(
            query=_q(
                dimensions=["orders.region", "orders.city"],
                metrics=[QueryMetric(
                    metric="sum(orders.amount, partition_by=orders.region)", alias="region_rev",
                )],
            ),
            bundle=_bundle(),
        )
        producer = planned.regroup_attach_plans[0].producer_plan
        # Rooted at the host, a single grouped SELECT — no nested isolation.
        assert producer.source_relation == "orders"
        assert producer.render_source_dataset is not None
        assert producer.render_source_dataset.name == "orders"
        assert producer.regroup_attach_plans == []
        assert planned.regroup_attach_plans[0].kernel.kind == "plain"
        assert producer.transform_layers == []
        # One grouped aggregate output at the partition grain.
        assert len(slots_in_phase(producer.slots, phase=Phase.AGGREGATE)) == 1

    def test_measure_slot_maps_to_placeholder_column_key(self) -> None:
        planned = plan_query(
            query=_q(
                dimensions=["orders.region", "orders.city"],
                metrics=[QueryMetric(
                    metric="sum(orders.amount, partition_by=orders.region)", alias="region_rev",
                )],
            ),
            bundle=_bundle(),
        )
        rap = planned.regroup_attach_plans[0]
        assert len(rap.substitutions) == 1
        sub = rap.substitutions[0]
        # original_key is the partitioned aggregate...
        assert isinstance(sub.original_key, AggregateKey)
        assert sub.original_key.partition_keys == Grain.of(
            {FieldKey(path=(), leaf="region")}
        )
        # ...swapped for an attached value...
        assert isinstance(sub.placeholder, AttachedKey)
        # ...that resolves to an aggregate slot inside the producer.
        producer_agg_ids = {s.id for s in slots_in_phase(rap.producer_plan.slots, phase=Phase.AGGREGATE)}
        assert sub.producer_slot_id in producer_agg_ids

    def test_grand_total_producer_has_empty_join_pairs(self) -> None:
        planned = plan_query(
            query=_q(
                dimensions=["orders.region", "orders.city"],
                metrics=[QueryMetric(
                    metric="sum(orders.amount, partition_by=[])", alias="g",
                )],
            ),
            bundle=_bundle(),
        )
        assert len(planned.regroup_attach_plans) == 1
        rap = planned.regroup_attach_plans[0]
        assert rap.attach_phase == "combined"
        assert rap.join_pairs == []  # grand total → single-row CROSS JOIN


class TestSamePartitionSetInterning:
    def test_two_distinct_aggregates_share_one_producer(self) -> None:
        planned = plan_query(
            query=_q(
                dimensions=["orders.region", "orders.city"],
                metrics=[
                    QueryMetric(metric="sum(orders.amount, partition_by=orders.region)", alias="rsum"),
                    QueryMetric(metric="avg(orders.amount, partition_by=orders.region)", alias="ravg"),
                ],
            ),
            bundle=_bundle(),
        )
        assert len(planned.regroup_attach_plans) == 1
        rap = planned.regroup_attach_plans[0]
        # One producer, two consumed aggregates, exactly two producer outputs.
        assert len(rap.substitutions) == 2
        assert len({s.producer_slot_id for s in rap.substitutions}) == 2
        assert len(slots_in_phase(rap.producer_plan.slots, phase=Phase.AGGREGATE)) == 2

    async def test_two_distinct_aggregates_emit_one_cte(self) -> None:
        sql = await gen(_q(
            dimensions=["orders.region", "orders.city"],
            metrics=[
                QueryMetric(metric="sum(orders.amount, partition_by=orders.region)", alias="rsum"),
                QueryMetric(metric="avg(orders.amount, partition_by=orders.region)", alias="ravg"),
            ],
        ))
        assert _count_isolated_ctes(sql) == 1

    def test_same_aggregate_two_names_shares_one_output(self) -> None:
        planned = plan_query(
            query=_q(
                dimensions=["orders.region", "orders.city"],
                metrics=[
                    QueryMetric(metric="sum(orders.amount, partition_by=orders.region)", alias="a"),
                    QueryMetric(metric="sum(orders.amount, partition_by=orders.region)", alias="b"),
                ],
            ),
            bundle=_bundle(),
        )
        assert len(planned.regroup_attach_plans) == 1
        rap = planned.regroup_attach_plans[0]
        # One structural aggregate → one producer output, one substitution.
        assert len(rap.substitutions) == 1
        assert len(slots_in_phase(rap.producer_plan.slots, phase=Phase.AGGREGATE)) == 1

    async def test_same_aggregate_two_names_projects_both(self) -> None:
        sql = await gen(_q(
            dimensions=["orders.region", "orders.city"],
            metrics=[
                QueryMetric(metric="sum(orders.amount, partition_by=orders.region)", alias="a"),
                QueryMetric(metric="sum(orders.amount, partition_by=orders.region)", alias="b"),
            ],
        ))
        assert _count_isolated_ctes(sql) == 1
        assert '"a"' in sql
        assert '"b"' in sql

    def test_distinct_partition_sets_produce_separate_attaches(self) -> None:
        # D3 grouping is by partition set: two DIFFERENT sets must NOT collapse
        # into one producer (a global-intern bug would pass the same-set tests).
        planned = plan_query(
            query=_q(
                dimensions=["orders.region", "orders.channel", "orders.city"],
                metrics=[
                    QueryMetric(metric="sum(orders.amount, partition_by=orders.region)", alias="rr"),
                    QueryMetric(
                        metric="sum(orders.amount, partition_by=[orders.region, orders.channel])", alias="rc",
                    ),
                ],
            ),
            bundle=_bundle(),
        )
        assert len(planned.regroup_attach_plans) == 2
        displays = {tuple(rap.partition_display) for rap in planned.regroup_attach_plans}
        assert len(displays) == 2  # distinct grains, distinct producers


class TestCoexistenceWithIsolatedFamilies:
    """The combined-attach coexistence guards are lifted:
    a partitioned METRIC (combined regroup attach) now composes with a
    cross-dataset / windowed / ranked / transform metric through the shared
    ``_render_with_combined_attaches`` join-back belt (executed-value coverage
    lives in ``tests/test_dev1824_partitioned_execution.py``). Row+combined
    coexistence stays deferred."""

    async def test_combined_attach_plus_cross_model_measure(self) -> None:
        # Combined regroup attach (local partition) + a genuine cross-dataset
        # metric (its own _cm_ CTE) — both are combined-SELECT join-backs.
        q = _q(
            dimensions=["orders.region", "orders.city"],
            metrics=[
                QueryMetric(metric="sum(orders.amount, partition_by=orders.region)", alias="region_rev"),
                QueryMetric(metric="sum(customers.spend)", alias="cm"),
            ],
        )
        planned = plan_query(query=q, bundle=_bundle())
        # The cross-dataset metric now desugars into its OWN
        # target-rooted regroup producer, so it coexists as a SECOND combined
        # attach rather than a top-level cross-dataset plan.
        assert len(planned.regroup_attach_plans) == 2
        # One local producer (rooted at the consumer ``orders``) + one target-rooted
        # cross-dataset producer rooted at ``customers``.
        roots = {rap.producer_root for rap in planned.regroup_attach_plans}
        assert roots == {"orders", "customers"}, roots
        assert "__regroup__" not in await gen(q)

    async def test_combined_attach_plus_windowed_measure(self) -> None:
        q = _q(
            dimensions=["orders.region"], time_dimensions=month_td(),
            metrics=[
                QueryMetric(metric="sum(orders.amount, partition_by=orders.region)", alias="region_rev"),
                QueryMetric(metric="sum(orders.amount, window='90d')", alias="w"),
            ],
        )
        planned = plan_query(query=q, bundle=_bundle())
        # The windowed family desugars into its own regroup
        # producer (trailing-window kernel), so it coexists as a SECOND
        # combined attach, not as a top-level windowed plan.
        assert len(planned.regroup_attach_plans) == 2
        assert sum(
            1 for rap in planned.regroup_attach_plans
            if rap.kernel.kind == "trailing-window"
        ) == 1
        assert "__regroup__" not in await gen(q)

    async def test_combined_attach_plus_ranked_measure(self) -> None:
        q = _q(
            dimensions=["orders.region", "orders.city"], time_dimensions=month_td(),
            metrics=[
                QueryMetric(metric="sum(orders.amount, partition_by=orders.region)", alias="region_rev"),
                QueryMetric(metric="last(orders.amount)", alias="lst"),
            ],
        )
        planned = plan_query(query=q, bundle=_bundle())
        # The ranked (first/last) family desugars into its
        # own ranked-kernel producer, so it coexists as a SECOND combined
        # attach, not as a top-level ranked plan.
        assert len(planned.regroup_attach_plans) == 2
        assert sum(
            1 for rap in planned.regroup_attach_plans
            if rap.kernel.kind == "ranked"
        ) == 1
        assert "__regroup__" not in await gen(q)

    async def test_combined_attach_plus_transform_measure(self) -> None:
        q = _q(
            dimensions=["orders.region"], time_dimensions=month_td(),
            metrics=[
                QueryMetric(metric="sum(orders.amount, partition_by=orders.region)", alias="region_rev"),
                QueryMetric(metric="cumsum(sum(orders.amount))", alias="cs"),
            ],
        )
        planned = plan_query(query=q, bundle=_bundle())
        assert len(planned.regroup_attach_plans) == 1
        assert len(planned.transform_layers) == 1
        assert "__regroup__" not in await gen(q)

    async def test_row_and_combined_attach_coexistence(self) -> None:
        # A computed dimension over one partition set (row
        # attach) plus a partitioned METRIC over another (combined attach)
        # coexist: the row producer joins into ``_base``, the combined producer at
        # the combined SELECT. (Executed values: test_dev1824_partitioned_execution.)
        q = _q(
            dimensions=[
                "orders.region", "orders.city",
                {"field": "CASE WHEN sum(orders.amount, partition_by=orders.city) > 5000 "
                               "THEN 1 ELSE 0 END", "alias": "band"},
            ],
            metrics=[QueryMetric(
                metric="sum(orders.amount, partition_by=orders.region)", alias="region_rev",
            )],
        )
        planned = plan_query(query=q, bundle=_bundle())
        phases = {rap.attach_phase for rap in planned.regroup_attach_plans}
        assert phases == {"row", "combined"}
        assert "__regroup__" not in await gen(q)
