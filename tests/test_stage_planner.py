"""Stage planner tests.

The stage planner orchestrates multi-stage ``source_queries`` DAGs:

1. Topologically sorts a list of ``SlayerQuery`` stages.
2. For each stage in order, parses → binds → plans (using
   ProjectionPlanner + the cross-dataset planner Protocol).
3. Downstream stages bind against the upstream stage's
   ``StageSchema`` (flat namespace).
4. Each stage's emitted ``StageSchema`` uses the user-supplied ``name``
   as the column alias.

Dormant in 7a — no engine wiring. Stage 7b cuts ``engine.execute`` /
``engine.save_model`` over to this orchestrator.
"""

from __future__ import annotations

import pytest

from slayer.core.enums import DataType
from slayer.core.errors import UnknownReferenceError
from slayer.core.keys import AggregateKey, Phase
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.engine.plan import plan_query, plan_stages


def _orders() -> SlayerDataset:
    return SlayerDataset(
        name="orders",
        data_source="prod",
        source="orders",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="customer_id", datatype=DataType.INTEGER),
            DatasetField(name="amount", datatype=DataType.FLOAT),
            DatasetField(name="status", datatype=DataType.STRING),
            DatasetField(name="region_id", datatype=DataType.INTEGER),
        ], primary_key=['id'],
        relationships=[
            DatasetRelationship(
                to="customers",
                from_columns=["customer_id"], to_columns=["id"],
            ),
        ],
    )


def _customers() -> SlayerDataset:
    return SlayerDataset(
        name="customers",
        data_source="prod",
        source="customers",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="region_id", datatype=DataType.INTEGER),
            DatasetField(name="revenue", datatype=DataType.FLOAT),
        ], primary_key=['id'],
        relationships=[
            DatasetRelationship(to="regions", from_columns=["region_id"], to_columns=["id"]),
        ],
    )


def _regions() -> SlayerDataset:
    return SlayerDataset(
        name="regions",
        data_source="prod",
        source="regions",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="name", datatype=DataType.STRING),
        ], primary_key=['id'],
    )


def _bundle() -> ResolvedSourceBundle:
    return ResolvedSourceBundle(
        dialect="postgres",
        population=_orders(),
        referenced_datasets=[_customers(), _regions()],
    )


# ---------------------------------------------------------------------------
# Single-stage smoke
# ---------------------------------------------------------------------------


class TestSingleStage:
    def test_simple_aggregation(self):
        q = SlayerQuery.model_validate({"population": "orders", "metrics": [{"metric": "sum(orders.amount)"}]})
        planned = plan_query(query=q, bundle=_bundle())
        # One slot in projection.
        assert len(planned.projection) == 1
        slot_id = planned.projection[0]
        agg_slots = [s for s in planned.slots if s.id == slot_id]
        assert len(agg_slots) == 1

    def test_dimension_plus_measure(self):
        q = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "sum(orders.amount)"}],
            "dimensions": ["orders.status"],
        })
        planned = plan_query(query=q, bundle=_bundle())
        # Two projection slots: status (row) + amount_sum (aggregate).
        assert len(planned.projection) == 2

    def test_filter_in_planned_query(self):
        q = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "sum(orders.amount)"}],
            "filters": ["orders.status == 'paid'"],
        })
        planned = plan_query(query=q, bundle=_bundle())
        # One typed mask per filter conjunct.
        assert len(planned.masks) == 1


def _intern_index(slot) -> int:
    return int(slot.id.removeprefix("s"))


class TestPlanOrder:
    def test_slots_grouped_by_phase_in_intern_order(self):
        """Order wrap and mask intern after the declared metrics, yet land in their phase's group."""
        q = SlayerQuery.model_validate({
            "population": "orders",
            "dimensions": ["orders.status"],
            "metrics": [{"metric": "sum(orders.amount)", "alias": "rev"},
                        {"metric": "rank(sum(orders.amount), direction='desc')", "alias": "rk"}],
            "filters": ["count(orders.id) > 1"],
            "order": [{"field": "orders.amount", "direction": "desc"}],
        })
        planned = plan_query(query=q, bundle=_bundle())
        by_id = {s.id: s for s in planned.slots}
        [mask] = [by_id[m.slot_id] for m in planned.masks]
        [wrap] = [by_id[o.slot_id] for o in planned.order]
        declared = max(_intern_index(by_id[sid]) for sid in planned.projection)
        assert mask.hidden
        assert wrap.hidden
        assert isinstance(wrap.key, AggregateKey)
        assert wrap.phase is Phase.AGGREGATE
        assert _intern_index(mask) > declared
        assert _intern_index(wrap) > declared
        assert {s.phase for s in planned.slots} == {Phase.ROW, Phase.AGGREGATE, Phase.POST}

        phases = [s.phase for s in planned.slots]
        assert phases == sorted(phases)
        for phase in Phase:
            indices = [_intern_index(s) for s in planned.slots if s.phase is phase]
            assert indices == sorted(indices)


# ---------------------------------------------------------------------------
# Acceptance: user `name` on relationship-traversed metric
# ---------------------------------------------------------------------------


class TestUserNameAlias:
    def test_named_measure_becomes_stage_schema_column(self):
        # Stage 1 declares `{"metric": "sum(customers.revenue)", "alias": "rev_sum"}`.
        # The stage's emitted StageSchema must include a column named
        # "rev_sum".
        q = SlayerQuery(
            population="orders",
            metrics=[
                {"metric": "sum(customers.revenue)", "alias": "rev_sum"},
            ],
            dimensions=["orders.status"],
        )
        planned = plan_query(query=q, bundle=_bundle())
        assert planned.stage_schema is not None
        col_names = [c.name for c in planned.stage_schema.fields]
        assert "rev_sum" in col_names


# ---------------------------------------------------------------------------
# Downstream stage references upstream by flat name
# ---------------------------------------------------------------------------


class TestDownstreamStageFlatRefs:
    def test_multi_stage_dag_downstream_uses_flat_name(self):
        # Stage 1: orders → produces `status` and `amount_sum`.
        # Stage 2: source_model="stage1" → references upstream's
        # `amount_sum` by flat name.
        stage1 = SlayerQuery.model_validate({
            "name": "stage1",
            "population": "orders",
            "metrics": [{"metric": "sum(orders.amount)"}],
            "dimensions": ["orders.status"],
        })
        stage2 = SlayerQuery.model_validate({
            "population": "stage1",
            "metrics": [{"metric": "max(stage1.amount_sum)"}],
            "dimensions": ["stage1.status"],
        })
        planned_stages = plan_stages(
            queries=[stage1, stage2], bundle=_bundle(),
        )
        assert len(planned_stages) == 2
        # Stage 1 emitted a StageSchema with amount_sum.
        s1 = planned_stages[0]
        assert s1.stage_schema is not None
        s1_names = [c.name for c in s1.stage_schema.fields]
        assert "amount_sum" in s1_names

    def test_dotted_ref_in_downstream_stage_raises(self):
        # In stage 2 (StageSchema scope), dotted refs are illegal.
        stage1 = SlayerQuery(
            name="stage1",
            population="orders",
            metrics=[{"metric": "sum(customers.revenue)",
                       "alias": "robot_details__modelseriesval"}],
            dimensions=["orders.status"],
        )
        stage2 = SlayerQuery.model_validate({
            "population": "stage1",
            "metrics": [{"metric": "stage1.robot_details.modelseriesval"}],
            "dimensions": ["stage1.status"],
        })
        bundle = _bundle()
        with pytest.raises(UnknownReferenceError) as ei:
            plan_stages(queries=[stage1, stage2], bundle=bundle)
        assert "robot_details__modelseriesval" in (ei.value.suggestion or "")


# ---------------------------------------------------------------------------
# Topological sort
# ---------------------------------------------------------------------------


class TestTopoSort:
    def test_stages_in_dependency_order(self):
        # stage_b depends on stage_a; pass the two NAMED stages out of
        # dependency order (stage_b before stage_a) so plan_stages must
        # topo-sort them. The root (last entry) stays last by contract.
        stage_a = SlayerQuery.model_validate({
            "name": "stage_a",
            "population": "orders",
            "metrics": [{"metric": "sum(orders.amount)"}],
            "dimensions": ["orders.status"],
        })
        stage_b = SlayerQuery.model_validate({
            "name": "stage_b",
            "population": "stage_a",
            "metrics": [{"metric": "max(stage_a.amount_sum)"}],
            "dimensions": ["stage_a.status"],
        })
        root = SlayerQuery(population="stage_b", dimensions=["stage_b.status"])
        planned = plan_stages(
            queries=[stage_b, stage_a, root], bundle=_bundle(),
        )
        assert len(planned) == 3
        # Reordered to dependency order: stage_a (FROM orders) before
        # stage_b (FROM stage_a) before the root (FROM stage_b).
        assert [p.source_relation for p in planned] == [
            "orders", "stage_a", "stage_b",
        ]

    def test_duplicate_stage_names_rejected(self):
        s1 = SlayerQuery.model_validate({
            "name": "dup",
            "population": "orders",
            "metrics": [{"metric": "sum(orders.amount)"}],
            "dimensions": ["orders.status"],
        })
        s2 = SlayerQuery.model_validate({
            "name": "dup",
            "population": "orders",
            "metrics": [{"metric": "max(orders.amount)"}],
            "dimensions": ["orders.status"],
        })
        root = SlayerQuery(
            population="dup",
            dimensions=["dup.status"],
        )
        bundle = _bundle()
        with pytest.raises(ValueError, match="[Dd]uplicate stage"):
            plan_stages(queries=[s1, s2, root], bundle=bundle)

    def test_cycle_in_stages_rejected(self):
        # stage_a depends on stage_b, stage_b depends on stage_a — cycle.
        a = SlayerQuery(
            name="stage_a",
            population="stage_b",
            dimensions=["stage_b.status"],
        )
        b = SlayerQuery(
            name="stage_b",
            population="stage_a",
            dimensions=["stage_a.status"],
        )
        root = SlayerQuery(
            population="stage_a",
            dimensions=["stage_a.status"],
        )
        bundle = _bundle()
        with pytest.raises(ValueError, match="[Cc]ycle"):
            plan_stages(queries=[a, b, root], bundle=bundle)


class TestStageSchemaMultiAlias:
    def test_multi_alias_emits_separate_columns(self):
        # Two declared metrics with the same key but different names
        # share a slot. The StageSchema should expose BOTH aliases.
        q = SlayerQuery(
            population="orders",
            metrics=[
                {"metric": "sum(orders.amount)", "alias": "rev1"},
                {"metric": "sum(orders.amount)", "alias": "rev2"},
            ],
            dimensions=["orders.status"],
        )
        planned = plan_query(query=q, bundle=_bundle())
        col_names = [c.name for c in planned.stage_schema.fields]
        # Both aliases present.
        assert "rev1" in col_names
        assert "rev2" in col_names
