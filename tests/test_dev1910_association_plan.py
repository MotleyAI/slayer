"""DEV-1910 — plan shapes for the home-rooted association producer (design
decisions 2–6): home root, root-coordinate entity keys, reachable-unsafe conjunct
as a kept bound filter, nested attached-parameter producer.

Spec: queries/attribution-modes — "Distinct-entity association over the virtual model";
queries/cross-model-aggregates — "Producer filter routing".
"""

from __future__ import annotations

import pytest

from slayer.core.keys import FieldKey, Phase
from slayer.engine.plan import plan_query
from slayer.ir.planned import AnswerSlot, AssociationProducerKernel, RegroupAttachPlan, slots_in_phase
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.sql.generator import SQLGenerator

from slayer.core.query import QueryMetric

from tests._dev1840_fixtures import bundle, dev1840_datasets
from tests._dev1841_fixtures import assoc_q
from tests._dev1900_fixtures import dev1900_datasets, orders_q

CM = QueryMetric(metric="sum(customers.spend)", alias="cm")
HEADLINE = ("weighted_avg(customers.spend, "
            "weight=sum(orders.amount, partition_by=customers.regions.name))")


def _bundle1900():
    models = dev1900_datasets()
    return ResolvedSourceBundle(dialect="postgres", population=models[0], referenced_datasets=models[1:])


def _assoc(planned):
    (att,) = [a for a in planned.regroup_attach_plans
              if getattr(a.kernel, "kind", None) == "association"]
    return att


def _akernel(att) -> AssociationProducerKernel:
    assert isinstance(att.kernel, AssociationProducerKernel)
    return att.kernel


def _rerooted_paths(att: RegroupAttachPlan, leaf: str):
    """Producer-side (home-rooted) grain key paths for ``leaf`` — the producer
    slot each join_pair points at, where the reroot shows."""
    slots = {s.id: s for s in slots_in_phase(att.producer_plan.slots, phase=Phase.ROW)}
    return [getattr(slots[sid].key, "path", None)
            for _, sid in att.join_pairs
            if sid in slots and getattr(slots[sid].key, "leaf", None) == leaf]


class TestHomeRooting:
    def test_producer_roots_at_the_home(self):
        att = _assoc(plan_query(
            query=assoc_q(dimensions=["orders.status"], metrics=[CM]), bundle=bundle()))
        assert att.producer_root == "customers"

    def test_entity_keys_are_in_root_coordinates(self):
        att = _assoc(plan_query(
            query=assoc_q(dimensions=["orders.status"], metrics=[CM]), bundle=bundle()))
        assert _akernel(att).entity_keys == [FieldKey(path=(), leaf="id")]


class TestReachableConjunctIsInlined:
    def test_no_semi_join_conjunct_rides_as_a_bound_filter(self):
        """The weak-plans conjunct inlines (no semi-join); its text rides the
        attach's restricted-filter list so the informational entry is kept."""
        att = _assoc(plan_query(
            query=assoc_q(dimensions=["orders.status"], metrics=[CM],
                          filters=["customers.plans.level = 'basic'"]),
            bundle=bundle(dev1840_datasets(strong_plans=False))))
        assert list(att.producer_plan.semi_join_filters) == []
        assert any("basic" in t for t in att.association_restricted_filter_texts)


class TestTwoHopHome:
    def test_roots_at_regions_with_the_two_hop_reverse_path(self):
        """A metric homed two hops away roots at regions; status reroots through
        the two-hop reverse path ('customers', 'orders')."""
        att = _assoc(plan_query(
            query=orders_q(dimensions=["orders.status"],
                           metrics=[QueryMetric(metric="sum(customers.regions.pop)",
                                                  alias="rp")],
                           to_many_handling="associate"),
            bundle=_bundle1900()))
        assert att.producer_root == "regions"
        assert ("customers", "orders") in _rerooted_paths(att, "status")


class TestSerialization:
    def test_new_fields_survive_a_pydantic_round_trip(self):
        """association_restricted_filter_texts (attach) round-trips through
        model_dump / model_validate."""
        att = _assoc(plan_query(
            query=assoc_q(dimensions=["orders.status"], metrics=[CM],
                          filters=["customers.plans.level = 'basic'"]),
            bundle=bundle(dev1840_datasets(strong_plans=False))))
        restored = RegroupAttachPlan.model_validate({**att.model_dump(), "producer_plan": att.producer_plan})
        assert (restored.association_restricted_filter_texts
                == att.association_restricted_filter_texts)
        assert restored.association_restricted_filter_texts  # the basic conjunct

    def test_producer_answer_slots_round_trip(self):
        producer = _assoc(plan_query(
            query=assoc_q(dimensions=["orders.status"], metrics=[CM]),
            bundle=bundle(dev1840_datasets(strong_plans=False)))).producer_plan
        dumped = [AnswerSlot.model_validate(a) for a in producer.model_dump()["answer_slots"]]
        assert producer.answer_slots
        assert dumped == producer.answer_slots


class TestNestedAttachedParameterProducer:
    def test_headline_nests_an_orders_rooted_producer(self):
        """DEV-1859 headline (decision 6): the customers-rooted body nests the
        amount-sum parameter's own orders-rooted producer, not a host-rooted one."""
        att = _assoc(plan_query(
            query=assoc_q(dimensions=["orders.status"],
                          metrics=[QueryMetric(metric=HEADLINE, alias="w")]),
            bundle=bundle()))
        nested_roots = [n.producer_root
                        for n in att.producer_plan.regroup_attach_plans]
        assert "orders" in nested_roots


class TestEmissionRefusesASecondAggregate:
    def test_a_producer_with_two_aggregate_phase_slots_is_refused(self):
        b = bundle()
        outer = plan_query(query=assoc_q(dimensions=["orders.status"], metrics=[CM]), bundle=b)
        att = _assoc(outer)
        [agg] = slots_in_phase(att.producer_plan.slots, phase=Phase.AGGREGATE)
        extra = agg.model_copy(update={
            "id": "extra", "hidden": True, "public_name": None, "public_aliases": [], "explicit_aliases": []})
        producer = att.producer_plan.model_copy(update={"slots": [*att.producer_plan.slots, extra]})
        corrupted = outer.model_copy(update={"regroup_attach_plans": [
            att.model_copy(update={"producer_plan": producer}) if a is att else a
            for a in outer.regroup_attach_plans
        ]})
        generator = SQLGenerator(dialect=b.dialect)
        with pytest.raises(RuntimeError, match="aggregate-phase slot"):
            generator.generate_from_planned(planned_query=corrupted, bundle=b)
