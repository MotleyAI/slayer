"""Stages inherit edges on pass-through key fields; cardinality re-derives from the grain; declared edges win.

Spec: openspec …/specs/queries/multi-stage — "Stages inherit edges on pass-through keys",
"Inherited edges re-derive their cardinality from the stage grain", "Declared edges win over inherited ones";
…/specs/queries/extensions — "Extensions are scoped to their query object".
"""

from __future__ import annotations

from typing import Any

import pytest

from slayer.core.enums import DataType, JoinType, RelationshipCardinality
from slayer.core.errors import (
    AmbiguousRelationshipPathError, PopulationInferenceError, UnrelatedDatasetError,
    UnresolvableDimensionRelationshipError,
)
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.query import SlayerQuery

from tests import _conditioned_fixtures as cf
from tests._dev2219_fixtures import (
    DIALECTS,
    DS,
    INVOICE_TOTAL_BY_BILLING,
    REVENUE_BY_NAME,
    REVENUE_BY_ORDER_REGION,
    REVENUE_BY_REGION,
    ZONE_BY_COUNT,
    by,
    customers,
    ext,
    relationship_to,
    kinds,
    m,
    orders,
    outcome,
    over,
    per_customer,
    q,
    rel,
    shop,
    tie,
    with_datasets,
)

RAW: dict[str, Any] = {"distinct_dimension_values": False}
#: ``a`` over ``orders`` by customer; ``b`` over ``a``.
A = q(name="a", population="orders", dimensions=["orders.customer_id"])
B = q(name="b", population="a", dimensions=["a.customer_id"])
#: ``a`` and ``b`` with ``status`` in their grain: many rows per customer, so their inherited edge to ``customers`` is
#: many-to-one, not one-to-one (which Ossie steps both ways, leaving no closest candidate).
A_BY_STATUS = q(name="a", population="orders", dimensions=["orders.customer_id", "orders.status"])
B_BY_STATUS = q(name="b", population="a", dimensions=["a.customer_id", "a.status"])


@pytest.fixture(params=DIALECTS)
async def engine(request):
    async with shop(request.param) as e:
        yield e


# --------------------------------------------------------------------------- #
# Pass-through.
# --------------------------------------------------------------------------- #
class TestPassThrough:
    async def test_grouped_by_foreign_key_reaches_its_target(self, engine) -> None:
        resp = await engine.execute([per_customer(), over("per_customer", dimensions=["customers.region"])])
        assert by(resp, key="customers.region", value="total") == REVENUE_BY_REGION
        assert not kinds(resp) & {"broadcast", "unrelated_dataset", "associated"}

    async def test_renamed_key_is_inherited(self, engine) -> None:
        stage = per_customer(dimensions=[{"field": "orders.customer_id", "alias": "cid"}])
        resp = await engine.execute([stage, over("per_customer", dimensions=["customers.region"])])
        assert by(resp, key="customers.region", value="total") == REVENUE_BY_REGION

    @pytest.mark.parametrize("dialect", DIALECTS)
    async def test_a_base_field_renamed_onto_its_column_is_inherited(self, dialect: str) -> None:
        renamed = orders()
        renamed = renamed.model_copy(update={
            "fields": [*renamed.fields, DatasetField(name="cid", expression="customer_id", datatype=DataType.INTEGER)],
            "relationships": [rel("customers", [("cid", "id")], join_type=JoinType.LEFT,
                                  cardinality=RelationshipCardinality.MANY_TO_ONE)]})
        async with shop(dialect, with_datasets(renamed)) as engine:
            resp = await engine.execute([per_customer(dimensions=["orders.cid"]),
                                         over("per_customer", dimensions=["customers.region"])])
        assert by(resp, key="customers.region", value="total") == REVENUE_BY_REGION

    @pytest.mark.parametrize("expr", ["CAST(orders.customer_id AS TEXT)", "orders.customer_id + 0"])
    async def test_cast_or_computed_key_is_not_inherited(self, engine, expr: str) -> None:
        stage = per_customer(dimensions=[{"field": expr, "alias": "cid"}])
        stages: list[SlayerQuery | dict] = [stage, over("per_customer", dimensions=["customers.region"])]
        with pytest.raises(UnrelatedDatasetError):
            await engine.execute(stages)

    async def test_time_bucketed_key_is_not_inherited(self, engine) -> None:
        stage = q(name="monthly", population="orders",
                  time_dimensions=[{"field": "orders.ordered_at", "granularity": "month"}],
                  metrics=[m("sum(orders.amount)", "revenue")])
        stages: list[SlayerQuery | dict] = [stage, over("monthly", dimensions=["calendar.is_holiday"])]
        with pytest.raises(UnrelatedDatasetError):
            await engine.execute(stages)

    async def test_unbucketed_time_key_is_inherited(self, engine) -> None:
        stage = q(name="daily", population="orders", dimensions=["orders.ordered_at"], metrics=[m("sum(orders.amount)", "revenue")])
        resp = await engine.execute([stage, over("daily", dimensions=["calendar.is_holiday"])])
        assert by(resp, key="calendar.is_holiday", value="total") == {0: 105.0, 1: 22.0}

    async def test_metric_column_is_not_a_pass_through(self, engine) -> None:
        stage = q(name="s", population="orders", dimensions=["orders.status"], metrics=[m("max(orders.customer_id)", "cid")])
        stages: list[SlayerQuery | dict] = [stage, over("s", dimensions=["customers.region"], metric="count(s.*)")]
        with pytest.raises(UnrelatedDatasetError):
            await engine.execute(stages)

    async def test_a_filter_only_key_is_not_a_pass_through(self, engine) -> None:
        stage = q(name="s", population="orders", dimensions=["orders.status"], filters=["orders.customer_id > 0"],
                  metrics=[m("sum(orders.amount)", "revenue")])
        stages: list[SlayerQuery | dict] = [stage, over("s", dimensions=["customers.region"])]
        with pytest.raises(UnrelatedDatasetError):
            await engine.execute(stages)

    async def test_targets_own_key_is_inherited(self, engine) -> None:
        stage = q(name="s", population="orders", dimensions=["customers.id"], metrics=[m("sum(orders.amount)", "revenue")])
        resp = await engine.execute([stage, over("s", dimensions=["customers.region"])])
        assert by(resp, key="customers.region", value="total") == REVENUE_BY_REGION

    async def test_targets_own_key_reaches_onward(self, engine) -> None:
        stage = q(name="s", population="orders", dimensions=["customers.id"], metrics=[m("sum(orders.amount)", "revenue")])
        resp = await engine.execute([stage, over("s", dimensions=["customers.regions.name"])])
        assert by(resp, key="customers.regions.name", value="total") == REVENUE_BY_REGION

    async def test_a_dataset_dimensions_key_is_inherited(self, engine) -> None:
        def stages(dim: str) -> list[SlayerQuery]:
            return [per_customer(dimensions=[dim]), over("per_customer", dimensions=["customers.region"])]

        star = by(await engine.execute(stages("orders.customers.*")), key="customers.region", value="total")
        key = by(await engine.execute(stages("orders.customers.id")), key="customers.region", value="total")
        assert star == key == REVENUE_BY_REGION

    async def test_onward_traversal_through_an_inherited_edge(self, engine) -> None:
        resp = await engine.execute([per_customer(), over("per_customer", dimensions=["customers.regions.name"])])
        assert by(resp, key="customers.regions.name", value="total") == REVENUE_BY_REGION

    async def test_reverse_direction_is_inherited(self, engine) -> None:
        stage = q(name="s", population="customers", dimensions=["customers.id", "customers.region"], metrics=[m("count(customers.*)", "n")])
        resp = await engine.execute([stage, over("s", dimensions=["s.region"], metric="sum(orders.amount)")])
        assert by(resp, key="region", value="total") == REVENUE_BY_REGION

    async def test_relationship_of_the_stages_own_extension_is_inherited(self, engine) -> None:
        stage = q(name="s", population="orders", extensions=[ext("orders", relationship_to("regions", [("region_id", "id")]))],
                  dimensions=["orders.region_id"], metrics=[m("sum(orders.amount)", "revenue")])
        resp = await engine.execute([stage, over("s", dimensions=["regions.name"])])
        assert by(resp, key="regions.name", value="total") == REVENUE_BY_ORDER_REGION

    async def test_extension_relationship_needs_its_key_passed_through(self, engine) -> None:
        stage = q(name="s", population="orders", extensions=[ext("orders", relationship_to("regions", [("region_id", "id")]))],
                  dimensions=["orders.status"], metrics=[m("sum(orders.amount)", "revenue")])
        stages: list[SlayerQuery | dict] = [stage, over("s", dimensions=["regions.name"])]
        with pytest.raises(UnrelatedDatasetError):
            await engine.execute(stages)

    async def test_inheritance_is_transitive(self, engine) -> None:
        s1 = per_customer("s1")
        s2 = q(name="s2", population="s1", dimensions=["s1.customer_id"], metrics=[m("sum(s1.revenue)", "rev2")])
        s3 = q(name="s3", population="s2", dimensions=["s2.customer_id"], metrics=[m("sum(s2.rev2)", "rev3")])
        resp = await engine.execute([s1, s2, s3, over("s3", dimensions=["customers.region"], metric="sum(s3.rev3)")])
        assert by(resp, key="customers.region", value="total") == REVENUE_BY_REGION

    async def test_one_source_edge_through_two_upstream_stages_is_inherited_once(self, engine) -> None:
        a = per_customer("a")
        b = q(name="b", population="orders", dimensions=["orders.customer_id"], metrics=[m("count(orders.*)", "nb")])
        d = q(name="d", population="a", extensions=[ext("a", relationship_to("b", [("customer_id", "customer_id")]))],
              dimensions=["a.customer_id", "b.customer_id"], metrics=[m("sum(a.revenue)", "rev_d")])
        resp = await engine.execute([a, b, d, over("d", dimensions=["customers.region"], metric="sum(d.rev_d)")])
        assert by(resp, key="customers.region", value="total") == REVENUE_BY_REGION

    async def test_stored_target_is_never_re_resolved_to_a_same_named_stage(self, engine) -> None:
        shadow = q(name="customers", population="orders", dimensions=["orders.status"], metrics=[m("count(orders.*)", "n")])
        resp = await engine.execute([shadow, per_customer(), over("per_customer", dimensions=["per_customer.customers.region"])])
        assert by(resp, key="customers.region", value="total") == REVENUE_BY_REGION

    async def test_equivalent_to_an_explicit_extension_relationship(self, engine) -> None:
        inherited = [per_customer(), over("per_customer", dimensions=["customers.region"])]
        declared = [per_customer(), over(
            "per_customer", dimensions=["customers.region"],
            extensions=[ext("per_customer", relationship_to("customers", [("customer_id", "id")]))])]
        assert await outcome(engine, inherited) == await outcome(engine, declared)
        assert (await outcome(engine, inherited))[0] == "ok"


class TestFilters:
    @pytest.mark.parametrize("dialect", DIALECTS)
    async def test_filters_do_not_remove_an_inherited_edge(self, dialect: str) -> None:
        datasets = with_datasets(orders(filters=["customer_id IS NOT NULL"]), customers(filters=["tier <> 'bronze'"]))
        stage = per_customer(filters=["orders.amount > 6"])
        async with shop(dialect, datasets) as engine:
            through_stage = await engine.execute([stage, over("per_customer", dimensions=["customers.tier"])])
            direct = await engine.execute(over("orders", dimensions=["customers.tier"], metric="sum(orders.amount)",
                                               filters=["orders.amount > 6"]))
        expected = by(direct, key="customers.tier", value="total")
        assert expected == {"gold": 30.0, "silver": 45.0, None: 40.0}
        assert by(through_stage, key="customers.tier", value="total") == expected


class TestRestrictedStages:
    """A restricted stage restricts a home only along the home's own paths, like a model-filtered stored root."""

    _FILTERED: dict[str, Any] = {"filter": ["orders.amount > 25"]}

    @staticmethod
    def _filtered_root() -> list:
        return with_datasets(orders(filters=["amount > 25"]))

    @pytest.mark.parametrize("filtered", [True, False])
    async def test_an_ungrouped_aggregate_reached_through_a_stage_counts_like_a_stored_root(
            self, engine, filtered: bool) -> None:
        kw: dict[str, Any] = self._FILTERED if filtered else {}
        through_stage = await engine.execute([per_customer(**kw), over("per_customer", dimensions=[],
                                                                       metric="count(customers.id)")])
        assert [float(v) for v in through_stage.data[0].values()] == [5.0]

    @pytest.mark.parametrize("dialect", DIALECTS)
    async def test_an_ungrouped_aggregate_counts_like_a_model_filtered_stored_root(self, dialect: str) -> None:
        async with shop(dialect, self._filtered_root()) as engine:
            direct = await engine.execute(over("orders", dimensions=[], metric="count(customers.id)"))
        assert [float(v) for v in direct.data[0].values()] == [5.0]

    @pytest.mark.parametrize("dialect", DIALECTS)
    async def test_a_grouped_aggregate_reached_through_a_filtered_stage_counts_like_a_stored_root(
            self, dialect: str) -> None:
        async with shop(dialect) as engine:
            through_stage = await engine.execute([per_customer(**self._FILTERED), over(
                "per_customer", dimensions=["customers.tier"], metric="count(customers.id)")])
        async with shop(dialect, self._filtered_root()) as engine:
            direct = await engine.execute(over("orders", dimensions=["customers.tier"], metric="count(customers.id)"))
        expected = by(direct, key="customers.tier", value="total")
        assert expected == {"silver": 2.0, "bronze": 1.0}
        assert by(through_stage, key="customers.tier", value="total") == expected

    async def test_an_upstream_restriction_carries_through_a_stage_chain(self, engine) -> None:
        relay = q(name="relay", population="per_customer", dimensions=["per_customer.customer_id"],
                  metrics=[m("sum(per_customer.revenue)", "relayed")])
        resp = await engine.execute([per_customer(**self._FILTERED), relay,
                                     over("relay", dimensions=[], metric="count(customers.id)")])
        assert [float(v) for v in resp.data[0].values()] == [5.0]


# --------------------------------------------------------------------------- #
# Cardinality.
# --------------------------------------------------------------------------- #
class TestCardinality:
    @staticmethod
    def _from_customers(stage: str) -> Any:
        return q(population="customers", dimensions=["customers.name", f"{stage}.revenue"], metrics=[m("count(customers.*)", "n")])

    async def test_grouping_by_the_key_makes_the_edge_one_to_one(self, engine) -> None:
        resp = await engine.execute([per_customer(), self._from_customers("per_customer")])
        assert {r["customers.name"]: r["per_customer.revenue"] for r in resp.data} == REVENUE_BY_NAME
        assert {r["n"] for r in resp.data} == {1}
        assert not kinds(resp) & {"broadcast", "associated"}

    async def test_a_grain_wider_than_the_key_keeps_the_stage_side_many(self, engine) -> None:
        stage = per_customer(dimensions=["orders.customer_id", "orders.status"])
        resp = await engine.execute([stage, self._from_customers("per_customer")])
        assert "associated" in kinds(resp)

    async def test_a_raw_row_stage_keeps_the_stage_side_many(self, engine) -> None:
        stage = q(name="rr", population="orders", dimensions=["orders.customer_id", {"field": "orders.amount", "alias": "revenue"}],
                  distinct_dimension_values=False)
        resp = await engine.execute([stage, self._from_customers("rr")])
        assert "associated" in kinds(resp)

    @pytest.mark.parametrize("dialect", DIALECTS)
    @pytest.mark.parametrize(("grain", "stage_side_many"), [
        (["orders.customer_id", "orders.status"], False), (["orders.customer_id", "orders.status", "orders.region_id"], True)])
    async def test_a_composite_key_is_one_only_when_it_covers_the_grain(
        self, dialect: str, grain: list[str], stage_side_many: bool,
    ) -> None:
        root = q(population="quotas", dimensions=["quotas.quota", "cs.revenue"], metrics=[m("count(quotas.*)", "n")])
        async with shop(dialect, with_datasets(orders(to_quotas=True))) as engine:
            resp = await engine.execute([per_customer("cs", dimensions=grain), root])
        assert ("associated" in kinds(resp)) is stage_side_many
        if not stage_side_many:
            got = {r["quotas.quota"]: r["cs.revenue"] for r in resp.data}
            assert got == {5: 10.0, 6: 20.0, 7: 30.0, 8: 5.0, 9: 40.0, 10: 15.0}

    async def test_to_many_metric_of_a_wide_stage_is_exact(self, engine) -> None:
        stage = per_customer(dimensions=["orders.customer_id", "orders.status"])
        root = q(population="customers", dimensions=["customers.name"], metrics=[m("sum(per_customer.revenue)", "rev")])
        resp = await engine.execute([stage, root])
        assert by(resp, key="name", value="rev") == REVENUE_BY_NAME


# --------------------------------------------------------------------------- #
# Declared edges win.
# --------------------------------------------------------------------------- #
class TestDeclaredEdgesWin:
    @staticmethod
    def _stage() -> Any:
        return per_customer(metrics=[m("sum(orders.amount)", "revenue"), m("count(orders.*)", "n")])

    async def test_declared_edge_of_the_same_name_wins(self, engine) -> None:
        zone = q(name="by_region", population="orders", dimensions=["orders.region_id"],
                 extensions=[ext("orders", relationship_to("regions", [("region_id", "id")], name="zone"))],
                 metrics=[m("sum(orders.amount)", "revenue"), m("count(orders.*)", "n")])
        root = q(population="by_region", dimensions=["by_region.region_id", "by_region.zone.name"], metrics=[m("sum(by_region.revenue)", "t")],
                 extensions=[ext("by_region", relationship_to("regions", [("n", "id")], name="zone"))])
        inherited = await engine.execute([zone, root.model_copy(update={"extensions": []})])
        assert {r["by_region.region_id"]: r["by_region.zone.name"] for r in inherited.data} == {
            1: "North", 2: "South", 3: "East", None: None}
        resp = await engine.execute([zone, root])
        got = {r["by_region.region_id"]: r["by_region.zone.name"] for r in resp.data}
        assert got == ZONE_BY_COUNT

    @pytest.mark.parametrize("dialect", DIALECTS)
    async def test_an_unnamed_identical_declared_edge_keeps_the_inherited_name_as_alias(self, dialect: str) -> None:
        extension = [ext("per_customer", relationship_to("customers", [("customer_id", "id")]))]
        async with shop(dialect, with_datasets(orders(customer_edge_name="buyer"))) as engine:
            by_target = await engine.execute([per_customer(), over("per_customer", dimensions=["customers.region"],
                                                                   extensions=extension)])
            by_alias = await engine.execute([per_customer(), over("per_customer", dimensions=["per_customer.buyer.region"],
                                                                  extensions=extension)])
        assert by(by_target, key="customers.region", value="total") == REVENUE_BY_REGION
        assert by(by_alias, key="customers.region", value="total") == REVENUE_BY_REGION

    @pytest.mark.parametrize("dialect", DIALECTS)
    async def test_identical_declared_edge_in_a_consuming_extension_applies_once(self, dialect: str) -> None:
        root = over("per_customer", dimensions=["customers.region"],
                    extensions=[ext("per_customer", relationship_to("customers", [("customer_id", "id")]))])
        async with shop(dialect) as engine:
            resp = await engine.execute([per_customer(), root])
            undeclared = await engine.execute([per_customer(), over("per_customer", dimensions=["customers.region"])])
        assert by(resp, key="customers.region", value="total") == REVENUE_BY_REGION
        assert by(undeclared, key="customers.region", value="total") == REVENUE_BY_REGION

    @pytest.mark.parametrize("dialect", DIALECTS)
    async def test_differently_named_edges_on_the_same_keys_stay_parallel(self, dialect: str) -> None:
        extension = [ext("per_customer", relationship_to("customers", [("customer_id", "id")], name="payer"))]
        async with shop(dialect, with_datasets(orders(customer_edge_name="buyer"))) as engine:
            stages = [self._stage(), over("per_customer", dimensions=["customers.name"], extensions=extension)]
            with pytest.raises(UnresolvableDimensionRelationshipError):
                await engine.execute(stages)
            for edge in ("buyer", "payer"):
                resp = await engine.execute([self._stage(), over("per_customer", dimensions=[f"per_customer.{edge}.name"],
                                                                 extensions=extension)])
                assert by(resp, key=f"{edge}.name", value="total") == {**REVENUE_BY_NAME, None: 7.0}

    async def test_parallel_distinct_edges_need_their_names(self, engine) -> None:
        stage = q(name="inv", population="invoices", dimensions=["invoices.billing_customer_id", "invoices.shipping_customer_id"],
                  metrics=[m("sum(invoices.total)", "amt")])
        stages: list[SlayerQuery | dict] = [stage, over("inv", dimensions=["customers.name"], metric="sum(inv.amt)")]
        with pytest.raises(UnresolvableDimensionRelationshipError):
            await engine.execute(stages)
        resp = await engine.execute([stage, over("inv", dimensions=["inv.billing.name"], metric="sum(inv.amt)")])
        assert by(resp, key="billing.name", value="total") == INVOICE_TOTAL_BY_BILLING

    @pytest.mark.parametrize("roles", [("billing", "shipping"), ("shipping", "billing")])
    async def test_one_source_edge_on_two_key_mappings_is_two_edges(self, engine, roles: tuple[str, str]) -> None:
        stage = q(name="inv", population="invoices", dimensions=[f"invoices.{r}.region_id" for r in roles],
                  metrics=[m("sum(invoices.total)", "amt")])
        stages: list[SlayerQuery | dict] = [stage, over("inv", dimensions=["regions.name"], metric="sum(inv.amt)")]
        with pytest.raises(UnresolvableDimensionRelationshipError):
            await engine.execute(stages)


# --------------------------------------------------------------------------- #
# A root-less consumer infers over the edges its sibling stages inherit.
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("dialect", DIALECTS)
class TestRootLessConsumer:
    async def test_a_raw_row_sibling_has_no_grain(self, dialect: str) -> None:
        raw = q(name="s1", population="orders", dimensions=["orders.customer_id"], **RAW)
        query: list[SlayerQuery | dict] = [raw, q(dimensions=["events.id", "s1.customer_id"], **RAW)]
        async with shop(dialect) as engine:
            with pytest.raises(PopulationInferenceError):
                await engine.execute(query)

    async def test_a_population_spelled_in_another_case_lends_its_edges(self, dialect: str) -> None:
        def stage(population: str) -> Any:
            return q(name="s", population=population, dimensions=[f"{population}.customer_id"])

        consumer = q(dimensions=["s.customer_id", "customers.region"], **RAW)
        async with shop(dialect) as engine:
            upper = await outcome(engine, [stage("ORDERS"), consumer])
            lower = await outcome(engine, [stage("orders"), consumer])
        assert upper == lower

    async def test_an_inherited_edge_repeated_in_an_extension_applies_once(self, dialect: str) -> None:
        stage = q(name="s", population="orders", dimensions=["orders.customer_id", "orders.status"])
        repeated = q(dimensions=["s.customer_id", "customers.region"], **RAW,
                     extensions=[ext("s", relationship_to("customers", [("customer_id", "id")]))])
        async with shop(dialect) as engine:
            found = await outcome(engine, [stage, repeated])
            expected = await outcome(engine, [stage, q(dimensions=["s.customer_id", "customers.region"], **RAW)])
        assert found == expected

    async def test_a_stage_over_a_stage_exposes_its_columns(self, dialect: str) -> None:
        async with shop(dialect) as engine:
            inferred = await outcome(engine, [A, B, q(dimensions=["b.customer_id"], **RAW)])
            named = await outcome(engine, [A, B, q(population="b", dimensions=["b.customer_id"], **RAW)])
        assert inferred == named

    async def test_a_stage_over_a_stage_inherits_its_producers_edges(self, dialect: str) -> None:
        dimensions = ["b.customer_id", "customers.region"]
        async with shop(dialect) as engine:
            inferred = await outcome(engine, [A_BY_STATUS, B_BY_STATUS, q(dimensions=dimensions, **RAW)])
            named = await outcome(engine, [A_BY_STATUS, B_BY_STATUS, q(population="b", dimensions=dimensions, **RAW)])
        assert inferred == named

    async def test_a_one_to_one_inherited_edge_repeated_in_an_extension_ties_as_inherited(self, dialect: str) -> None:
        """Spec scenario: An inherited edge repeated in an extension changes nothing."""
        stage = q(name="s", population="orders", dimensions=["orders.customer_id"])
        dimensions = ["s.customer_id", "customers.region"]
        repeated = q(dimensions=dimensions, **RAW, extensions=[ext("s", relationship_to("customers", [("customer_id", "id")]))])
        async with shop(dialect) as engine:
            found = await outcome(engine, [stage, repeated])
            expected = await outcome(engine, [stage, q(dimensions=dimensions, **RAW)])
            assert await tie(engine, [stage, repeated]) == ["customers", "s"]
        assert found == expected

    async def test_a_stage_over_a_stage_grouped_by_the_key_ties_with_its_target(self, dialect: str) -> None:
        dimensions = ["b.customer_id", "customers.region"]
        async with shop(dialect) as engine:
            assert await tie(engine, [A, B, q(dimensions=dimensions, **RAW)]) == ["b", "customers"]
            named = await outcome(engine, [A, B, q(population="b", dimensions=dimensions, **RAW)])
        assert named[0] == "ok"
        assert named[1]

    async def test_a_stored_query_backed_dataset_ties_over_its_inherited_edge(self, dialect: str) -> None:
        """Spec scenario: A stored query-backed model's inherited edges are read by inference."""
        stored = SlayerDataset(name="pc", data_source=DS, source_queries=[
            q(population="orders", dimensions=["orders.customer_id"], metrics=[m("sum(orders.amount)", "revenue")])])
        dimensions = ["pc.customer_id", "customers.region"]
        async with shop(dialect) as engine:
            await engine.save_dataset(stored)
            assert await tie(engine, q(dimensions=dimensions, **RAW)) == ["customers", "pc"]
            named = await outcome(engine, q(population="pc", dimensions=dimensions, **RAW))
        assert named[0] == "ok"
        assert named[1]


# --------------------------------------------------------------------------- #
# Conditioned edges (spec: models/relationship-conditions › A stage inherits a conditioned edge only with every field
# it reads)
# --------------------------------------------------------------------------- #
_STAGE_REVENUE = {"metric": "sum(orders.amount)", "alias": "revenue"}
_FINAL_REVENUE = {"metric": "sum(s.revenue)", "alias": "revenue"}
_COUNT_S = {"metric": "count(s.*)", "alias": "n"}


def _over_orders(*dimensions: str) -> SlayerQuery:
    return q(name="s", population="orders", dimensions=["orders.id", *dimensions], metrics=[_STAGE_REVENUE])


@pytest.mark.parametrize("cond_backend", cf.BACKENDS)
class TestConditionedEdges:
    async def test_the_instant_passes_through(self, cond_backend: str) -> None:
        stages: list[SlayerQuery | dict] = [_over_orders("orders.customer_id", "orders.order_date"),
                  q(population="s", dimensions=["s.tier_at_sale.tier"], metrics=[_FINAL_REVENUE])]
        async with cf.engine(cond_backend) as eng:
            resp = await eng.execute(stages)
        assert by(resp, key="s.tier_at_sale.tier", value="revenue") == cf.TIER_AT_SALE_REVENUE

    async def test_the_instant_dropped_drops_the_edge(self, cond_backend: str) -> None:
        stages: list[SlayerQuery | dict] = [_over_orders("orders.customer_id"),
                  q(population="s", dimensions=["s.tier_at_sale.tier"], metrics=[_FINAL_REVENUE])]
        async with cf.engine(cond_backend) as eng:
            with pytest.raises(UnresolvableDimensionRelationshipError) as refused:
                await eng.execute(stages)
        assert "tier_at_sale" in str(refused.value), str(refused.value)

    async def test_a_renamed_non_key_field_the_condition_reads_is_remapped(self, cond_backend: str) -> None:
        stages: list[SlayerQuery | dict] = [q(name="s", population="emp", dimensions=["emp.empno", {"field": "emp.sal", "alias": "salary"}]),
                  q(population="s", dimensions=["s.grade.grade"], metrics=[_COUNT_S])]
        async with cf.engine(cond_backend) as eng:
            resp = await eng.execute(stages)
        assert by(resp, key="s.grade.grade", value="n") == {1: 1, 3: 1, 4: 1, 5: 1}

    async def test_an_as_of_edge_is_not_inherited(self, cond_backend: str) -> None:
        stages: list[SlayerQuery | dict] = [q(name="s", population="plan_history", dimensions=[
            "plan_history.customer_id", "plan_history.plan_id", "plan_history.valid_from", "plan_history.valid_to"]),
            q(population="s", dimensions=["s.plan.name"], metrics=[_COUNT_S])]
        async with cf.engine(cond_backend) as eng:
            with pytest.raises(UnresolvableDimensionRelationshipError) as refused:
                await eng.execute(stages)
        assert "plan" in str(refused.value), str(refused.value)

    async def test_edges_differing_only_in_condition_stay_ambiguous(self, cond_backend: str) -> None:
        active, closed = (cf.rel("accounts", pairs=[("account_id", "id")], condition=f"accounts.is_active = {v}")
                          for v in ("true", "false"))
        datasets = cf.all_datasets(orders=cf.orders_dataset(relationships=[active, closed]))
        stages: list[SlayerQuery | dict] = [_over_orders("orders.account_id"),
                                            q(population="s", dimensions=["s.accounts.name"], metrics=[_FINAL_REVENUE])]
        single = q(dimensions=["orders.accounts.name"], metrics=[cf.REVENUE])
        async with cf.engine(cond_backend, datasets) as eng:
            with pytest.raises(AmbiguousRelationshipPathError):
                await eng.execute(single)
            with pytest.raises(AmbiguousRelationshipPathError):
                await eng.execute(stages)

    async def test_a_dialect_only_condition_is_not_inherited(self, cond_backend: str) -> None:
        text = "sal >= grade.losal AND sal <= grade.hisal"
        band = cf.rel("salgrade", name="grade", condition=ExpressionObject(nonportable_dialects=[
            DialectEntry(dialect="DUCKDB", expression=text), DialectEntry(dialect="SQLITE", expression=text)]))
        stages: list[SlayerQuery | dict] = [q(name="s", population="emp", dimensions=["emp.empno", "emp.sal"]),
                  q(population="s", dimensions=["s.grade.grade"], metrics=[_COUNT_S])]
        async with cf.engine(cond_backend, cf.all_datasets(emp=cf.emp_dataset(relationships=[band]))) as eng:
            with pytest.raises(UnresolvableDimensionRelationshipError) as refused:
                await eng.execute(stages)
        assert "grade" in str(refused.value), str(refused.value)
