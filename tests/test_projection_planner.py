"""ProjectionPlanner tests.

The ProjectionPlanner allocates slots for declared metrics + creates
hidden slots for refs that appear ONLY in order/filter (the "hidden
slot" semantics from the issue spec). Outputs a ``ProjectionPlan``
carrying the ValueRegistry, the public-projection ordering, the order
entries, and the bound filters by phase.
"""

from __future__ import annotations

from slayer.core.keys import (
    AggregateKey,
    ArithmeticKey,
    FieldKey,
    LiteralKey,
    Phase,
)
from decimal import Decimal
from slayer.engine.compile.projection import ProjectionPlanner, ReadPosition
from tests._slot_typing_fixtures import SHOP_TYPING
from slayer.ir.bound import DeclaredMetric, OrderSpec
from slayer.ir.bound import BoundExpr, BoundFilter


def _amount_sum() -> AggregateKey:
    return AggregateKey(
        source=FieldKey(path=(), leaf="amount"), agg="sum",
    )


def _status() -> FieldKey:
    return FieldKey(path=(), leaf="status")


class TestDeclaredMeasures:
    def test_declared_measure_becomes_public_slot(self):
        planner = ProjectionPlanner()
        plan = planner.plan(
            typing=SHOP_TYPING,
            metrics=[
                DeclaredMetric(
                    bound=BoundExpr(value_key=_amount_sum()),
                    declared_name="amount_sum",
                    public_name="amount_sum",
                ),
            ],
            filters=[],
            filter_positions=[],
            order=[],
        )
        public_slots = [
            plan.registry.get(sid) for sid in plan.public_projection
        ]
        assert len(public_slots) == 1
        slot = public_slots[0]
        assert not slot.hidden
        assert "amount_sum" in slot.public_aliases

    def test_two_measures_with_same_key_share_slot(self):
        planner = ProjectionPlanner()
        plan = planner.plan(
            typing=SHOP_TYPING,
            metrics=[
                DeclaredMetric(
                    bound=BoundExpr(value_key=_amount_sum()),
                    declared_name="rev1",
                    public_name="rev1",
                ),
                DeclaredMetric(
                    bound=BoundExpr(value_key=_amount_sum()),
                    declared_name="rev2",
                    public_name="rev2",
                ),
            ],
            filters=[],
            filter_positions=[],
            order=[],
        )
        # Both public_projection entries point at the same slot.
        assert plan.public_projection[0] == plan.public_projection[1]
        slot = plan.registry.get(plan.public_projection[0])
        assert set(slot.public_aliases) == {"rev1", "rev2"}


class TestHiddenSlots:
    def test_filter_only_ref_becomes_hidden(self):
        # ORDER BY amount:sum DESC LIMIT 10 with no declared metric for
        # amount:sum. The slot is materialised hidden.
        planner = ProjectionPlanner()
        plan = planner.plan(
            typing=SHOP_TYPING,
            metrics=[
                DeclaredMetric(
                    bound=BoundExpr(value_key=_status()),
                    declared_name="status",
                    public_name="status",
                ),
            ],
            filters=[
                BoundFilter(
                    value_key=ArithmeticKey(
                        op=">",
                        operands=(_amount_sum(), LiteralKey(value=Decimal(100))),
                    ),
                    phase=Phase.AGGREGATE,
                    referenced_keys=(_amount_sum(),),
                ),
            ],
            order=[],
            filter_positions=[ReadPosition.AFTER_AGGREGATION],
        )
        # amount:sum is allocated as a hidden slot — not in public projection.
        agg_slot_id = plan.registry.find_by_key(_amount_sum())
        assert agg_slot_id is not None
        assert agg_slot_id not in plan.public_projection
        slot = plan.registry.get(agg_slot_id)
        assert slot.hidden

    def test_order_only_ref_becomes_hidden(self):
        planner = ProjectionPlanner()
        plan = planner.plan(
            typing=SHOP_TYPING,
            metrics=[
                DeclaredMetric(
                    bound=BoundExpr(value_key=_status()),
                    declared_name="status",
                    public_name="status",
                ),
            ],
            filters=[],
            filter_positions=[],
            order=[
                OrderSpec(
                    bound=BoundExpr(value_key=_amount_sum()),
                    direction="desc",
                ),
            ],
        )
        agg_slot_id = plan.registry.find_by_key(_amount_sum())
        assert agg_slot_id is not None
        slot = plan.registry.get(agg_slot_id)
        assert slot.hidden

    def test_declared_then_used_in_filter_stays_public(self):
        planner = ProjectionPlanner()
        plan = planner.plan(
            typing=SHOP_TYPING,
            metrics=[
                DeclaredMetric(
                    bound=BoundExpr(value_key=_amount_sum()),
                    declared_name="rev",
                    public_name="rev",
                ),
            ],
            filters=[
                BoundFilter(
                    value_key=ArithmeticKey(
                        op=">",
                        operands=(_amount_sum(), LiteralKey(value=Decimal(100))),
                    ),
                    phase=Phase.AGGREGATE,
                    referenced_keys=(_amount_sum(),),
                ),
            ],
            order=[],
            filter_positions=[ReadPosition.AFTER_AGGREGATION],
        )
        agg_slot_id = plan.registry.find_by_key(_amount_sum())
        assert agg_slot_id in plan.public_projection
        slot = plan.registry.get(agg_slot_id)
        assert not slot.hidden


class TestPlanFilters:
    def test_filters_attached_to_plan(self):
        planner = ProjectionPlanner()
        f = BoundFilter(
            value_key=ArithmeticKey(
                op="==", operands=(_status(), LiteralKey(value="paid")),
            ),
            phase=Phase.ROW,
            referenced_keys=(_status(),),
        )
        plan = planner.plan(
            typing=SHOP_TYPING,
            metrics=[
                DeclaredMetric(
                    bound=BoundExpr(value_key=_status()),
                    declared_name="status",
                    public_name="status",
                ),
            ],
            filters=[f],
            order=[],
            filter_positions=[ReadPosition.PER_ROW],
        )
        assert len(plan.filters) == 1

    def test_filter_only_interns_slot_worthy_keys(self):
        # `sum(amount) > 100`: only `sum(amount)` is slot-worthy. The
        # ArithmeticKey root and the literal 100 must NOT create slots.
        planner = ProjectionPlanner()
        agg = _amount_sum()
        f = BoundFilter(
            value_key=ArithmeticKey(
                op=">", operands=(agg, LiteralKey(value=Decimal(100))),
            ),
            phase=Phase.AGGREGATE,
            referenced_keys=(agg, LiteralKey(value=Decimal(100))),
        )
        plan = planner.plan(
            typing=SHOP_TYPING,
            metrics=[
                DeclaredMetric(
                    bound=BoundExpr(value_key=_status()),
                    declared_name="status",
                    public_name="status",
                ),
            ],
            filters=[f],
            order=[],
            filter_positions=[ReadPosition.AFTER_AGGREGATION],
        )
        # Slots: status (public) + amount:sum (hidden). No more.
        assert len(plan.registry.slots) == 2
        assert plan.registry.find_by_key(agg) is not None
        assert plan.registry.find_by_key(_status()) is not None

    def test_order_arithmetic_slots_root_and_aggregate(self):
        """``ORDER BY amount:sum + 1`` with no declared ``sum(amount)``.

        The second half of this contract is INVERTED. The planner still
        interns the inner aggregate as a hidden slot, and still never slots the
        literal — but the ArithmeticKey ROOT is now slotted too.

        Before: the root had no slot, so ``plan_query``'s ``find_by_key``
        lookup returned ``None`` and the ORDER BY entry was SILENTLY DROPPED —
        the query ran unsorted with no error. The root now gets a hidden slot
        the generator materialises and the outer wrap orders on.

        Only ORDER does this. A FILTER's top-level composite is still walked to
        its operands only (pinned by the filter tests above), because the
        generator renders filter predicates inline into WHERE / HAVING.
        """
        planner = ProjectionPlanner()
        agg = _amount_sum()
        order_expr = ArithmeticKey(
            op="+", operands=(agg, LiteralKey(value=Decimal(1))),
        )
        plan = planner.plan(
            typing=SHOP_TYPING,
            metrics=[
                DeclaredMetric(
                    bound=BoundExpr(value_key=_status()),
                    declared_name="status",
                    public_name="status",
                ),
            ],
            filters=[],
            filter_positions=[],
            order=[
                OrderSpec(bound=BoundExpr(value_key=order_expr),
                          direction="desc"),
            ],
        )
        # Slots: status (public) + amount:sum (hidden) + the root (hidden).
        assert plan.registry.find_by_key(agg) is not None
        root_sid = plan.registry.find_by_key(order_expr)
        assert root_sid is not None, "the composite order root is slotted"
        assert plan.registry.get(root_sid).hidden is True
        # LiteralKey still NOT slotted.
        assert plan.registry.find_by_key(LiteralKey(value=Decimal(1))) is None


class TestDev1501CanonicalNameWithAggArgs:
    """Hidden parametric AggregateKey slots must get distinct
    ``declared_name`` values so the SQL generator can materialise them as
    base-CTE columns without alias collision. Mirrors the cross-dataset
    parametric P10 exception (``canonical_agg_name`` from
    ``slayer.core.refs``).
    """

    def test_two_last_with_different_time_args_distinct_names(self):
        """Two hidden ``last(revenue, created_at)`` and
        ``last(revenue, updated_at)`` slots produce distinct ``declared_name``
        values — today both collide to ``revenue_last``.
        """
        k_cr = AggregateKey(
            source=FieldKey(path=(), leaf="revenue"),
            agg="last",
            args=(FieldKey(path=(), leaf="created_at"),),
        )
        k_up = AggregateKey(
            source=FieldKey(path=(), leaf="revenue"),
            agg="last",
            args=(FieldKey(path=(), leaf="updated_at"),),
        )
        planner = ProjectionPlanner()
        plan = planner.plan(
            typing=SHOP_TYPING,
            metrics=[
                DeclaredMetric(
                    bound=BoundExpr(value_key=_status()),
                    declared_name="status",
                    public_name="status",
                ),
            ],
            filters=[],
            filter_positions=[],
            order=[
                OrderSpec(bound=BoundExpr(value_key=k_cr), direction="desc"),
                OrderSpec(bound=BoundExpr(value_key=k_up), direction="asc"),
            ],
        )
        sid_cr = plan.registry.find_by_key(k_cr)
        sid_up = plan.registry.find_by_key(k_up)
        assert sid_cr is not None
        assert sid_up is not None
        slot_cr = plan.registry.get(sid_cr)
        slot_up = plan.registry.get(sid_up)
        assert slot_cr.declared_name != slot_up.declared_name, (
            f"Hidden parametric last() slots collided on declared_name: "
            f"both {slot_cr.declared_name!r}"
        )
        # Exact canonical form — mirrors the cross-dataset parametric naming
        # convention (``revenue_percentile_p_0_5``).
        assert slot_cr.declared_name == "revenue_last_created_at", (
            f"Unexpected canonical name: {slot_cr.declared_name!r}"
        )
        assert slot_up.declared_name == "revenue_last_updated_at", (
            f"Unexpected canonical name: {slot_up.declared_name!r}"
        )

    def test_two_percentiles_with_different_kwargs_distinct_names(self):
        """``percentile(revenue, p=0.5)`` vs ``percentile(revenue, p=0.95)``
        as hidden order/filter slots must produce distinct ``declared_name``
        values mirroring the cross-dataset parametric exception.
        """
        k_p50 = AggregateKey(
            source=FieldKey(path=(), leaf="revenue"),
            agg="percentile",
            kwargs=(("p", Decimal("0.5")),),
        )
        k_p95 = AggregateKey(
            source=FieldKey(path=(), leaf="revenue"),
            agg="percentile",
            kwargs=(("p", Decimal("0.95")),),
        )
        planner = ProjectionPlanner()
        plan = planner.plan(
            typing=SHOP_TYPING,
            metrics=[
                DeclaredMetric(
                    bound=BoundExpr(value_key=_status()),
                    declared_name="status",
                    public_name="status",
                ),
            ],
            filters=[],
            filter_positions=[],
            order=[
                OrderSpec(bound=BoundExpr(value_key=k_p50), direction="desc"),
                OrderSpec(bound=BoundExpr(value_key=k_p95), direction="desc"),
            ],
        )
        sid_p50 = plan.registry.find_by_key(k_p50)
        sid_p95 = plan.registry.find_by_key(k_p95)
        assert sid_p50 is not None
        assert sid_p95 is not None
        slot_p50 = plan.registry.get(sid_p50)
        slot_p95 = plan.registry.get(sid_p95)
        assert slot_p50.declared_name != slot_p95.declared_name, (
            f"Hidden parametric percentile slots collided on declared_name: "
            f"both {slot_p50.declared_name!r}"
        )
        assert slot_p50.declared_name == "revenue_percentile_p_0_5", (
            f"Unexpected canonical name: {slot_p50.declared_name!r}"
        )
        assert slot_p95.declared_name == "revenue_percentile_p_0_95", (
            f"Unexpected canonical name: {slot_p95.declared_name!r}"
        )

    def test_plain_sum_unchanged(self):
        """Non-parametric aggregates keep the canonical
        ``<leaf>_<agg>`` form (no spurious suffix). Regression guard for
        the canonical-name change.
        """
        agg = _amount_sum()  # AggregateKey(amount, sum, args=(), kwargs=())
        planner = ProjectionPlanner()
        plan = planner.plan(
            typing=SHOP_TYPING,
            metrics=[
                DeclaredMetric(
                    bound=BoundExpr(value_key=_status()),
                    declared_name="status",
                    public_name="status",
                ),
            ],
            filters=[],
            filter_positions=[],
            order=[
                OrderSpec(bound=BoundExpr(value_key=agg), direction="desc"),
            ],
        )
        sid = plan.registry.find_by_key(agg)
        assert sid is not None
        slot = plan.registry.get(sid)
        assert slot.declared_name == "amount_sum", (
            f"Plain agg canonical name changed unexpectedly: "
            f"{slot.declared_name!r}"
        )
