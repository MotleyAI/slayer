"""bind_time_dimension + planner integration tests.

Wires ``TimeDimension`` entries through to typed ``TimeTruncKey`` slots
in the new pipeline. ``TimeTruncKey`` already exists
(``slayer/core/keys.py``); this stage adds the binder hook, the planner
slot-iteration / canonical-naming branches, and the stage_planner pass
that turns ``query.time_dimensions`` into ``DeclaredMeasure`` rows that
``ProjectionPlanner`` materialises.

Public-alias contract (matches legacy ``EnrichedTimeDimension.alias =
f"{dataset}.{td.dimension.full_name}"``): the granularity affects only the
SQL ``DATE_TRUNC``, not the alias. Local TD on field ``created_at``
emits ``created_at``; joined TD ``customers.signed_up_at`` flattens to
``customers__signed_up_at`` in the stage schema so downstream stages can
bind it as a flat name.

These tests fail until 7b.3b lands:

* ``bind_time_dimension`` does not exist in ``slayer.engine.binding``.
* ``_iter_slot_deps`` does not yield from ``TimeTruncKey``.
* ``_canonical_name`` does not handle ``TimeTruncKey``.
* ``stage_planner.plan_query`` ignores ``query.time_dimensions``.
"""

from __future__ import annotations

import pytest

from slayer.core.enums import DataType, TimeGranularity
from slayer.core.errors import TimeDimensionFieldError, UnknownReferenceError
from slayer.core.keys import AggregateKey, FieldKey, Phase, TimeTruncKey
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery, TimeDimension
from slayer.core.scope import DatasetScope
from slayer.engine.binding import bind_time_dimension
from slayer.engine.elaborate_env import check_time_dimension_field
from slayer.engine.compile.projection import (
    ProjectionPlanner,
    ReadPosition,
    ValueRegistry,
    _canonical_name,
    _iter_slot_deps,
)
from tests._slot_typing_fixtures import SHOP_TYPING
from slayer.ir.bound import DeclaredMetric
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.engine.plan import plan_query
from slayer.core.keys import FieldSqlKey
from slayer.ir.planned import slots_in_phase


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


def _orders_dataset() -> SlayerDataset:
    return SlayerDataset(
        name="orders",
        data_source="prod",
        source="orders",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="customer_id", datatype=DataType.INTEGER),
            DatasetField(name="amount", datatype=DataType.FLOAT),
            DatasetField(name="created_at", datatype=DataType.DATETIME),
            DatasetField(name="reviewed_at", datatype=DataType.DATE),
            DatasetField(name="status", datatype=DataType.STRING),  # non-temporal
        ], primary_key=['id'],
    )


def _customers_dataset() -> SlayerDataset:
    return SlayerDataset(
        name="customers",
        data_source="prod",
        source="customers",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="signed_up_at", datatype=DataType.DATETIME),
            DatasetField(name="name", datatype=DataType.STRING),
        ], primary_key=['id'],
    )


def _orders_with_customers_relationship() -> SlayerDataset:
    return SlayerDataset(
        name="orders",
        data_source="prod",
        source="orders",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="customer_id", datatype=DataType.INTEGER),
            DatasetField(name="amount", datatype=DataType.FLOAT),
            DatasetField(name="created_at", datatype=DataType.DATETIME),
        ], primary_key=['id'],
        relationships=[
            DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"]),
        ],
    )


def _customers_with_regions_relationship() -> SlayerDataset:
    return SlayerDataset(
        name="customers",
        data_source="prod",
        source="customers",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="region_id", datatype=DataType.INTEGER),
            DatasetField(name="signed_up_at", datatype=DataType.DATETIME),
            DatasetField(name="name", datatype=DataType.STRING),
        ], primary_key=['id'],
        relationships=[
            DatasetRelationship(to="regions", from_columns=["region_id"], to_columns=["id"]),
        ],
    )


def _regions_dataset() -> SlayerDataset:
    return SlayerDataset(
        name="regions",
        data_source="prod",
        source="regions",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="name", datatype=DataType.STRING),
            DatasetField(name="opened_at", datatype=DataType.DATETIME),
        ], primary_key=['id'],
    )


def _orders_with_derived_temporal() -> SlayerDataset:
    """Host dataset with a derived (DatasetField.sql) temporal field.

    Used to pin the 7b.3b rejection contract: derived TD fields route
    through ``FieldSqlKey`` and ``TimeTruncKey.source`` is typed as
    ``FieldKey``, so the binder must raise rather than silently produce
    an ill-typed key. A later issue can widen TimeTruncKey if/when this
    case is needed.
    """
    return SlayerDataset(
        name="orders",
        data_source="prod",
        source="orders",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="created_at", datatype=DataType.DATETIME),
            DatasetField(
                name="created_day",
                expression="date_trunc('day', created_at)",
                datatype=DataType.DATETIME,
            ),
        ], primary_key=['id'],
    )


def _bundle_local() -> ResolvedSourceBundle:
    return ResolvedSourceBundle(
        dialect="postgres",
        population=_orders_dataset(),
        referenced_datasets=[],
    )


def _bundle_joined() -> ResolvedSourceBundle:
    return ResolvedSourceBundle(
        dialect="postgres",
        population=_orders_with_customers_relationship(),
        referenced_datasets=[_customers_dataset()],
    )


def _bundle_multi_hop() -> ResolvedSourceBundle:
    return ResolvedSourceBundle(
        dialect="postgres",
        population=_orders_with_customers_relationship(),
        referenced_datasets=[_customers_with_regions_relationship(), _regions_dataset()],
    )


def _bundle_derived() -> ResolvedSourceBundle:
    return ResolvedSourceBundle(
        dialect="postgres",
        population=_orders_with_derived_temporal(),
        referenced_datasets=[],
    )


# ---------------------------------------------------------------------------
# bind_time_dimension
# ---------------------------------------------------------------------------


class TestBindTimeDimension:
    def test_local_td_yields_timetrunckey(self) -> None:
        model = _orders_dataset()
        td = TimeDimension(
            field="orders.created_at",
            granularity=TimeGranularity.MONTH,
        )
        bound = bind_time_dimension(
            td, scope=DatasetScope(population=model), bundle=_bundle_local(),
        )
        assert isinstance(bound.bound.value_key, TimeTruncKey)
        assert bound.bound.value_key.source == FieldKey(path=(), leaf="created_at")
        assert bound.bound.value_key.granularity == "month"
        assert bound.bound.phase == Phase.ROW

    def test_joined_td_path_is_populated(self) -> None:
        host = _orders_with_customers_relationship()
        td = TimeDimension(
            field="customers.signed_up_at",
            granularity=TimeGranularity.DAY,
        )
        bound = bind_time_dimension(
            td, scope=DatasetScope(population=host), bundle=_bundle_joined(),
        )
        assert isinstance(bound.bound.value_key, TimeTruncKey)
        assert bound.bound.value_key.source == FieldKey(
            path=("customers",), leaf="signed_up_at",
        )
        assert bound.bound.value_key.granularity == "day"

    def test_non_temporal_column_rejected(self) -> None:
        # The temporal-field rule moved from the binder to the checker (P9).
        with pytest.raises(TimeDimensionFieldError, match="temporal"):
            check_time_dimension_field(
                name="status", field_type=DataType.STRING,
                requested_granularity=TimeGranularity.MONTH,
            )

    def test_unknown_column_raises_unknown_reference(self) -> None:
        model = _orders_dataset()
        td = TimeDimension(
            field="not_a_field",
            granularity=TimeGranularity.MONTH,
        )
        scope = DatasetScope(population=model)
        bundle = _bundle_local()
        with pytest.raises(UnknownReferenceError):
            bind_time_dimension(td, scope=scope, bundle=bundle)

    # test_stage_schema_scope_rejected retired: downstream-stage
    # time dimensions now bind — covered by tests/test_dev1471_stage_time_dimensions.py.

    def test_model_scope_without_source_model_rejected(self) -> None:
        td = TimeDimension(
            field="orders.created_at",
            granularity=TimeGranularity.MONTH,
        )
        scope = DatasetScope(population=None)
        bundle = _bundle_local()
        with pytest.raises(UnknownReferenceError):
            bind_time_dimension(td, scope=scope, bundle=bundle)

    def test_date_column_accepted(self) -> None:
        # DATE is in the same temporal bucket as TIMESTAMP — should bind.
        model = _orders_dataset()
        td = TimeDimension(
            field="reviewed_at",
            granularity=TimeGranularity.WEEK,
        )
        bound = bind_time_dimension(
            td,
            scope=DatasetScope(population=model),
            bundle=_bundle_local(),
        )
        assert isinstance(bound.bound.value_key, TimeTruncKey)
        col_key = bound.bound.value_key.source
        assert isinstance(col_key, FieldKey)
        assert col_key.leaf == "reviewed_at"
        assert bound.bound.value_key.granularity == "week"

    def test_multi_hop_joined_td(self) -> None:
        # orders → customers → regions. TD on regions.opened_at via the
        # multi-hop path. The bound key carries the full path.
        host = _orders_with_customers_relationship()
        td = TimeDimension(
            field="customers.regions.opened_at",
            granularity=TimeGranularity.MONTH,
        )
        bound = bind_time_dimension(
            td,
            scope=DatasetScope(population=host),
            bundle=_bundle_multi_hop(),
        )
        assert isinstance(bound.bound.value_key, TimeTruncKey)
        assert bound.bound.value_key.source == FieldKey(
            path=("customers", "regions"), leaf="opened_at",
        )
        assert bound.bound.value_key.granularity == "month"

    def test_derived_column_sql_td_binds(self) -> None:
        # A derived (DatasetField.sql) temporal field now
        # binds to ``TimeTruncKey(source=FieldSqlKey(...))`` — full support,
        # no NotImplementedError. The grain still rides on the TimeTruncKey.

        host = _orders_with_derived_temporal()
        td = TimeDimension(
            field="created_day",
            granularity=TimeGranularity.DAY,
        )
        bound = bind_time_dimension(
            td,
            scope=DatasetScope(population=host),
            bundle=_bundle_derived(),
        )
        assert isinstance(bound.bound.value_key, TimeTruncKey)
        assert bound.bound.value_key.source == FieldSqlKey(
            path=(), dataset="orders", field_name="created_day",
        )
        assert bound.bound.value_key.granularity == "day"
        assert bound.bound.phase == Phase.ROW


# ---------------------------------------------------------------------------
# _iter_slot_deps + _canonical_name for TimeTruncKey
# ---------------------------------------------------------------------------


class TestPlanningPrimitivesForTimeTruncKey:
    def test_iter_slot_deps_yields_timetrunckey(self) -> None:
        key = TimeTruncKey(
            source=FieldKey(path=(), leaf="created_at"),
            granularity=TimeGranularity.MONTH,
        )
        deps = list(_iter_slot_deps(key))
        # TimeTruncKey is its own materialised slot — the generator will
        # render the DATE_TRUNC at the SELECT level.
        assert key in deps

    def test_iter_slot_deps_does_not_force_inner_column_slot(self) -> None:
        # The TimeTruncKey itself is the materialised slot. The inner
        # FieldKey does not need to be a separate slot just because a
        # TD references it — the generator picks the field expression
        # out of the TimeTruncKey at render time. (This matches legacy:
        # adding a time dimension does not auto-add the raw field as a
        # separate output column.)
        col = FieldKey(path=(), leaf="created_at")
        key = TimeTruncKey(source=col, granularity=TimeGranularity.MONTH)
        deps = list(_iter_slot_deps(key))
        assert deps == [key]

    def test_canonical_name_local_no_grain_suffix(self) -> None:
        # Legacy result-key contract: alias is the field name only —
        # the granularity goes into the SQL DATE_TRUNC, not the alias.
        key = TimeTruncKey(
            source=FieldKey(path=(), leaf="created_at"),
            granularity=TimeGranularity.MONTH,
        )
        assert _canonical_name(key) == "created_at"

    def test_canonical_name_joined_uses_dunder_path(self) -> None:
        key = TimeTruncKey(
            source=FieldKey(path=("customers",), leaf="signed_up_at"),
            granularity=TimeGranularity.DAY,
        )
        assert _canonical_name(key) == "customers__signed_up_at"

    def test_canonical_name_multi_hop_path(self) -> None:
        key = TimeTruncKey(
            source=FieldKey(path=("customers", "regions"), leaf="opened_at"),
            granularity=TimeGranularity.MONTH,
        )
        assert _canonical_name(key) == "customers__regions__opened_at"


# ---------------------------------------------------------------------------
# ValueRegistry interning for TimeTruncKey
# ---------------------------------------------------------------------------


class TestValueRegistryTimeTrunc:
    def test_same_column_same_grain_interns_once(self) -> None:
        reg = ValueRegistry(typing=SHOP_TYPING)
        k1 = TimeTruncKey(
            source=FieldKey(path=(), leaf="created_at"),
            granularity=TimeGranularity.MONTH,
        )
        k2 = TimeTruncKey(
            source=FieldKey(path=(), leaf="created_at"),
            granularity=TimeGranularity.MONTH,
        )
        sid1 = reg.intern(key=k1, declared_name="created_at", position=ReadPosition.PER_ROW)
        sid2 = reg.intern(key=k2, declared_name="created_at", position=ReadPosition.PER_ROW)
        assert sid1 == sid2

    def test_different_grain_distinct_slots(self) -> None:
        # TimeTruncKey identity is (field, granularity); different
        # grains on the same field intern to distinct slots even though
        # they share an underlying field.
        reg = ValueRegistry(typing=SHOP_TYPING)
        k_month = TimeTruncKey(
            source=FieldKey(path=(), leaf="created_at"),
            granularity=TimeGranularity.MONTH,
        )
        k_day = TimeTruncKey(
            source=FieldKey(path=(), leaf="created_at"),
            granularity=TimeGranularity.DAY,
        )
        sid_m = reg.intern(
            key=k_month, declared_name="created_at_month", position=ReadPosition.PER_ROW,
        )
        sid_d = reg.intern(
            key=k_day, declared_name="created_at_day", position=ReadPosition.PER_ROW,
        )
        assert sid_m != sid_d

    def test_different_column_distinct_slots(self) -> None:
        reg = ValueRegistry(typing=SHOP_TYPING)
        k_a = TimeTruncKey(
            source=FieldKey(path=(), leaf="created_at"),
            granularity=TimeGranularity.MONTH,
        )
        k_b = TimeTruncKey(
            source=FieldKey(path=(), leaf="reviewed_at"),
            granularity=TimeGranularity.MONTH,
        )
        sid_a = reg.intern(key=k_a, declared_name="created_at", position=ReadPosition.PER_ROW)
        sid_b = reg.intern(key=k_b, declared_name="reviewed_at", position=ReadPosition.PER_ROW)
        assert sid_a != sid_b


# ---------------------------------------------------------------------------
# ProjectionPlanner — TDs are public
# ---------------------------------------------------------------------------


class TestProjectionPlannerTimeDimensions:
    def test_td_declared_measure_is_public_not_hidden(self) -> None:
        model = _orders_dataset()
        td = TimeDimension(
            field="orders.created_at",
            granularity=TimeGranularity.MONTH,
        )
        bound = bind_time_dimension(
            td,
            scope=DatasetScope(population=model),
            bundle=_bundle_local(),
        )
        dm = DeclaredMetric(
            bound=bound.bound,
            declared_name="created_at",
            public_name="created_at",
            label=None,
        )
        plan = ProjectionPlanner().plan(
            typing=SHOP_TYPING,
            metrics=[dm],
            filters=[],
            filter_positions=[],
            order=[],
        )
        assert len(plan.public_projection) == 1
        sid = plan.public_projection[0]
        slot = plan.registry.get(sid)
        assert slot.hidden is False
        assert slot.public_name == "created_at"
        assert isinstance(slot.key, TimeTruncKey)
        assert slot.phase == Phase.ROW


# ---------------------------------------------------------------------------
# stage_planner.plan_query — TimeDimensions in projection + StageSchema
# ---------------------------------------------------------------------------


class TestStagePlannerTimeDimensions:
    def test_local_td_appears_in_projection(self) -> None:
        query = SlayerQuery(
            population="orders",
            time_dimensions=[
                TimeDimension(
                    field="orders.created_at",
                    granularity=TimeGranularity.MONTH,
                ),
            ],
        )
        planned = plan_query(query=query, bundle=_bundle_local())
        assert len(planned.projection) == 1
        all_slots = planned.slots
        td_slot = next(
            s for s in all_slots if isinstance(s.key, TimeTruncKey)
        )
        assert td_slot.phase == Phase.ROW
        assert td_slot.public_name == "orders.created_at"

    def test_label_propagates_to_stage_column(self) -> None:
        query = SlayerQuery(
            population="orders",
            name="s1",
            time_dimensions=[
                TimeDimension(
                    field="orders.created_at",
                    granularity=TimeGranularity.MONTH,
                    label="Order date",
                ),
            ],
        )
        planned = plan_query(query=query, bundle=_bundle_local())
        assert planned.stage_schema is not None
        td_col = next(
            (
                c for c in planned.stage_schema.fields
                if c.name == "created_at"
            ),
            None,
        )
        assert td_col is not None, planned.stage_schema.fields
        assert td_col.label == "Order date"

    def test_joined_td_stage_column_uses_flat_dunder_form(self) -> None:
        query = SlayerQuery(
            population="orders",
            name="s1",
            time_dimensions=[
                TimeDimension(
                    field="customers.signed_up_at",
                    granularity=TimeGranularity.DAY,
                ),
            ],
        )
        planned = plan_query(query=query, bundle=_bundle_joined())
        assert planned.stage_schema is not None
        # Tight invariant: exactly one column, with the flat dunder name.
        names = [c.name for c in planned.stage_schema.fields]
        assert names == ["customers__signed_up_at"], names

    def test_joined_td_label_propagates(self) -> None:
        query = SlayerQuery(
            population="orders",
            name="s1",
            time_dimensions=[
                TimeDimension(
                    field="customers.signed_up_at",
                    granularity=TimeGranularity.DAY,
                    label="Customer signup",
                ),
            ],
        )
        planned = plan_query(query=query, bundle=_bundle_joined())
        assert planned.stage_schema is not None
        col = next(
            c for c in planned.stage_schema.fields
            if c.name == "customers__signed_up_at"
        )
        assert col.label == "Customer signup"

    def test_multi_hop_td_in_stage_schema(self) -> None:
        query = SlayerQuery(
            population="orders",
            name="s1",
            time_dimensions=[
                TimeDimension(
                    field="customers.regions.opened_at",
                    granularity=TimeGranularity.MONTH,
                ),
            ],
        )
        planned = plan_query(query=query, bundle=_bundle_multi_hop())
        assert planned.stage_schema is not None
        assert [c.name for c in planned.stage_schema.fields] == [
            "customers__regions__opened_at",
        ]

    def test_td_slots_are_row_phase(self) -> None:
        # TDs are row-phase: no aggregate- or post-phase slot holds one.
        query = SlayerQuery(
            population="orders",
            time_dimensions=[
                TimeDimension(
                    field="orders.created_at",
                    granularity=TimeGranularity.MONTH,
                ),
            ],
        )
        planned = plan_query(query=query, bundle=_bundle_local())
        assert any(isinstance(s.key, TimeTruncKey) for s in slots_in_phase(planned.slots, phase=Phase.ROW))
        assert not any(
            isinstance(s.key, TimeTruncKey) for s in slots_in_phase(planned.slots, phase=Phase.AGGREGATE)
        )
        assert not any(
            isinstance(s.key, TimeTruncKey)
            for s in slots_in_phase(planned.slots, phase=Phase.POST)
        )

    def test_td_coexists_with_aggregate_measure(self) -> None:
        query = SlayerQuery.model_validate({"population": "orders", "time_dimensions": [
                TimeDimension(
                    field="orders.created_at",
                    granularity=TimeGranularity.MONTH,
                ),
            ], "metrics": [{"metric": "sum(orders.amount)"}]})
        planned = plan_query(query=query, bundle=_bundle_local())
        assert len(planned.projection) == 2
        assert any(isinstance(s.key, TimeTruncKey) for s in slots_in_phase(planned.slots, phase=Phase.ROW))
        assert any(
            isinstance(s.key, AggregateKey) for s in slots_in_phase(planned.slots, phase=Phase.AGGREGATE)
        )

    def test_stage_schema_emits_one_td_column(self) -> None:
        query = SlayerQuery.model_validate({"population": "orders", "name": "s1", "time_dimensions": [
                TimeDimension(
                    field="orders.created_at",
                    granularity=TimeGranularity.MONTH,
                ),
            ], "metrics": [{"metric": "sum(orders.amount)"}]})
        planned = plan_query(query=query, bundle=_bundle_local())
        assert planned.stage_schema is not None
        cols = planned.stage_schema.fields
        assert [c.name for c in cols] == ["created_at", "amount_sum"]
