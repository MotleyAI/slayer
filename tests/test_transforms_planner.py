"""Planner-side transform support.

Three slots:

1. **Per-op binder validation**: ``_bind_transform`` rejects malformed
   transform calls at bind time. ``ntile(x)`` without ``n=`` raises;
   ``n`` must be a positive int. ``time_shift(x)`` without ``periods=``
   raises. Other per-op kwarg whitelists mirror legacy
   ``_ALLOWED_TRANSFORM_KWARGS``.

2. **ProjectionPlanner auxiliary slots**: when a TransformKey carries
   ``partition_keys`` or ``time_key``, those underlying ``ValueKey``s
   must materialise as hidden slots so the generator (slice 7b.10) can
   render the PARTITION BY / ORDER BY against named SELECT projections
   rather than re-walking the dataset graph.

3. **stage_planner populates transform_layers**: each TransformKey slot
   in the registry produces a ``TransformLayer`` entry in the
   ``PlannedQuery`` so the generator slices group window emission by
   op.

Out of scope (deferred to later stages):

* Time-key auto-inference from ``main_time_dimension`` for transforms
  that need one — handled at SQL emission in slice 7b.10 / 7b.11.
* TransformLayer shape extension to carry ``partition_keys`` /
  ``time_key`` / ``args`` / ``kwargs``: the TransformKey on the slot
  already carries this data; redundancy on TransformLayer is unneeded.
* Aggregation-vs-transform overload for ``first`` / ``last``: parser
  registers both names as transforms today; the planner stage emits
  the typed shape and the generator decides aggregation vs
  window-function emission.
"""

from __future__ import annotations

import pytest

from slayer.core.enums import DataType, TimeGranularity
from slayer.core.keys import (
    AggregateKey,
    FieldKey,
    TimeTruncKey,
    TransformKey,
    Phase,
)
from slayer.core.keys import Grain
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.query import QueryMetric, SlayerQuery, TimeDimension
from slayer.core.scope import DatasetScope
from slayer.engine.binding import bind_expr
from slayer.engine.compile.projection import _iter_slot_deps
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.engine.plan import plan_query
from slayer.core.syntax import parse_expr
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
            DatasetField(name="region", datatype=DataType.STRING),
            DatasetField(name="created_at", datatype=DataType.DATETIME),
        ], primary_key=['id'],
    )


def _bundle() -> ResolvedSourceBundle:
    return ResolvedSourceBundle(
        dialect="postgres",
        population=_orders_dataset(),
        referenced_datasets=[],
    )


def _scope() -> DatasetScope:
    return DatasetScope(population=_orders_dataset())


# ---------------------------------------------------------------------------
# Per-op binder validation
# ---------------------------------------------------------------------------


class TestBindTransformValidation:
    def test_ntile_without_n_raises(self) -> None:
        # `ntile(sum(amount))` — missing `n=` kwarg.
        parsed = parse_expr("ntile(sum(amount))")
        scope, bundle = _scope(), _bundle()
        with pytest.raises(ValueError, match="ntile.*n"):
            bind_expr(parsed=parsed, scope=scope, bundle=bundle)

    def test_ntile_with_n_zero_raises(self) -> None:
        parsed = parse_expr("ntile(sum(amount), n=0)")
        scope, bundle = _scope(), _bundle()
        with pytest.raises(ValueError, match="ntile.*positive"):
            bind_expr(parsed=parsed, scope=scope, bundle=bundle)

    def test_ntile_with_n_negative_raises(self) -> None:
        parsed = parse_expr("ntile(sum(amount), n=-3)")
        scope, bundle = _scope(), _bundle()
        with pytest.raises(ValueError, match="ntile.*positive"):
            bind_expr(parsed=parsed, scope=scope, bundle=bundle)

    def test_ntile_with_n_string_raises(self) -> None:
        parsed = parse_expr("ntile(sum(amount), n='four')")
        scope, bundle = _scope(), _bundle()
        with pytest.raises(ValueError, match="ntile.*integer"):
            bind_expr(parsed=parsed, scope=scope, bundle=bundle)

    def test_ntile_with_n_bool_raises(self) -> None:
        # bool is an int subclass in Python — explicit rejection so
        # ``n=True`` doesn't silently become n=1.
        parsed = parse_expr("ntile(sum(amount), n=True)")
        scope, bundle = _scope(), _bundle()
        with pytest.raises(ValueError, match="ntile.*integer"):
            bind_expr(parsed=parsed, scope=scope, bundle=bundle)

    def test_ntile_with_valid_n_binds(self) -> None:
        bound = bind_expr(
            parsed=parse_expr("ntile(sum(amount), n=4)"),
            scope=_scope(), bundle=_bundle(),
        )
        assert isinstance(bound.value_key, TransformKey)
        assert bound.value_key.op == "ntile"
        # n=4 ends up in kwargs.
        kw_dict = dict(bound.value_key.kwargs)
        assert kw_dict["n"] == 4

    def test_time_shift_without_periods_raises(self) -> None:
        parsed = parse_expr("time_shift(sum(amount))")
        scope, bundle = _scope(), _bundle()
        with pytest.raises(ValueError, match="time_shift.*periods"):
            bind_expr(parsed=parsed, scope=scope, bundle=bundle)

    def test_time_shift_with_periods_binds(self) -> None:
        bound = bind_expr(
            parsed=parse_expr("time_shift(sum(orders.amount), periods=-1)"),
            scope=_scope(), bundle=_bundle(),
        )
        assert isinstance(bound.value_key, TransformKey)
        assert bound.value_key.op == "time_shift"
        kw_dict = dict(bound.value_key.kwargs)
        assert kw_dict["periods"] == -1

    def test_lag_without_periods_defaults_to_one(self) -> None:
        # lag(x) — binder normalizes a missing periods= to periods=1
        # so the typed TransformKey carries the resolved kwarg list
        # downstream. Without binder normalization the generator would
        # need its own default logic; pinning here keeps one source of
        # truth.
        bound = bind_expr(
            parsed=parse_expr("lag(sum(amount))"),
            scope=_scope(), bundle=_bundle(),
        )
        assert isinstance(bound.value_key, TransformKey)
        assert bound.value_key.op == "lag"
        kw_dict = dict(bound.value_key.kwargs)
        assert kw_dict["periods"] == 1

    def test_lead_with_explicit_periods(self) -> None:
        bound = bind_expr(
            parsed=parse_expr("lead(sum(amount), periods=2)"),
            scope=_scope(), bundle=_bundle(),
        )
        assert isinstance(bound.value_key, TransformKey)
        kw_dict = dict(bound.value_key.kwargs)
        assert kw_dict["periods"] == 2

    @pytest.mark.parametrize(("formula", "twin"), [
        ("rank(sum(amount), foo='bar', direction='desc')", "rank(sum(amount), (foo='bar'), direction='desc')"),
        ("percent_rank(sum(amount), foo='bar')", "percent_rank(sum(amount), (foo='bar'))"),
        ("dense_rank(sum(amount), foo='bar', direction='desc')", "dense_rank(sum(amount), (foo='bar'), direction='desc')"),
        ("consecutive_periods(sum(amount), foo='bar')", "consecutive_periods(sum(amount), (foo='bar'))"),
    ])
    def test_non_parameter_name_is_a_positional_comparison(self, formula: str, twin: str) -> None:
        # Not a declared parameter of the callee → a comparison, failing like its parenthesised twin.
        twin_parsed, twin_scope, twin_bundle = parse_expr(twin), _scope(), _bundle()
        with pytest.raises(ValueError) as twin_info:
            bind_expr(parsed=twin_parsed, scope=twin_scope, bundle=twin_bundle)
        parsed, scope, bundle = parse_expr(formula), _scope(), _bundle()
        with pytest.raises(ValueError) as info:
            bind_expr(parsed=parsed, scope=scope, bundle=bundle)
        assert type(info.value) is type(twin_info.value), str(info.value)
        assert "keyword argument 'foo'" not in str(info.value)
        assert "==" not in str(info.value)

    # -- Backfills from the deleted test_formula.py ---------------------------
    # ``TestFormulaParser`` asserted these rejections against the legacy
    # free-function parser (which validated transform args at parse time).
    # The typed pipeline validates them at bind time, so the equivalent
    # guarantees are pinned here.

    def test_rank_rejects_extra_positional_arg(self) -> None:
        # rank-family transforms are keyword-only after the value; an extra
        # positional must fail fast rather than being silently dropped.
        parsed = parse_expr("rank(sum(amount), 2, direction='desc')")
        scope, bundle = _scope(), _bundle()
        with pytest.raises(ValueError, match="exactly one positional"):
            bind_expr(parsed=parsed, scope=scope, bundle=bundle)

    def test_ntile_rejects_positional_n(self) -> None:
        # ``ntile(x, 4)`` is rejected — n must be passed by keyword (n=4).
        parsed = parse_expr("ntile(sum(amount), 4)")
        scope, bundle = _scope(), _bundle()
        with pytest.raises(ValueError, match="exactly one positional"):
            bind_expr(parsed=parsed, scope=scope, bundle=bundle)

    def test_rank_rejects_n_kwarg(self) -> None:
        # ``n`` is ntile-only: in rank it is a comparison, failing like its parenthesised twin.
        twin_parsed, twin_scope, twin_bundle = parse_expr("rank(sum(amount), (n=4), direction='desc')"), _scope(), _bundle()
        with pytest.raises(ValueError) as twin_info:
            bind_expr(parsed=twin_parsed, scope=twin_scope, bundle=twin_bundle)
        parsed, scope, bundle = parse_expr("rank(sum(amount), n=4, direction='desc')"), _scope(), _bundle()
        with pytest.raises(ValueError) as info:
            bind_expr(parsed=parsed, scope=scope, bundle=bundle)
        assert type(info.value) is type(twin_info.value), str(info.value)
        assert "keyword argument 'n'" not in str(info.value)
        assert "==" not in str(info.value)

    def test_time_shift_positional_periods_binds(self) -> None:
        # ``time_shift(x, -1)`` — the row-based positional form maps onto the
        # ``periods`` kwarg (parse shape pinned in test_syntax.py).
        bound = bind_expr(
            parsed=parse_expr("time_shift(sum(amount), -1)"),
            scope=_scope(), bundle=_bundle(),
        )
        assert isinstance(bound.value_key, TransformKey)
        assert dict(bound.value_key.kwargs)["periods"] == -1

    def test_time_shift_positional_granularity_binds(self) -> None:
        # ``time_shift(x, -1, 'year')`` — the calendar-based form maps the
        # second positional onto ``granularity``.
        bound = bind_expr(
            parsed=parse_expr("time_shift(sum(amount), -1, 'year')"),
            scope=_scope(), bundle=_bundle(),
        )
        assert isinstance(bound.value_key, TransformKey)
        kw_dict = dict(bound.value_key.kwargs)
        assert kw_dict["periods"] == -1
        assert kw_dict["granularity"] == "year"

    def test_ntile_fractional_n_raises(self) -> None:
        parsed = parse_expr("ntile(sum(amount), n=2.5)")
        scope, bundle = _scope(), _bundle()
        with pytest.raises(ValueError, match="ntile.*positive"):
            bind_expr(parsed=parsed, scope=scope, bundle=bundle)

    def test_ntile_integral_decimal_n_binds(self) -> None:
        bound = bind_expr(
            parsed=parse_expr("ntile(sum(amount), n=4.0)"),
            scope=_scope(), bundle=_bundle(),
        )
        assert isinstance(bound.value_key, TransformKey)

    def test_time_shift_too_many_positionals_raises(self) -> None:
        parsed = parse_expr("time_shift(sum(amount), -1, 'year', 3)")
        scope, bundle = _scope(), _bundle()
        with pytest.raises(ValueError, match="at most 2 positional"):
            bind_expr(parsed=parsed, scope=scope, bundle=bundle)

    def test_time_shift_periods_positional_and_keyword_raises(self) -> None:
        parsed = parse_expr("time_shift(sum(amount), -1, periods=2)")
        scope, bundle = _scope(), _bundle()
        with pytest.raises(ValueError, match="'periods' both positionally"):
            bind_expr(parsed=parsed, scope=scope, bundle=bundle)

    def test_time_shift_unused_positional_name_as_keyword_binds(self) -> None:
        bound = bind_expr(
            parsed=parse_expr("time_shift(sum(amount), -1, granularity='year')"),
            scope=_scope(), bundle=_bundle(),
        )
        assert isinstance(bound.value_key, TransformKey)
        assert dict(bound.value_key.kwargs)["granularity"] == "year"

    def test_rank_with_partition_by_binds(self) -> None:
        bound = bind_expr(
            parsed=parse_expr("rank(sum(amount), partition_by=region, direction='desc')"),
            scope=_scope(), bundle=_bundle(),
        )
        assert isinstance(bound.value_key, TransformKey)
        assert bound.value_key.op == "rank"
        assert FieldKey(path=(), leaf="region") in bound.value_key.partition_keys


# ---------------------------------------------------------------------------
# ProjectionPlanner — hidden slots for transform aux dependencies
# ---------------------------------------------------------------------------


class TestIterSlotDepsTransformAux:
    def test_iter_slot_deps_partition_keys(self) -> None:
        # rank(amount:sum, partition_by=region) — the region ColumnKey must
        # surface as a slot dep so the planner materialises it as a hidden slot.
        inner = AggregateKey(source=FieldKey(path=(), leaf="amount"), agg="sum")
        region = FieldKey(path=(), leaf="region")
        tk = TransformKey(
            op="rank",
            input=inner,
            partition_keys=Grain.of({region}),
        )
        deps = list(_iter_slot_deps(tk))
        # The transform itself, the inner aggregate, AND the partition
        # field should all be slot-worthy deps.
        assert tk in deps
        assert inner in deps
        assert region in deps

    def test_iter_slot_deps_time_key(self) -> None:
        # cumsum-like transform with an explicit time_key field.
        inner = AggregateKey(source=FieldKey(path=(), leaf="amount"), agg="sum")
        ts = FieldKey(path=(), leaf="created_at")
        tk = TransformKey(op="cumsum", input=inner, time_key=ts)
        deps = list(_iter_slot_deps(tk))
        assert tk in deps
        assert inner in deps
        assert ts in deps

    def test_iter_slot_deps_time_truncated_time_key(self) -> None:
        # time_key can be a TimeTruncKey too — same dep yield rule.
        inner = AggregateKey(source=FieldKey(path=(), leaf="amount"), agg="sum")
        tt = TimeTruncKey(
            source=FieldKey(path=(), leaf="created_at"),
            granularity=TimeGranularity.MONTH,
        )
        tk = TransformKey(op="cumsum", input=inner, time_key=tt)
        deps = list(_iter_slot_deps(tk))
        assert tk in deps
        assert tt in deps

    def test_iter_slot_deps_multiple_partition_keys(self) -> None:
        # partition_keys is a frozenset; all keys must surface as slot deps.
        inner = AggregateKey(source=FieldKey(path=(), leaf="amount"), agg="sum")
        region = FieldKey(path=(), leaf="region")
        customer = FieldKey(path=(), leaf="customer_id")
        tk = TransformKey(
            op="rank",
            input=inner,
            partition_keys=Grain.of({region, customer}),
        )
        deps = list(_iter_slot_deps(tk))
        assert region in deps
        assert customer in deps

    def test_partition_by_rejected_on_non_rank_transform(self) -> None:
        # Explicit partition_by on a time-ordered transform is
        # rejected at bind time (a coarse ROWS-frame partition is nondeterministic).
        q = SlayerQuery(
            population="orders",
            metrics=[
                {"metric": "cumsum(sum(orders.amount), partition_by=orders.region)"},
            ],
            time_dimensions=[
                TimeDimension(
                    field="orders.created_at",
                    granularity=TimeGranularity.MONTH,
                ),
            ],
        )
        bundle = _bundle()
        with pytest.raises(ValueError, match=r"partition_by"):
            plan_query(query=q, bundle=bundle)


# ---------------------------------------------------------------------------
# stage_planner populates transform_layers
# ---------------------------------------------------------------------------


class TestTransformLayersPopulation:
    def test_cumsum_emits_transform_layer(self) -> None:
        q = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "cumsum(sum(orders.amount))"}],
            "time_dimensions": [
                TimeDimension(
                    field="orders.created_at",
                    granularity=TimeGranularity.MONTH,
                ),
            ],
        })
        planned = plan_query(query=q, bundle=_bundle())
        assert len(planned.transform_layers) == 1
        layer = planned.transform_layers[0]
        assert layer.op == "cumsum"
        assert len(layer.slot_ids) == 1

    def test_rank_emits_transform_layer(self) -> None:
        q = SlayerQuery(
            population="orders",
            metrics=[QueryMetric(metric="rank(sum(orders.amount), direction='desc')")],
        )
        planned = plan_query(query=q, bundle=_bundle())
        assert any(
            layer.op == "rank" for layer in planned.transform_layers
        )

    def test_time_shift_emits_transform_layer(self) -> None:
        q = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "time_shift(sum(orders.amount), periods=-1)"}],
            "time_dimensions": [
                TimeDimension(
                    field="orders.created_at",
                    granularity=TimeGranularity.MONTH,
                ),
            ],
        })
        planned = plan_query(query=q, bundle=_bundle())
        ops = [layer.op for layer in planned.transform_layers]
        assert "time_shift" in ops

    def test_change_desugars_to_time_shift_layer(self) -> None:
        # ``change(sum(amount))`` lowers via desugar_change to
        # ``amount - time_shift(amount)``. After desugar, the typed
        # plan contains a time_shift TransformKey (not a change one);
        # transform_layers should show the materialised op only.
        q = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "change(sum(orders.amount))"}],
            "time_dimensions": [
                TimeDimension(
                    field="orders.created_at",
                    granularity=TimeGranularity.MONTH,
                ),
            ],
        })
        planned = plan_query(query=q, bundle=_bundle())
        ops = [layer.op for layer in planned.transform_layers]
        assert "time_shift" in ops, ops
        assert "change" not in ops, ops

    def test_nested_transforms_emit_in_dependency_order(self) -> None:
        # cumsum(change(amount:sum)) — change desugars to a time_shift
        # TransformKey, which the outer cumsum then wraps. The inner
        # time_shift layer must appear before the outer cumsum layer.
        q = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "cumsum(change(sum(orders.amount)))"}],
            "time_dimensions": [
                TimeDimension(
                    field="orders.created_at",
                    granularity=TimeGranularity.MONTH,
                ),
            ],
        })
        planned = plan_query(query=q, bundle=_bundle())
        ops = [layer.op for layer in planned.transform_layers]
        # time_shift (inner, from change desugar) appears before cumsum
        # (outer).
        assert "time_shift" in ops
        assert "cumsum" in ops
        assert ops.index("time_shift") < ops.index("cumsum")
        assert "change" not in ops

    def test_each_transform_slot_emits_its_own_layer(self) -> None:
        # Two distinct transform slots (rank + cumsum) → two layers,
        # one per slot. No op-grouping collapse.
        q = SlayerQuery(
            population="orders",
            metrics=[
                {"metric": "rank(sum(orders.amount), direction='desc')"},
                {"metric": "cumsum(sum(orders.amount))"},
            ],
            time_dimensions=[
                TimeDimension(
                    field="orders.created_at",
                    granularity=TimeGranularity.MONTH,
                ),
            ],
        )
        planned = plan_query(query=q, bundle=_bundle())
        assert len(planned.transform_layers) == 2
        ops = {layer.op for layer in planned.transform_layers}
        assert ops == {"rank", "cumsum"}
        # Each layer references exactly one slot.
        for layer in planned.transform_layers:
            assert len(layer.slot_ids) == 1

    def test_no_transform_no_layers(self) -> None:
        q = SlayerQuery.model_validate({"population": "orders", "metrics": [{"metric": "sum(orders.amount)"}]})
        planned = plan_query(query=q, bundle=_bundle())
        assert planned.transform_layers == []


# ---------------------------------------------------------------------------
# Identity preservation: nested transforms reuse the
# inner aggregate slot.
# ---------------------------------------------------------------------------


class TestTransformInnerIdentity:
    def test_change_preserves_inner_aggregate_identity(self) -> None:
        # change(amount:sum) lowers to ``amount - time_shift(amount)``;
        # both occurrences of amount:sum must intern to the SAME slot.
        q = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "change(sum(orders.amount))"}],
            "time_dimensions": [
                TimeDimension(
                    field="orders.created_at",
                    granularity=TimeGranularity.MONTH,
                ),
            ],
        })
        planned = plan_query(query=q, bundle=_bundle())
        agg_slots = [
            s for s in slots_in_phase(planned.slots, phase=Phase.AGGREGATE)
            if isinstance(s.key, AggregateKey)
            and getattr(s.key.source, "leaf", None) == "amount"
            and s.key.agg == "sum"
        ]
        assert len(agg_slots) == 1, (
            f"expected one AggregateKey(amount, sum) slot, got {agg_slots}"
        )

    def test_change_and_explicit_amount_sum_share_one_aggregate_slot(self) -> None:
        # change(amount:sum) + amount:sum as a separate metric must
        # still intern the amount aggregate exactly once.
        q = SlayerQuery(
            population="orders",
            metrics=[
                {"metric": "sum(orders.amount)"},
                {"metric": "change(sum(orders.amount))"},
            ],
            time_dimensions=[
                TimeDimension(
                    field="orders.created_at",
                    granularity=TimeGranularity.MONTH,
                ),
            ],
        )
        planned = plan_query(query=q, bundle=_bundle())
        agg_slots = [
            s for s in slots_in_phase(planned.slots, phase=Phase.AGGREGATE)
            if isinstance(s.key, AggregateKey)
            and getattr(s.key.source, "leaf", None) == "amount"
            and s.key.agg == "sum"
        ]
        assert len(agg_slots) == 1, agg_slots
