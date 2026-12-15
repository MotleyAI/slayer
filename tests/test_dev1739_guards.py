"""Partition-by guards + key/binder unit tests. Each guarded shape must raise
loudly (never degrade); the key layer must carry ``partition_keys`` through
identity, structural traversal, rerooting, and canonical naming."""

from __future__ import annotations

import pytest

from slayer.core.enums import DataType, TimeGranularity
from slayer.core.keys import AggregateKey, FieldKey, reroot_value_key, walk_value_keys
from slayer.core.keys import Grain
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.query import QueryMetric, SlayerQuery, TimeDimension
from slayer.sql.naming import canonical_aggregate_alias

from tests._dev1739_fixtures import gen, month_td
from tests._engine_helpers import _engine_generate


def _q(**kw) -> SlayerQuery:
    kw.setdefault("population", "orders")
    return SlayerQuery(**kw)


# --------------------------------------------------------------------------- #
# Guards (raise, don't degrade)
# --------------------------------------------------------------------------- #
class TestGrainGuards:
    async def test_non_dimension_partition_key_raises(self) -> None:
        q = _q(
            dimensions=["orders.region"],
            metrics=[QueryMetric(metric="sum(orders.amount, partition_by=orders.city)")],
        )
        with pytest.raises(ValueError, match=r"partition_by.*not a query dimension") as ei:
            await gen(q)
        assert "region" in str(ei.value)  # message lists the available dims

    async def test_ambiguous_time_granularity_raises(self) -> None:
        q = _q(
            time_dimensions=[
                TimeDimension(field="orders.ordered_at",
                              granularity=TimeGranularity.MONTH),
                TimeDimension(field="orders.ordered_at",
                              granularity=TimeGranularity.DAY),
            ],
            metrics=[QueryMetric(metric="sum(orders.amount, partition_by=orders.ordered_at)")],
        )
        with pytest.raises(ValueError, match=r"ambiguous"):
            await gen(q)

    async def test_cross_model_partition_outside_derived_grain_raises(self) -> None:
        # The key is checked for attributability from the aggregate's
        # root — `region` is a host field, unreachable from `customers`.
        q = _q(
            dimensions=["orders.region", "customers.tier"],
            metrics=[
                QueryMetric(metric="sum(customers.spend, partition_by=orders.region)"),
            ],
            to_many_handling="broadcast",
        )
        with pytest.raises(ValueError, match=r"partition_by") as ei:
            await gen(q)
        msg = str(ei.value)
        assert "region" in msg
        assert "attributable from customers" in msg


class TestDeferredShapeGuards:
    async def test_window_plus_partition_lifted(self) -> None:
        # A LOCAL window=+partition_by metric renders: its
        # producer is a windowed aggregate at the (partition ∪ active-TD) grain
        # (D5). (Executed values: test_dev1824_partitioned_execution.py.)
        q = _q(
            dimensions=["orders.region"],
            time_dimensions=month_td(),
            metrics=[
                QueryMetric(metric="sum(orders.amount, window='90d', partition_by=orders.region)"),
            ],
        )
        assert "__regroup__" not in await gen(q)

    @pytest.mark.parametrize("agg", ["first", "last"])
    async def test_first_last_plus_partition_lifted(self, agg: str) -> None:
        # The LOCAL shape is lifted — the producer computes the
        # ranked pick at the partition grain and attaches (executed values in
        # tests/test_dev1824_partitioned_execution.py); cross-dataset stays deferred.
        q = _q(
            dimensions=["orders.region", "orders.city"],
            metrics=[QueryMetric(metric=f"{agg}(orders.amount, partition_by=orders.region)")],
        )
        assert "__regroup__" not in await gen(q)

    async def test_partitioned_aggregate_nested_in_transform_lifted(self) -> None:
        # The LOCAL shape is lifted: it desugars into a combined
        # regroup producer and the transform runs at the query grain over the
        # attached value. Executed-value coverage lives in
        # tests/test_dev1824_partitioned_execution.py::TestTransformOverPartitioned;
        # a cross-dataset source stays deferred (test_dev1824_remaining_guards.py).
        q = _q(
            dimensions=["orders.region"],
            time_dimensions=month_td(),
            metrics=[
                QueryMetric(metric="cumsum(sum(orders.amount, partition_by=[orders.region, orders.ordered_at]))"),
            ],
        )
        assert "__regroup__" not in await gen(q)

    async def test_partitioned_aggregate_in_filter_lifted(self) -> None:
        # A LOCAL partitioned aggregate in a query filter
        # renders: it routes to a combined producer + outer WHERE. (Executed
        # values: tests/test_dev1824_partitioned_execution.py::TestFilterOnPartitioned.)
        q = _q(
            dimensions=["orders.region", "orders.city"],
            filters=["sum(orders.amount, partition_by=orders.region) > 50"],
            metrics=[QueryMetric(metric="sum(orders.amount)")],
        )
        assert "__regroup__" not in await gen(q)


_NON_RANK_EXPRESSIONS = {
    "cumsum": "cumsum(sum(orders.amount), partition_by=orders.region)",
    "lag": "lag(sum(orders.amount), 1, partition_by=orders.region)",
    "lead": "lead(sum(orders.amount), 1, partition_by=orders.region)",
    "time_shift": "time_shift(sum(orders.amount), -1, partition_by=orders.region)",
    "change": "change(sum(orders.amount), partition_by=orders.region)",
    "change_pct": "change_pct(sum(orders.amount), partition_by=orders.region)",
    "consecutive_periods": "consecutive_periods(sum(orders.amount) > 20, partition_by=orders.region)",
}


class TestDriveByNonRankTransform:
    @pytest.mark.parametrize("formula", list(_NON_RANK_EXPRESSIONS.values()),
                             ids=list(_NON_RANK_EXPRESSIONS))
    async def test_partition_by_rejected_on_non_rank_transforms(self, formula: str) -> None:
        q = _q(
            dimensions=["orders.region"],
            time_dimensions=month_td(),
            metrics=[QueryMetric(metric=formula)],
        )
        with pytest.raises(ValueError, match=r"partition_by"):
            await gen(q)

    async def test_partition_by_still_accepted_on_rank(self) -> None:
        sql = await gen(_q(
            dimensions=["orders.region", "orders.city"],
            metrics=[QueryMetric(metric="rank(sum(orders.amount), partition_by=orders.region, direction='desc')")],
        ))
        upper = sql.upper()
        assert "RANK()" in upper
        assert "PARTITION BY" in upper


# --------------------------------------------------------------------------- #
# Key identity + structural traversal + naming
# --------------------------------------------------------------------------- #
def _agg(**kw) -> AggregateKey:
    return AggregateKey(source=FieldKey(path=(), leaf="amount"), agg="sum", **kw)


class TestPartitionKeyIdentity:
    def test_absent_differs_from_explicit_empty(self) -> None:
        absent = _agg()
        empty = _agg(partition_keys=Grain.EMPTY)
        assert absent != empty
        assert len({absent, empty}) == 2

    def test_different_partition_sets_differ(self) -> None:
        a = _agg(partition_keys=Grain.of({FieldKey(path=(), leaf="region")}))
        b = _agg(partition_keys=Grain.of({FieldKey(path=(), leaf="city")}))
        assert a != b

    def test_same_partition_set_is_equal_and_interns(self) -> None:
        a = _agg(partition_keys=Grain.of({FieldKey(path=(), leaf="region")}))
        b = _agg(partition_keys=Grain.of({FieldKey(path=(), leaf="region")}))
        assert a == b
        assert hash(a) == hash(b)
        assert len({a, b}) == 1

    def test_absent_default_is_none(self) -> None:
        assert _agg().partition_keys is None


class TestStructuralTraversal:
    def test_walk_yields_partition_keys(self) -> None:
        region = FieldKey(path=(), leaf="region")
        key = _agg(partition_keys=Grain.of({region}))
        assert region in list(walk_value_keys(key))

    def test_reroot_strips_partition_key_prefix(self) -> None:
        key = AggregateKey(
            source=FieldKey(path=("customers",), leaf="spend"), agg="sum",
            partition_keys=Grain.of({FieldKey(path=("customers",), leaf="tier")}),
        )
        rerooted = reroot_value_key(key, target_path=("customers",))
        assert rerooted.partition_keys == Grain.of({FieldKey(path=(), leaf="tier")})

    def test_reroot_preserves_absent_and_empty(self) -> None:
        absent = AggregateKey(
            source=FieldKey(path=("customers",), leaf="spend"), agg="sum",
        )
        empty = AggregateKey(
            source=FieldKey(path=("customers",), leaf="spend"), agg="sum",
            partition_keys=Grain.EMPTY,
        )
        assert reroot_value_key(absent, target_path=("customers",)).partition_keys is None
        assert reroot_value_key(empty, target_path=("customers",)).partition_keys == Grain.EMPTY


class TestCanonicalAliasSuffix:
    def _alias(self, key: AggregateKey) -> str:
        alias = canonical_aggregate_alias(key, profile="declared_name")
        assert alias is not None
        return alias

    def test_single_key_suffix(self) -> None:
        base = self._alias(_agg())
        part = self._alias(_agg(partition_keys=Grain.of({FieldKey(path=(), leaf="region")})))
        assert part == f"{base}_partition_by_region"

    def test_multi_key_suffix_is_sorted(self) -> None:
        base = self._alias(_agg())
        part = self._alias(_agg(partition_keys=Grain.of({
            FieldKey(path=(), leaf="region"),
            FieldKey(path=(), leaf="channel"),
        })))
        assert part == f"{base}_partition_by_channel_region"

    def test_empty_set_suffix(self) -> None:
        base = self._alias(_agg())
        part = self._alias(_agg(partition_keys=Grain.EMPTY))
        assert part == f"{base}_partition_by"

    def test_dotted_key_flattened(self) -> None:
        base = self._alias(_agg())
        part = self._alias(_agg(partition_keys=Grain.of({
            FieldKey(path=("customers",), leaf="tier"),
        })))
        assert part == f"{base}_partition_by_customers_tier"


class TestNamingCollision:
    async def test_colliding_auto_names_raise(self) -> None:
        model = SlayerDataset(
            name="t", data_source="test", sql_table="t",
            fields=[
                DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                DatasetField(name="amount", datatype=DataType.FLOAT),
                DatasetField(name="region", datatype=DataType.STRING),
                DatasetField(name="channel", datatype=DataType.STRING),
                DatasetField(name="channel_region", datatype=DataType.STRING),
            ],
        )
        q = SlayerQuery(
            population="t",
            dimensions=["t.region", "t.channel", "t.channel_region"],
            metrics=[
                QueryMetric(metric="sum(t.amount, partition_by=[t.channel, t.region])"),
                QueryMetric(metric="sum(t.amount, partition_by=t.channel_region)"),
            ],
        )
        with pytest.raises(ValueError):
            await _engine_generate(query=q, dataset=model, dialect="duckdb", validate=False)
