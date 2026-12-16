"""Filter conjunct typing: field, measure, field over attached constituents, or a typing error.

spec: queries/positions › Position expressions type as field or measure; A typing failure names why each
typing failed. Checker verdicts are read through ``type_and_split_filters``; refusals run on SQLite and DuckDB.
"""

from __future__ import annotations

from typing import Any, List, Optional, Sequence

import pytest

from slayer.core.enums import DataType
from slayer.core.errors import DistinctDimensionValuesError, PartitionKeyError, PositionTypingError
from slayer.core.keys import AggregateKey, TransformKey, is_transform
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.query import QueryMetric, SlayerQuery
from slayer.engine.bind_inputs import bind_query_inputs
from slayer.engine.cardinality.relationship_safety import crossing_local_root_predicate, query_grain_witness
from slayer.engine.elaborate import resolve_homes
from slayer.engine.elaborate_env import type_and_split_filters
from slayer.ir.planned import MaskTyping
from slayer.ir.source_bundle import ResolvedSourceBundle, resolve_scope
from slayer.storage.sqlite_conn import transaction

from tests._dev1739_fixtures import _seed_duckdb, _seed_sqlite, dev1739_datasets, month_td
from tests._dev1997_fixtures import ABOVE_REGION_AVG, ABOVE_REGION_RANK, ABOVE_UNGRAINED_AVG, q
from tests._engine_helpers import seeded_exec_engine

ROW_NUMBER = "ROW_NUMBER() OVER (PARTITION BY orders.region ORDER BY orders.amount)"
BAND35 = "CASE WHEN sum(orders.amount, partition_by=orders.city) > 35 THEN 1 ELSE 0 END"
N = QueryMetric(metric="count(orders.*)", alias="n")


def _typings(query: SlayerQuery) -> list:
    datasets = dev1739_datasets()
    bundle = ResolvedSourceBundle(dialect="duckdb", population=datasets[0], referenced_datasets=datasets[1:])
    scope = resolve_scope(bundle=bundle)
    prebound = bind_query_inputs(query=query, bundle=bundle, scope=scope)
    homes = resolve_homes(prebound, bundle=bundle, scope=scope)
    crossing_root = crossing_local_root_predicate(scope=scope, bundle=bundle, homes=homes)
    rebuilt, typings = type_and_split_filters(
        prebound, witness=query_grain_witness(scope=scope, bundle=bundle), crossing_root=crossing_root, homes=homes)
    return list(zip(rebuilt.bound_filters, typings))


def _only(filter_text: str, *, dimensions: Sequence[Any] = ("orders.region",), time_dimensions: Optional[list] = None):
    pairs = _typings(q(dimensions=list(dimensions), time_dimensions=time_dimensions, metrics=[N], filters=[filter_text]))
    assert len(pairs) == 1
    return pairs[0]


def _outermost_terms(key: Any) -> List[Any]:
    """Aggregates and transforms not nested inside another — the conjunct's constituents."""
    if isinstance(key, (AggregateKey, TransformKey)) or is_transform(key):
        return [key]
    return [t for c in key.children() for t in _outermost_terms(c)]


class TestTypingOrder:
    def test_aggregate_free_is_a_stratum0_field(self) -> None:
        _, typing = _only("orders.status = 'ok'")
        assert (typing.typing, typing.stratum) == (MaskTyping.FIELD, 0)
        assert tuple(typing.constituents) == ()

    def test_a_conjunct_reading_a_query_window_is_a_stratum1_field(self) -> None:
        _, typing = _only(f"{ROW_NUMBER} = 1")
        assert (typing.typing, typing.stratum) == (MaskTyping.FIELD, 1)

    def test_dimension_value_reading_an_aggregate_is_a_stratum1_field_without_constituents(self) -> None:
        _, typing = _only(f"{BAND35} = 1", dimensions=["orders.region", {"field": BAND35, "alias": "band"}])
        assert (typing.typing, typing.stratum) == (MaskTyping.FIELD, 1)
        assert tuple(typing.constituents) == ()

    @pytest.mark.parametrize(("text", "dimensions"), [
        ("sum(orders.amount) > 55", ["orders.region"]),
        ("sum(orders.amount, partition_by=orders.city) > 45", ["orders.region", "orders.city"]),
    ], ids=["plain-aggregate", "partitioned-on-a-dimension"])
    def test_measure_legal_is_a_measure(self, text, dimensions) -> None:
        _, typing = _only(text, dimensions=dimensions)
        assert typing.typing == MaskTyping.METRIC

    @pytest.mark.parametrize(("text", "dimensions", "time_dimensions"), [
        (ABOVE_REGION_AVG, ["orders.region"], None),
        (ABOVE_UNGRAINED_AVG, ["orders.region"], None),
        ("sum(orders.amount, partition_by=orders.city) > 35", ["orders.region"], None),
        ("orders.customers.spend > sum(orders.amount, partition_by=orders.region)", ["orders.region"], None),
        (ABOVE_REGION_RANK, ["orders.region"], None),
        ("orders.amount > sum(orders.amount, window='90d', partition_by=orders.region)", ["orders.region"],
         month_td()),
        (f"{ROW_NUMBER} < count(orders.id, partition_by=orders.region)", ["orders.region"], None),
        (f"NOT ({ABOVE_REGION_AVG})", ["orders.region"], None),
        ("sum(orders.amount, partition_by=orders.region) > 50 or orders.status = 'ok'",
         ["orders.region", "orders.city"], None),
    ], ids=["grained", "ungrained", "finer-alone", "to-one-operand", "transform", "windowed-inner",
            "row-window-beside-aggregate", "negation", "mixed-or"])
    def test_field_over_attached_constituents(self, text, dimensions, time_dimensions) -> None:
        bound, typing = _only(text, dimensions=dimensions, time_dimensions=time_dimensions)
        assert (typing.typing, typing.stratum) == (MaskTyping.FIELD, 1)
        assert {c.key for c in typing.constituents} == set(_outermost_terms(bound.value_key))

    def test_transform_is_one_opaque_constituent(self) -> None:
        _, typing = _only(ABOVE_REGION_RANK)
        (constituent,) = typing.constituents
        assert isinstance(constituent.key, TransformKey) or is_transform(constituent.key)


# --------------------------------------------------------------------------- #
# Refusals kept.
# --------------------------------------------------------------------------- #
WIDGETS = SlayerDataset(
    name="widgets", data_source="test", sql_table="widgets",
    fields=[DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
            DatasetField(name="weight", datatype=DataType.FLOAT)],
)


def _seed_with_widgets(dialect: str):
    def seed(db_path: str) -> None:
        if dialect == "duckdb":
            _seed_duckdb(db_path)
            duckdb = pytest.importorskip("duckdb")
            con = duckdb.connect(db_path)
            con.execute("CREATE TABLE widgets (id INTEGER, weight DOUBLE)")
            con.execute("INSERT INTO widgets VALUES (1, 5.0), (2, 50.0)")
            con.close()
            return
        _seed_sqlite(db_path)
        with transaction(db_path) as con:
            con.execute("CREATE TABLE widgets (id INTEGER PRIMARY KEY, weight REAL)")
            con.execute("INSERT INTO widgets VALUES (1, 5.0), (2, 50.0)")

    return seed


@pytest.fixture(params=["sqlite", "duckdb"])
async def widgets_engine(request):
    if request.param == "duckdb":
        pytest.importorskip("duckdb")
    async with seeded_exec_engine(
        dialect=request.param, seed=_seed_with_widgets(request.param), datasets=[*dev1739_datasets(), WIDGETS],
    ) as (engine, _db):
        yield engine


class TestRefusalsKept:
    async def test_row_level_read_across_an_unrelated_dataset(self, widgets_engine) -> None:
        query = q(dimensions=["orders.region"], metrics=[N],
                  filters=["widgets.weight > avg(orders.amount, partition_by=orders.region)"])
        with pytest.raises(PositionTypingError) as ei:
            await widgets_engine.execute(query)
        msg = str(ei.value)
        assert "weight" in msg
        assert "avg(" in msg
        assert any(w in msg.lower() for w in ("home", "unrelated", "join path")), msg

    async def test_raw_rows_refuse_a_filter_over_an_attached_value(self, exec_engine) -> None:
        query = q(dimensions=["orders.region"], distinct_dimension_values=False, filters=[ABOVE_REGION_AVG])
        with pytest.raises(DistinctDimensionValuesError):
            await exec_engine.execute(query)

    async def test_raw_rows_refuse_an_aggregate_order(self, exec_engine) -> None:
        query = q(dimensions=["orders.region"], distinct_dimension_values=False,
                  order=[{"field": "sum(orders.amount)", "direction": "desc"}])
        with pytest.raises(DistinctDimensionValuesError):
            await exec_engine.execute(query)

    async def test_order_key_finer_than_the_query_grain(self, exec_engine) -> None:
        query = q(dimensions=["orders.region"], metrics=[N],
                  order=[{"field": "sum(orders.amount, partition_by=orders.city)", "direction": "desc"}])
        with pytest.raises(PartitionKeyError) as ei:
            await exec_engine.execute(query)
        assert "city" in str(ei.value)
