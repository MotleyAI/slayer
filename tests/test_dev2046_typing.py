"""Boolean aggregation result types and formats — one classifier, every surface agrees.

Spec: aggregations/boolean-inputs › "Boolean aggregation result types and formats",
"Boolean defaults include avg".
"""

from __future__ import annotations

from typing import Optional

import pytest

from slayer.core.enums import (
    DEFAULT_AGGREGATIONS_BY_TYPE,
    AggregationValueClass,
    DataType,
    classify_aggregation,
)
from slayer.core.format import NumberFormat, NumberFormatType
from slayer.core.keys import AggregateKey, FieldKey, ValueKey
from slayer.core.models import Aggregation, DatasetField, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.core.scope import DatasetScope, StageField, StageSchema
from slayer.engine.bind_inputs import bind_query_inputs
from slayer.engine.binding import bind_expr
from slayer.engine.key_metadata import SlotTyping, field_aggregate_type
from slayer.engine.response_meta import _infer_aggregated_format
from slayer.core.syntax import parse_expr
from slayer.ir.source_bundle import ResolvedSourceBundle, dataset_from_stage_schema
from slayer.sql.sql_template import SqlTemplateError

from tests._dev2046_fixtures import customers_dataset, orders_dataset
from tests._statement_types import described_types

ORDERS = orders_dataset()
CUSTOMERS = customers_dataset()
BUNDLE = ResolvedSourceBundle(dialect="postgres", population=ORDERS, referenced_datasets=[CUSTOMERS])


def _key_type(*, dataset: SlayerDataset, key: ValueKey, bundle: Optional[ResolvedSourceBundle] = None) -> Optional[DataType]:
    """The one derivation's type of ``key`` over ``dataset``."""
    bundle = bundle or ResolvedSourceBundle(dialect="postgres", population=dataset)
    return SlotTyping(scope=DatasetScope(population=dataset), bundle=bundle).value_type(key)
INTEGER = NumberFormat(type=NumberFormatType.INTEGER)
PERCENT = NumberFormat(type=NumberFormatType.PERCENT)


def _bind(text: str) -> ValueKey:
    return bind_expr(
        parse_expr(text), scope=DatasetScope(population=ORDERS), bundle=BUNDLE,
    ).value_key


class TestClassifier:
    @pytest.mark.parametrize("agg,expected", [
        ("sum", AggregationValueClass.COUNT),
        ("avg", AggregationValueClass.FLOAT_SOURCE_UNITS),
        ("min", AggregationValueClass.PRESERVING),
        ("max", AggregationValueClass.PRESERVING),
        ("count", AggregationValueClass.COUNT),
        ("count_distinct", AggregationValueClass.COUNT),
        ("first", AggregationValueClass.PRESERVING),
        ("last", AggregationValueClass.PRESERVING),
        ("my_custom", AggregationValueClass.PRESERVING),
    ])
    def test_boolean_source(self, agg: str, expected) -> None:
        assert classify_aggregation(
            metric_name="flag", aggregation=agg, source_type=DataType.BOOLEAN,
        ) is expected

    @pytest.mark.parametrize("source_type", [DataType.INTEGER, DataType.FLOAT, None])
    def test_non_boolean_sum_unchanged(self, source_type: Optional[DataType]) -> None:
        assert classify_aggregation(
            metric_name="amount", aggregation="sum", source_type=source_type,
        ) is AggregationValueClass.PRESERVING


class TestColumnTyping:
    def test_aggregated_type(self) -> None:
        types = {
            agg: field_aggregate_type(dataset=ORDERS, field_name="flag", aggregation=agg)
            for agg in ("sum", "avg", "min", "max", "count", "first")
        }
        assert types == {
            "sum": DataType.INTEGER, "avg": DataType.FLOAT, "min": DataType.BOOLEAN,
            "max": DataType.BOOLEAN, "count": DataType.INTEGER, "first": DataType.BOOLEAN,
        }
        assert field_aggregate_type(dataset=ORDERS, field_name="big_order", aggregation="sum") is DataType.INTEGER
        assert field_aggregate_type(dataset=ORDERS, field_name="amount", aggregation="sum") is DataType.INTEGER

    def test_sum_format_is_integer(self) -> None:
        assert _infer_aggregated_format(dataset=ORDERS, metric_name="flag", aggregation="sum") == INTEGER
        assert _infer_aggregated_format(dataset=ORDERS, metric_name="amount", aggregation="sum") is None

    def test_avg_format_percent_unless_column_declares_one(self) -> None:
        assert _infer_aggregated_format(dataset=ORDERS, metric_name="flag", aggregation="avg") == PERCENT
        fmt = NumberFormat(type=NumberFormatType.FLOAT, precision=3)
        model = orders_dataset(flag_format=fmt)
        assert _infer_aggregated_format(dataset=model, metric_name="flag", aggregation="avg") == fmt


class TestMeasureKeyType:
    @pytest.mark.parametrize("text,expected", [
        ("sum(flag)", DataType.INTEGER),
        ("avg(flag)", DataType.FLOAT),
        ("sum(big_order)", DataType.INTEGER),
        ("sum(coalesce(flag, false))", DataType.INTEGER),
        ("avg(coalesce(flag, false))", DataType.FLOAT),
        ("max(coalesce(flag, false))", DataType.BOOLEAN),
        ("sum(amount > 15)", DataType.INTEGER),
        ("avg(amount > 15)", DataType.FLOAT),
        ("min(amount > 15)", DataType.BOOLEAN),
        ("count(amount > 15)", DataType.INTEGER),
        ("sum(status in ('ok', 'hold'))", DataType.INTEGER),
        ("median(flag)", DataType.FLOAT),
        ("stddev_samp(amount > 15)", DataType.FLOAT),
        ("sum(True)", DataType.INTEGER),
    ])
    def test_boolean_sources(self, text: str, expected: DataType) -> None:
        assert _key_type(dataset=ORDERS, key=_bind(text), bundle=BUNDLE) is expected

    def test_mixed_coalesce_is_not_boolean_typed(self) -> None:
        """Scenario: mixed-type coalesce is not boolean — the boolean branch reads as its integer."""
        key = _bind("sum(coalesce(flag, amount))")
        assert _key_type(dataset=ORDERS, key=key, bundle=BUNDLE) is DataType.INTEGER


class TestStageMeasureType:
    SCHEMA = StageSchema(relation_name="s1", fields=[
        StageField(name="fm", sql_alias="fm", datatype=DataType.BOOLEAN),
    ])

    def test_boolean_stage_column(self) -> None:
        types = {
            agg: _key_type(
                dataset=dataset_from_stage_schema(name="s1", schema=self.SCHEMA, data_source="test"),
                key=AggregateKey(source=FieldKey(leaf="fm"), agg=agg))
            for agg in ("sum", "avg", "max", "count")
        }
        assert types == {
            "sum": DataType.INTEGER, "avg": DataType.FLOAT, "max": DataType.BOOLEAN, "count": DataType.INTEGER,
        }


class TestBooleanDefaults:
    def test_boolean_default_set_is_the_numeric_set(self) -> None:
        assert DEFAULT_AGGREGATIONS_BY_TYPE[DataType.BOOLEAN] == DEFAULT_AGGREGATIONS_BY_TYPE[DataType.INTEGER]


def _facade_dataset() -> SlayerDataset:
    return SlayerDataset(
        name="facts", source="facts", data_source="test", default_time_dimension="at",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="flag", datatype=DataType.BOOLEAN),
            DatasetField(name="qty", datatype=DataType.INTEGER),
            DatasetField(name="price", datatype=DataType.FLOAT),
            DatasetField(name="label", datatype=DataType.STRING),
            DatasetField(name="at", datatype=DataType.DATETIME),
        ], primary_key=['id'],
        aggregations=[Aggregation(name="wsum", expression="SUM({value})")],
    )


def _plan_type(model: SlayerDataset, expression: str) -> Optional[DataType]:
    """The query plan's type of ``expression`` as the one metric of a query over ``model``."""
    query = SlayerQuery.model_validate({"population": model.name, "metrics": [{"metric": expression, "alias": "x"}]})
    prebound = bind_query_inputs(query=query, bundle=ResolvedSourceBundle(dialect="postgres", population=model))
    (declared,) = [dm for dm in prebound.declared_metrics if dm.public_name == "x"]
    return declared.datatype


class TestFacadeAgreement:
    """Scenario: a statement's described type agrees with the engine (custom aggregations included)."""

    async def test_every_aggregate_type_matches_engine(self) -> None:
        model = _facade_dataset()
        planned: dict[str, DataType] = {}
        for col in (c for c in model.fields if c.name not in model.primary_key):  # the plan refuses aggregating a key
            assert col.datatype is not None
            custom = {"wsum"} if col.datatype in (DataType.BOOLEAN, DataType.INTEGER, DataType.FLOAT) else set()
            for agg in sorted(set(DEFAULT_AGGREGATIONS_BY_TYPE[col.datatype]) | custom):
                try:
                    expected = _plan_type(model, f"{agg}(facts.{col.name})")
                except SqlTemplateError:  # a built-in that needs a parameter
                    continue
                if expected is not None:
                    planned[f"SELECT {agg}({col.name}) AS x FROM facts"] = expected
        assert planned
        described = await described_types([model], list(planned))
        assert described == planned
        assert described["SELECT avg(flag) AS x FROM facts"] is DataType.FLOAT
        assert described["SELECT sum(flag) AS x FROM facts"] is DataType.INTEGER
        assert described["SELECT wsum(flag) AS x FROM facts"] is DataType.INTEGER
