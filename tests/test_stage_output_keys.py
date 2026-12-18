"""Spec: models/join-cardinality › Stage outputs carry their provable uniqueness — a composite grain is the stage
dataset's ``primary_key``, a one-field grain a ``unique_keys`` entry (models/dataset-keys); nothing else is stamped."""

from __future__ import annotations

import json

import pytest

from slayer.core.enums import DataType
from slayer.core.models import SlayerDataset
from slayer.core.query import QueryMetric
from slayer.core.scope import StageField, StageSchema
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.inspect.service import InspectService
from slayer.ir.source_bundle import dataset_from_stage_schema
from tests._dev1836_fixtures import make_exec_engine, q

TOTAL = QueryMetric(metric="sum(orders.amount)", alias="total")


@pytest.fixture(params=["sqlite", "duckdb"])
async def engine(request):
    async for eng in make_exec_engine(request):
        yield eng


def keys_of(dataset: SlayerDataset) -> tuple[list[str], list[list[str]]]:
    return list(dataset.primary_key), [list(k) for k in dataset.unique_keys]


async def created_and_stored(engine: SlayerQueryEngine, name: str, **query: object) -> list[SlayerDataset]:
    """The dataset ``create_dataset_from_query`` returns, and the one storage then holds."""
    created = await engine.create_dataset_from_query(q(**query), name)
    stored = await engine.storage.get_dataset(name, data_source=created.data_source)
    assert stored is not None
    return [created, stored]


async def test_a_composite_grain_is_the_stage_primary_key(engine: SlayerQueryEngine) -> None:
    for dataset in await created_and_stored(engine, "vm_agg", dimensions=["orders.status", "orders.channel"],
                                            metrics=[TOTAL]):
        assert keys_of(dataset) == (["status", "channel"], [])


async def test_a_one_field_grain_is_a_unique_key(engine: SlayerQueryEngine) -> None:
    for dataset in await created_and_stored(engine, "vm_dims", dimensions=["orders.status"]):
        assert keys_of(dataset) == ([], [["status"]])


async def test_a_one_field_aggregated_grain_is_a_unique_key(engine: SlayerQueryEngine) -> None:
    for dataset in await created_and_stored(engine, "vm_one", dimensions=["orders.status"], metrics=[TOTAL]):
        assert keys_of(dataset) == ([], [["status"]])


async def test_a_duplicate_preserving_stage_declares_no_key(engine: SlayerQueryEngine) -> None:
    for dataset in await created_and_stored(engine, "vm_dup", dimensions=["orders.status"],
                                            distinct_dimension_values=False):
        assert keys_of(dataset) == ([], [])


def _schema(grain: list[str] | None) -> StageSchema:
    fields = [StageField(name=n, sql_alias=n, public_alias=n, datatype=DataType.STRING) for n in ("status", "channel")]
    return StageSchema(relation_name="c", fields=[*fields, StageField(name="total", sql_alias="total",
                                                                       public_alias="total", datatype=DataType.FLOAT)],
                       grain=grain)


@pytest.mark.parametrize(("grain", "expected"), [
    (["status", "channel"], (["status", "channel"], [])),
    (["status"], ([], [["status"]])),
    (None, ([], [])),
], ids=["composite", "one-field", "no-grain"])
def test_a_sibling_stage_dataset_declares_its_grain_as_a_key(
        grain: list[str] | None, expected: tuple[list[str], list[list[str]]]) -> None:
    stage = dataset_from_stage_schema(name="c", schema=_schema(grain), data_source="test")
    assert keys_of(stage) == expected


async def test_inspect_shows_the_stage_keys_on_the_dataset(engine: SlayerQueryEngine) -> None:
    created = await engine.create_dataset_from_query(
        q(dimensions=["orders.status", "orders.channel"], metrics=[TOTAL]), "vm_shown")
    shown = json.loads(await InspectService(storage=engine.storage).inspect(
        reference=f"{created.data_source}.vm_shown", entity_type="dataset", format="json", compact=False))
    assert shown["primary_key"] == ["status", "channel"]
    assert shown.get("unique_keys") in (None, [])
    assert not any({"primary_key", "unique"} & set(f) for f in shown["fields"])
