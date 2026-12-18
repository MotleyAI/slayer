"""Ossie export: relationships export in their declared direction, keyed by field names."""

from pathlib import Path

import pytest

from slayer.core.enums import RelationshipCardinality, JoinType
from slayer.core.models import DatasetRelationship
from tests._osi_export_fixtures import BASIC_METRICS, customers, orders, orders_fields, to_customers, visits
from tests._osi_export_helpers import export_datasets, make_env, mentions, relationships, validate


@pytest.fixture
async def env(tmp_path: Path):
    return await make_env(tmp_path)


def _shape(rel: dict) -> tuple:
    return rel["from"], rel["to"], rel["from_columns"], rel["to_columns"]


def _to_orders(cardinality: RelationshipCardinality | None) -> DatasetRelationship:
    return DatasetRelationship(to="orders", from_columns=["id"], to_columns=["customer_id"], cardinality=cardinality)


_FK = ("orders", "customers", ["customer_id"], ["id"])
_REVERSE = ("customers", "orders", ["id"], ["customer_id"])


async def test_many_to_one_join(env) -> None:
    result = await export_datasets(env, customers(), orders(metrics=BASIC_METRICS))
    assert [_shape(r) for r in relationships(result.document)] == [_FK]


async def test_one_to_one_join(env) -> None:
    model = orders(metrics=BASIC_METRICS, relationships=[to_customers(cardinality=RelationshipCardinality.ONE_TO_ONE)])
    result = await export_datasets(env, customers(), model)
    assert [_shape(r) for r in relationships(result.document)] == [_FK]


async def test_one_to_many_join_keeps_its_direction(env) -> None:
    result = await export_datasets(env, customers(relationships=[_to_orders(RelationshipCardinality.ONE_TO_MANY)]),
                                 orders(metrics=BASIC_METRICS, relationships=[]))
    [rel] = relationships(result.document)
    assert (_shape(rel), rel["cardinality"]) == (_REVERSE, "OneToMany")


async def test_a_named_mirror_exports_as_a_second_relationship(env) -> None:
    result = await export_datasets(
        env,
        customers(relationships=[_to_orders(RelationshipCardinality.ONE_TO_MANY).model_copy(update={"name": "placed_orders"})]),
        orders(metrics=BASIC_METRICS))
    exported = relationships(result.document)
    assert sorted(_shape(r) for r in exported) == sorted([_FK, _REVERSE])
    [placed] = [r for r in exported if r["name"] == "placed_orders"]
    assert (_shape(placed), placed["cardinality"]) == (_REVERSE, "OneToMany")


async def test_undetermined_cardinality_keys_containing_a_key_keep_the_declared_direction(env) -> None:
    """``customers.[id, segment]`` contains its primary key and ``orders.[customer_id, status]`` is an ``orders`` key."""
    fields = [f.without_key_flags() for f in orders_fields()]
    unclassified = DatasetRelationship(to="customers", from_columns=["customer_id", "status"],
                                       to_columns=["id", "segment"])
    result = await export_datasets(env, customers(), orders(fields=fields, metrics=BASIC_METRICS,
                                                            relationships=[unclassified],
                                                            primary_key=["customer_id", "status"]))
    assert [_shape(r) for r in relationships(result.document)] == [
        ("orders", "customers", ["customer_id", "status"], ["id", "segment"])]


async def test_undetermined_cardinality_proven_by_target_key(env) -> None:
    model = orders(metrics=BASIC_METRICS, relationships=[to_customers(cardinality=None)])
    result = await export_datasets(env, customers(), model)
    assert [_shape(r) for r in relationships(result.document)] == [_FK]
    assert not result.entries


async def test_undetermined_cardinality_proven_by_an_exported_composite_unique_key(env) -> None:
    unclassified = DatasetRelationship(to="customers", from_columns=["region", "price"], to_columns=["segment", "rate"])
    result = await export_datasets(env, customers(meta={"osi_unique_keys": [["segment", "rate"]]}),
                                   orders(metrics=BASIC_METRICS, relationships=[unclassified]))
    assert [_shape(r) for r in relationships(result.document)] == [
        ("orders", "customers", ["region", "price"], ["segment", "rate"])]


async def test_undetermined_cardinality_proven_by_source_key(env) -> None:
    result = await export_datasets(env, customers(relationships=[_to_orders(None)]), orders(metrics=BASIC_METRICS, relationships=[]))
    [rel] = relationships(result.document)
    assert (_shape(rel), rel["cardinality"]) == (_REVERSE, "OneToMany")


async def test_undetermined_cardinality_not_provable_is_reported(env) -> None:
    unkeyed = DatasetRelationship(to="orders", from_columns=["status"], to_columns=["status"])
    result = await export_datasets(env, customers(), orders(metrics=BASIC_METRICS), visits(relationships=[unkeyed]))
    assert [_shape(r) for r in relationships(result.document)] == [_FK]
    [entry] = mentions(result, "visits", severity="dropped")
    assert entry.suggestion is not None
    assert "cardinality" in entry.suggestion
    validate(result.document)


async def test_many_to_many_join_is_reported(env) -> None:
    m2m = DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"],
                    cardinality=RelationshipCardinality.MANY_TO_MANY)
    result = await export_datasets(env, customers(), orders(metrics=BASIC_METRICS, relationships=[]), visits(relationships=[m2m]))
    assert relationships(result.document) == []
    [entry] = mentions(result, "visits", severity="dropped")
    assert entry.suggestion


async def test_relationship_named_after_its_join(env) -> None:
    model = orders(metrics=BASIC_METRICS, relationships=[to_customers(name="buyer")])
    [rel] = relationships((await export_datasets(env, customers(), model)).document)
    assert rel["name"] == "buyer"


async def test_generated_relationship_names_are_unique(env) -> None:
    to_cust = DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"],
                        cardinality=RelationshipCardinality.MANY_TO_ONE)
    result = await export_datasets(env, customers(), orders(metrics=BASIC_METRICS), visits(relationships=[to_cust]))
    names = [r["name"] for r in relationships(result.document)]
    assert len(names) == 2
    assert len(set(names)) == 2
    validate(result.document)


async def test_inner_join_is_exported(env) -> None:
    model = orders(metrics=BASIC_METRICS, relationships=[to_customers(join_type=JoinType.INNER)])
    assert [_shape(r) for r in relationships((await export_datasets(env, customers(), model)).document)] == [_FK]
