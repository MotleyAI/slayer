"""The engine and the renderer resolve a stored definition's qualifier alike."""

from __future__ import annotations

import pytest

from slayer.core.enums import DataType
from slayer.core.errors import AmbiguousRelationshipPathError, CircularRelationshipPathError, SlayerError
from slayer.core.keys import KeyPath
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.core.relationship_walker import canonical_path
from slayer.engine.field_dependency import _resolve_owner
from slayer.sql.field_expansion import _resolve_qualifiers
from tests._dev2120_fixtures import contractors_dataset
from tests._dev2210_fixtures import table_datasets

Datasets = dict[str, SlayerDataset]


def _engine(quals: tuple[str, ...], *, host: SlayerDataset, reachable: Datasets) -> KeyPath | None:
    resolved = _resolve_owner(quals=quals, host=host, reachable=reachable)
    return None if resolved is None else canonical_path(resolved[1])


def _renderer(quals: tuple[str, ...], *, leaf: str, host: SlayerDataset, reachable: Datasets) -> KeyPath | None:
    try:
        return _resolve_qualifiers(qualifiers=quals, leaf=leaf, source_dataset=host, datasets_by_name=reachable)
    except SlayerError:
        return None


def _fixture() -> Datasets:
    return {m.name: m for m in table_datasets()}


def _assert_agree(quals: tuple[str, ...], *, leaf: str, host: SlayerDataset, reachable: Datasets) -> None:
    assert _engine(quals, host=host, reachable=reachable) == _renderer(quals, leaf=leaf, host=host, reachable=reachable)


def test_product_hop_in_a_query_frame() -> None:
    datasets = _fixture()
    host = datasets["orders"].with_unrelated(frozenset({"carriers"}))
    _assert_agree(("carriers",), leaf="name", host=host, reachable={**datasets, "orders": host})
    assert _renderer(("carriers",), leaf="name", host=host, reachable={**datasets, "orders": host}) is None


def test_list_child() -> None:
    host = contractors_dataset()
    reachable = {host.name: host}
    _assert_agree(("skills",), leaf="value", host=host, reachable=reachable)
    assert _renderer(("skills",), leaf="value", host=host, reachable=reachable) is not None


def test_ambiguous_hop() -> None:
    datasets = _fixture()
    host = SlayerDataset(
        name="twice", data_source="test", source="returns", primary_key=["id"],
        fields=[DatasetField(name=c, datatype=DataType.INTEGER) for c in ("id", "order_id", "other_order_id")],
        relationships=[DatasetRelationship(to="orders", from_columns=[c], to_columns=["id"])
                       for c in ("order_id", "other_order_id")],
    )
    reachable = {**datasets, host.name: host}
    with pytest.raises(AmbiguousRelationshipPathError):
        _resolve_qualifiers(qualifiers=("orders",), leaf="status", source_dataset=host, datasets_by_name=reachable)
    _assert_agree(("orders",), leaf="status", host=host, reachable=reachable)


def test_revisiting_hop() -> None:
    datasets = _fixture()
    host = datasets["late_returns"]
    with pytest.raises(CircularRelationshipPathError):
        _resolve_qualifiers(qualifiers=("orders", "late_returns"), leaf="id", source_dataset=host, datasets_by_name=datasets)
    _assert_agree(("orders", "late_returns"), leaf="id", host=host, reachable=datasets)
