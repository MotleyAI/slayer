"""Ossie precedence in native resolution reads a one-to-one relationship as a step in both orientations.

Spec: queries/ossie-l3-binding › The strict binding reads the model as an Ossie model (the step rule native Ossie
precedence shares).
"""

from __future__ import annotations

from pathlib import Path

import pytest

from slayer.core.keys import display_token
from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.core.relationship_walker import orient_relationship, ossie_step
from slayer.engine.population.dimension_routing import resolve_route
from slayer.engine.population.inference import _ossie_anchor
from tests._dev2217_fixtures import DS, rows, sql_engine

# a and b pair one-to-one on a.id = b.a_id; c → a and c → b are many-to-one, c's key being a_id, so a also reaches b
# to-one through c, by a reversed hop that is no Ossie step.
SQL = """
CREATE TABLE a (id VARCHAR PRIMARY KEY);
INSERT INTO a VALUES ('A1'), ('A2');
CREATE TABLE b (a_id VARCHAR PRIMARY KEY, name VARCHAR);
INSERT INTO b VALUES ('A1', 'x'), ('A2', 'y');
CREATE TABLE c (a_id VARCHAR PRIMARY KEY, b_id VARCHAR);
INSERT INTO c VALUES ('A1', 'A2'), ('A2', 'A1');
CREATE TABLE d (id VARCHAR PRIMARY KEY, name VARCHAR);
"""
#: Which side declares the one-to-one relationship; routes and anchors below start at ``a``.
ORIENTATIONS = ("a", "b")
ONE_TO_ONE, MANY_TO_ONE = RelationshipCardinality.ONE_TO_ONE, RelationshipCardinality.MANY_TO_ONE


def _dataset(name: str, *columns: str, relationships: tuple[DatasetRelationship, ...] = ()) -> SlayerDataset:
    """A dataset over table ``name`` whose first column is its primary key."""
    return SlayerDataset(name=name, source=name, data_source=DS, relationships=list(relationships), fields=[
        DatasetField(name=column, datatype=DataType.STRING) for column in columns], primary_key=list(columns[:1]))


def _rel(name: str, *, to: str, key: str, to_key: str, cardinality: RelationshipCardinality) -> DatasetRelationship:
    return DatasetRelationship(to=to, name=name, from_columns=[key], to_columns=[to_key], cardinality=cardinality)


def _pair(declared_on: str) -> dict[str, tuple[DatasetRelationship, ...]]:
    """The one-to-one relationship between ``a`` and ``b``, on the side declaring it."""
    if declared_on == "a":
        return {"a": (_rel("pair", to="b", key="id", to_key="a_id", cardinality=ONE_TO_ONE),)}
    return {"b": (_rel("pair", to="a", key="a_id", to_key="id", cardinality=ONE_TO_ONE),)}


def _triangle(declared_on: str) -> dict[str, SlayerDataset]:
    """``a`` reaches ``b`` across the one-to-one relationship and through ``c``."""
    pair = _pair(declared_on)
    return {
        "a": _dataset("a", "id", relationships=pair.get("a", ())),
        "b": _dataset("b", "a_id", "name", relationships=pair.get("b", ())),
        "c": _dataset("c", "a_id", "b_id", relationships=(
            _rel("c_to_a", to="a", key="a_id", to_key="id", cardinality=MANY_TO_ONE),
            _rel("c_to_b", to="b", key="b_id", to_key="a_id", cardinality=MANY_TO_ONE))),
    }


def _chain(declared_on: str) -> dict[str, SlayerDataset]:
    """``a`` one-to-one with ``b``, and ``b`` many-to-one to ``d``."""
    pair = _pair(declared_on)
    to_d = _rel("b_to_d", to="d", key="name", to_key="id", cardinality=MANY_TO_ONE)
    return {
        "a": _dataset("a", "id", relationships=pair.get("a", ())),
        "b": _dataset("b", "a_id", "name", relationships=(*pair.get("b", ()), to_d)),
        "d": _dataset("d", "id", "name"),
    }


@pytest.mark.parametrize("declared_on", ORIENTATIONS)
@pytest.mark.parametrize("source", ["a", "b"])
def test_a_one_to_one_relationship_is_an_ossie_step_from_either_side(declared_on: str, source: str) -> None:
    datasets = _chain(declared_on)
    other = "b" if declared_on == "a" else "a"
    [relationship] = _pair(declared_on)[declared_on]
    edge = orient_relationship(relationship=relationship, declaring=datasets[declared_on], other=datasets[other],
                               from_dataset=source)
    assert ossie_step(edge=edge, datasets_by_name=datasets)


@pytest.mark.parametrize("declared_on", ORIENTATIONS)
def test_the_one_to_one_hop_is_the_sole_ossie_route(declared_on: str) -> None:
    """Of two to-one routes ``a`` → ``b``, only the one-to-one hop is a path of Ossie steps."""
    datasets = _triangle(declared_on)
    route, status = resolve_route(root=datasets["a"], target_dataset="b", datasets_by_name=datasets)
    assert status == "ok"
    assert route is not None
    assert len(route) == 1
    assert "pair" in display_token(route[0])


@pytest.mark.parametrize("declared_on", ORIENTATIONS)
async def test_a_query_routes_across_the_one_to_one_relationship(tmp_path: Path, declared_on: str) -> None:
    """The one-to-one hop pairs ``A1`` with ``x``; the route through ``c`` would pair it with ``y``."""
    async with sql_engine(tmp_path, sql=SQL, datasets=list(_triangle(declared_on).values())) as engine:
        response = await engine.execute({"population": "a", "dimensions": ["a.id", "b.name"]})
    assert rows(response) == [("A1", "x"), ("A2", "y")]


@pytest.mark.parametrize("declared_on", ORIENTATIONS)
def test_the_anchor_reaches_through_the_one_to_one_relationship(declared_on: str) -> None:
    """``a`` reaches ``d`` by the one-to-one step then a many-to-one step; ``d`` reaches nothing."""
    assert _ossie_anchor(["a.id", "d.name"], datasets_by_name=_chain(declared_on)) == "a"


@pytest.mark.parametrize("declared_on", ORIENTATIONS)
def test_two_datasets_paired_one_to_one_qualify_no_sole_anchor(declared_on: str) -> None:
    """Each side reaches the other by one Ossie step, so Ossie qualifies both and names neither."""
    assert _ossie_anchor(["a.id", "b.name"], datasets_by_name=_chain(declared_on)) is None
