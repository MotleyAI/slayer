"""The Ossie step rule: every direction a relationship steps in, from its declaring dataset, target, cardinality and keys.

Spec: queries/ossie-l3-binding › The strict binding reads the model as an Ossie model.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Optional

import pytest

from slayer.core.enums import RelationshipCardinality
from slayer.core.ossie_steps import Keyed, ossie_step_directions

DECLARING, TO = "orders", "customers"
DECLARING_KEYS, TO_KEYS = ["customer_id"], ["id"]
DECLARING_SIDE, TO_SIDE = (DECLARING, tuple(DECLARING_KEYS)), (TO, tuple(TO_KEYS))
FORWARD, BACKWARD = (DECLARING, TO), (TO, DECLARING)
Side = tuple[str, tuple[str, ...]]
EVERY_PROOF: list[tuple[Side, ...]] = [(), (TO_SIDE,), (DECLARING_SIDE,), (DECLARING_SIDE, TO_SIDE)]
PROOF_IDS = ["neither-keyed", "target-keyed", "declaring-keyed", "both-keyed"]


def _keyed(*proven: Side) -> Keyed:
    """A key proof holding exactly for ``proven`` (dataset, keys) sides."""
    def keyed(name: str, keys: Sequence[str]) -> bool:
        return (name, tuple(keys)) in proven
    return keyed


def _directions(cardinality: Optional[RelationshipCardinality], *proven: Side, to: str = TO,
                to_keys: Sequence[str] = tuple(TO_KEYS)) -> set[tuple[str, str]]:
    found = ossie_step_directions(declaring=DECLARING, to=to, cardinality=cardinality, declaring_keys=DECLARING_KEYS,
                                  to_keys=list(to_keys), keyed=_keyed(*proven))
    assert len(set(found)) == len(found), found
    return set(found)


@pytest.mark.parametrize("proven", EVERY_PROOF, ids=PROOF_IDS)
def test_a_many_to_one_relationship_steps_from_declaring_to_target(proven: tuple[Side, ...]) -> None:
    assert _directions(RelationshipCardinality.MANY_TO_ONE, *proven) == {FORWARD}


@pytest.mark.parametrize("proven", EVERY_PROOF, ids=PROOF_IDS)
def test_a_one_to_many_relationship_steps_from_target_to_declaring(proven: tuple[Side, ...]) -> None:
    assert _directions(RelationshipCardinality.ONE_TO_MANY, *proven) == {BACKWARD}


@pytest.mark.parametrize("proven", EVERY_PROOF, ids=PROOF_IDS)
def test_a_one_to_one_relationship_steps_both_ways(proven: tuple[Side, ...]) -> None:
    assert _directions(RelationshipCardinality.ONE_TO_ONE, *proven) == {FORWARD, BACKWARD}


@pytest.mark.parametrize("proven", EVERY_PROOF, ids=PROOF_IDS)
def test_a_many_to_many_relationship_gives_no_step(proven: tuple[Side, ...]) -> None:
    assert _directions(RelationshipCardinality.MANY_TO_MANY, *proven) == set()


def test_an_unset_cardinality_steps_towards_a_keyed_target() -> None:
    assert _directions(None, TO_SIDE) == {FORWARD}


def test_an_unset_cardinality_steps_towards_a_keyed_declaring_side() -> None:
    assert _directions(None, DECLARING_SIDE) == {BACKWARD}


def test_an_unset_cardinality_steps_towards_both_keyed_sides() -> None:
    assert _directions(None, DECLARING_SIDE, TO_SIDE) == {FORWARD, BACKWARD}


def test_an_unset_cardinality_with_no_keyed_side_gives_no_step() -> None:
    assert _directions(None) == set()


def test_a_key_of_other_columns_proves_nothing() -> None:
    """Each side is asked about its own relationship keys."""
    assert _directions(None, (TO, tuple(DECLARING_KEYS)), (DECLARING, tuple(TO_KEYS))) == set()


@pytest.mark.parametrize("cardinality", [None, *RelationshipCardinality], ids=lambda c: getattr(c, "value", "unset"))
def test_a_self_relationship_gives_no_step(cardinality: Optional[RelationshipCardinality]) -> None:
    proven = [(DECLARING, tuple(DECLARING_KEYS)), (DECLARING, ("id",))]
    assert _directions(cardinality, *proven, to=DECLARING, to_keys=["id"]) == set()
