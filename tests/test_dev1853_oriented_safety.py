"""Provability is per orientation of the symmetric edge.

``provably_to_one`` takes the oriented edge: the declared prong uses the
oriented cardinality (an inverted declared one_to_many proves many_to_one), the structural
prong checks traversal-target-side fields against that dataset's unique sets.
``safe_reachable`` walks any declared edge in either orientation.
"""

from __future__ import annotations

from slayer.core.enums import RelationshipCardinality, invert_cardinality
from slayer.core.relationship_walker import edges_between, provably_to_one
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.engine.cardinality.relationship_safety import safe_reachable


def _dataset(name, cols, relationships=None, *, primary_key=None):
    return SlayerDataset(name=name, data_source="ds", source=name,
                       fields=cols, relationships=relationships or [], primary_key=primary_key or [])


def _pair(*, declare, cardinality, customers_id_pk):
    """orders↔customers with one edge; cardinality read orders→customers."""
    customer_cols = [DatasetField(name="id"), DatasetField(name="name")]
    customer_pk = ["id"] if customers_id_pk else []
    order_cols = [DatasetField(name="id"), DatasetField(name="customer_id")]
    if declare == "forward":
        orders = _dataset("orders", order_cols, [
            DatasetRelationship(to="customers",
                      from_columns=["customer_id"], to_columns=["id"],
                      cardinality=cardinality),
        ], primary_key=["id"])
        customers = _dataset("customers", customer_cols, primary_key=customer_pk)
    else:
        orders = _dataset("orders", order_cols, primary_key=["id"])
        customers = _dataset("customers", customer_cols, [
            DatasetRelationship(to="orders",
                      from_columns=["id"], to_columns=["customer_id"],
                      cardinality=invert_cardinality(cardinality)),
        ], primary_key=customer_pk)
    return {"orders": orders, "customers": customers}


class TestProvablyToOneOriented:
    def test_declared_forward_many_to_one_proves(self) -> None:
        models = _pair(declare="forward",
                       cardinality=RelationshipCardinality.MANY_TO_ONE,
                       customers_id_pk=False)
        edge = edges_between(source=models["orders"], target=models["customers"])[0]
        assert provably_to_one(edge=edge, target_dataset=models["customers"]) is True

    def test_inverted_declared_one_to_many_proves_many_to_one(self) -> None:
        # Only stored edge: customers → orders (one_to_many); traversing
        # orders → customers is the inverted orientation. No structural help.
        models = _pair(declare="reverse",
                       cardinality=RelationshipCardinality.MANY_TO_ONE,
                       customers_id_pk=False)
        edge = edges_between(source=models["orders"], target=models["customers"])[0]
        assert edge.cardinality == RelationshipCardinality.MANY_TO_ONE
        assert provably_to_one(edge=edge, target_dataset=models["customers"]) is True

    def test_inverting_a_to_one_hop_is_fan_out(self) -> None:
        models = _pair(declare="forward",
                       cardinality=RelationshipCardinality.MANY_TO_ONE,
                       customers_id_pk=False)
        edge = edges_between(source=models["customers"], target=models["orders"])[0]
        assert edge.cardinality == RelationshipCardinality.ONE_TO_MANY
        assert provably_to_one(edge=edge, target_dataset=models["orders"]) is False

    def test_structural_proof_from_covered_primary_key(self) -> None:
        models = _pair(declare="forward", cardinality=None, customers_id_pk=True)
        edge = edges_between(source=models["orders"], target=models["customers"])[0]
        assert provably_to_one(edge=edge, target_dataset=models["customers"]) is True

    def test_structural_proof_applies_on_the_inverted_orientation(self) -> None:
        # Stored customers → orders (no cardinality); traversing orders →
        # customers targets customers.id, which is a PK — structurally proven.
        models = _pair(declare="reverse", cardinality=None, customers_id_pk=True)
        edge = edges_between(source=models["orders"], target=models["customers"])[0]
        assert provably_to_one(edge=edge, target_dataset=models["customers"]) is True

    def test_unknown_arity_fails_closed(self) -> None:
        models = _pair(declare="forward", cardinality=None, customers_id_pk=False)
        edge = edges_between(source=models["orders"], target=models["customers"])[0]
        assert provably_to_one(edge=edge, target_dataset=models["customers"]) is False


class TestSafeReachableBidirectional:
    def test_reverse_hop_with_inverted_proof_is_safe(self) -> None:
        models = _pair(declare="reverse",
                       cardinality=RelationshipCardinality.MANY_TO_ONE,
                       customers_id_pk=False)
        assert safe_reachable(root=models["orders"], path=("customers",),
                              datasets_by_name=models) is True

    def test_reverse_fan_out_hop_is_unsafe(self) -> None:
        models = _pair(declare="forward",
                       cardinality=RelationshipCardinality.MANY_TO_ONE,
                       customers_id_pk=False)
        assert safe_reachable(root=models["customers"], path=("orders",),
                              datasets_by_name=models) is False

    def test_two_hop_path_mixing_orientations(self) -> None:
        orders = _dataset("orders", [DatasetField(name="id"), DatasetField(name="customer_id")],
                          primary_key=["id"])
        customers = _dataset(
            "customers",
            [DatasetField(name="id"), DatasetField(name="region_id")],
            [DatasetRelationship(to="orders", from_columns=["id"], to_columns=["customer_id"],
                       cardinality=RelationshipCardinality.ONE_TO_MANY),
             DatasetRelationship(to="regions", from_columns=["region_id"], to_columns=["id"])],
            primary_key=["id"],
        )
        regions = _dataset("regions", [DatasetField(name="id")], primary_key=["id"])
        models = {"orders": orders, "customers": customers, "regions": regions}
        # orders → customers is the inverted (proven) hop, then forward to regions.
        assert safe_reachable(root=models["orders"],
                              path=("customers", "regions"),
                              datasets_by_name=models) is True

    def test_named_edge_token_is_walkable(self) -> None:
        orders = _dataset(
            "orders",
            [DatasetField(name="id"), DatasetField(name="bill_id")],
            [DatasetRelationship(to="customers", from_columns=["bill_id"], to_columns=["id"],
                       cardinality=RelationshipCardinality.MANY_TO_ONE,
                       name="billing_customer")],
            primary_key=["id"],
        )
        customers = _dataset("customers", [DatasetField(name="id")], primary_key=["id"])
        models = {"orders": orders, "customers": customers}
        assert safe_reachable(root=models["orders"], path=("billing_customer",),
                              datasets_by_name=models) is True
