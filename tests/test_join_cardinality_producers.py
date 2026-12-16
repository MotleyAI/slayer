"""dbt producers set relationship cardinality, and the wire catalog carries it."""

from collections.abc import Iterator

import pytest

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.relationship_walker import edges_between
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.dbt.converter import DbtToSlayerConverter
from slayer.dbt.entities import EntityRegistry
from slayer.dbt.models import DbtEntity, DbtProject, DbtSemanticModel
from tests.facade._served_catalog import ServedCatalog, served


def _foreign_primary_project() -> DbtProject:
    return DbtProject(
        semantic_models=[
            DbtSemanticModel(
                name="orders",
                model="orders",
                entities=[
                    DbtEntity(name="order_id", type="primary", expr="id"),
                    DbtEntity(name="customer_id", type="foreign", expr="customer_id"),
                ],
            ),
            DbtSemanticModel(
                name="customers",
                model="customers",
                entities=[DbtEntity(name="customer_id", type="primary", expr="id")],
            ),
        ]
    )


# ---------------------------------------------------------------------------
# dbt entity-registry level
# ---------------------------------------------------------------------------


class TestDbtEntities:
    def test_foreign_to_primary_is_many_to_one(self) -> None:
        orders = DbtSemanticModel(
            name="orders",
            entities=[
                DbtEntity(name="order_id", type="primary", expr="id"),
                DbtEntity(name="customer_id", type="foreign", expr="customer_id"),
            ],
        )
        customers = DbtSemanticModel(
            name="customers",
            entities=[DbtEntity(name="customer_id", type="primary", expr="id")],
        )
        reg = EntityRegistry()
        reg.build([orders, customers])
        joins = reg.resolve_relationships_for_model(orders)
        assert joins[0].cardinality is RelationshipCardinality.MANY_TO_ONE

    def test_peer_shared_unique_is_one_to_one(self) -> None:
        a = DbtSemanticModel(
            name="a", entities=[DbtEntity(name="shared", type="unique")]
        )
        b = DbtSemanticModel(
            name="b", entities=[DbtEntity(name="shared", type="unique")]
        )
        reg = EntityRegistry()
        reg.build([a, b])
        joins = reg.resolve_relationships_for_model(a)
        peer = next(j for j in joins if j.to == "b")
        assert peer.cardinality is RelationshipCardinality.ONE_TO_ONE


# ---------------------------------------------------------------------------
# dbt converter (with the in-memory inner-join mirror)
# ---------------------------------------------------------------------------


class TestDbtConverterMirror:
    def test_forward_many_to_one(self) -> None:
        result = DbtToSlayerConverter(
            project=_foreign_primary_project(), data_source="test_db"
        ).convert()
        orders = next(m for m in result.datasets if m.name == "orders")
        fwd = next(j for j in orders.relationships if j.to == "customers")
        assert fwd.cardinality is RelationshipCardinality.MANY_TO_ONE

    def test_reverse_orientation_inverts_to_one_to_many(self) -> None:
        # dbt mirroring is retired — no
        # stored reverse edge; the inverted forward edge carries the
        # orientation instead.
        result = DbtToSlayerConverter(
            project=_foreign_primary_project(), data_source="test_db"
        ).convert()
        customers = next(m for m in result.datasets if m.name == "customers")
        orders = next(m for m in result.datasets if m.name == "orders")
        assert not any(j.to == "orders" for j in customers.relationships)
        rev = edges_between(source=customers, target=orders)[0]
        assert rev.cardinality is RelationshipCardinality.ONE_TO_MANY

    def test_peer_edge_declared_once_stays_one_to_one(self) -> None:
        project = DbtProject(
            semantic_models=[
                DbtSemanticModel(
                    name="claim",
                    model="claim",
                    entities=[DbtEntity(name="claim_identifier", type="primary")],
                ),
                DbtSemanticModel(
                    name="claim_coverage",
                    model="claim_coverage",
                    entities=[DbtEntity(name="claim_identifier", type="primary")],
                ),
            ]
        )
        result = DbtToSlayerConverter(project=project, data_source="test").convert()
        claim = next(m for m in result.datasets if m.name == "claim")
        cov = next(m for m in result.datasets if m.name == "claim_coverage")
        assert (
            next(j for j in claim.relationships if j.to == "claim_coverage").cardinality
            is RelationshipCardinality.ONE_TO_ONE
        )
        # The larger-named peer declares nothing; the inverted
        # orientation stays one_to_one.
        assert not any(j.to == "claim" for j in cov.relationships)
        rev = edges_between(source=cov, target=claim)[0]
        assert rev.cardinality is RelationshipCardinality.ONE_TO_ONE


# ---------------------------------------------------------------------------
# Wire catalog
# ---------------------------------------------------------------------------


def _target(name: str) -> SlayerDataset:
    return SlayerDataset(name=name, data_source="jaffle", sql_table=name,
                         fields=[DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True)])


def _orders() -> SlayerDataset:
    """One relationship per stored cardinality, and one storing none."""
    def to(target: str, cardinality: RelationshipCardinality | None) -> DatasetRelationship:
        return DatasetRelationship(to=target, name=f"to_{target}", from_columns=[f"{target}_id"], to_columns=["id"],
                                   cardinality=cardinality)

    return SlayerDataset(
        name="orders", data_source="jaffle", sql_table="orders",
        fields=[DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                *(DatasetField(name=f"{t}_id", datatype=DataType.INTEGER) for t in ("customers", "invoices", "stores"))],
        relationships=[to("customers", RelationshipCardinality.MANY_TO_ONE),
                       to("invoices", RelationshipCardinality.ONE_TO_ONE), to("stores", None)],
    )


@pytest.fixture(scope="module")
def catalog(tmp_path_factory: pytest.TempPathFactory) -> Iterator[ServedCatalog]:
    datasets = [_orders(), _target("customers"), _target("invoices"), _target("stores")]
    with served(tmp_path_factory.mktemp("cardinality"), {"jaffle": datasets}) as running:
        yield running


class TestWireCatalog:
    def test_a_relationship_constraint_carries_its_cardinality(self, catalog: ServedCatalog) -> None:
        rows = catalog.pg("SELECT constraint_name, relationship_cardinality FROM information_schema.table_constraints "
                          "WHERE constraint_type = 'RELATIONSHIP' AND table_name = 'orders'")
        assert {r["constraint_name"]: r["relationship_cardinality"] for r in rows} == {
            "to_customers": "MANY_TO_ONE", "to_invoices": "ONE_TO_ONE", "to_stores": "MANY_TO_ONE"}
