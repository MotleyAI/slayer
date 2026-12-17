"""Cardinality/unique surfacing in inspect, search graph, edit_dataset — not in embeddings."""

from __future__ import annotations

import json
import tempfile

import pytest

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.models import DatasetField, DatasourceConfig, DatasetRelationship, SlayerDataset
from slayer.inspect.dataset_render import render_dataset_inspection
from slayer.mcp.server import create_mcp_server
from slayer.search import graph as search_graph
from slayer.search.render import render_field_text, render_dataset_text
from slayer.storage.yaml_storage import YAMLStorage


def _orders_dataset(*, cardinality: RelationshipCardinality | None, email_unique: bool) -> SlayerDataset:
    return SlayerDataset(
        name="orders",
        source="orders",
        data_source="ds",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="email", expression="email", datatype=DataType.STRING),
            DatasetField(name="customer_id", expression="customer_id", datatype=DataType.INTEGER),
        ], primary_key=['id'], unique_keys=[["email"]] if email_unique else [],
        relationships=[
            DatasetRelationship(
                to="customers",
                from_columns=["customer_id"], to_columns=["id"],
                cardinality=cardinality,
            )
        ],
    )


def _customers_dataset() -> SlayerDataset:
    return SlayerDataset(
        name="customers",
        source="customers",
        data_source="ds",
        fields=[DatasetField(name="id", expression="id", datatype=DataType.INTEGER)], primary_key=['id'],
    )


# ---------------------------------------------------------------------------
# render_model_inspection
# ---------------------------------------------------------------------------


class TestModelRender:
    async def test_json_joins_carry_cardinality(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            storage = YAMLStorage(base_dir=tmp)
            await storage.save_datasource(
                DatasourceConfig(name="ds", type="sqlite", database=":memory:")
            )
            model = _orders_dataset(
                cardinality=RelationshipCardinality.MANY_TO_ONE, email_unique=True
            )
            out = await render_dataset_inspection(
                dataset=model, storage=storage, engine=None, format="json"
            )
            payload = json.loads(out)
            join = payload["relationships"][0]
            assert join["cardinality"] == "many_to_one"

    async def test_json_carries_unique_keys(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            storage = YAMLStorage(base_dir=tmp)
            await storage.save_datasource(
                DatasourceConfig(name="ds", type="sqlite", database=":memory:")
            )
            model = _orders_dataset(
                cardinality=RelationshipCardinality.MANY_TO_ONE, email_unique=True
            )
            out = await render_dataset_inspection(
                dataset=model, storage=storage, engine=None, format="json"
            )
            payload = json.loads(out)
            assert payload["unique_keys"] == [["email"]]

    async def test_markdown_shows_cardinality(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            storage = YAMLStorage(base_dir=tmp)
            await storage.save_datasource(
                DatasourceConfig(name="ds", type="sqlite", database=":memory:")
            )
            model = _orders_dataset(
                cardinality=RelationshipCardinality.MANY_TO_ONE, email_unique=True
            )
            md = await render_dataset_inspection(
                dataset=model, storage=storage, engine=None, format="markdown"
            )
            assert "many_to_one" in md

    async def test_markdown_shows_unique_column(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            storage = YAMLStorage(base_dir=tmp)
            await storage.save_datasource(
                DatasourceConfig(name="ds", type="sqlite", database=":memory:")
            )
            model = _orders_dataset(
                cardinality=RelationshipCardinality.MANY_TO_ONE, email_unique=True
            )
            md = await render_dataset_inspection(
                dataset=model, storage=storage, engine=None, format="markdown"
            )
            # The fields table gains a `unique` column.
            assert "unique" in md.lower()


# ---------------------------------------------------------------------------
# search-graph RELATIONSHIPS edge property
# ---------------------------------------------------------------------------


@pytest.mark.skipif(
    not search_graph.is_available(), reason="graph backend (ladybug) not installed"
)
class TestSearchGraphEdge:
    async def test_joins_edge_has_cardinality_property(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            storage = YAMLStorage(base_dir=tmp)
            await storage.save_datasource(
                DatasourceConfig(name="ds", type="sqlite", database=":memory:")
            )
            await storage.save_dataset(_customers_dataset())
            await storage.save_dataset(
                _orders_dataset(cardinality=RelationshipCardinality.MANY_TO_ONE, email_unique=False)
            )
            search_graph.clear_cache()
            ids = await search_graph.get_filtered_ids(
                "MATCH (m:Dataset {id: 'ds.orders'})-[r:RELATIONSHIPS]->(t:Dataset) "
                "WHERE r.cardinality = 'many_to_one' RETURN t.id AS id",
                storage,
            )
            assert ids == {"ds.customers"}


# ---------------------------------------------------------------------------
# edit_model round-trip (fields flow via _upsert_entity.model_validate)
# ---------------------------------------------------------------------------


class TestEditModelRoundTrip:
    async def test_edit_model_accepts_cardinality_and_unique(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            storage = YAMLStorage(base_dir=tmp)
            await storage.save_datasource(
                DatasourceConfig(name="ds", type="sqlite", database=":memory:")
            )
            await storage.save_dataset(
                _orders_dataset(cardinality=None, email_unique=False)
            )
            server = create_mcp_server(storage=storage)

            await server.call_tool(
                name="edit_dataset",
                arguments={
                    "dataset_name": "orders",
                    "data_source": "ds",
                    "fields": [{"name": "email", "unique": True}],
                    "relationships": [
                        {
                            "to": "customers",
                            "from_columns": ["customer_id"], "to_columns": ["id"],
                            "cardinality": "many_to_one",
                        }
                    ],
                },
            )

            reloaded = await storage.get_dataset("orders", data_source="ds")
            join = next(j for j in reloaded.relationships if j.to == "customers")
            assert join.cardinality is RelationshipCardinality.MANY_TO_ONE
            assert reloaded is not None
            email = next(c for c in reloaded.fields if c.name == "email")
            assert [email.name] in reloaded.unique_keys


# ---------------------------------------------------------------------------
# No embedding churn — new fields excluded from the embedded corpus text
# ---------------------------------------------------------------------------


class TestNoEmbeddingChurn:
    def test_cardinality_not_in_model_embedding_text(self) -> None:
        plain = _orders_dataset(cardinality=None, email_unique=False)
        carded = _orders_dataset(
            cardinality=RelationshipCardinality.MANY_TO_ONE, email_unique=False
        )
        assert render_dataset_text(dataset=carded) == render_dataset_text(dataset=plain)

    def test_unique_not_in_column_embedding_text(self) -> None:
        plain = _orders_dataset(cardinality=None, email_unique=False)
        uniq = _orders_dataset(cardinality=None, email_unique=True)
        plain_col, uniq_col = plain.get_field("email"), uniq.get_field("email")
        assert plain_col is not None
        assert uniq_col is not None
        assert render_field_text(dataset=uniq, field=uniq_col) == render_field_text(
            dataset=plain, field=plain_col
        )
