"""Tests for graph-backed Cypher pre-filter (slayer/search/graph.py).

Positive-path tests that build and query a real LadybugDB graph require the
``ladybug`` package to be installed; they are skipped gracefully otherwise.
Tests for the "not installed" degradation path and the storage fingerprint ABC
do not need ladybug and always run.

These tests fail until slayer/search/graph.py is created and until all
functions specified here are implemented.
"""

from __future__ import annotations

import asyncio
import os
import tempfile
from collections.abc import AsyncIterator
from pathlib import Path
from unittest.mock import patch

import pytest
import pytest_asyncio

from slayer.core.enums import DataType
from slayer.core.models import (
    Aggregation,
    DatasetField,
    DatasourceConfig,
    DatasetRelationship,
    DatasetMetric,
    SlayerDataset,
)
from slayer.search import graph as search_graph
from slayer.search.graph import (
    _validate_cypher,
    build_graph,
    clear_cache,
    get_filtered_ids,
    is_available,
)
from slayer.search.service import SearchResponse, SearchService
from slayer.storage.sqlite_storage import SQLiteStorage
from slayer.storage.yaml_storage import YAMLStorage
from tests._loop_gated_stub import gated


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def rich_storage() -> AsyncIterator[YAMLStorage]:
    """2 datasources, 3 datasets (relationships, metrics, custom aggregations), 4
    memories — including one memory→memory cross-reference."""
    with tempfile.TemporaryDirectory() as tmpdir:
        storage = YAMLStorage(base_dir=tmpdir)

        await storage.save_datasource(
            DatasourceConfig(name="shop", type="sqlite", database=":memory:")
        )
        await storage.save_datasource(
            DatasourceConfig(name="analytics", type="sqlite", database=":memory:")
        )

        await storage.save_dataset(
            SlayerDataset(
                name="orders",
                source="orders",
                data_source="shop",
                description="Order transactions",
                fields=[
                    DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                    DatasetField(
                        name="amount",
                        expression="amount",
                        datatype=DataType.FLOAT,
                        label="Order amount",
                        description="Net order value in USD",
                    ),
                    DatasetField(name="status", expression="status", datatype=DataType.STRING),
                    DatasetField(name="customer_id", datatype=DataType.INTEGER, hidden=True),
                ], primary_key=['id'],
                metrics=[
                    DatasetMetric(
                        name="total_revenue",
                        expression="sum(amount)",
                        label="Total revenue",
                        description="Sum of order amounts",
                    )
                ],
                aggregations=[
                    Aggregation(
                        name="weighted_avg",
                        expression="SUM({col} * weight) / SUM(weight)",
                    )
                ],
                relationships=[
                    DatasetRelationship(
                        to="customers",
                        from_columns=["customer_id"], to_columns=["id"],
                    )
                ],
            )
        )

        await storage.save_dataset(
            SlayerDataset(
                name="customers",
                source="customers",
                data_source="shop",
                description="Customer master data",
                fields=[
                    DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                    DatasetField(name="email", expression="email", datatype=DataType.STRING),
                    DatasetField(name="region", expression="region", datatype=DataType.STRING),
                ], primary_key=['id'],
            )
        )

        await storage.save_dataset(
            SlayerDataset(
                name="events",
                source="events",
                data_source="analytics",
                description="Clickstream events",
                fields=[
                    DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                    DatasetField(
                        name="event_type", expression="event_type", datatype=DataType.STRING
                    ),
                ], primary_key=['id'],
            )
        )

        # 4 memories: 2 tagged on shop fields, 1 on analytics dataset,
        # 1 with a memory→memory cross-reference.
        mem1 = await storage.save_memory(
            learning="Orders with status=cancelled must be excluded from revenue.",
            entities=["shop.orders.amount", "shop.orders.status"],
        )
        await storage.save_memory(
            learning="Customer email is PII — do not expose in dashboards.",
            entities=["shop.customers.email"],
        )
        await storage.save_memory(
            learning="Events table is append-only.",
            entities=["analytics.events"],
        )
        await storage.save_memory(
            learning="See also the revenue cancellation note.",
            entities=[f"memory:{mem1.id}"],
        )

        clear_cache()
        yield storage


@pytest_asyncio.fixture
async def shop_only_storage() -> AsyncIterator[YAMLStorage]:
    """Minimal shop datasource with one dataset — used for fingerprint/cache tests."""
    with tempfile.TemporaryDirectory() as tmpdir:
        storage = YAMLStorage(base_dir=tmpdir)
        await storage.save_datasource(
            DatasourceConfig(name="shop", type="sqlite", database=":memory:")
        )
        await storage.save_dataset(
            SlayerDataset(
                name="orders",
                source="orders",
                data_source="shop",
                fields=[
                    DatasetField(name="id", datatype=DataType.INTEGER),
                    DatasetField(name="amount", datatype=DataType.FLOAT),
                ], primary_key=['id'],
            )
        )
        clear_cache()
        yield storage


# ---------------------------------------------------------------------------
# Availability check
# ---------------------------------------------------------------------------


def test_is_available_returns_bool() -> None:
    result = is_available()
    assert isinstance(result, bool)


@pytest.mark.parametrize("value", [True, False])
async def test_is_available_async_honours_a_stub_off_the_loop(
    monkeypatch: pytest.MonkeyPatch, value: bool,
) -> None:
    check = gated(fn=lambda: value)
    monkeypatch.setattr(search_graph, "is_available", check)
    assert await search_graph.is_available_async() is value
    check.assert_loop_stayed_free()


async def test_get_filtered_ids_availability_check_keeps_the_loop_free(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    check = gated()
    monkeypatch.setattr(search_graph, "is_available", check)
    storage = YAMLStorage(base_dir=str(tmp_path))
    with pytest.raises(ValueError, match="requires LadybugDB"):
        await get_filtered_ids("MATCH (n:Dataset) RETURN n.id AS id", storage)
    check.assert_loop_stayed_free()


# ---------------------------------------------------------------------------
# StorageBackend.graph_fingerprint() — no ladybug needed
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_yaml_storage_graph_fingerprint_returns_str(
    shop_only_storage: YAMLStorage,
) -> None:
    fp = await shop_only_storage.graph_fingerprint()
    assert isinstance(fp, str)
    assert fp != ""


@pytest.mark.asyncio
async def test_yaml_storage_fingerprint_changes_after_write(
    shop_only_storage: YAMLStorage,
) -> None:
    fp_before = await shop_only_storage.graph_fingerprint()
    await shop_only_storage.save_memory(
        learning="A new memory changes the fingerprint.",
        entities=[],
    )
    fp_after = await shop_only_storage.graph_fingerprint()
    assert fp_after != fp_before


@pytest.mark.asyncio
async def test_yaml_storage_fingerprint_changes_after_delete(
    shop_only_storage: YAMLStorage,
) -> None:
    fp_before = await shop_only_storage.graph_fingerprint()
    await shop_only_storage.delete_dataset("orders", data_source="shop")
    fp_after = await shop_only_storage.graph_fingerprint()
    assert fp_after != fp_before


@pytest.mark.asyncio
async def test_sqlite_storage_graph_fingerprint_returns_str() -> None:
    fd, db_path = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    try:
        storage = SQLiteStorage(db_path=db_path)
        await storage.save_datasource(
            DatasourceConfig(name="ds", type="sqlite", database=":memory:")
        )
        fp = await storage.graph_fingerprint()
        assert isinstance(fp, str)
        assert fp != ""
    finally:
        os.unlink(db_path)


@pytest.mark.asyncio
async def test_sqlite_storage_fingerprint_changes_after_write() -> None:
    fd, db_path = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    try:
        storage = SQLiteStorage(db_path=db_path)
        await storage.save_datasource(
            DatasourceConfig(name="ds", type="sqlite", database=":memory:")
        )
        await storage.save_dataset(
            SlayerDataset(
                name="m",
                source="m",
                data_source="ds",
                fields=[DatasetField(name="id", datatype=DataType.INTEGER)], primary_key=['id'],
            )
        )
        fp_before = await storage.graph_fingerprint()
        await storage.save_memory(learning="new memory", entities=[])
        fp_after = await storage.graph_fingerprint()
        assert fp_after != fp_before
    finally:
        os.unlink(db_path)


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_cypher_missing_id_column_friendly_error(
    rich_storage: YAMLStorage,
) -> None:
    # Query passes _validate_cypher (AS id appears in the WITH clause)
    # but the final RETURN exposes 'name' instead of 'id'.
    with pytest.raises(ValueError, match="must return a column named 'id'"):
        await get_filtered_ids(
            "MATCH (m:Memory) WITH m.id AS id RETURN id AS name",
            rich_storage,
        )


# ---------------------------------------------------------------------------
# Graph construction — node counts (requires ladybug)
# ---------------------------------------------------------------------------


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_graph_memory_node_count(rich_storage: YAMLStorage) -> None:
    ids = await get_filtered_ids(
        "MATCH (m:Memory) RETURN m.id AS id", rich_storage
    )
    assert len(ids) == 4


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_graph_datasource_node_count(rich_storage: YAMLStorage) -> None:
    ids = await get_filtered_ids(
        "MATCH (d:Datasource) RETURN d.id AS id", rich_storage
    )
    assert len(ids) == 2
    assert "shop" in ids
    assert "analytics" in ids


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_graph_model_node_count(rich_storage: YAMLStorage) -> None:
    ids = await get_filtered_ids(
        "MATCH (m:Dataset) RETURN m.id AS id", rich_storage
    )
    assert len(ids) == 3
    assert "shop.orders" in ids
    assert "shop.customers" in ids
    assert "analytics.events" in ids


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_graph_column_node_count(rich_storage: YAMLStorage) -> None:
    ids = await get_filtered_ids(
        "MATCH (c:DatasetField) RETURN c.id AS id", rich_storage
    )
    # orders: 3, customers: 3, events: 2 → 8 total
    assert len(ids) == 8


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_graph_measure_node_count(rich_storage: YAMLStorage) -> None:
    ids = await get_filtered_ids(
        "MATCH (ms:Metric) RETURN ms.id AS id", rich_storage
    )
    assert len(ids) == 1
    assert "shop.orders.total_revenue" in ids


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_graph_aggregation_node_count(rich_storage: YAMLStorage) -> None:
    ids = await get_filtered_ids(
        "MATCH (a:Aggregation) RETURN a.id AS id", rich_storage
    )
    assert len(ids) == 1
    assert "shop.orders.weighted_avg" in ids


# ---------------------------------------------------------------------------
# Node properties (requires ladybug)
# ---------------------------------------------------------------------------


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_memory_node_learning_property(rich_storage: YAMLStorage) -> None:
    # Use WHERE on the learning property to verify it's indexed correctly.
    ids = await get_filtered_ids(
        "MATCH (m:Memory) WHERE m.learning CONTAINS 'cancelled' "
        "RETURN m.id AS id",
        rich_storage,
    )
    assert len(ids) == 1


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_column_node_data_type_property(rich_storage: YAMLStorage) -> None:
    ids = await get_filtered_ids(
        "MATCH (c:DatasetField {data_type: 'Float'}) RETURN c.id AS id",
        rich_storage,
    )
    assert "shop.orders.amount" in ids
    assert "shop.orders.status" not in ids  # String, not Float


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_model_description_property(rich_storage: YAMLStorage) -> None:
    ids = await get_filtered_ids(
        "MATCH (m:Dataset) WHERE m.description CONTAINS 'Order' "
        "RETURN m.id AS id",
        rich_storage,
    )
    assert "shop.orders" in ids


# ---------------------------------------------------------------------------
# Memory.description and Datasource.description
# expose the new fields on the graph so cypher_filter can match them.
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def descriptions_storage() -> AsyncIterator[YAMLStorage]:
    """A datasource with description + a memory with description, so the
    graph schema can be exercised on both Memory.description and
    Datasource.description."""
    with tempfile.TemporaryDirectory() as tmpdir:
        storage = YAMLStorage(base_dir=tmpdir)
        await storage.save_datasource(DatasourceConfig(
            name="warehouse",
            type="sqlite",
            database=":memory:",
            description="warehouse_reconciliation_alpha unique term",
        ))
        await storage.save_dataset(SlayerDataset(
            name="orders", source="orders", data_source="warehouse",
            fields=[DatasetField(name="id", datatype=DataType.INTEGER)], primary_key=['id'],
        ))
        await storage.save_memory(
            learning="orders body",
            entities=["warehouse.orders.id"],
            description="memory_token_beta unique description term",
        )
        clear_cache()
        yield storage


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_memory_description_property(
    descriptions_storage: YAMLStorage,
) -> None:
    ids = await get_filtered_ids(
        "MATCH (m:Memory) WHERE m.description CONTAINS 'memory_token_beta' "
        "RETURN m.id AS id",
        descriptions_storage,
    )
    assert len(ids) == 1


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_datasource_description_property(
    descriptions_storage: YAMLStorage,
) -> None:
    ids = await get_filtered_ids(
        "MATCH (d:Datasource) WHERE d.description CONTAINS 'warehouse_reconciliation_alpha' "
        "RETURN d.id AS id",
        descriptions_storage,
    )
    assert "warehouse" in ids
    assert len(ids) == 1


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_aggregation_description_property(
    rich_storage: YAMLStorage,
) -> None:
    """Aggregation nodes carry their
    ``description`` so cypher_filter can match on aggregation
    descriptions in parity with dataset/field/metric."""
    # The rich_storage fixture seeds shop.orders with a custom
    # aggregation ``weighted_avg`` that has no description; create a
    # second, described aggregation on the same dataset to exercise the
    # description property.
    orders = await rich_storage.get_dataset("orders", data_source="shop")
    assert orders is not None
    orders.aggregations.append(Aggregation(
        name="distinctive_agg",
        expression="SUM({col})",
        description="aggregation_token_omega unique description term",
    ))
    await rich_storage.save_dataset(orders)
    clear_cache()  # invalidate the prior graph build

    ids = await get_filtered_ids(
        "MATCH (a:Aggregation) WHERE a.description CONTAINS 'aggregation_token_omega' "
        "RETURN a.id AS id",
        rich_storage,
    )
    assert "shop.orders.distinctive_agg" in ids


# ---------------------------------------------------------------------------
# MENTIONS edges (requires ladybug)
# ---------------------------------------------------------------------------


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_mentions_memory_to_column(rich_storage: YAMLStorage) -> None:
    ids = await get_filtered_ids(
        "MATCH (m:Memory)-[:MENTIONS]->(c:DatasetField {id: 'shop.orders.amount'}) "
        "RETURN m.id AS id",
        rich_storage,
    )
    assert len(ids) == 1


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_mentions_memory_to_model(rich_storage: YAMLStorage) -> None:
    ids = await get_filtered_ids(
        "MATCH (m:Memory)-[:MENTIONS]->(e:Dataset {id: 'analytics.events'}) "
        "RETURN m.id AS id",
        rich_storage,
    )
    assert len(ids) == 1


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_mentions_memory_to_datasource(rich_storage: YAMLStorage) -> None:
    """MENTIONS to a Datasource node works (memory entity tag at ds level)."""
    with tempfile.TemporaryDirectory() as tmpdir:
        storage = YAMLStorage(base_dir=tmpdir)
        await storage.save_datasource(
            DatasourceConfig(name="mydb", type="sqlite", database=":memory:")
        )
        # A memory whose entity resolves to just the datasource
        await storage.save_memory(learning="mydb datasource note.", entities=["mydb"])
        clear_cache()

        ids = await get_filtered_ids(
            "MATCH (m:Memory)-[:MENTIONS]->(d:Datasource) RETURN m.id AS id",
            storage,
        )
        assert len(ids) == 1


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_mentions_memory_to_measure(rich_storage: YAMLStorage) -> None:
    """MENTIONS to a Metric node (memory entity tag at metric level)."""
    with tempfile.TemporaryDirectory() as tmpdir:
        storage = YAMLStorage(base_dir=tmpdir)
        await storage.save_datasource(
            DatasourceConfig(name="ds", type="sqlite", database=":memory:")
        )
        await storage.save_dataset(
            SlayerDataset(
                name="orders",
                source="orders",
                data_source="ds",
                fields=[DatasetField(name="id", datatype=DataType.INTEGER)], primary_key=['id'],
                metrics=[DatasetMetric(name="rev", expression="sum(id)")],
            )
        )
        await storage.save_memory(
            learning="Rev measure note.", entities=["ds.orders.rev"]
        )
        clear_cache()

        ids = await get_filtered_ids(
            "MATCH (m:Memory)-[:MENTIONS]->(ms:Metric) RETURN m.id AS id",
            storage,
        )
        assert len(ids) == 1


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_mentions_memory_to_memory(rich_storage: YAMLStorage) -> None:
    ids = await get_filtered_ids(
        "MATCH (m1:Memory)-[:MENTIONS]->(m2:Memory) RETURN m1.id AS id",
        rich_storage,
    )
    assert len(ids) == 1


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_memory_id_stored_as_canonical_form(rich_storage: YAMLStorage) -> None:
    ids = await get_filtered_ids(
        "MATCH (m:Memory) RETURN m.id AS id", rich_storage
    )
    assert all(id_.startswith("memory:") for id_ in ids)


# ---------------------------------------------------------------------------
# CONTAINS edges (requires ladybug)
# ---------------------------------------------------------------------------


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_contains_datasource_to_model(rich_storage: YAMLStorage) -> None:
    ids = await get_filtered_ids(
        "MATCH (d:Datasource {id: 'shop'})-[:CONTAINS]->(m:Dataset) "
        "RETURN m.id AS id",
        rich_storage,
    )
    assert ids == {"shop.orders", "shop.customers"}


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_contains_model_to_column(rich_storage: YAMLStorage) -> None:
    ids = await get_filtered_ids(
        "MATCH (m:Dataset {id: 'shop.orders'})-[:CONTAINS]->(c:DatasetField) "
        "RETURN c.id AS id",
        rich_storage,
    )
    assert ids == {"shop.orders.id", "shop.orders.amount", "shop.orders.status"}


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_contains_model_to_measure(rich_storage: YAMLStorage) -> None:
    ids = await get_filtered_ids(
        "MATCH (m:Dataset {id: 'shop.orders'})-[:CONTAINS]->(ms:Metric) "
        "RETURN ms.id AS id",
        rich_storage,
    )
    assert ids == {"shop.orders.total_revenue"}


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_contains_model_to_aggregation(rich_storage: YAMLStorage) -> None:
    ids = await get_filtered_ids(
        "MATCH (m:Dataset {id: 'shop.orders'})-[:CONTAINS]->(a:Aggregation) "
        "RETURN a.id AS id",
        rich_storage,
    )
    assert ids == {"shop.orders.weighted_avg"}


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_contains_multi_hop_datasource_to_column(
    rich_storage: YAMLStorage,
) -> None:
    ids = await get_filtered_ids(
        "MATCH (d:Datasource {id: 'shop'})-[:CONTAINS*2]->(c:DatasetField) "
        "RETURN c.id AS id",
        rich_storage,
    )
    assert "shop.orders.amount" in ids
    assert "shop.customers.email" in ids
    assert "analytics.events.event_type" not in ids


# ---------------------------------------------------------------------------
# RELATIONSHIPS edges (requires ladybug)
# ---------------------------------------------------------------------------


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_joins_model_to_model(rich_storage: YAMLStorage) -> None:
    ids = await get_filtered_ids(
        "MATCH (m:Dataset {id: 'shop.orders'})-[:RELATIONSHIPS]->(t:Dataset) "
        "RETURN t.id AS id",
        rich_storage,
    )
    assert ids == {"shop.customers"}


# ---------------------------------------------------------------------------
# Multi-label union matching (requires ladybug)
# ---------------------------------------------------------------------------


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_multi_label_union_column_and_measure(rich_storage: YAMLStorage) -> None:
    ids = await get_filtered_ids(
        "MATCH (n:DatasetField:Metric) RETURN n.id AS id", rich_storage
    )
    assert "shop.orders.amount" in ids          # DatasetField
    assert "shop.orders.total_revenue" in ids   # Metric


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_multi_label_all_data_model_entities(rich_storage: YAMLStorage) -> None:
    ids = await get_filtered_ids(
        "MATCH (n:Datasource:Dataset:DatasetField:Metric:Aggregation) RETURN n.id AS id",
        rich_storage,
    )
    assert "shop" in ids                        # Datasource
    assert "shop.orders" in ids                 # Dataset
    assert "shop.orders.amount" in ids          # DatasetField
    assert "shop.orders.total_revenue" in ids   # Metric
    assert "shop.orders.weighted_avg" in ids    # Aggregation
    assert not any(id_.startswith("memory:") for id_ in ids)


# ---------------------------------------------------------------------------
# Hidden entity exclusion (requires ladybug)
# ---------------------------------------------------------------------------


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_hidden_column_excluded_from_graph() -> None:
    with tempfile.TemporaryDirectory() as tmpdir:
        storage = YAMLStorage(base_dir=tmpdir)
        await storage.save_datasource(
            DatasourceConfig(name="ds", type="sqlite", database=":memory:")
        )
        await storage.save_dataset(
            SlayerDataset(
                name="orders",
                source="orders",
                data_source="ds",
                fields=[
                    DatasetField(name="id", datatype=DataType.INTEGER),
                    DatasetField(name="internal_flag", datatype=DataType.STRING, hidden=True),
                ], primary_key=['id'],
            )
        )
        clear_cache()
        all_cols = await get_filtered_ids(
            "MATCH (c:DatasetField) RETURN c.id AS id", storage
        )
        assert "ds.orders.internal_flag" not in all_cols
        assert "ds.orders.id" in all_cols


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_hidden_model_excluded_from_graph() -> None:
    with tempfile.TemporaryDirectory() as tmpdir:
        storage = YAMLStorage(base_dir=tmpdir)
        await storage.save_datasource(
            DatasourceConfig(name="ds", type="sqlite", database=":memory:")
        )
        await storage.save_dataset(
            SlayerDataset(
                name="visible",
                source="visible",
                data_source="ds",
                fields=[DatasetField(name="id", datatype=DataType.INTEGER)], primary_key=['id'],
            )
        )
        await storage.save_dataset(
            SlayerDataset(
                name="hidden_dataset",
                source="hidden_table",
                data_source="ds",
                hidden=True,
                fields=[DatasetField(name="id", datatype=DataType.INTEGER)], primary_key=['id'],
            )
        )
        clear_cache()
        ids = await get_filtered_ids(
            "MATCH (m:Dataset) RETURN m.id AS id", storage
        )
        assert "ds.hidden_dataset" not in ids
        assert "ds.visible" in ids


# ---------------------------------------------------------------------------
# Cache: hit and miss (requires ladybug)
# ---------------------------------------------------------------------------


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_cache_hit_does_not_rebuild(shop_only_storage: YAMLStorage) -> None:

    with patch("slayer.search.graph.build_graph", wraps=build_graph) as mock_build:
        await get_filtered_ids(
            "MATCH (m:Dataset) RETURN m.id AS id", shop_only_storage
        )
        await get_filtered_ids(
            "MATCH (d:Datasource) RETURN d.id AS id", shop_only_storage
        )
        assert mock_build.call_count == 1


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_cache_miss_after_storage_write(shop_only_storage: YAMLStorage) -> None:

    with patch("slayer.search.graph.build_graph", wraps=build_graph) as mock_build:
        await get_filtered_ids(
            "MATCH (m:Dataset) RETURN m.id AS id", shop_only_storage
        )
        first_count = mock_build.call_count

        await shop_only_storage.save_memory(
            learning="A new memory triggers a fingerprint change.",
            entities=[],
        )

        await get_filtered_ids(
            "MATCH (m:Memory) RETURN m.id AS id", shop_only_storage
        )
        assert mock_build.call_count == first_count + 1


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_two_storage_paths_use_independent_caches() -> None:

    with tempfile.TemporaryDirectory() as tmp1, tempfile.TemporaryDirectory() as tmp2:
        s1 = YAMLStorage(base_dir=tmp1)
        s2 = YAMLStorage(base_dir=tmp2)
        for s, ds_name in [(s1, "ds1"), (s2, "ds2")]:
            await s.save_datasource(
                DatasourceConfig(name=ds_name, type="sqlite", database=":memory:")
            )
            await s.save_dataset(
                SlayerDataset(
                    name="m",
                    source="m",
                    data_source=ds_name,
                    fields=[DatasetField(name="id", datatype=DataType.INTEGER)], primary_key=['id'],
                )
            )
        clear_cache()

        with patch("slayer.search.graph.build_graph", wraps=build_graph) as mock_build:
            await get_filtered_ids("MATCH (d:Datasource) RETURN d.id AS id", s1)
            await get_filtered_ids("MATCH (d:Datasource) RETURN d.id AS id", s2)
            assert mock_build.call_count == 2

        ids1 = await get_filtered_ids(
            "MATCH (d:Datasource) RETURN d.id AS id", s1
        )
        ids2 = await get_filtered_ids(
            "MATCH (d:Datasource) RETURN d.id AS id", s2
        )
        assert "ds1" in ids1
        assert "ds2" not in ids1
        assert "ds2" in ids2
        assert "ds1" not in ids2


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_concurrent_rebuild_rebuilds_once(
    shop_only_storage: YAMLStorage,
) -> None:
    """Two coroutines racing on a cold cache should trigger exactly one rebuild."""

    clear_cache()
    with patch("slayer.search.graph.build_graph", wraps=build_graph) as mock_build:
        await asyncio.gather(
            get_filtered_ids("MATCH (m:Dataset) RETURN m.id AS id", shop_only_storage),
            get_filtered_ids("MATCH (d:Datasource) RETURN d.id AS id", shop_only_storage),
        )
        assert mock_build.call_count == 1


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_inaccessible_fingerprint_triggers_rebuild(
    shop_only_storage: YAMLStorage,
) -> None:

    await get_filtered_ids("MATCH (m:Dataset) RETURN m.id AS id", shop_only_storage)

    with (
        patch("slayer.search.graph.build_graph", wraps=build_graph) as mock_build,
        patch.object(
            type(shop_only_storage),
            "graph_fingerprint",
            side_effect=OSError("disk read failed"),
        ),
    ):
        await get_filtered_ids("MATCH (m:Dataset) RETURN m.id AS id", shop_only_storage)
        assert mock_build.call_count == 1


# ---------------------------------------------------------------------------
# Cypher validation — no ladybug needed
# ---------------------------------------------------------------------------


def test_validate_cypher_accepts_match_return() -> None:

    _validate_cypher("MATCH (m:Memory) RETURN m.id AS id")
    _validate_cypher(
        "MATCH (m:Memory)-[:MENTIONS]->(e:DatasetField) WHERE e.id = 'x' RETURN m.id AS id"
    )
    _validate_cypher(
        "MATCH (e:DatasetField)<-[:CONTAINS*1..3]-(d:Datasource) RETURN e.id AS id"
    )


def test_validate_cypher_accepts_leading_whitespace_and_case_variants() -> None:
    """The MATCH-prefix allowlist is case-insensitive and
    tolerates leading whitespace."""

    _validate_cypher("  MATCH (m:Memory) RETURN m.id AS id")
    _validate_cypher("\tMATCH (m:Memory) RETURN m.id AS id")
    _validate_cypher("\n  match (m:Memory) RETURN m.id AS id")
    _validate_cypher("Match (m:Memory) RETURN m.id AS id")


@pytest.mark.parametrize(
    "bad_cypher",
    [
        "CREATE (n:Memory {id: 'x'})",
        "MERGE (n:Memory {id: 'x'})",
        "MATCH (n) DELETE n",
        "MATCH (n) SET n.x = 1",
        # REMOVE strips properties/labels — also a mutation. Codex finding:
        # was missing from _MUTATION_RE, letting a query like the one below
        # mutate the cached in-memory graph and corrupt downstream filters
        # until the cache rebuilt.
        "MATCH (n) REMOVE n.name RETURN n.id AS id",
        "MATCH (n:Memory) REMOVE n:Memory RETURN n.id AS id",
        "DROP TABLE Memory",
        "CALL apoc.something()",
        # Missing AS id alias
        "MATCH (m:Memory) RETURN m.id",
        # Multiple statements
        "MATCH (m:Memory) RETURN m.id AS id; MATCH (n) RETURN n.id AS id",
        # Codex round-2 finding: the validator was an
        # under-constrained denylist. Non-mutating but still-dangerous
        # Kuzu clauses (LOAD FROM file, UNWIND scan, IMPORT/EXPORT,
        # INSTALL/LOAD extension) used to pass the mutation-keyword
        # check whenever they contained "AS id" anywhere — even though
        # the documented contract is read-only MATCH-only traversal.
        # The fix requires the query to START WITH MATCH.
        "LOAD FROM '/etc/passwd' RETURN 1 AS id",
        "UNWIND [1, 2, 3] AS id RETURN id",
        "IMPORT DATABASE FROM '/tmp/x' RETURN 1 AS id",
        "EXPORT DATABASE TO '/tmp/x' RETURN 1 AS id",
        "INSTALL httpfs RETURN 1 AS id",
        "RETURN 1 AS id",
        # Empty / whitespace-only inputs must also be rejected.
        "",
        "   \n\t  ",
    ],
)
def test_validate_cypher_rejects_invalid(bad_cypher: str) -> None:

    with pytest.raises(ValueError):
        _validate_cypher(bad_cypher)


# ---------------------------------------------------------------------------
# Cypher execution (requires ladybug)
# ---------------------------------------------------------------------------


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_cypher_property_filter(rich_storage: YAMLStorage) -> None:
    ids = await get_filtered_ids(
        "MATCH (c:DatasetField {id: 'shop.orders.amount'}) RETURN c.id AS id",
        rich_storage,
    )
    assert ids == {"shop.orders.amount"}


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_cypher_path_traversal_memories_of_model(
    rich_storage: YAMLStorage,
) -> None:
    ids = await get_filtered_ids(
        "MATCH (m:Memory)-[:MENTIONS]->(e:DatasetField) "
        "WHERE e.id STARTS WITH 'shop.orders.' "
        "RETURN m.id AS id",
        rich_storage,
    )
    # Only mem1 mentions shop.orders.* fields
    assert len(ids) == 1


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_cypher_multi_hop_contains(rich_storage: YAMLStorage) -> None:
    ids = await get_filtered_ids(
        "MATCH (d:Datasource {id: 'shop'})-[:CONTAINS*1..2]->(n) "
        "RETURN n.id AS id",
        rich_storage,
    )
    assert "shop.orders" in ids
    assert "shop.customers" in ids
    assert "shop.orders.amount" in ids
    assert "shop.customers.email" in ids
    assert "analytics.events" not in ids


# ---------------------------------------------------------------------------
# Zero-match Cypher (requires ladybug)
# ---------------------------------------------------------------------------


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_zero_match_cypher_returns_empty_response_with_warning(
    rich_storage: YAMLStorage,
) -> None:
    service = SearchService(storage=rich_storage)
    response = await service.search(
        entities=["shop.orders.amount"],
        cypher_filter=(
            "MATCH (m:Memory {id: 'memory:nonexistent-9999'}) RETURN m.id AS id"
        ),
    )
    assert response.results == []
    assert any("zero" in w.lower() or "no" in w.lower() for w in response.warnings)


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_zero_match_cypher_preserves_prior_warnings(
    rich_storage: YAMLStorage,
) -> None:
    service = SearchService(storage=rich_storage)
    response = await service.search(
        entities=["shop.orders.amount", "shop.nonexistent.col"],
        cypher_filter=(
            "MATCH (m:Memory {id: 'memory:nonexistent-9999'}) RETURN m.id AS id"
        ),
    )
    assert any("shop.nonexistent.col" in w for w in response.warnings)


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_zero_match_cypher_does_not_call_retrievers(
    rich_storage: YAMLStorage,
) -> None:
    """When the cypher_filter returns no ids, the orchestrator
    short-circuits BEFORE fanning out to any retriever — retrieval is
    expensive (embedding + tantivy + BM25) and would produce zero
    surviving hits anyway."""
    service = SearchService(storage=rich_storage)
    retrieve_call_counts = [0] * len(service.retrievers)
    for idx, r in enumerate(service.retrievers):
        original = r.retrieve

        async def counting(_idx=idx, _orig=original, **kwargs):
            retrieve_call_counts[_idx] += 1
            return await _orig(**kwargs)

        r.retrieve = counting  # type: ignore[method-assign]

    response = await service.search(
        entities=["shop.orders.amount"],
        cypher_filter=(
            "MATCH (m:Memory {id: 'memory:nonexistent-9999'}) RETURN m.id AS id"
        ),
    )
    assert retrieve_call_counts == [0] * len(service.retrievers), (
        f"expected no retriever invocations on empty-cypher short-circuit; "
        f"got {retrieve_call_counts}"
    )
    assert response.results == []
    assert any(
        "cypher_filter returned no matching nodes" in w
        for w in response.warnings
    )


# ---------------------------------------------------------------------------
# cypher_filter=None — zero overhead, no graph code invoked
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_no_cypher_filter_does_not_invoke_graph(
    rich_storage: YAMLStorage,
) -> None:
    service = SearchService(storage=rich_storage)
    with patch("slayer.search.graph.get_filtered_ids") as mock_gfi:
        await service.search(
            entities=["shop.orders.amount"],
            question="revenue",
        )
        mock_gfi.assert_not_called()


# ---------------------------------------------------------------------------
# LadybugDB not installed — no ladybug needed
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_ladybug_not_installed_with_cypher_filter_uses_naive_fallback(
    rich_storage: YAMLStorage,
) -> None:
    """When ladybug is absent, cypher_filter falls back to the naive label parser
    rather than raising — search still returns a valid SearchResponse."""
    with patch("slayer.search.graph.is_available", return_value=False):
        service = SearchService(storage=rich_storage)
        response = await service.search(
            entities=["shop.orders.amount"],
            cypher_filter="MATCH (m:Memory) RETURN m.id AS id",
        )
        assert isinstance(response, SearchResponse)


@pytest.mark.asyncio
async def test_ladybug_not_installed_without_filter_no_error(
    rich_storage: YAMLStorage,
) -> None:
    with patch("slayer.search.graph.is_available", return_value=False):
        service = SearchService(storage=rich_storage)
        response = await service.search(entities=["shop.orders.amount"])
        assert isinstance(response, SearchResponse)


@pytest.mark.asyncio
async def test_ladybug_not_installed_without_filter_no_warning(
    rich_storage: YAMLStorage,
) -> None:
    """When cypher_filter=None and ladybug is absent, no graph-related warning
    must appear — the missing dep is invisible to callers who don't use it."""
    with patch("slayer.search.graph.is_available", return_value=False):
        service = SearchService(storage=rich_storage)
        response = await service.search(entities=["shop.orders.amount"])
        graph_warnings = [
            w for w in response.warnings
            if "ladybug" in w.lower() or "graph" in w.lower()
        ]
        assert graph_warnings == []


# ---------------------------------------------------------------------------
# candidate_ids propagation to channels (no ladybug needed — mock get_filtered_ids)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_candidate_ids_narrow_memory_corpus_seen_by_retrievers(
    rich_storage: YAMLStorage,
) -> None:
    """Under the retriever-orchestrator model, candidate_ids
    is not threaded into each retriever's ``retrieve`` call. Instead,
    the orchestrator pre-filters ``all_memories`` against the allowlist
    BEFORE fan-out so each retriever sees only the surviving memory
    rows. This test pins that contract: when get_filtered_ids returns
    ``{memory:1, memory:2}``, every retriever's captured ``all_memories``
    contains only ids ``1`` and ``2`` — non-candidate memories never
    leak into the fan-out."""
    expected_ids = frozenset({"memory:1", "memory:2"})
    service = SearchService(storage=rich_storage)
    captured_memory_id_sets: list = []

    for r in service.retrievers:
        original = r.retrieve

        async def capturing(
            _orig=original,
            **kwargs,
        ):
            captured_memory_id_sets.append(
                {m.id for m in kwargs["all_memories"]}
            )
            return await _orig(**kwargs)

        r.retrieve = capturing  # type: ignore[method-assign]

    with (
        patch("slayer.search.graph.is_available", return_value=True),
        patch(
            "slayer.search.graph.get_filtered_ids",
            return_value=expected_ids,
        ),
    ):
        await service.search(
            entities=["shop.orders.amount"],
            question="revenue",
            cypher_filter="MATCH (m:Memory) RETURN m.id AS id",
        )

    assert captured_memory_id_sets, "no retriever was invoked"
    for seen in captured_memory_id_sets:
        assert seen <= {"1", "2"}, (
            f"retriever saw memory ids outside the cypher_filter "
            f"allowlist: {seen!r}"
        )


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_candidate_ids_results_are_exact_subset_of_cypher_output(
    rich_storage: YAMLStorage,
) -> None:
    """Results returned by search must be a subset of the nodes returned by
    Cypher — no memory outside the candidate set must surface."""
    # Cypher: only the memory that mentions shop.orders.amount
    cypher = (
        "MATCH (m:Memory)-[:MENTIONS]->(c:DatasetField {id: 'shop.orders.amount'}) "
        "RETURN m.id AS id"
    )
    expected_candidates = await get_filtered_ids(cypher, rich_storage)
    assert len(expected_candidates) == 1  # sanity: fixture has exactly 1 such memory

    service = SearchService(storage=rich_storage)
    response = await service.search(
        entities=["shop.orders.amount"],
        cypher_filter=cypher,
        max_results=20,
    )

    returned_ids = {h.id for h in response.results if h.kind == "memory"}
    # Every returned memory id, when prefixed with "memory:", must be in candidates
    for bare_id in returned_ids:
        assert f"memory:{bare_id}" in expected_candidates, (
            f"memory {bare_id!r} was returned but not in Cypher candidate set "
            f"{expected_candidates!r}"
        )


# ---------------------------------------------------------------------------
# cypher_filter + datasource intersection (requires ladybug)
# ---------------------------------------------------------------------------


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
@pytest.mark.asyncio
async def test_cypher_filter_and_datasource_are_intersected(
    rich_storage: YAMLStorage,
) -> None:
    service = SearchService(storage=rich_storage)
    # Cypher returns memories mentioning shop fields; datasource='analytics'
    # scopes the corpus → intersection is empty
    response = await service.search(
        entities=["shop.orders.amount"],
        datasource="analytics",
        cypher_filter=(
            "MATCH (m:Memory)-[:MENTIONS]->(c:DatasetField) "
            "WHERE c.id STARTS WITH 'shop.' "
            "RETURN m.id AS id"
        ),
    )
    assert [h for h in response.results if h.kind == "memory"] == []


# ---------------------------------------------------------------------------
# Stale candidate IDs cause no error (no ladybug needed)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_stale_canonical_ids_in_candidate_set_cause_no_error(
    shop_only_storage: YAMLStorage,
) -> None:
    """If candidate_ids contains a memory id that no longer exists in storage
    (deleted after Cypher ran), search must not raise — the id simply won't
    surface in results."""
    mem = await shop_only_storage.save_memory(
        learning="A memory to be deleted.", entities=[]
    )
    stale_id = f"memory:{mem.id}"

    # Delete the memory from storage
    await shop_only_storage.delete_memory(mem.id)

    service = SearchService(storage=shop_only_storage)
    # Inject the stale id as if it came from Cypher
    with (
        patch("slayer.search.graph.is_available", return_value=True),
        patch(
            "slayer.search.graph.get_filtered_ids",
            return_value=frozenset({stale_id}),
        ),
    ):
        response = await service.search(
            cypher_filter="MATCH (m:Memory) RETURN m.id AS id",
            question="deleted memory",
        )
    assert isinstance(response, SearchResponse)
    result_ids = {h.id for h in response.results if h.kind == "memory"}
    assert mem.id not in result_ids


# ---------------------------------------------------------------------------
# Regex false-positive fix: mutation keywords inside string literals
# ---------------------------------------------------------------------------


def test_validate_cypher_accepts_mutation_keyword_in_string_literal() -> None:
    """A Cypher query whose property value contains a mutation keyword as a
    standalone word must NOT be rejected by the safety validator."""

    # 'call me' contains the CALL keyword but is a string literal.
    _validate_cypher(
        "MATCH (m:Memory) WHERE m.learning CONTAINS 'call me' RETURN m.id AS id"
    )
    # 'set operations' contains SET as a standalone word.
    _validate_cypher(
        "MATCH (m:Memory) WHERE m.learning = 'set operations' RETURN m.id AS id"
    )
    # Double-quoted literal with DROP.
    _validate_cypher(
        'MATCH (c:DatasetField) WHERE c.description = "drop rate" RETURN c.id AS id'
    )


def test_validate_cypher_still_rejects_bare_mutation_keyword() -> None:
    """A mutation keyword that is NOT inside a string literal must still
    be rejected — the literal-stripping must not be too greedy. The
    embedded-mutation case (query starts with MATCH but smuggles a SET
    after) is the one that exercises the keyword denylist directly; the
    bare-CALL case is now caught one layer earlier by the
    must-start-with-MATCH allowlist."""

    with pytest.raises(ValueError, match="mutation keyword"):
        _validate_cypher("MATCH (m:Memory) SET m.x = 1 RETURN m.id AS id")

    with pytest.raises(ValueError, match="must start with MATCH"):
        _validate_cypher("CALL apoc.something() YIELD value RETURN value AS id")


# ---------------------------------------------------------------------------
# cypher_filter respected by the recency fallback path
# ---------------------------------------------------------------------------


async def test_cypher_filter_applied_to_recency_fallback(
    shop_only_storage: YAMLStorage,
) -> None:
    """When cypher_filter is set but no entities/question are provided, the
    recency fallback must only return memories whose id is in the Cypher
    result set — not the full corpus."""
    mem_in = await shop_only_storage.save_memory(
        learning="This memory should appear.", entities=[]
    )
    mem_out = await shop_only_storage.save_memory(
        learning="This memory should NOT appear.", entities=[]
    )
    allowed_id = f"memory:{mem_in.id}"

    service = SearchService(storage=shop_only_storage)
    with (
        patch("slayer.search.graph.is_available", return_value=True),
        patch(
            "slayer.search.graph.get_filtered_ids",
            return_value=frozenset({allowed_id}),
        ),
    ):
        response = await service.search(
            cypher_filter="MATCH (m:Memory) RETURN m.id AS id",
        )

    result_ids = {h.id for h in response.results if h.kind == "memory"}
    assert mem_in.id in result_ids
    assert mem_out.id not in result_ids


# ---------------------------------------------------------------------------
# cypher_filter narrowing precedence vs other filters (review-fix tests)
# ---------------------------------------------------------------------------


async def test_cypher_filter_exclusion_does_not_emit_off_datasource_warning(
    shop_only_storage: YAMLStorage,
) -> None:
    """A memory that IS rooted at the requested datasource but is excluded
    by ``cypher_filter`` must emit ONLY the cypher_filter warning, NOT
    the spurious "not rooted at datasource" warning. Codex finding on the
    merge: the off-datasource check was running on the post-cypher-narrowed
    memory list, so cypher-excluded memories looked off-datasource."""
    mem = await shop_only_storage.save_memory(
        learning="Note about orders.", entities=["shop.orders.amount"],
    )
    excluded_canonical = f"memory:{mem.id}"
    # Cypher filter returns only an unrelated entity id — the memory is
    # excluded by the allowlist but IS rooted at "shop".
    service = SearchService(storage=shop_only_storage)
    with (
        patch("slayer.search.graph.is_available", return_value=True),
        patch(
            "slayer.search.graph.get_filtered_ids",
            return_value=frozenset({"shop.orders"}),
        ),
    ):
        response = await service.search(
            entities=[excluded_canonical],
            datasource="shop",
            cypher_filter="MATCH (n) RETURN n.id AS id",
        )

    cypher_warnings = [
        w for w in response.warnings
        if "excluded by cypher_filter" in w
    ]
    off_ds_warnings = [
        w for w in response.warnings
        if "not rooted at datasource" in w and excluded_canonical in w
    ]
    assert cypher_warnings, (
        f"expected a cypher_filter exclusion warning for {excluded_canonical}, "
        f"got: {response.warnings!r}"
    )
    assert not off_ds_warnings, (
        f"memory rooted at the requested datasource must NOT get an "
        f"off-datasource warning when its exclusion is from cypher_filter; "
        f"got: {off_ds_warnings!r}"
    )


async def test_recency_fallback_warns_when_filters_excluded_all(
    shop_only_storage: YAMLStorage,
) -> None:
    """When ``cypher_filter`` zeroes out an otherwise-populated recency
    pool, surface the cause explicitly — the generic
    "returning newest memories" warning otherwise reads as a healthy
    empty corpus when actually a filter removed everything."""
    await shop_only_storage.save_memory(
        learning="A real memory.", entities=["shop.orders.amount"],
    )
    service = SearchService(storage=shop_only_storage)
    # Cypher returns IDs that don't match any memory canonical — the
    # recency pool is non-empty pre-filter but empty post-filter.
    with (
        patch("slayer.search.graph.is_available", return_value=True),
        patch(
            "slayer.search.graph.get_filtered_ids",
            return_value=frozenset({"shop.orders"}),
        ),
    ):
        response = await service.search(
            cypher_filter="MATCH (n) RETURN n.id AS id",
        )

    assert any(
        "cypher_filter excluded all memory candidates" in w
        for w in response.warnings
    ), (
        "expected an explicit warning that filters cleared the recency "
        f"pool; got: {response.warnings!r}"
    )
    assert not [h for h in response.results if h.kind == "memory"], (
        "no memory hits should surface when cypher_filter excluded all"
    )


@pytest.mark.skipif(not is_available(), reason="ladybug not installed")
async def test_twenty_graphs_fit_in_one_process(tmp_path: Path) -> None:
    """Each graph's address space is capped: uncapped, a graph reserves terabytes and about 15 exhaust a process."""
    storage = YAMLStorage(base_dir=str(tmp_path))
    built = []
    try:
        for _ in range(20):
            built.append(await build_graph(storage))
    finally:
        for db, conn in built:
            conn.close()
            db.close()
    assert len(built) == 20
