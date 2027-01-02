"""SLayer emits no colon text (spec: aggregations/functional-form › SLayer emits only the functional spelling)."""

from __future__ import annotations

import re
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest

from slayer.core.enums import DataType, JoinType
from slayer.core.models import DatasetField, DatasetRelationship, DatasetMetric, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.core.syntax import canonical_metric_text, parse_expr
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.live_schema.broken_dependents import _Dependent, _probe
from slayer.memories.resolver import _field_entity_tokens, _expression_entity_tokens, extract_entities_from_query
from slayer.memories.service import MemoryService
from slayer.storage.yaml_storage import YAMLStorage
from tests._dev1920_fixtures import DS, StoreFactory, make_store  # noqa: F401 — fixture
from tests._engine_helpers import owned_query_engine
from tests._slayer_sql_fixtures import converted
from tests.facade._served_catalog import add_datasets

_STRING_LITERAL = re.compile(r"'(?:[^']|'')*'")
_COLON_SPAN = re.compile(r"[\w*\"]:[A-Za-z_]")


def _has_colon_span(text: str) -> bool:
    return _COLON_SPAN.search(_STRING_LITERAL.sub("''", text)) is not None


class TestCanonicalText:
    @pytest.mark.parametrize("text", [
        "sum(amount)", "count(*)", "count(customers.*)", "sum(customers.regions.population)",
        "percentile(price, p=0.9)", "last(balance, updated_at)", "sum(amount, window='30d')",
    ])
    def test_single_aggregation_renders_as_written(self, text: str) -> None:
        assert canonical_metric_text(parse_expr(text)) == text

    @pytest.mark.parametrize("text", [
        "sum(amount) / count(*)", "cumsum(sum(amount))", "sum(amount) FILTER (WHERE status = 'paid')",
        "rank(sum(amount), direction='desc')", "sum(amount, partition_by=region)",
        "case when sum(amount, partition_by=customer_id) > 50 then 'high' else 'other' end",
        "sum(amount::INT) / max(price)",
    ])
    def test_renders_functional_and_round_trips(self, text: str) -> None:
        rendered = canonical_metric_text(parse_expr(text))
        assert not _has_colon_span(rendered), rendered
        assert parse_expr(rendered) == parse_expr(text)


def _jaffle(*, configured: bool) -> list[SlayerDataset]:
    """``orders`` → ``customers``, and → ``stores`` when ``configured``."""
    relationships = [DatasetRelationship.model_validate({
        "to": "customers", "from_columns": ["customer_id"], "to_columns": ["id"], "cardinality": "many_to_one"})]
    if configured:
        relationships.append(DatasetRelationship(to="stores", from_columns=["store_id"], to_columns=["id"],
                                                 join_type=JoinType.LEFT))
    orders = SlayerDataset(
        name="orders", data_source="jaffle", source="orders",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="customer_id", datatype=DataType.INTEGER),
            DatasetField(name="store_id", datatype=DataType.INTEGER),
            DatasetField(name="revenue", datatype=DataType.FLOAT),
            DatasetField(name="status", datatype=DataType.STRING),
        ], primary_key=['id'],
        metrics=[DatasetMetric(name="aov", expression="sum(revenue) / count(*)", datatype=DataType.FLOAT)],
        relationships=relationships,
    )
    customers = SlayerDataset(
        name="customers", data_source="jaffle", source="customers",
        fields=[DatasetField(name="id", datatype=DataType.INTEGER), DatasetField(name="region", datatype=DataType.STRING)], primary_key=['id'],
    )
    stores = SlayerDataset(
        name="stores", data_source="jaffle", source="stores",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="name", datatype=DataType.STRING),
            DatasetField(name="tax_rate", datatype=DataType.FLOAT),
        ], primary_key=['id'],
    )
    return [orders, customers, stores]


@pytest.fixture(params=[True, False], ids=["configured-join", "dynamic-join"])
async def jaffle(request: pytest.FixtureRequest, tmp_path: Path) -> AsyncIterator[SlayerQueryEngine]:
    """An engine over the jaffle datasets; no statement here reaches its database."""
    storage = YAMLStorage(base_dir=str(tmp_path / "store"))
    datasources = await add_datasets(storage, tmp_path, {"jaffle": _jaffle(configured=request.param)})
    async with owned_query_engine(storage=storage, datasources=datasources) as engine:
        yield engine


def _text(item: Any, key: str) -> str:
    return item if isinstance(item, str) else item[key]


def _emitted(query: dict[str, Any]) -> list[str]:
    """Every expression text of a native query a statement lowers to."""
    return [*(_text(d, "field") for d in query.get("dimensions", [])),
            *(_text(m, "metric") for m in query.get("metrics", [])),
            *query.get("filters", []), *(_text(o, "field") for o in query.get("order", []))]


def _joined_having(predicate: str) -> str:
    """A Metabase-shaped LEFT JOIN onto ``stores`` filtering on an aggregate of the joined relation."""
    return (
        'SELECT "public"."orders"."status" FROM "public"."orders" '
        'LEFT JOIN (SELECT "public"."stores"."id" AS "id", "public"."stores"."name" AS "name", '
        '"public"."stores"."tax_rate" AS "tax_rate" FROM "public"."stores") AS "Stores" '
        'ON "public"."orders"."store_id" = "Stores"."id" '
        f'GROUP BY "public"."orders"."status" HAVING {predicate}'
    ).replace('"public".', '"jaffle".')


class TestSqlFrontEnd:
    """What a wire statement lowers to carries no colon span."""

    @pytest.mark.parametrize("sql", [
        "SELECT status, COUNT(*), SUM(revenue) FROM orders GROUP BY status HAVING SUM(revenue) > 1000",
        "SELECT COUNT(status) FROM orders",
        "SELECT COUNT(DISTINCT status) FROM orders",
        "SELECT AVG(revenue) FROM orders",
        "SELECT COUNT(*) FROM orders",
        "SELECT aov FROM orders",
        "SELECT status FROM orders GROUP BY status HAVING COUNT(*) > 1",
        "SELECT status, COUNT(*) FROM orders GROUP BY status HAVING COUNT(*) >= 5",
        "SELECT status, SUM(revenue) FROM orders GROUP BY status ORDER BY SUM(revenue) DESC",
        "SELECT status, COUNT(customers.*), AGG(COUNT(customers.region)) FROM orders GROUP BY status",
        _joined_having('COUNT(*) > 1'),
        _joined_having('COUNT("Stores"."name") > 1'),
        _joined_having('AVG("Stores"."tax_rate") > 1'),
    ])
    async def test_a_statement_lowers_to_functional_text(self, jaffle: SlayerQueryEngine, sql: str) -> None:
        emitted = [text for query in await converted(jaffle, sql) for text in _emitted(query)]
        assert emitted
        assert [text for text in emitted if _has_colon_span(text)] == []
        for text in emitted:
            parse_expr(text)


class TestBrokenDependentsProbe:
    def test_filter_dependant_probes_with_a_functional_row_count(self) -> None:
        probe = _probe(_Dependent(dataset="orders", kind="filter", name="f"))
        assert probe == {"population": "orders", "metrics": ["count(orders.*)"]}


class TestMemoryTokens:
    @pytest.mark.parametrize(("formula", "tokens"), [
        ("sum(amount)", [("amount", "sum")]),
        ("count(*)", [("*", "count")]),
        ("sum(customers.revenue)", [("customers.revenue", "sum")]),
        ("sum(amount) / count(*)", [("amount", "sum"), ("*", "count")]),
        ("cumsum(sum(amount), partition_by=region)", [("amount", "sum")]),
        ("sum(amount - cost)", ["amount", "cost"]),
        ("status", ["status"]),
    ])
    def test_formula_tokens(self, formula: str, tokens: list) -> None:
        assert list(_expression_entity_tokens(parse_expr(formula))) == tokens

    def test_filter_tokens_carry_no_colon_text(self) -> None:
        tokens = _field_entity_tokens("filter", "count(*) FILTER (WHERE amount > 0) > 1 AND sum(price) > 2")
        assert ("*", "count") in tokens
        assert ("price", "sum") in tokens
        assert [t for t in tokens if isinstance(t, str) and ":" in t] == []

    async def test_query_entities(self, make_store: StoreFactory) -> None:  # noqa: F811
        storage = await make_store()
        query = SlayerQuery.model_validate({
            "population": "orders", "filters": ["max(orders.price) > 1"],
            "metrics": ["sum(orders.amount) / count(orders.*)", "count(customers.*)", "sum(customers.regions.population)"],
        })
        resolved = await extract_entities_from_query(query, storage=storage)
        assert resolved.canonical_forms == [
            "shop.orders", "shop.orders.amount", "shop.customers", "shop.regions.population", "shop.orders.price"]

    async def test_linked_entities(self, make_store: StoreFactory) -> None:  # noqa: F811
        storage = await make_store()
        saved = await MemoryService(storage=storage).save_memory(
            learning="x", linked_entities=["sum(orders.amount)", "count(orders.*)"])
        assert saved.resolved_entities == ["shop.orders.amount", "shop.orders"]


async def test_recommendation_paths(make_store: StoreFactory) -> None:  # noqa: F811
    storage = await make_store()
    engine = SlayerQueryEngine(storage=storage)
    try:
        rec = await engine.recommend_population(
            ["sum(orders.amount)", "percentile(orders.amount, p=0.9)", "sum(customers.regions.population)"],
            data_source=DS)
    finally:
        engine.close()
    assert rec.population == "orders"
    assert [p.path for p in rec.item_paths] == [
        "sum(orders.amount)", "percentile(orders.amount, p=0.9)", "sum(customers.regions.population)"]
