"""Memory entity tagging reads query filters through the parse tree (system principle 8)."""

from __future__ import annotations

from pathlib import Path

import pytest

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.query import QueryMetric, SlayerQuery
from slayer.memories.resolver import _field_entity_tokens, extract_entities_from_query
from slayer.storage.yaml_storage import YAMLStorage


@pytest.mark.parametrize(("text", "tokens"), [
    ("status = 'paid'", {"status"}),
    ("status = {s}", {"status"}),
    ("status = '{s}'", {"status"}),
    ("status = 'it''s'", {"status"}),
    ('"status" = \'x\'', {"status"}),
    ("payload ->> 'k' = 'v'", {"payload"}),
    ("lower(status) = 'x' AND amount BETWEEN 1 AND 2", {"status", "amount"}),
    ("CAST(amount AS INT) > 1", {"amount"}),
    ("TRY_CAST(code AS DOUBLE) > 1", {"code"}),
    ("status IS NOT NULL", {"status"}),
    ("status IN ('a', 'b')", {"status"}),
    ("customers.name = 'x'", {"customers.name"}),
    ("skills.value = 'go'", {"skills.value"}),
    ("contains_any(skills, ['go'])", {"skills"}),
    ("sum(amount) > 100", {("amount", "sum")}),
])
def test_filter_tokens(text: str, tokens: set) -> None:
    assert set(_field_entity_tokens("filter", text)) == tokens


def test_aggregate_filter_tokens_carry_no_keywords() -> None:
    tokens = _field_entity_tokens("filter", "count(*) FILTER (WHERE amount > 0) > 1")
    assert ("*", "count") in tokens
    assert not {t.upper() for t in tokens if isinstance(t, str)} & {"FILTER", "WHERE", "COUNT"}


@pytest.mark.parametrize("text", ["status = = 'x'", "lower(", "status = 'unterminated"])
def test_unparseable_filter_is_one_token(text: str) -> None:
    assert _field_entity_tokens("filter", text) == [text]


@pytest.fixture
async def storage(tmp_path: Path) -> YAMLStorage:
    store = YAMLStorage(base_dir=str(tmp_path))
    await store.save_datasource(DatasourceConfig(name="mydb", type="postgres", host="x"))
    await store.save_dataset(SlayerDataset(
        name="orders", data_source="mydb", sql_table="orders",
        fields=[DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True), DatasetField(name="status", datatype=DataType.STRING),
                 DatasetField(name="amount", datatype=DataType.FLOAT)],
    ))
    return store


async def test_cast_filter_tags_only_the_column(storage: YAMLStorage) -> None:
    query = SlayerQuery(population="orders", filters=["CAST(orders.amount AS INT) > 1"],
                        metrics=[QueryMetric(metric="count(orders.*)")])
    result = await extract_entities_from_query(query, storage=storage)
    assert result.canonical_forms == ["mydb.orders", "mydb.orders.amount"]
