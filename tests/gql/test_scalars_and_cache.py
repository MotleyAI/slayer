"""Scalars refuse what they cannot represent and write exact text; the schema cache retries only after a change."""

from __future__ import annotations

import asyncio
import decimal
import logging
from pathlib import Path
from typing import Any

import pytest

from slayer.api.server import create_app
from slayer.core.enums import DataType
from slayer.core.models import DatasetField
from slayer.graphql import schema as schema_module
from slayer.graphql.scalars import SCALARS
from slayer.storage.sqlite_conn import transaction
from slayer.storage.yaml_storage import YAMLStorage
from tests._graphql_fixtures import build_shop, gql, orders_dataset, serving


def test_a_long_the_type_cannot_represent_hides_its_text(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    storage = build_shop(tmp_path)
    dataset = orders_dataset()
    code = DatasetField(name="code", datatype=DataType.INTEGER, expression="status")
    asyncio.run(storage.save_dataset(dataset.model_copy(update={"fields": [*dataset.fields, code]})))
    with caplog.at_level(logging.DEBUG):
        body = gql(serving(create_app(storage=storage)), "{ shop { orders(where: {id: {eq: 1}}) { id code } } }").json()
    assert body["data"]["shop"]["orders"] == [{"id": 1, "code": None}]
    assert body["errors"][0]["extensions"]["code"] == "INTERNAL"
    assert "paid" not in body["errors"][0]["message"]
    assert "code" in caplog.text
    assert "paid" not in caplog.text


def test_long_and_timestamps_on_sqlite(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    with transaction(str(tmp_path / "shop.db")) as con:
        con.execute("INSERT INTO orders VALUES (9007199254740993, '1.00', 'big', '2025-01-01 03:30:00', 1)")
    response = gql(serving(create_app(storage=storage)),
                   '{ shop { orders(where: {status: {eq: "big"}}) { id ordered_at { value } } } }')
    assert '"id": 9007199254740993' in response.text
    assert response.json()["data"]["shop"]["orders"][0]["ordered_at"]["value"] == "2025-01-01T03:30:00"


@pytest.mark.parametrize(("value", "text"), [
    (1.2345678901234568e16, "12345678901234568"),
    (decimal.Decimal("12345678901234567.89"), "12345678901234567.89"),
    (5, "5"),
])
def test_a_decimal_is_written_positionally(value: Any, text: str) -> None:
    assert SCALARS["Decimal"].serialize(value) == text


@pytest.mark.parametrize(("name", "value"), [
    ("Long", "12"), ("Long", 1.5), ("Long", True), ("Decimal", True), ("Decimal", "x"), ("Date", "today"),
    ("DateTime", 3), ("LocalTime", "25:99"),
])
def test_a_scalar_refuses_a_value_it_cannot_represent(name: str, value: Any) -> None:
    with pytest.raises(Exception, match="cannot represent the value") as caught:
        SCALARS[name].serialize(value)
    assert str(value) not in str(caught.value)


def test_a_failed_build_is_retried_only_after_a_change(shop: YAMLStorage, monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[int] = []
    real = schema_module.build_schema

    def failing(**kwargs: Any) -> Any:
        calls.append(1)
        if len(calls) == 1:
            raise RuntimeError("cannot build")
        return real(**kwargs)

    monkeypatch.setattr(schema_module, "build_schema", failing)
    client = serving(create_app(storage=shop))
    assert gql(client, "{ shop { orders { id } } }").status_code == 503
    assert gql(client, "{ shop { orders { id } } }").status_code == 503
    assert len(calls) == 1
    asyncio.run(shop.save_dataset(orders_dataset().model_copy(update={"description": "changed"})))
    assert gql(client, "{ shop { orders { id } } }").status_code == 200
    assert len(calls) == 2
