"""``POST /query`` (DuckDB) binds a saved metric read through a relationship under the query's value, else its
dataset's default, though the dataset's other metrics lack values."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from tests._graphql_fixtures import build_parameter_shop, variable_orders


@pytest.fixture
def client(tmp_path: Path) -> TestClient:
    return TestClient(create_app(storage=build_parameter_shop(tmp_path, orders=variable_orders())))


def _value(client: TestClient, **body: Any) -> Any:
    response = client.post("/query", json={"population": "customers", "metrics": ["customers.orders.big_orders"],
                                           **body})
    assert response.status_code == 200, response.text
    [row] = response.json()["data"]
    (value,) = row.values()
    return value


@pytest.mark.parametrize(("body", "expected"), [({"variables": {"floor": 100}}, 2), ({}, 4)])
def test_the_issues_reproduction(client: TestClient, body: dict, expected: int) -> None:
    # amounts 10 20 30 40 150 200: four of at least the default 25, two of at least 100
    assert _value(client, **body) == expected
