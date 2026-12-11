"""Fixtures for the GraphQL endpoint: the shop scenario storage, a client over it, a client whose root fields'
``run_query`` calls are recorded, and an engine that refuses to run."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.yaml_storage import YAMLStorage
from tests._graphql_fixtures import build_shop, close_served_clients, runs, serving

__all__ = ["close_served_clients", "runs"]


@pytest.fixture
def no_engine(monkeypatch: pytest.MonkeyPatch) -> list[object]:
    """Records every engine call, failing it, so a test can assert that a refused request ran none."""
    calls: list[object] = []

    async def record(self: Any, *args: Any, **kwargs: Any) -> Any:
        calls.append(kwargs)
        raise AssertionError("a refused request ran a query")

    monkeypatch.setattr(SlayerQueryEngine, "execute", record)
    return calls


@pytest.fixture
def shop(tmp_path: Path) -> YAMLStorage:
    return build_shop(tmp_path)


@pytest.fixture
def client(shop: YAMLStorage) -> TestClient:
    return serving(create_app(storage=shop))


@pytest.fixture
def spied(shop: YAMLStorage, runs: list[dict[str, Any]]) -> TestClient:
    """A client over the shop whose root fields' ``run_query`` calls land in ``runs``."""
    return serving(create_app(storage=shop))
