"""A dataset query variable starting with ``__slayer_`` saves and loads like any other."""

from __future__ import annotations

from pathlib import Path

from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.async_utils import run_sync
from slayer.core.models import SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from tests._graphql_fixtures import build_shop, orders_dataset


def _templated(variable: str) -> SlayerDataset:
    return SlayerDataset(name="recent", data_source="shop", fields=orders_dataset().fields,
                         source=f"SELECT * FROM orders WHERE status <> '{{{variable}}}'",
                         query_variables={variable: "open"})


def test_a_prefixed_variable_name_saves(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    run_sync(SlayerQueryEngine(storage=storage).save_dataset(_templated("__slayer_w0")))
    loaded = run_sync(storage.get_dataset("recent", data_source="shop"))
    assert loaded is not None
    assert loaded.query_variables == {"__slayer_w0": "open"}


def test_a_prefixed_variable_name_saves_on_rest(tmp_path: Path) -> None:
    client = TestClient(create_app(storage=build_shop(tmp_path)))
    response = client.put("/datasets/recent", json=_templated("__slayer_w0").model_dump(mode="json", exclude_none=True))
    assert response.status_code == 200, response.text
    answer = client.post("/query", json={"population": "recent", "dimensions": ["recent.id"]})
    assert answer.status_code == 200, answer.text
    assert len(answer.json()["data"]) == 4


def test_a_stored_dataset_with_a_prefixed_variable_loads(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    run_sync(storage.save_dataset(_templated("__slayer_w0")))
    names = {d.name for d in run_sync(storage.load_datasets(data_source="shop"))[0]}
    assert names == {"orders", "customers", "recent"}
