"""A dataset query variable may not start with the reserved ``__slayer_`` prefix; only a save refuses it."""

from __future__ import annotations

from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.async_utils import run_sync
from slayer.core.errors import SlayerError
from slayer.core.models import SlayerDataset
from slayer.core.query import reserved_query_variable
from slayer.engine.query_engine import SlayerQueryEngine
from tests._graphql_fixtures import build_shop, orders_dataset


def _templated(variable: str) -> SlayerDataset:
    return SlayerDataset(name="recent", data_source="shop", fields=orders_dataset().fields,
                         source=f"SELECT * FROM orders WHERE status <> '{{{variable}}}'",
                         query_variables={variable: "open"})


def test_a_reserved_variable_name_is_refused_at_save(tmp_path: Path) -> None:
    engine = SlayerQueryEngine(storage=build_shop(tmp_path))
    refused = engine.save_dataset(_templated("__slayer_w0"))
    with pytest.raises(SlayerError, match="__slayer_w0"):
        run_sync(refused)
    run_sync(engine.save_dataset(_templated("x")))


def test_the_refusal_keeps_its_status_on_rest(tmp_path: Path) -> None:
    client = TestClient(create_app(storage=build_shop(tmp_path)))
    response = client.put("/datasets/recent", json=_templated("__slayer_w0").model_dump(mode="json", exclude_none=True))
    assert response.status_code == 400, response.text
    assert "__slayer_w0" in response.text


@pytest.mark.parametrize(("dataset", "found"), [
    (_templated("__slayer_w0"), "__slayer_w0"),
    (_templated("x").model_copy(update={"query_variables": {"x": "open", "__slayer_v": 1}}), "__slayer_v"),
    (_templated("x").model_copy(update={"query_variables": {}}), None),
])
def test_declared_and_referenced_variables_are_read(dataset: SlayerDataset, found: str | None) -> None:
    assert reserved_query_variable(dataset) == found


def test_a_stored_dataset_with_a_reserved_variable_still_loads(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    run_sync(storage.save_dataset(_templated("__slayer_w0")))
    loaded = run_sync(storage.get_dataset("recent", data_source="shop"))
    assert loaded is not None
    assert loaded.query_variables == {"__slayer_w0": "open"}
    names = {d.name for d in run_sync(storage.load_datasets(data_source="shop"))[0]}
    assert names == {"orders", "customers", "recent"}
