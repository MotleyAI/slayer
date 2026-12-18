"""Every dataset output prints Ossie's keys (``source``, dataset-level ``primary_key`` / ``unique_keys``,
``ai_context``, ``nonportable_extensions``) and none of the retired ones.

Spec: compatibility/ossie-vocabulary › Datasets are written in Ossie's vocabulary (A dataset is dumped with Ossie's
keys).
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

import pytest
import yaml
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.core.models import SlayerDataset
from slayer.storage.base import StorageBackend
from tests._cli_inprocess import run_cli_in_process
from tests._dataset_access_fixtures import mcp_text
from tests._ossie_vocabulary_fixtures import shop_store
from tests._stored_upgrade_fixtures import DS

SNOWFLAKE = {"vendor_name": "SNOWFLAKE", "data": {"warehouse": "reporting"}}
DATASET_EXTENSION = {"vendor_name": "SNOWFLAKE", "data": {"cluster_by": ["order_id"]}}
FIELD_EXTENSION = {"vendor_name": "SNOWFLAKE", "data": {"masking_policy": "pii"}}
DATASET_AI_CONTEXT = {"synonyms": ["sales"]}
FIELD_AI_CONTEXT = "Gross order value"
PRIMARY_KEY = ["order_id", "customer_id"]
UNIQUE_KEYS = [["amount"], ["customer_id", "ordered_at"]]
RETIRED_FIELD_KEYS = ("primary_key", "unique")


def keyed_orders() -> dict[str, Any]:
    """The ``shop`` orders table with a two-field primary key, a one- and a two-field unique key, ``ai_context`` on
    itself and on ``amount``, and a ``SNOWFLAKE`` entry on itself, on ``order_id`` and on its metric."""
    return {
        "name": "orders", "data_source": DS, "source": "orders",
        "primary_key": PRIMARY_KEY, "unique_keys": UNIQUE_KEYS, "ai_context": DATASET_AI_CONTEXT,
        "nonportable_extensions": [DATASET_EXTENSION],
        "fields": [
            {"name": "order_id", "datatype": "Integer", "nonportable_extensions": [FIELD_EXTENSION]}, {"name": "customer_id", "datatype": "Integer"},
            {"name": "status", "datatype": "String"}, {"name": "ordered_at", "datatype": "DateTime"},
            {"name": "amount", "datatype": "Float", "ai_context": FIELD_AI_CONTEXT},
        ],
        "metrics": [{"name": "revenue", "expression": "sum(amount)", "datatype": "Float",
                     "nonportable_extensions": [SNOWFLAKE]}],
    }


def pruned(value: Any) -> Any:
    """``value`` without ``None`` entries at any depth."""
    if isinstance(value, dict):
        return {k: pruned(v) for k, v in value.items() if v is not None}
    if isinstance(value, list):
        return [pruned(v) for v in value]
    return value


def retired_keys(node: Any, path: str = "$") -> list[str]:
    """Paths of ``sql_table`` and of ``osi_*`` entries in a ``meta``, at any depth."""
    found: list[str] = []
    if isinstance(node, list):
        for i, item in enumerate(node):
            found += retired_keys(item, f"{path}[{i}]")
    elif isinstance(node, dict):
        for key, value in node.items():
            if key == "sql_table":
                found.append(f"{path}.sql_table")
            if key == "meta" and isinstance(value, dict):
                found += [f"{path}.meta.{k}" for k in value if str(k).startswith("osi_")]
            found += retired_keys(value, f"{path}.{key}")
    return found


def by_name(items: list[dict[str, Any]], name: str) -> dict[str, Any]:
    [item] = [i for i in items if i.get("name") == name]
    return item


def assert_ossie_keys(out: dict[str, Any]) -> None:
    """``out`` (one serialized ``keyed_orders``) carries the Ossie keys and none of the retired ones."""
    assert out["source"] == "orders"
    assert out["primary_key"] == PRIMARY_KEY
    assert out["unique_keys"] == UNIQUE_KEYS
    assert pruned(out["ai_context"]) == DATASET_AI_CONTEXT
    assert pruned(by_name(out["fields"], "amount")["ai_context"]) == FIELD_AI_CONTEXT
    assert pruned(out["nonportable_extensions"]) == [DATASET_EXTENSION]
    assert pruned(by_name(out["fields"], "order_id")["nonportable_extensions"]) == [FIELD_EXTENSION]
    assert pruned(by_name(out["metrics"], "revenue")["nonportable_extensions"]) == [SNOWFLAKE]
    assert retired_keys(out) == []
    assert "sql" not in out
    for f in out["fields"]:
        assert not set(RETIRED_FIELD_KEYS) & f.keys(), f


async def stored_store(base: Path) -> StorageBackend:
    storage = await shop_store(backend="yaml", base=str(base))
    await storage.save_dataset(SlayerDataset.model_validate(keyed_orders()))
    return storage


@pytest.mark.parametrize("mode", ["python", "json"])
@pytest.mark.parametrize("exclude_none", [False, True])
def test_model_dump_prints_ossie_keys(mode: str, exclude_none: bool) -> None:
    """Spec scenario: A dataset is dumped with Ossie's keys (model_dump)."""
    dataset = SlayerDataset.model_validate(keyed_orders())
    assert_ossie_keys(dataset.model_dump(mode=mode, exclude_none=exclude_none))


def test_model_dump_json_prints_ossie_keys() -> None:
    assert_ossie_keys(json.loads(SlayerDataset.model_validate(keyed_orders()).model_dump_json()))


async def test_rest_get_prints_ossie_keys(tmp_path: Path) -> None:
    """Spec scenario: A dataset is dumped with Ossie's keys (REST GET)."""
    storage = await stored_store(tmp_path)
    resp = TestClient(create_app(storage=storage)).get(f"/datasets/orders?data_source={DS}")
    assert resp.status_code == 200, resp.text
    assert_ossie_keys(resp.json())


async def test_cli_datasets_show_prints_ossie_keys(tmp_path: Path) -> None:
    """Spec scenario: A dataset is dumped with Ossie's keys (CLI datasets show)."""
    await stored_store(tmp_path)
    result = run_cli_in_process(["datasets", "--storage", str(tmp_path), "show", "orders"],
                                env={**os.environ, "SLAYER_STORAGE": str(tmp_path)})
    assert result.returncode == 0, result.stderr
    assert_ossie_keys(yaml.safe_load(result.stdout))


async def test_inspect_json_prints_ossie_keys(tmp_path: Path) -> None:
    """Spec scenario: A dataset is dumped with Ossie's keys (inspect in JSON)."""
    storage = await stored_store(tmp_path)
    reply = json.loads(await mcp_text(storage, "inspect", entity_type="dataset", reference=f"{DS}.orders",
                                      format="json", compact=False, show_sql=True))
    assert_ossie_keys(reply)


async def test_inspect_json_without_sql_prints_no_retired_keys(tmp_path: Path) -> None:
    storage = await stored_store(tmp_path)
    reply = json.loads(await mcp_text(storage, "inspect", entity_type="dataset", reference=f"{DS}.orders",
                                      format="json", compact=False))
    assert retired_keys(reply) == []
    for f in reply["fields"]:
        assert not set(RETIRED_FIELD_KEYS) & f.keys(), f
