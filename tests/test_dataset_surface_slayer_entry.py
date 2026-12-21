"""A dataset given to a dataset surface reads its ``SLAYER`` entry as a document load does: the entry's settings become
the dataset's own keys, a conflicting key is refused, and an entry that does not verify is refused.

Spec: compatibility/ossie-vocabulary › A dataset surface reads a SLAYER entry it is given.
"""

from __future__ import annotations

import copy
import os
from pathlib import Path
from typing import Any

import yaml
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.core.errors import SlayerError
from slayer.core.models import SlayerDataset
from slayer.osi.exporter import export_osi
from slayer.storage.base import StorageBackend
from tests._cli_inprocess import run_cli_in_process
from tests._deprecated_input_helpers import errors_in, recorded
from tests._engine_helpers import owned_query_engine
from tests._ossie_vocabulary_fixtures import shop_store
from tests._stored_upgrade_fixtures import DS

SNOWFLAKE = {"vendor_name": "SNOWFLAKE", "data": {"cluster_by": ["order_id"]}}
FILTER = "status <> 'void'"
SLAYER = "SLAYER"
AGGREGATIONS = ["sum", "avg"]


def filtered_orders() -> SlayerDataset:
    """The ``shop`` orders table with a row filter, ``hidden: true`` and a ``SNOWFLAKE`` extension; ``amount``'s
    allowed aggregations give it a ``SLAYER`` entry of its own, fingerprinted over its expression."""
    return SlayerDataset.model_validate({
        "name": "orders", "data_source": DS, "source": "orders", "filters": [FILTER], "hidden": True,
        "nonportable_extensions": [SNOWFLAKE],
        "fields": [{"name": "order_id", "datatype": "Integer"}, {"name": "status", "datatype": "String"},
                   {"name": "amount", "datatype": "Float", "allowed_aggregations": AGGREGATIONS}],
    })


async def exported_entity(base: Path) -> dict[str, Any]:
    """``filtered_orders`` saved and exported; its exported dataset entity, which carries a ``SLAYER`` entry."""
    storage = await shop_store(backend="yaml", base=str(base))
    async with owned_query_engine(storage=storage) as engine:
        await engine.save_dataset(filtered_orders())
        result = await export_osi(engine=engine, datasource=DS, datasets=["orders"])
    [entity] = [d for d in result.document["datasets"] if d["name"] == "orders"]
    assert [e["vendor_name"] for e in entity["nonportable_extensions"]].count(SLAYER) == 1, entity
    return entity


def given(entity: dict[str, Any], **extra: Any) -> dict[str, Any]:
    """``entity`` unchanged, filed under datasource ``shop`` (an exported entity names no datasource)."""
    return {**copy.deepcopy(entity), "data_source": DS, **extra}


def vendors(node: Any) -> list[str]:
    """Every ``vendor_name`` at any depth."""
    if isinstance(node, list):
        return [v for item in node for v in vendors(item)]
    if not isinstance(node, dict):
        return []
    own = [node["vendor_name"]] if "vendor_name" in node else []
    return own + [v for value in node.values() for v in vendors(value)]


async def refusal(storage: StorageBackend, raw: dict[str, Any]) -> list[SlayerError]:
    """The typed errors a Python validate-and-save of ``raw`` raises (validation or save)."""
    try:
        with recorded():
            dataset = SlayerDataset.model_validate(copy.deepcopy(raw))
            async with owned_query_engine(storage=storage) as engine:
                await engine.save_dataset(dataset)
    except Exception as exc:  # noqa: BLE001 — the refusal is the assertion subject
        return [e for e in errors_in(exc) if isinstance(e, SlayerError)]
    return []


def detail_text(resp: Any) -> str:
    """A refusal's messages, without the echoed input."""
    detail = resp.json().get("detail")
    if isinstance(detail, list):
        return "\n".join(str(d.get("msg", "")) for d in detail)
    return str(detail)


async def test_an_exported_dataset_is_created_as_it_was(tmp_path: Path) -> None:
    """Spec scenario: An exported dataset is created as it was."""
    entity = await exported_entity(tmp_path / "source")
    target = await shop_store(backend="yaml", base=str(tmp_path / "target"))
    with recorded():
        resp = TestClient(create_app(storage=target)).post("/datasets", json=given(entity))
    assert resp.status_code == 200, resp.text
    created = await target.get_dataset("orders", data_source=DS)
    assert created is not None
    out = created.model_dump(mode="json", exclude_none=True)
    assert out["source"] == "orders"
    assert out["filters"] == [FILTER]
    assert out["hidden"] is True
    assert out["nonportable_extensions"] == [SNOWFLAKE]
    [amount] = [f for f in out["fields"] if f["name"] == "amount"]
    assert amount["allowed_aggregations"] == AGGREGATIONS
    assert SLAYER not in vendors(out)


async def test_a_conflicting_setting_is_refused(tmp_path: Path) -> None:
    """Spec scenario: A conflicting setting is refused."""
    entity = await exported_entity(tmp_path / "source")
    target = await shop_store(backend="yaml", base=str(tmp_path / "target"))
    with recorded():
        resp = TestClient(create_app(storage=target)).post("/datasets", json=given(entity, hidden=False))
    assert resp.status_code in (400, 422), resp.text
    assert "hidden" in detail_text(resp), resp.text
    assert await target.get_dataset("orders", data_source=DS) is None
    typed = await refusal(target, given(entity, hidden=False))
    assert [e for e in typed if "hidden" in str(e)], typed


def hand_edited(entity: dict[str, Any]) -> dict[str, Any]:
    """``entity`` with field ``amount``'s expression edited, so its ``SLAYER`` entry's fingerprint no longer
    matches."""
    out = copy.deepcopy(entity)
    [amount] = [f for f in out["fields"] if f["name"] == "amount"]
    assert [e["vendor_name"] for e in amount["nonportable_extensions"]] == [SLAYER], amount
    amount["expression"] = {"sql": "amount * 2"}
    return out


async def test_an_entry_that_does_not_verify_is_refused(tmp_path: Path) -> None:
    """Spec scenario: An entry that does not verify is refused."""
    entity = await exported_entity(tmp_path / "source")
    base = tmp_path / "target"
    target = await shop_store(backend="yaml", base=str(base))
    path = tmp_path / "orders.yaml"
    path.write_text(yaml.safe_dump(given(hand_edited(entity)), sort_keys=False), encoding="utf-8")
    with recorded():
        result = run_cli_in_process(["datasets", "--storage", str(base), "create", str(path)],
                                    env={**os.environ, "SLAYER_STORAGE": str(base)})
    assert result.returncode == 1, result.stdout + result.stderr
    assert SLAYER in result.stderr, result.stderr
    assert await target.get_dataset("orders", data_source=DS) is None
    typed = await refusal(target, given(hand_edited(entity)))
    assert [e for e in typed if SLAYER in str(e)], typed
    assert await target.get_dataset("orders", data_source=DS) is None
