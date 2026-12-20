"""Spec: models/dataset-keys › A key is dropped whole when a member field is removed."""

from __future__ import annotations

import json
from typing import Any

import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.core.models import SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.live_schema.schema_drift import EditDatasetDelete
from tests._dataset_access_fixtures import mcp_text
from tests._engine_helpers import seed_tables, seeded_exec_engine

DS = "test"
BACKENDS = ["sqlite", "duckdb"]

ORDER_LINES_TABLE = {
    "order_lines": ("order_id INTEGER, line_no INTEGER, sku VARCHAR",
                    [(1, 1, "A"), (1, 2, "B"), (2, 1, "A")]),
}
#: The live ``people`` table has lost ``last_name``.
PEOPLE_WITHOUT_LAST_NAME = {
    "people": ("id INTEGER, first_name VARCHAR, city VARCHAR", [(1, "Ann", "Oslo"), (2, "Bob", "Rome")]),
}


def _order_lines_body(*, with_line_no: bool = True) -> dict[str, Any]:
    fields = [{"name": "order_id", "datatype": "Integer"}, {"name": "sku", "datatype": "String"}]
    if with_line_no:
        fields.insert(1, {"name": "line_no", "datatype": "Integer"})
    return {"name": "order_lines", "source": "order_lines", "data_source": DS, "fields": fields,
            "primary_key": ["order_id", "line_no"]}


def _order_lines(**extra: Any) -> SlayerDataset:
    return SlayerDataset.model_validate({**_order_lines_body(), **extra})


def _people() -> SlayerDataset:
    return SlayerDataset.model_validate({
        "name": "people", "source": "people", "data_source": DS,
        "fields": [{"name": "id", "datatype": "Integer"}, {"name": "first_name", "datatype": "String"},
                   {"name": "last_name", "datatype": "String"}, {"name": "city", "datatype": "String"}],
        "primary_key": ["id"], "unique_keys": [["first_name", "last_name"]],
    })


async def _stored(eng: SlayerQueryEngine, name: str) -> SlayerDataset:
    dataset = await eng.storage.get_dataset(name, data_source=DS)
    assert dataset is not None
    return dataset


class TestEditDatasetRemoval:
    @pytest.mark.parametrize("backend", BACKENDS)
    async def test_removing_a_member_drops_the_key(self, backend: str) -> None:
        """Scenario: Removing a member drops the key."""
        dataset = _order_lines(enforced_keys=[["order_id", "line_no"]])
        async with seeded_exec_engine(dialect=backend, seed=lambda p: seed_tables(p, ORDER_LINES_TABLE),
                                      datasets=[dataset]) as (eng, _):
            reply = json.loads(await mcp_text(eng.storage, "edit_dataset", dataset_name="order_lines",
                                              remove={"fields": ["line_no"]}))
            stored = await _stored(eng, "order_lines")
            # A member of no key is no identifier: sum over it is allowed.
            resp = await eng.execute(SlayerQuery.model_validate(
                {"population": "order_lines", "metrics": [{"metric": "sum(order_lines.order_id)", "alias": "s"}]}))
        assert reply["success"] is True, reply
        assert [f.name for f in stored.fields] == ["order_id", "sku"]
        assert stored.primary_key == []
        assert stored.enforced_keys == []
        assert [row["s"] for row in resp.data] == [4]
        assert any("primary" in c.lower() and "order_id" in c and "line_no" in c for c in reply["changes"]), reply


class TestDriftRemoval:
    @pytest.mark.parametrize("backend", BACKENDS)
    async def test_drift_drops_a_key_with_a_vanished_member(self, backend: str) -> None:
        """Scenario: Drift drops a key with a vanished member."""
        dataset = _people()
        async with seeded_exec_engine(dialect=backend, seed=lambda p: seed_tables(p, PEOPLE_WITHOUT_LAST_NAME),
                                      datasets=[dataset]) as (eng, _):
            entries = await eng.validate_datasets(data_source=DS)
            (entry,) = [e for e in entries if e.dataset_name == "people"]
            assert isinstance(entry, EditDatasetDelete)
            result = await eng.apply_drift_deletes(entries)
            stored = await _stored(eng, "people")
        assert entry.remove.fields == ["last_name"]
        text = json.dumps(entry.model_dump(mode="json"))
        assert "first_name" in text, text
        assert "unique" in text.lower(), text
        assert not result.errors, result.errors
        assert [f.name for f in stored.fields] == ["id", "first_name", "city"]
        assert stored.unique_keys == []
        assert stored.primary_key == ["id"]


class TestReplacementRefused:
    async def test_put_keeping_the_key_is_refused(self) -> None:
        """Scenario: A replacement keeping the key is refused."""
        async with seeded_exec_engine(dialect="sqlite", seed=lambda p: seed_tables(p, ORDER_LINES_TABLE),
                                      datasets=[]) as (eng, _):
            client = TestClient(create_app(storage=eng.storage))
            created = client.post("/datasets", json=_order_lines_body())
            assert created.status_code == 200, created.text
            resp = client.put("/datasets/order_lines", json=_order_lines_body(with_line_no=False))
            stored = await _stored(eng, "order_lines")
        assert resp.status_code in (400, 422), resp.text
        detail = json.dumps(resp.json()["detail"])
        assert "line_no" in detail, detail
        assert "order_id" in detail, detail
        assert [f.name for f in stored.fields] == ["order_id", "line_no", "sku"]
        assert stored.primary_key == ["order_id", "line_no"]
