"""A custom aggregation named like a built-in in another case warns at save, on the Python API, REST and MCP."""

from __future__ import annotations

import asyncio
import warnings
from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.core.models import Aggregation, AggregationParam, SlayerDataset
from slayer.core.warnings import SlayerBuiltinAggregationCaseWarning
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.mcp.server import create_mcp_server
from tests._graphql_fixtures import build_shop, orders_dataset


def _orders(*aggregations: Aggregation) -> SlayerDataset:
    return orders_dataset().model_copy(update={"aggregations": list(aggregations)})


_SUM = Aggregation(name="Sum", expression="MAX({value})")


def _case_warnings(response: Any) -> list[dict[str, Any]]:
    assert response.status_code == 200, response.text
    return [w for w in response.json()["warnings"] if w["kind"] == "builtin_aggregation_case"]


def test_another_case_warns_over_rest(tmp_path: Path) -> None:
    client = TestClient(create_app(storage=build_shop(tmp_path)))
    found = _case_warnings(client.put("/datasets/orders", json=_orders(_SUM).model_dump(mode="json")))
    assert [(w["dataset"], w["aggregation"], w["builtin"]) for w in found] == [("orders", "Sum", "sum")]


def test_count_in_another_case_gets_both_warnings(tmp_path: Path) -> None:
    client = TestClient(create_app(storage=build_shop(tmp_path)))
    body = _orders(Aggregation(name="Count", expression="MAX({value})")).model_dump(mode="json", exclude_none=True)
    response = client.post("/datasets", json=body)
    assert [w["builtin"] for w in _case_warnings(response)] == ["count"]
    names = [w for w in response.json()["warnings"] if w.get("reason") == "reserved name"]
    assert [(w["member"], w["member_kind"]) for w in names] == [("Count", "aggregation")]


def test_the_exact_name_does_not_warn(tmp_path: Path) -> None:
    client = TestClient(create_app(storage=build_shop(tmp_path)))
    weighted = Aggregation(name="weighted_avg", params=[AggregationParam(name="weight", sql="amount")])
    assert _case_warnings(client.put("/datasets/orders", json=_orders(weighted).model_dump(mode="json"))) == []


def test_another_case_warns_on_the_python_api(tmp_path: Path) -> None:
    engine = SlayerQueryEngine(storage=build_shop(tmp_path))
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        asyncio.run(engine.save_dataset(_orders(_SUM)))
    found = [str(w.message) for w in caught if isinstance(w.message, SlayerBuiltinAggregationCaseWarning)]
    assert len(found) == 1
    assert "'Sum'" in found[0]
    assert "built-in 'sum'" in found[0]
    assert "every surface" in found[0]


def test_another_case_warns_over_mcp(tmp_path: Path) -> None:
    server = create_mcp_server(storage=build_shop(tmp_path))
    fields = [f.model_dump(mode="json", exclude_none=True) for f in orders_dataset().fields]
    result = asyncio.run(server.call_tool(name="create_dataset", arguments={
        "name": "orders", "data_source": "shop", "sql_table": "orders", "fields": fields,
        "aggregations": [_SUM.model_dump(mode="json", exclude_none=True)]}))
    assert "built-in 'sum'" in str(result)
