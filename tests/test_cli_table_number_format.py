"""``slayer query`` writes exact values; ``--formatted`` applies number formats (specs/cli/commands)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from slayer.async_utils import run_sync
from slayer.core.models import DatasetMetric
from slayer.storage.yaml_storage import YAMLStorage
from tests._cli_inprocess import run_cli_in_process
from tests._cli_shop import TOTAL_QUERY, build_shop_storage

BY_STATUS = json.dumps({"population": "orders", "dimensions": ["orders.status"], "metrics": ["sum(orders.order_total)"],
                        "order": [{"field": "orders.status", "direction": "asc"}]})
TOTAL_STATEMENT = "SELECT sum(order_total) AS total FROM orders"
OSSIE_SQL_BINDING = ["--conformance", "ossie", "--result-binding", "sql"]


@pytest.fixture
def shop(tmp_path: Path) -> str:
    return build_shop_storage(tmp_path)


@pytest.fixture
def shop_with_revenue(shop: str) -> str:
    """The shop whose ``orders`` declares ``revenue`` = ``sum(order_total)``, for an Ossie query."""
    storage = YAMLStorage(base_dir=shop)

    async def _add() -> None:
        orders = await storage.get_dataset("orders")
        assert orders is not None
        orders.metrics = [DatasetMetric(name="revenue", expression="sum(order_total)")]
        await storage.save_dataset(orders)

    run_sync(_add())
    return shop


def _run(*args: str) -> str:
    result = run_cli_in_process(["query", *args])
    assert result.returncode == 0, result.stderr
    return result.stdout


def test_currency_measure_table_cell_is_exact(shop: str) -> None:
    lines = _run(TOTAL_QUERY, "--storage", shop).splitlines()
    assert lines[0] == "orders.order_total_sum"
    assert lines[2] == "193647.33"


def test_json_output_carries_raw_value(shop: str) -> None:
    assert json.loads(_run(TOTAL_QUERY, "--storage", shop, "--format", "json")) == [{"orders.order_total_sum": 193647.33}]


def test_formatted_table_output(shop: str) -> None:
    assert _run(TOTAL_QUERY, "--storage", shop, "--formatted").splitlines()[2] == "$193.65K"
    assert _run(BY_STATUS, "--storage", shop, "--formatted").splitlines()[2:4] == ["open | $647.33", "paid | $193.00K"]


def test_formatted_json_output_object_shape(shop: str) -> None:
    assert json.loads(_run(TOTAL_QUERY, "--storage", shop, "--formatted", "--format", "json")) == [
        {"orders.order_total_sum": "$193.65K"}]
    assert json.loads(_run(BY_STATUS, "--storage", shop, "--formatted", "--format", "json")) == [
        {"orders.status": "open", "orders.order_total_sum": "$647.33"},
        {"orders.status": "paid", "orders.order_total_sum": "$193.00K"}]


def test_formatted_json_output_positional_shape(shop_with_revenue: str) -> None:
    total = json.dumps({"metrics": ["orders.revenue"]})
    by_status = json.dumps({"dimensions": ["orders.status"], "metrics": ["orders.revenue"]})
    formatted = ["--storage", shop_with_revenue, *OSSIE_SQL_BINDING, "--formatted", "--format", "json"]
    assert json.loads(_run(total, *formatted)) == {"columns": ["revenue"], "rows": [["$193.65K"]]}
    grouped = json.loads(_run(by_status, *formatted))
    assert grouped["columns"] == ["status", "revenue"]
    assert sorted(grouped["rows"]) == [["open", "$647.33"], ["paid", "$193.00K"]]


def test_positional_json_output_stays_raw_without_formatted(shop_with_revenue: str) -> None:
    total = json.dumps({"metrics": ["orders.revenue"]})
    assert json.loads(_run(total, "--storage", shop_with_revenue, *OSSIE_SQL_BINDING, "--format", "json")) == {
        "columns": ["revenue"], "rows": [[193647.33]]}


def test_a_sql_statement_takes_formatted(shop: str) -> None:
    assert _run("--sql", TOTAL_STATEMENT, "--storage", shop).splitlines()[2] == "193647.33"
    assert _run("--sql", TOTAL_STATEMENT, "--storage", shop, "--formatted").splitlines()[2] == "$193.65K"
