"""Display formats are an explicit opt-in; MCP and ``inspect`` return exact values (spec: results/value-encoding)."""

from __future__ import annotations

import csv
import io
from pathlib import Path
from typing import Any

import pytest

from slayer.core.enums import DataType
from slayer.core.format import NumberFormat, NumberFormatType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.engine.query_engine import SlayerResponse
from slayer.engine.response_meta import FieldMetadata, ResponseAttributes, ResultColumn
from slayer.mcp.server import create_mcp_server
from slayer.storage.sqlite_conn import transaction
from slayer.storage.yaml_storage import YAMLStorage

DS = "exact"
ORDER_COUNT = 275165
CURRENCY = NumberFormat(type=NumberFormatType.CURRENCY, precision=2)


async def _store(base: Path) -> YAMLStorage:
    """``orders`` holds 275165 rows; ``sales`` a currency total of 193647.33 and a float rate averaging 0.13912;
    ``tallies`` one integer-format amount of 275165, profiled by sum."""
    db = base / "exact.db"
    with transaction(db) as con:
        con.executescript(
            "CREATE TABLE orders (id INTEGER PRIMARY KEY);"
            f"INSERT INTO orders WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {ORDER_COUNT})"
            " SELECT i FROM n;"
            "CREATE TABLE sales (id INTEGER PRIMARY KEY, order_total REAL, rate REAL);"
            "INSERT INTO sales VALUES (1, 193000.0, 0.13912), (2, 647.33, 0.13912);"
            "CREATE TABLE tallies (id INTEGER PRIMARY KEY, amount INTEGER);"
            f"INSERT INTO tallies VALUES (1, {ORDER_COUNT});"
        )
    storage = YAMLStorage(base_dir=str(base / "store"))
    await storage.save_datasource(DatasourceConfig(name=DS, type="sqlite", database=str(db)))
    await storage.save_dataset(SlayerDataset(name="orders", source="orders", data_source=DS, primary_key=["id"],
                                             fields=[DatasetField(name="id", datatype=DataType.INTEGER)]))
    await storage.save_dataset(SlayerDataset(name="sales", source="sales", data_source=DS, primary_key=["id"], fields=[
        DatasetField(name="id", datatype=DataType.INTEGER),
        DatasetField(name="order_total", datatype=DataType.FLOAT, format=CURRENCY),
        DatasetField(name="rate", datatype=DataType.FLOAT, format=NumberFormat(type=NumberFormatType.FLOAT)),
    ]))
    await storage.save_dataset(SlayerDataset(name="tallies", source="tallies", data_source=DS, primary_key=["id"],
                                             fields=[
        DatasetField(name="id", datatype=DataType.INTEGER),
        DatasetField(name="amount", datatype=DataType.INTEGER, format=NumberFormat(type=NumberFormatType.INTEGER),
                     allowed_aggregations=["sum"]),
    ]))
    return storage


@pytest.fixture
async def server(tmp_path: Path) -> Any:
    return create_mcp_server(storage=await _store(tmp_path), _seed_help=False)


def _markdown_table(text: str) -> tuple[list[str], list[list[str]]]:
    """The header and rows of the first markdown table in ``text``."""
    lines = [line for line in text.splitlines() if line.startswith("| ")]
    header, _separator, *rows = [line[2:-2].split(" | ") for line in lines]
    return header, rows


def _csv_table(text: str) -> tuple[list[str], list[list[str]]]:
    header, *rows = csv.reader(io.StringIO("\n".join(ln for ln in text.splitlines() if not ln.startswith("#"))))
    return header, rows


async def _query(server: Any, query: dict[str, Any], *, fmt: str | None = None) -> str:
    arguments: dict[str, Any] = {"query": query} if fmt is None else {"query": query, "format": fmt}
    return (await server.call_tool(name="query", arguments=arguments)).content[0].text


async def test_an_exact_count_in_mcp_markdown(server: Any) -> None:
    text = await _query(server, {"metrics": ["count(orders.*)"]})
    assert _markdown_table(text) == (["orders._count"], [[str(ORDER_COUNT)]])
    assert "orders._count: format=(type=integer)" in text


async def test_exact_currency_and_float_values_in_mcp_markdown(server: Any) -> None:
    query = {"metrics": ["sum(sales.order_total)", "avg(sales.rate)"]}
    markdown = _markdown_table(await _query(server, query))
    assert markdown == (["sales.order_total_sum", "sales.rate_avg"], [["193647.33", "0.13912"]])
    assert markdown == _csv_table(await _query(server, query, fmt="csv"))


async def test_inspects_data_profile_is_exact(server: Any) -> None:
    text = (await server.call_tool(name="inspect", arguments={"reference": "tallies", "entity_type": "dataset",
                                                               "compact": False})).content[0].text
    header, rows = _markdown_table(text[text.index("## Data Profile"):])
    assert rows[0][header.index("amount_sum")] == str(ORDER_COUNT)


_TOTAL = "orders.order_total_sum"


@pytest.mark.parametrize("response", [
    pytest.param(SlayerResponse(data=[{_TOTAL: 193647.33}], columns=[_TOTAL], attributes=ResponseAttributes(
        metrics={_TOTAL: FieldMetadata(format=CURRENCY)})), id="by-name"),
    pytest.param(SlayerResponse(data=[{"total": 193647.33}], columns=["total"], rows=[[193647.33]],
                                result_columns=[ResultColumn(name="total", expression="orders.total", sql_name="total",
                                                             format=CURRENCY)]), id="by-position"),
])
def test_python_markdown_opts_in_to_display_formats(response: SlayerResponse) -> None:
    assert _markdown_table(response.to_markdown())[1] == [["193647.33"]]
    assert _markdown_table(response.to_markdown(formatted=True))[1] == [["$193.65K"]]


def test_formatted_markdown_formats_equal_names_by_position() -> None:
    integer = NumberFormat(type=NumberFormatType.INTEGER)
    response = SlayerResponse(data=[{"amount": 7}], columns=["amount", "amount"], result_columns=[
        ResultColumn(name="amount", expression="orders.total", sql_name="amount", format=CURRENCY),
        ResultColumn(name="amount", expression="orders.n", sql_name="amount", format=integer)])
    assert _markdown_table(response.to_markdown(formatted=True))[1] == [["$7.00", "7"]]


def test_display_formats_leave_booleans_exact() -> None:
    integer = NumberFormat(type=NumberFormatType.INTEGER)
    response = SlayerResponse(data=[{"flag": True}], columns=["flag"], rows=[[True]], result_columns=[
        ResultColumn(name="flag", expression="orders.flag", sql_name="flag", format=integer)])
    displayed = response.displayed()
    assert (displayed.data, displayed.rows) == ([{"flag": True}], [[True]])
    assert _markdown_table(response.to_markdown(formatted=True))[1] == [["true"]]
