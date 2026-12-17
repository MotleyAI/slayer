"""Surface smoke tests for recommend_population: MCP tool, REST endpoint, CLI
handler, SlayerClient (local-engine).
"""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
from collections.abc import AsyncIterator
from typing import Any

import pytest
import pytest_asyncio
from fastapi.testclient import TestClient
from mcp.types import TextContent

from slayer.api.server import create_app
from slayer.cli import _run_recommend_population, main
from slayer.client.slayer_client import SlayerClient
from slayer.core.enums import DataType, JoinType
from slayer.core.models import DatasetField, DatasourceConfig, DatasetRelationship, SlayerDataset
from slayer.core.recommend import PopulationRecommendation
from slayer.mcp.server import create_mcp_server
from slayer.storage.yaml_storage import YAMLStorage
from tests._mcp_results import text_blocks


async def _seed(s: YAMLStorage) -> None:
    await s.save_datasource(DatasourceConfig(name="mydb", type="postgres", host="x"))

    def col(n, t=DataType.STRING):
        return DatasetField(name=n, expression=n, datatype=t)

    await s.save_dataset(SlayerDataset(
        name="orders", data_source="mydb", source="orders", primary_key=["id"],
        fields=[
            col("id", DataType.INTEGER), col("status"),
            DatasetField(name="customer_id", datatype=DataType.INTEGER, hidden=True),
            DatasetField(name="product_id", datatype=DataType.INTEGER, hidden=True),
        ],
        relationships=[
            DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"], join_type=JoinType.LEFT),
            DatasetRelationship(to="products", from_columns=["product_id"], to_columns=["id"], join_type=JoinType.LEFT),
        ],
    ))
    await s.save_dataset(SlayerDataset(
        name="customers", data_source="mydb", source="customers", primary_key=["id"],
        fields=[col("id", DataType.INTEGER), col("name")],
    ))
    await s.save_dataset(SlayerDataset(
        name="products", data_source="mydb", source="products", primary_key=["id"],
        fields=[col("id", DataType.INTEGER), col("category")],
    ))
    # Disconnected dataset for the no-root rendering path.
    await s.save_dataset(SlayerDataset(
        name="tickets", data_source="mydb", source="tickets", primary_key=["id"],
        fields=[col("id", DataType.INTEGER), col("subject")],
    ))


@pytest_asyncio.fixture
async def storage() -> AsyncIterator[YAMLStorage]:
    with tempfile.TemporaryDirectory() as tmpdir:
        s = YAMLStorage(base_dir=tmpdir)
        await _seed(s)
        yield s


class TestMcpTool:
    async def test_markdown_names_root(self, storage) -> None:
        mcp = create_mcp_server(storage=storage)
        blocks = text_blocks(await mcp.call_tool(
            name="recommend_population",
            arguments={"items": ["customers.name", "products.category"]},
        ))
        text = _text(blocks)
        assert "orders" in text
        assert "customers.name" in text

    async def test_json_format(self, storage) -> None:
        mcp = create_mcp_server(storage=storage)
        blocks = text_blocks(await mcp.call_tool(
            name="recommend_population",
            arguments={"items": ["orders.status"], "data_source": "mydb", "format": "json"},
        ))
        payload = json.loads(_text(blocks))
        assert payload["population"] == "orders"
        assert payload["reachable"] is True

    async def test_no_root_renders_coverage(self, storage) -> None:
        mcp = create_mcp_server(storage=storage)
        blocks = text_blocks(await mcp.call_tool(
            name="recommend_population",
            arguments={"items": ["customers.name", "tickets.subject"], "format": "json"},
        ))
        payload = json.loads(_text(blocks))
        assert payload["population"] is None
        assert payload["reachable"] is False
        assert payload["coverage"]

    async def test_invalid_format_returns_friendly_error(self, storage) -> None:
        mcp = create_mcp_server(storage=storage)
        blocks = text_blocks(await mcp.call_tool(
            name="recommend_population",
            arguments={"items": ["orders.status"], "data_source": "mydb", "format": "xml"},
        ))
        assert "failed" in _text(blocks).lower()

    async def test_ambiguous_model_returns_friendly_error(self) -> None:
        # 'orders' in two datasources → AmbiguousModelError (a SlayerError,
        # NOT a ValueError) must be caught and surfaced as a friendly string.
        with tempfile.TemporaryDirectory() as tmpdir:
            s = YAMLStorage(base_dir=tmpdir)
            for ds in ("a", "b"):
                await s.save_datasource(DatasourceConfig(name=ds, type="postgres", host="x"))
                await s.save_dataset(SlayerDataset(
                    name="orders", data_source=ds, source="orders",
                    fields=[
                        DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                        DatasetField(name="status", expression="status", datatype=DataType.STRING),
                    ], primary_key=['id'],
                ))
            mcp = create_mcp_server(storage=s)
            blocks = text_blocks(await mcp.call_tool(
                name="recommend_population", arguments={"items": ["orders.status"]},
            ))
            # Routed through the shared MCP ambiguity hint (mentions data_source /
            # multiple datasources), not a bare "failed" string.
            text = _text(blocks).lower()
            assert "multiple datasources" in text
            assert "data_source" in text


class TestRestEndpoint:
    def test_post_ok(self, storage) -> None:
        client = TestClient(create_app(storage=storage))
        resp = client.post(
            "/recommend-population",
            json={"items": ["customers.name", "products.category"]},
        )
        assert resp.status_code == 200
        body = resp.json()
        # only orders determines both fields along to-one paths
        # (customers→products is unreachable to-one), so orders is the root.
        assert body["population"] == "orders"
        assert body["data_source"] == "mydb"

    def test_returns_item_paths(self, storage) -> None:
        client = TestClient(create_app(storage=storage))
        resp = client.post(
            "/recommend-population",
            json={"items": ["customers.name", "products.category"]},
        )
        paths = {ip["input_item"]: ip["path"] for ip in resp.json()["item_paths"]}
        # root is orders; each field is one to-one hop away.
        assert paths == {
            "customers.name": "customers.name",
            "products.category": "products.category",
        }

    def test_post_unresolvable_item_400(self, storage) -> None:
        client = TestClient(create_app(storage=storage))
        resp = client.post(
            "/recommend-population",
            json={"items": ["orders.no_such_field"], "data_source": "mydb"},
        )
        assert resp.status_code == 400

    def test_post_wrong_kind_400(self, storage) -> None:
        # Bare dataset reference (no leaf) → ValueError → HTTP 400.
        client = TestClient(create_app(storage=storage))
        resp = client.post(
            "/recommend-population",
            json={"items": ["customers"], "data_source": "mydb"},
        )
        assert resp.status_code == 400


class TestCliHandler:
    def test_cli_text(self, storage, capsys) -> None:

        args = argparse.Namespace(
            storage=storage.base_dir,
            items=["customers.name", "products.category"],
            data_source=None, format="text",
        )
        _run_recommend_population(args)
        out = capsys.readouterr().out
        assert "orders" in out

    def test_cli_json(self, storage, capsys) -> None:

        args = argparse.Namespace(
            storage=storage.base_dir,
            items=["orders.status"], data_source="mydb", format="json",
        )
        _run_recommend_population(args)
        payload = json.loads(capsys.readouterr().out)
        assert payload["population"] == "orders"


class TestCliParserWiring:
    def test_main_registers_subcommand(self, storage, monkeypatch: pytest.MonkeyPatch, capsys) -> None:
        # Exercises the actual `slayer recommend-population` argparse wiring.


        monkeypatch.setattr(sys, "argv", [
            "slayer", "recommend-population",
            "customers.name", "products.category",
            "--storage", storage.base_dir, "--format", "json",
        ])
        main()
        payload = json.loads(capsys.readouterr().out)
        # orders determines both fields to-one.
        assert payload["population"] == "orders"


class TestSlayerClient:
    def test_local_engine_sync(self, storage) -> None:

        client = SlayerClient(storage=storage)
        rec = client.recommend_population_sync(["customers.name", "products.category"])
        assert isinstance(rec, PopulationRecommendation)
        assert rec.population == "orders"  # to-one determiner of both

    async def test_local_engine_async(self, storage) -> None:

        client = SlayerClient(storage=storage)
        rec = await client.recommend_population(["customers.name", "products.category"])
        assert isinstance(rec, PopulationRecommendation)
        assert rec.population == "orders"  # to-one determiner of both


UNRELATED_ITEMS = ["customers.name", "count(tickets.id)"]
UNRELATED_FLAGS = {"customers.name": False, "count(tickets.id)": True}


def _flags(payload: dict) -> dict[str, bool]:
    return {ip["input_item"]: ip.get("unrelated") for ip in payload["item_paths"]}


def _text(blocks: Any) -> str:
    """The text of an MCP call's first content block."""
    block = blocks[0]
    assert isinstance(block, TextContent)
    return block.text


def _flagged_in_text(text: str) -> bool:
    """The text's line for the unrelated item says so, and the connected item's line does not."""
    def lines(item: str) -> list[str]:
        return [ln.lower() for ln in text.splitlines() if item in ln]

    return bool(lines("count(tickets.id)")) and all("unrelated" in ln for ln in lines("count(tickets.id)")) \
        and not any("unrelated" in ln for ln in lines("customers.name"))


class TestUnrelatedFlagSurfaces:
    """``ItemPath.unrelated`` is serialised on every surface."""

    async def test_mcp_json(self, storage) -> None:
        mcp = create_mcp_server(storage=storage)
        blocks = text_blocks(await mcp.call_tool(
            name="recommend_population", arguments={"items": UNRELATED_ITEMS, "format": "json"},
        ))
        payload = json.loads(_text(blocks))
        assert payload["population"] == "customers"
        assert _flags(payload) == UNRELATED_FLAGS

    async def test_mcp_markdown(self, storage) -> None:
        mcp = create_mcp_server(storage=storage)
        blocks = text_blocks(await mcp.call_tool(name="recommend_population", arguments={"items": UNRELATED_ITEMS}))
        assert _flagged_in_text(_text(blocks))

    def test_rest(self, storage) -> None:
        resp = TestClient(create_app(storage=storage)).post("/recommend-population", json={"items": UNRELATED_ITEMS})
        assert resp.status_code == 200
        assert _flags(resp.json()) == UNRELATED_FLAGS

    @pytest.mark.parametrize("fmt", ["json", "text"])
    def test_cli(self, storage, capsys, fmt: str) -> None:
        args = argparse.Namespace(
            storage=storage.base_dir, items=UNRELATED_ITEMS, data_source=None, format=fmt,
        )
        _run_recommend_population(args)
        out = capsys.readouterr().out
        if fmt == "json":
            assert _flags(json.loads(out)) == UNRELATED_FLAGS
        else:
            assert _flagged_in_text(out)

    async def test_client_local(self, storage) -> None:
        rec = await SlayerClient(storage=storage).recommend_population(UNRELATED_ITEMS)
        assert {ip.input_item: ip.unrelated for ip in rec.item_paths} == UNRELATED_FLAGS

    async def test_client_remote_parses_the_flag(self) -> None:
        client = SlayerClient(url="https://testserver")

        async def fake_request(method, path, json=None, params=None):  # NOSONAR(S7503) — async required: stub is awaited via client._request
            return {
                "data_source": "mydb", "population": "customers", "reachable": True,
                "item_paths": [
                    {"input_item": "customers.name", "path": "name", "unrelated": False},
                    {"input_item": "count(tickets.id)", "path": "count(tickets.id)", "unrelated": True},
                ],
                "coverage": [], "message": "", "warnings": [],
            }

        client._request = fake_request  # type: ignore[assignment]
        rec = await client.recommend_population(UNRELATED_ITEMS)
        assert {ip.input_item: ip.unrelated for ip in rec.item_paths} == UNRELATED_FLAGS


class TestRootHintSurfaces:
    """``root_hint`` plumbed through every surface: a feasible bridge hint is
    honored; a bad hint surfaces per-surface (MCP failed-text / REST 400 /
    CLI nonzero exit / local client ValueError / remote client body)."""

    # -- MCP ------------------------------------------------------------
    async def test_mcp_feasible_hint_honored(self, storage) -> None:
        mcp = create_mcp_server(storage=storage)
        blocks = text_blocks(await mcp.call_tool(
            name="recommend_population",
            arguments={"items": ["customers.name"], "root_hint": "orders", "format": "json"},
        ))
        payload = json.loads(_text(blocks))
        assert payload["population"] == "orders"

    async def test_mcp_bad_hint_friendly_error(self, storage) -> None:
        mcp = create_mcp_server(storage=storage)
        blocks = text_blocks(await mcp.call_tool(
            name="recommend_population",
            arguments={"items": ["orders.status"], "data_source": "mydb", "root_hint": "nope"},
        ))
        assert "failed" in _text(blocks).lower()

    # -- REST -----------------------------------------------------------
    def test_rest_feasible_hint_honored(self, storage) -> None:
        client = TestClient(create_app(storage=storage))
        resp = client.post(
            "/recommend-population",
            json={"items": ["customers.name"], "root_hint": "orders"},
        )
        assert resp.status_code == 200
        assert resp.json()["population"] == "orders"

    def test_rest_bad_hint_400(self, storage) -> None:
        client = TestClient(create_app(storage=storage))
        resp = client.post(
            "/recommend-population",
            json={"items": ["orders.status"], "data_source": "mydb", "root_hint": "nope"},
        )
        assert resp.status_code == 400

    # -- CLI ------------------------------------------------------------
    def test_cli_feasible_hint_honored(self, storage, capsys) -> None:

        args = argparse.Namespace(
            storage=storage.base_dir,
            items=["customers.name"], data_source=None,
            format="json", root_hint="orders",
        )
        _run_recommend_population(args)
        payload = json.loads(capsys.readouterr().out)
        assert payload["population"] == "orders"

    def test_cli_bad_hint_nonzero_exit(self, storage, monkeypatch: pytest.MonkeyPatch, capsys) -> None:
        monkeypatch.setattr(sys, "argv", [
            "slayer", "recommend-population", "orders.status", "--data-source", "mydb",
            "--root-hint", "nope", "--storage", storage.base_dir,
        ])
        with pytest.raises(SystemExit) as exc:
            main()
        assert exc.value.code == 1
        captured = capsys.readouterr()
        assert captured.err.startswith("Error: ")
        assert len(captured.err.strip().splitlines()) == 1
        assert "Error" not in captured.out

    def test_cli_parser_accepts_root_hint(self, storage, monkeypatch: pytest.MonkeyPatch, capsys) -> None:


        monkeypatch.setattr(sys, "argv", [
            "slayer", "recommend-population", "customers.name",
            "--root-hint", "orders", "--storage", storage.base_dir, "--format", "json",
        ])
        main()
        payload = json.loads(capsys.readouterr().out)
        assert payload["population"] == "orders"  # the hint wins

    # -- SlayerClient (local engine) ------------------------------------
    def test_client_local_feasible_hint_honored(self, storage) -> None:

        client = SlayerClient(storage=storage)
        rec = client.recommend_population_sync(["customers.name"], root_hint="orders")
        assert rec.population == "orders"

    async def test_client_local_bad_hint_raises(self, storage) -> None:


        client = SlayerClient(storage=storage)
        with pytest.raises(ValueError):
            await client.recommend_population(["orders.status"], root_hint="nope")

    # -- SlayerClient (remote HTTP) sends root_hint only when set -------
    async def test_client_remote_sends_root_hint_only_when_set(self) -> None:

        client = SlayerClient(url="https://testserver")
        captured: list[dict] = []

        async def fake_request(method, path, json=None, params=None):  # NOSONAR(S7503) — async required: stub is awaited via client._request
            captured.append(json or {})
            return {
                "data_source": "mydb", "population": "orders",
                "reachable": True, "item_paths": [], "coverage": [],
                "message": "", "warnings": [],
            }

        client._request = fake_request  # type: ignore[assignment]

        await client.recommend_population(["customers.name"], root_hint="orders")
        await client.recommend_population(["customers.name"])

        assert captured[0].get("root_hint") == "orders"
        assert "root_hint" not in captured[1]

