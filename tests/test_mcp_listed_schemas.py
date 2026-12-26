"""The input schemas the MCP server lists: compacted, enumerated, without internals or output schemas."""

from __future__ import annotations

import contextlib
import json
from collections import Counter
from collections.abc import AsyncGenerator, Iterator
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from mcp.client import Client
from mcp.types import CallToolResult, TextContent, Tool

from slayer.api.server import create_app
from slayer.core.enums import DataType, McpFlavor
from slayer.core.models import DatasetField, DatasetMetric, DatasourceConfig, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.inspect.service import VALID_ENTITY_TYPES
from slayer.mcp.schema_compaction import advertised_schema, compact_schema
from slayer.mcp.server import create_mcp_server
from slayer.mcp.texts import ADVERTISED_QUERY_ARGUMENTS
from slayer.search.service import SEARCH_KINDS
from slayer.storage.sqlite_conn import transaction
from slayer.storage.yaml_storage import YAMLStorage

DS = "shop"
NULL = {"type": "null"}
_MAPS = ("properties", "$defs", "patternProperties")
_DATA = ("default", "enum", "const", "examples")
_INTERNALS = ("population_inferred", "load_warning")
#: (tool, path to a node) whose null clears a value or opens a bound.
MEANINGFUL_NULLS = [
    ("edit_datasource", ("properties", "time_zone")),
    ("edit_dataset", ("properties", "ai_context")),
    ("edit_dataset", ("properties", "meta")),
    ("edit_semantic_model", ("properties", "ai_context")),
    *(("query", ("$defs", "QueryRefinement", "properties", name))
      for name in ("limit", "offset", "order", "main_time_dimension", "time_zone")),
]
#: Refinement settings that refuse null.
NULL_FREE_REFINEMENTS = ("whole_periods_only", "distinct_dimension_values")
FORMATS = {
    "query": {"markdown", "json", "csv"},
    "inspect": {"markdown", "json"},
    "datasets_summary": {"markdown", "json"},
    "recommend_population": {"markdown", "json"},
}
#: REST schemas of query and dataset entities, followed through their references.
REST_ENTITY_ROOTS = ("QueryRequest", "QueryListRequest", "SqlRequest", "SlayerDataset")


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def _nodes(node: Any, path: tuple[str, ...] = ()) -> Iterator[tuple[tuple[str, ...], dict[str, Any]]]:
    """Every schema node under ``node`` with its path; names in property / definition maps are not keywords."""
    if isinstance(node, list):
        for i, child in enumerate(node):
            yield from _nodes(child, (*path, str(i)))
        return
    if not isinstance(node, dict):
        return
    yield path, node
    for key, child in node.items():
        if key in _MAPS and isinstance(child, dict):
            for name, sub in child.items():
                yield from _nodes(sub, (*path, key, name))
        elif key not in _DATA:
            yield from _nodes(child, (*path, key))


def _at(schema: dict[str, Any], path: tuple[str, ...]) -> dict[str, Any]:
    for key in path:
        schema = schema[key]
    return schema


def _admits_null(node: dict[str, Any]) -> bool:
    return node.get("type") == "null" or NULL in node.get("anyOf", [])


def _descriptions(schema: dict[str, Any]) -> Counter[str]:
    return Counter(n["description"] for _, n in _nodes(schema) if isinstance(n.get("description"), str))


def _text(result: CallToolResult) -> str:
    (block,) = result.content
    assert isinstance(block, TextContent)
    return block.text


@contextlib.asynccontextmanager
async def _connected(storage: YAMLStorage, **server_kwargs: Any) -> AsyncGenerator[tuple[Any, Client], None]:
    server = create_mcp_server(storage=storage, _seed_help=False, **server_kwargs)
    try:
        async with Client(server, mode="legacy") as client:
            yield server, client
    finally:
        await getattr(server, "_slayer_engine").aclose()


async def _listed(tmp_path: Path) -> tuple[Any, dict[str, Tool]]:
    """The server and its tools as a client session lists them."""
    async with _connected(YAMLStorage(base_dir=str(tmp_path))) as (server, client):
        return server, {t.name: t for t in (await client.list_tools()).tools}


def _advertised(name: str, schema: dict[str, Any]) -> dict[str, Any]:
    """``schema`` as the default (JSON) flavour lists it: ``query`` keeps only its advertised arguments."""
    if name != "query":
        return schema
    return advertised_schema(schema, properties=ADVERTISED_QUERY_ARGUMENTS[McpFlavor.JSON])


def _argument_schema(server: Any, name: str) -> dict[str, Any]:
    """The JSON schema of tool ``name``'s argument model, before any compaction."""
    return server._tool_manager.get_tool(name).fn_metadata.arg_model.model_json_schema(by_alias=True)


async def _shop(base: Path) -> YAMLStorage:
    """``shop`` over a live SQLite file: ``orders``, and two saved queries over it, ``flagged`` carrying
    ``population_inferred`` and ``plain`` not."""
    db = base / "shop.db"
    with transaction(str(db)) as conn:
        conn.executescript(
            "CREATE TABLE orders (order_id INTEGER PRIMARY KEY, customer_id TEXT, amount REAL);"
            "INSERT INTO orders VALUES (1, 'c1', 10.0), (2, 'c2', 20.0), (3, 'c1', 5.0);"
        )
    storage = YAMLStorage(base_dir=str(base / "store"))
    await storage.save_datasource(DatasourceConfig(name=DS, type="sqlite", database=str(db)))
    await storage.save_dataset(SlayerDataset(name="orders", source="orders", data_source=DS, fields=[
        DatasetField(name="order_id", datatype=DataType.INTEGER),
        DatasetField(name="customer_id", datatype=DataType.STRING),
        DatasetField(name="amount", datatype=DataType.FLOAT),
    ], primary_key=["order_id"]))
    engine = SlayerQueryEngine(storage=storage)
    try:
        for name, flag in (("flagged", True), ("plain", False)):
            await engine.save_dataset(SlayerDataset(name=name, data_source=DS, source_queries=[
                SlayerQuery.model_validate({
                    "population": "orders", "population_inferred": flag,
                    "metrics": ["sum(orders.amount)"], "dimensions": ["orders.customer_id"],
                }),
            ]))
    finally:
        await engine.aclose()
        engine.close()
    return storage


def _table_rows(text: str) -> list[str]:
    return [line for line in text.splitlines() if line.startswith("|")]


# --------------------------------------------------------------------------- #
# Compaction
# --------------------------------------------------------------------------- #
class TestCompaction:
    async def test_no_titles_null_defaults_or_open_additional_properties(self, tmp_path: Path) -> None:
        _, tools = await _listed(tmp_path)
        noise = [
            (name, path, key)
            for name, tool in tools.items()
            for path, node in _nodes(tool.input_schema)
            for key in ("title", "default", "additionalProperties")
            if key in node and (key == "title" or node[key] is (None if key == "default" else True))
        ]
        assert noise == []

    async def test_a_null_default_parameter_is_listed_without_its_null_branch(self, tmp_path: Path) -> None:
        _, tools = await _listed(tmp_path)
        prop = tools["inspect"].input_schema["properties"]["descriptions_max_chars"]
        assert set(prop) == {"type", "description"}
        assert prop["type"] == "integer"

    @pytest.mark.parametrize(("tool", "path"), MEANINGFUL_NULLS, ids=[f"{t}.{p[-1]}" for t, p in MEANINGFUL_NULLS])
    async def test_meaningful_null_branches_are_kept(self, tmp_path: Path, tool: str, path: tuple[str, ...]) -> None:
        _, tools = await _listed(tmp_path)
        assert _admits_null(_at(tools[tool].input_schema, path))

    @pytest.mark.parametrize("name", NULL_FREE_REFINEMENTS)
    async def test_null_refusing_refinements_list_no_null(self, tmp_path: Path, name: str) -> None:
        _, tools = await _listed(tmp_path)
        assert not _admits_null(tools["query"].input_schema["$defs"]["QueryRefinement"]["properties"][name])

    async def test_a_null_refine_limit_clears_the_saved_limit(self, tmp_path: Path) -> None:
        storage = await _shop(tmp_path)
        engine = SlayerQueryEngine(storage=storage)
        try:
            await engine.save_dataset(SlayerDataset(name="limited", data_source=DS, source_queries=[
                SlayerQuery.model_validate({
                    "population": "orders", "metrics": ["sum(orders.amount)"],
                    "dimensions": ["orders.customer_id"], "limit": 1,
                }),
            ]))
        finally:
            await engine.aclose()
            engine.close()
        async with _connected(storage) as (_, client):
            kept = await client.call_tool("query", {"query": "limited"})
            cleared = await client.call_tool("query", {"query": "limited", "refine": {"limit": None}})
        assert not cleared.is_error, _text(cleared)
        assert len(_table_rows(_text(kept))) + 1 == len(_table_rows(_text(cleared)))

    async def test_date_range_bounds_still_admit_null(self, tmp_path: Path) -> None:
        _, tools = await _listed(tmp_path)
        date_range = tools["query"].input_schema["$defs"]["TimeDimension"]["properties"]["date_range"]
        [pair] = [form for form in date_range["anyOf"] if form.get("type") == "array"]
        assert _admits_null(pair["items"])

    async def test_closed_objects_stay_closed(self, tmp_path: Path) -> None:
        server, tools = await _listed(tmp_path)
        for name, tool in tools.items():
            def closed(schema: dict[str, Any]) -> int:
                return sum(1 for _, n in _nodes(schema) if n.get("additionalProperties") is False)
            assert closed(tool.input_schema) == closed(_argument_schema(server, name)), name
        assert any(n.get("additionalProperties") is False for _, n in _nodes(tools["query"].input_schema))

    async def test_every_listed_schema_is_the_compaction_of_its_argument_model(self, tmp_path: Path) -> None:
        server, tools = await _listed(tmp_path)
        for name, tool in tools.items():
            assert tool.input_schema == _advertised(name, compact_schema(_argument_schema(server, name))), name

    async def test_compaction_keeps_every_description(self, tmp_path: Path) -> None:
        server, tools = await _listed(tmp_path)
        for name, tool in tools.items():
            assert _descriptions(tool.input_schema) == _descriptions(
                _advertised(name, compact_schema(_argument_schema(server, name)))), name

    async def test_one_schema_per_tool(self, tmp_path: Path) -> None:
        server, tools = await _listed(tmp_path)
        for name, tool in tools.items():
            checked = server._tool_input_schema(name)
            assert checked == tool.input_schema, name
            assert compact_schema(checked) == checked, name

    async def test_explicit_null_runs_as_if_omitted(self, tmp_path: Path) -> None:
        async with _connected(YAMLStorage(base_dir=str(tmp_path))) as (_, client):
            omitted = await client.call_tool("inspect", {"entity_type": "help"})
            explicit = await client.call_tool("inspect", {"entity_type": "help", "descriptions_max_chars": None})
        assert not explicit.is_error, _text(explicit)
        assert _text(explicit) == _text(omitted)


# --------------------------------------------------------------------------- #
# Output schemas
# --------------------------------------------------------------------------- #
class TestNoOutputSchema:
    async def test_no_tool_lists_an_output_schema(self, tmp_path: Path) -> None:
        _, tools = await _listed(tmp_path)
        assert {name for name, tool in tools.items() if tool.output_schema is not None} == set()

    async def test_a_call_returns_text_only(self, tmp_path: Path) -> None:
        storage = await _shop(tmp_path)
        async with _connected(storage) as (_, client):
            current = await client.call_tool(
                "edit_dataset", {"dataset_name": "orders", "data_source": DS, "description": "Orders."},
            )
            deprecated = await client.call_tool(
                "edit_dataset", {"model_name": "orders", "data_source": DS, "description": "All orders."},
            )
        for result in (current, deprecated):
            assert not result.is_error, _text(result)
            assert result.structured_content is None
        now, old = json.loads(_text(current)), json.loads(_text(deprecated))
        body = {k: v for k, v in now.items() if k != "warnings"}
        assert body == {"success": True, "dataset_name": "orders", "changes": ["updated description"],
                        "message": "Applied 1 change(s) to 'orders'"}
        assert {k: v for k, v in old.items() if k != "warnings"} == body
        assert [w for w in old["warnings"] if "model_name" in w and "dataset_name" in w] != []
        assert [w for w in now.get("warnings", []) if "model_name" in w] == []


# --------------------------------------------------------------------------- #
# Enumerated parameters
# --------------------------------------------------------------------------- #
class TestEnums:
    async def test_entity_type_enum_is_the_valid_entity_types(self, tmp_path: Path) -> None:
        _, tools = await _listed(tmp_path)
        enum = tools["inspect"].input_schema["properties"]["entity_type"]["enum"]
        assert sorted(enum) == sorted(VALID_ENTITY_TYPES)

    @pytest.mark.parametrize("tool", sorted(FORMATS))
    async def test_format_enum_is_the_valid_formats(self, tmp_path: Path, tool: str) -> None:
        _, tools = await _listed(tmp_path)
        enum = tools[tool].input_schema["properties"]["format"]["enum"]
        assert sorted(enum) == sorted(FORMATS[tool])

    async def test_kinds_items_enum_is_the_search_kinds(self, tmp_path: Path) -> None:
        _, tools = await _listed(tmp_path)
        enum = tools["search"].input_schema["properties"]["kinds"]["items"]["enum"]
        assert sorted(enum) == sorted(SEARCH_KINDS)

    async def test_a_deprecated_entity_type_still_runs_with_a_warning(self, tmp_path: Path) -> None:
        storage = await _shop(tmp_path)
        async with _connected(storage) as (_, client):
            old = await client.call_tool("inspect", {"entity_type": "model"})
            new = await client.call_tool("inspect", {"entity_type": "dataset"})
        assert not old.is_error, _text(old)
        warnings = [line for line in _text(old).splitlines() if "Warning" in line]
        assert any("model" in line and "dataset" in line for line in warnings), _text(old)

        def body(text: str) -> list[str]:
            return [line for line in text.splitlines() if line.strip() and "Warning" not in line]

        assert body(_text(old)) == body(_text(new))
        assert "`orders`" in _text(old)

    @pytest.mark.parametrize("spelling", ["JSON", " json "])
    async def test_a_differently_cased_format_still_returns_json(self, tmp_path: Path, spelling: str) -> None:
        async with _connected(YAMLStorage(base_dir=str(tmp_path))) as (_, client):
            result = await client.call_tool(
                "inspect", {"entity_type": "help", "reference": "help:intro", "format": spelling},
            )
        assert not result.is_error, _text(result)
        assert json.loads(_text(result))["canonical_id"] == "help:intro"


# --------------------------------------------------------------------------- #
# Internal fields and developer docstrings
# --------------------------------------------------------------------------- #
def _reached(components: dict[str, Any], roots: tuple[str, ...]) -> set[str]:
    """``roots`` and every component schema they reference, transitively."""
    seen: set[str] = set()
    todo = list(roots)
    while todo:
        name = todo.pop()
        if name in seen:
            continue
        seen.add(name)
        todo += [n["$ref"].rsplit("/", 1)[-1] for _, n in _nodes(components[name]) if "$ref" in n]
    return seen


class TestInternals:
    async def test_internals_absent_from_the_query_schema(self, tmp_path: Path) -> None:
        _, tools = await _listed(tmp_path)
        text = json.dumps(tools["query"].input_schema)
        assert [key for key in _INTERNALS if key in text] == []

    def test_internals_absent_from_the_rest_schema(self, tmp_path: Path) -> None:
        components = create_app(storage=YAMLStorage(base_dir=str(tmp_path))).openapi()["components"]["schemas"]
        entities = _reached(components, REST_ENTITY_ROOTS)
        assert {"SlayerDataset", "DatasetField", "DatasetMetric", "DatasetExtension"} <= entities
        leaked = [
            (name, key) for name in sorted(entities) for _, node in _nodes(components[name])
            for key in _INTERNALS if key in node.get("properties", {})
        ]
        assert leaked == []
        assert "description" not in components["CustomGranularity"]

    @pytest.mark.parametrize("tool", ["create_datasource", "edit_datasource"])
    async def test_custom_granularity_carries_no_docstring(self, tmp_path: Path, tool: str) -> None:
        _, tools = await _listed(tmp_path)
        schema = tools[tool].input_schema
        assert "description" not in schema["$defs"]["CustomGranularity"]
        assert (schema["properties"]["granularities"].get("description") or "").strip()

    async def test_a_stored_query_carrying_population_inferred_still_runs(self, tmp_path: Path) -> None:
        storage = await _shop(tmp_path)
        stored = await storage.get_dataset("flagged", data_source=DS)
        assert stored is not None
        assert stored.source_queries is not None
        first = stored.source_queries[0]
        assert isinstance(first, SlayerQuery)
        assert first.population_inferred is True
        async with _connected(storage) as (_, client):
            flagged = await client.call_tool("query", {"query": "flagged"})
            plain = await client.call_tool("query", {"query": "plain"})
        assert not flagged.is_error, _text(flagged)
        assert _table_rows(_text(flagged)) == _table_rows(_text(plain))
        assert "| c1 | 15.0 |" in _text(flagged)

    async def test_input_carrying_internal_fields_is_accepted(self, tmp_path: Path) -> None:
        storage = await _shop(tmp_path)
        query = {"population": "orders", "population_inferred": True, "metrics": ["sum(orders.amount)"]}
        async with _connected(storage) as (_, client):
            result = await client.call_tool("query", {"query": query})
        assert not result.is_error, _text(result)
        assert "35.0" in _text(result)
        response = TestClient(create_app(storage=storage)).post("/query", json=query)
        assert response.status_code == 200, response.text
        assert response.json()["data"] == [{"orders.amount_sum": 35.0}]

    async def test_rest_dataset_input_carrying_load_warning_is_accepted(self, tmp_path: Path) -> None:
        rest = TestClient(create_app(storage=await _shop(tmp_path)))
        created = rest.post("/datasets", json={
            "name": "orders_copy", "source": "orders", "data_source": DS,
            "fields": [{"name": "order_id", "datatype": "Integer", "load_warning": "w"}],
            "metrics": [{"name": "n", "expression": "count(*)", "load_warning": "w"}],
        })
        assert created.status_code == 200, created.text
        assert created.json()["status"] == "created"
        served = rest.get(f"/datasets/orders_copy?data_source={DS}")
        assert served.status_code == 200, served.text
        assert [key for key in _INTERNALS if key in served.text] == []

    def test_models_still_read_the_internal_fields(self) -> None:
        assert SlayerQuery.model_validate(
            {"population": "orders", "population_inferred": True, "metrics": ["count(orders.*)"]},
        ).population_inferred is True
        assert DatasetField.model_validate({"name": "f", "load_warning": "w"}).load_warning == "w"
        assert DatasetMetric.model_validate({"name": "m", "expression": "count(*)", "load_warning": "w"}).load_warning == "w"
