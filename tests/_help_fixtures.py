"""Help catalogs, a small warehouse store, and inspect / search run on each surface for the help and search-kind tests."""

from __future__ import annotations

import asyncio
import json
import re
import sys
from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.client.slayer_client import SlayerClient
from slayer.embeddings import client as embedding_client
from slayer.help import HelpCatalog, HelpTopic, builtin_catalog
from slayer.inspect.service import InspectService
from slayer.mcp.server import create_mcp_server
from slayer.search.service import SearchService
from slayer.storage.base import StorageBackend
from slayer.storage.yaml_storage import YAMLStorage
from tests._cli_inprocess import run_cli_in_process
from tests._mcp_results import text_blocks
from tests.search_helpers import seed_warehouse_datasets

BUILTIN_IDS = ("intro", "datasets", "workflow", "aggregations", "transforms", "time", "relationships", "json_queries",
               "sql_queries")
KINDS = ("datasource", "dataset", "field", "metric", "aggregation", "semantic_model", "memory", "help")
SURFACES = ("service", "mcp", "rest", "cli", "client")
HELP_REF = re.compile(r"help:([A-Za-z_]\w*(?:\.\w+)*)")


def topic(catalog: HelpCatalog, topic_id: str) -> HelpTopic:
    found = catalog.get(topic_id)
    assert found is not None, topic_id
    return found


def tail(text: str, n: int = 60) -> str:
    return text.strip()[-n:]


def host_catalog() -> HelpCatalog:
    """The built-in catalog plus the host topic ``motley.x``."""
    return builtin_catalog().compose(extra=[HelpTopic(id="motley.x", description="Host topic.",
                                                      body="Host-only body about decks and MOTLEYMARK.")])


def json_strings(node: Any) -> list[str]:
    """Every string value in a decoded JSON document."""
    if isinstance(node, str):
        return [node]
    if isinstance(node, dict):
        return [s for v in node.values() for s in json_strings(v)]
    if isinstance(node, list):
        return [s for v in node for s in json_strings(v)]
    return []


def in_order(text: str, needles: list[str]) -> bool:
    positions = [text.find(n) for n in needles]
    return all(p >= 0 for p in positions) and positions == sorted(positions)


async def warehouse(base: Path) -> YAMLStorage:
    storage = YAMLStorage(base_dir=str(base))
    await seed_warehouse_datasets(storage)
    return storage


# --------------------------------------------------------------------------- #
# Surfaces
# --------------------------------------------------------------------------- #
async def mcp_call(storage: StorageBackend, tool: str, *, catalog: HelpCatalog | None = None,
                   read_only: bool = False, flavor: str = "json", **arguments: Any) -> str:
    """One MCP ``tool`` call on a fresh server of ``flavor`` over ``storage``; the text reply."""
    server = create_mcp_server(storage=storage, read_only_storage=read_only, help_catalog=catalog, flavor=flavor)
    try:
        blocks = text_blocks(await server.call_tool(name=tool, arguments=arguments))
    finally:
        await getattr(server, "_slayer_engine").aclose()
    return blocks[0].text


def _cli_inspect_args(reference: str | list[str] | None, entity_type: str, *, compact: bool = True,
                      format: str = "markdown", descriptions_max_chars: int | None = None) -> list[str]:
    refs = [] if reference is None else [reference] if isinstance(reference, str) else list(reference)
    args = ["inspect", *refs, "--type", entity_type, "--format", format]
    if not compact:
        args.append("--no-compact")
    if descriptions_max_chars is not None:
        args += ["--descriptions-max-chars", str(descriptions_max_chars)]
    return args


def inspect_on(surface: str, storage: YAMLStorage, **args: Any) -> str:
    """``inspect`` on ``surface``; an error comes back as its text."""
    if surface == "service":
        try:
            return asyncio.run(InspectService(storage=storage).inspect(**args))
        except ValueError as exc:
            return f"Error: {exc}"
    if surface == "mcp":
        return asyncio.run(mcp_call(storage, "inspect", **args))
    if surface == "rest":
        with TestClient(create_app(storage=storage)) as client:
            response = client.post("/inspect", json=args)
        body = response.json()
        return body["result"] if response.status_code == 200 else f"Error: {body.get('detail')}"
    if surface == "cli":
        result = run_cli_in_process([*_cli_inspect_args(**args), "--storage", storage.base_dir])
        return result.stdout if result.returncode == 0 else f"Error: {result.stderr}"
    assert surface == "client"
    try:
        return SlayerClient(storage=storage).inspect_sync(**args)
    except ValueError as exc:
        return f"Error: {exc}"


def _cli_search_args(*, question: str | None = None, entities: list[str] | None = None,
                     kinds: list[str] | None = None, max_results: int | None = None, datasource: str | None = None,
                     cypher_filter: str | None = None, compact: bool = True) -> list[str]:
    args = ["search", *([question] if question is not None else []), "--format", "json"]
    for entity in entities or []:
        args += ["--entity", entity]
    for kind in kinds or []:
        args += ["--kind", kind]
    if max_results is not None:
        args += ["--max-results", str(max_results)]
    if datasource is not None:
        args += ["--datasource", datasource]
    if cypher_filter is not None:
        args += ["--cypher-filter", cypher_filter]
    if not compact:
        args.append("--verbose")
    return args


def _decoded(text: str) -> dict[str, Any]:
    try:
        decoded = json.loads(text)
    except ValueError:
        return {"error": text}
    return decoded if isinstance(decoded, dict) and "results" in decoded else {"error": text}


def search_on(surface: str, storage: YAMLStorage, **args: Any) -> dict[str, Any]:
    """``search`` on ``surface`` as ``{"results", "warnings"}``, or ``{"error"}``."""
    if surface == "service":
        try:
            return asyncio.run(SearchService(storage=storage).search(**args)).model_dump(mode="json")
        except ValueError as exc:
            return {"error": str(exc)}
    if surface == "mcp":
        return _decoded(asyncio.run(mcp_call(storage, "search", **args)))
    if surface == "rest":
        with TestClient(create_app(storage=storage)) as client:
            response = client.post("/search", json=args)
        return response.json() if response.status_code == 200 else {"error": str(response.json().get("detail"))}
    if surface == "cli":
        result = run_cli_in_process([*_cli_search_args(**args), "--storage", storage.base_dir])
        return _decoded(result.stdout) if result.returncode == 0 else {"error": result.stderr}
    assert surface == "client"
    try:
        return asyncio.run(SlayerClient(storage=storage).search(**args)).model_dump(mode="json")
    except ValueError as exc:
        return {"error": str(exc)}


# --------------------------------------------------------------------------- #
# Embeddings
# --------------------------------------------------------------------------- #
class EmbedCalls:
    """The texts of every batched embedding call."""

    def __init__(self) -> None:
        self.batches: list[list[str]] = []

    def texts_matching(self, needles: list[str]) -> list[str]:
        return [t for batch in self.batches for t in batch if any(n in t for n in needles)]

    def batches_matching(self, needles: list[str]) -> list[list[str]]:
        return [b for b in self.batches if any(n in t for t in b for n in needles)]


def stub_embeddings(monkeypatch: Any, *, vector_for: Any, query_vector: list[float],
                    model: str = "test-help-model") -> EmbedCalls:
    """Turn the embedding channel on with deterministic vectors: ``vector_for(text)`` per embedded text."""
    calls = EmbedCalls()

    async def embed_batch(texts: list[str], *, model: str | None = None) -> list[list[float] | None]:  # NOSONAR(S7503) — replaces an async seam
        calls.batches.append(list(texts))
        return [vector_for(t) for t in texts]

    async def embed_query(text: str, *, model: str | None = None) -> list[float] | None:  # NOSONAR(S7503) — replaces an async seam
        return query_vector

    original_batch, original_query = embedding_client.embed_batch, embedding_client.embed_query
    embedding_client._reset_query_cache()
    monkeypatch.setenv(embedding_client.SLAYER_EMBEDDING_MODEL_ENV, model)
    monkeypatch.setattr(embedding_client, "is_available", lambda: True)
    for module in list(sys.modules.values()):
        if not getattr(module, "__name__", "").startswith("slayer"):
            continue
        if getattr(module, "embed_batch", None) is original_batch:
            monkeypatch.setattr(module, "embed_batch", embed_batch)
        if getattr(module, "embed_query", None) is original_query:
            monkeypatch.setattr(module, "embed_query", embed_query)
    return calls
