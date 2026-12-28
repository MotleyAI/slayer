"""Print the size of the MCP tool surface ``slayer mcp`` serves: chars and estimated tokens per tool, per group, total.

    poetry run python scripts/mcp_surface_report.py [--flavor json|sql] [--toolset all|query] [--read-only-storage]
        [--always-load-query]
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import sys
import tempfile
from collections.abc import Sequence
from pathlib import Path

from mcp.types import Tool
from pydantic import BaseModel

from slayer.cli import add_tool_config_args, tool_config
from slayer.mcp.server import create_mcp_server
from slayer.storage.base import resolve_storage

Groups = Sequence[tuple[str, Sequence[str]]]
#: The report's sections; a served tool left out of them is an error.
TOOL_GROUPS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("Query and explore", ("query", "inspect", "search", "datasets_summary", "recommend_population")),
    (
        "Datasources",
        (
            "list_datasources", "describe_datasource", "create_datasource", "edit_datasource", "delete_datasource",
            "ingest_datasource", "validate_datasets", "get_datasource_priority", "set_datasource_priority",
        ),
    ),
    ("Datasets", ("create_dataset", "edit_dataset", "delete_dataset")),
    ("Semantic models", ("create_semantic_model", "edit_semantic_model", "delete_semantic_model")),
    (
        "Ontologies",
        (
            "create_ontology", "edit_ontology", "delete_ontology",
            "create_ontology_mapping", "edit_ontology_mapping", "delete_ontology_mapping",
        ),
    ),
    ("Memories", ("save_memory", "forget_memory")),
)


class ToolSize(BaseModel):
    name: str
    group: str
    chars: int
    tokens: int


class GroupSize(BaseModel):
    name: str
    chars: int
    tokens: int


class SurfaceReport(BaseModel):
    tools: list[ToolSize]
    groups: list[GroupSize]
    chars: int
    tokens: int


def estimated_tokens(chars: int) -> int:
    return math.ceil(chars / 4)


def surface_size(tool: Tool) -> int:
    """Chars of the description, the JSON input schema and the JSON output schema, if any."""
    output = json.dumps(tool.output_schema) if tool.output_schema is not None else ""
    return len(tool.description or "") + len(json.dumps(tool.input_schema)) + len(output)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    add_tool_config_args(parser)
    return parser


def served_tools(args: argparse.Namespace) -> list[Tool]:
    """The tools ``slayer mcp`` lists under ``args``, served over an empty scratch store."""
    config = tool_config(args)
    with tempfile.TemporaryDirectory() as scratch:
        path = str(Path(scratch) / "store")
        storage = resolve_storage(path)
        if config["read_only_storage"]:
            storage = resolve_storage(path, read_only=True)
        server = create_mcp_server(storage, **config)
        try:
            return asyncio.run(server.list_tools())
        finally:
            asyncio.run(getattr(server, "_slayer_engine").aclose())


def report(*, tools: Sequence[Tool], groups: Groups = TOOL_GROUPS) -> SurfaceReport:
    """``tools`` sized and grouped; a tool in no group is refused."""
    group_of = {name: title for title, names in groups for name in names}
    ungrouped = sorted(t.name for t in tools if t.name not in group_of)
    if ungrouped:
        raise ValueError(f"Tools in no group: {', '.join(ungrouped)}")
    order = {name: i for i, name in enumerate(group_of)}
    sizes_by_tool = [(t, surface_size(t)) for t in sorted(tools, key=lambda t: order[t.name])]
    rows = [
        ToolSize(name=t.name, group=group_of[t.name], chars=n, tokens=estimated_tokens(n)) for t, n in sizes_by_tool
    ]
    totals = [(title, sum(r.chars for r in rows if r.group == title)) for title, _ in groups]
    sizes = [GroupSize(name=title, chars=n, tokens=estimated_tokens(n)) for title, n in totals
             if any(r.group == title for r in rows)]
    chars = sum(r.chars for r in rows)
    return SurfaceReport(tools=rows, groups=sizes, chars=chars, tokens=estimated_tokens(chars))


def render(result: SurfaceReport) -> str:
    width = max(len(r.name) for r in result.tools) + 2
    lines: list[str] = []
    for group in result.groups:
        lines.append(f"{group.name:<{width + 2}}{group.chars:>10,}{group.tokens:>9,}")
        lines += [f"  {r.name:<{width}}{r.chars:>10,}{r.tokens:>9,}" for r in result.tools if r.group == group.name]
    lines.append(f"{'Total':<{width + 2}}{result.chars:>10,}{result.tokens:>9,}")
    header = f"{'Tool':<{width + 2}}{'chars':>10}{'~tokens':>9}"
    return "\n".join([header, *lines]) + "\n"


def configuration(args: argparse.Namespace) -> str:
    """The flavour, toolset and storage mode ``args`` select, as one line."""
    config = tool_config(args)
    storage = "read-only storage" if config["read_only_storage"] else "writable storage"
    return f"flavor {config['flavor']}, toolset {config['toolset']}, {storage}"


def main(argv: Sequence[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    sys.stdout.write(f"{configuration(args)}\n\n{render(report(tools=served_tools(args)))}")


if __name__ == "__main__":
    main()
