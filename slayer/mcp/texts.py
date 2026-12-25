"""The flavoured texts of the MCP server: its instructions, description and the shape-topic pointer."""

from __future__ import annotations

from slayer.core.enums import McpFlavor, McpToolset

#: The tools of the ``query`` toolset.
QUERY_TOOLSET: frozenset[str] = frozenset({
    "query", "inspect", "search", "datasets_summary", "recommend_population", "save_memory", "forget_memory",
})
SHAPE_TOPIC: dict[McpFlavor, str] = {McpFlavor.JSON: "help:json_queries", McpFlavor.SQL: "help:sql_queries"}
_WRAPPERS = frozenset({"variables", "data_source", "show_sql", "dry_run", "explain", "format"})
#: The ``query`` arguments each flavour lists; every argument is accepted in both.
ADVERTISED_QUERY_ARGUMENTS: dict[McpFlavor, frozenset[str]] = {
    McpFlavor.JSON: _WRAPPERS | {"query", "refine"},
    McpFlavor.SQL: _WRAPPERS | {"sql", "parameters"},
}
_CONNECT = ("create_datasource", "describe_datasource", "ingest_datasource", "datasets_summary")
_QUERY_FORM = {McpFlavor.JSON: "a query object as `query`", McpFlavor.SQL: "a SLayer SQL statement as `sql`"}


def served(name: str, *, toolset: McpToolset, read_only_hint: bool, read_only: bool) -> bool:
    """Whether the tool ``name`` is listed under ``toolset`` and the storage mode."""
    if read_only and not read_only_hint:
        return False
    return toolset is McpToolset.ALL or name in QUERY_TOOLSET


def server_instructions(*, flavor: McpFlavor, tools: frozenset[str], read_only: bool) -> str:
    """The cross-tool workflow and the one-query rule, naming only ``tools``."""
    lines = [
        "SLayer is a semantic layer: describe the data you want, and it writes and runs the SQL, joins included.",
        "To answer a question: search(question='...') finds datasets and saved learnings; inspect the dataset; then "
        f"make one query call with {_QUERY_FORM[flavor]}.",
        "One question is one query: a single query puts several grains on one row (shares of a total, ranks, top N "
        "per group), compares periods, nests aggregates and aggregates joined datasets without double counting. "
        "Never split an answer into several queries or combine their results yourself.",
        f"Help: inspect(reference=['help:intro', '{SHAPE_TOPIC[flavor]}'], entity_type='help').",
    ]
    if set(_CONNECT) <= tools:
        lines.append(f"To connect a database: {' → '.join(_CONNECT)}.")
    if read_only:
        lines.append("This server is read-only: it changes no datasource, dataset or memory.")
    return "\n".join(lines)


def server_description(*, tools: frozenset[str], read_only: bool) -> str:
    """What the server is for, naming no tool."""
    head = ("Query databases by describing the data you want; SLayer writes and runs the SQL, joins included.")
    if read_only:
        return f"{head} Read-only: it explores and queries the stored datasets and changes nothing."
    if "create_datasource" in tools:
        return f"{head} Also connects datasources, builds and edits datasets, and keeps agent memories."
    return f"{head} Also keeps agent memories."
