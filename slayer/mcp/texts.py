"""The flavoured texts of the MCP server: its instructions, description and the shape-topic pointer."""

from __future__ import annotations

from collections.abc import Mapping

from slayer.core.enums import ALL_TRANSFORMS, BUILTIN_AGGREGATIONS, McpFlavor, McpToolset
from slayer.core.keys import SCALAR_SPECS

#: The tools of the ``query`` toolset.
QUERY_TOOLSET: frozenset[str] = frozenset({
    "query", "inspect", "search", "datasets_summary", "recommend_population", "save_memory", "forget_memory",
})
SHAPE_TOPIC: dict[McpFlavor, str] = {McpFlavor.JSON: "help:json_queries", McpFlavor.SQL: "help:sql_queries"}
_WRAPPERS = frozenset({"variables", "data_source", "show_sql", "dry_run", "explain", "format"})
#: The ``query`` arguments each flavour lists.
ADVERTISED_QUERY_ARGUMENTS: dict[McpFlavor, frozenset[str]] = {
    McpFlavor.JSON: _WRAPPERS | {"query", "refine"},
    McpFlavor.SQL: frozenset({"sql", "data_source", "format"}),
}
#: The arguments each other ``query``-toolset tool lists on a SQL-flavour server; every one is still accepted.
SQL_LISTED: dict[str, frozenset[str]] = {
    "inspect": frozenset({"entity_type", "reference", "compact"}),
    "search": frozenset({"question", "entities", "kinds"}),
    "datasets_summary": frozenset({"datasource_name", "compact"}),
    "recommend_population": frozenset({"items"}),
    "save_memory": frozenset({"learning", "linked_entities"}),
    "forget_memory": frozenset({"id"}),
}
_CONNECT = ("create_datasource", "describe_datasource", "ingest_datasource", "datasets_summary")


def served(name: str, *, toolset: McpToolset, read_only_hint: bool, read_only: bool) -> bool:
    """Whether the tool ``name`` is listed under ``toolset`` and the storage mode."""
    if read_only and not read_only_hint:
        return False
    return toolset is McpToolset.ALL or name in QUERY_TOOLSET


#: The SQL flavour's ablation switches: each factory argument and its CLI flag.
ABLATION_SWITCHES: dict[str, str] = {"function_names": "--function-names", "capability_list": "--capability-list"}
#: The instructions line the capability-list switch adds.
CAPABILITY_LINE = (
    "One statement puts several grains on one row (shares of a total, ranks, top N per group), compares periods, "
    "nests aggregates and aggregates joined datasets without double counting: never split a question into several "
    "statements or combine their results yourself."
)
#: The ``sql`` argument's description under the function-names switch.
FUNCTION_NAMES_ARGUMENT = (
    f"Aggregations: {' '.join(sorted(BUILTIN_AGGREGATIONS))}. Transforms: {' '.join(sorted(ALL_TRANSFORMS))}. "
    f"Scalar functions: {' '.join(sorted(SCALAR_SPECS))}."
)


def check_ablation_switches(*, flavor: McpFlavor, switches: Mapping[str, bool | None]) -> None:
    """Refuse an ablation switch, on or off, on a server not of the ``sql`` flavour."""
    given = [name for name, value in switches.items() if value is not None]
    if given and flavor is not McpFlavor.SQL:
        raise ValueError(f"{', '.join(given)}: an ablation switch of the sql flavour only.")


def server_instructions(*, flavor: McpFlavor, tools: frozenset[str], read_only: bool,
                        capability_list: bool = False) -> str:
    """The cross-tool workflow and the one-query rule, naming only ``tools``; with ``capability_list``, the SQL
    flavour's capability line."""
    if flavor is McpFlavor.JSON:
        lines = [
            "SLayer is a semantic layer: describe the data you want, and it writes and runs the SQL, joins included.",
            "To answer a question: search(question='...') finds datasets and saved learnings; inspect the dataset; then "
            "make one query call with a query object as `query`.",
            "One question is one query: a single query puts several grains on one row (shares of a total, ranks, top N "
            "per group), compares periods, nests aggregates and aggregates joined datasets without double counting. "
            "Never split an answer into several queries or combine their results yourself.",
            "Help: inspect(reference=['help:intro', 'help:aggregations', 'help:transforms', 'help:time', "
            f"'help:relationships', '{SHAPE_TOPIC[flavor]}'], entity_type='help').",
        ]
    else:
        lines = [
            "SLayer answers questions over datasets that know their relationships and metrics. search(question='…') "
            "finds datasets and saved notes; inspect a dataset for its fields; then answer with one query(sql=…) "
            "statement.",
        ]
        if capability_list:
            lines.append(CAPABILITY_LINE)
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


_ONE_QUERY = (
    "One {unit} puts several grains on one row, ranks and keeps the top N per group, compares periods, nests "
    "aggregates and aggregates joined datasets without double counting: never split a question into several "
    "{unit}s or combine their results yourself."
)
#: The ``query`` tool's description per flavour.
QUERY_DESCRIPTION: dict[McpFlavor, str] = {
    McpFlavor.JSON: "\n\n".join([
        "Answer one question with one query object: describe the result (population, dimensions, "
        "time_dimensions, metrics, filters, order, limit) and SLayer writes and runs the SQL, joins included. "
        + _ONE_QUERY.format(unit="query"),
        'query(query={"population": "orders", "dimensions": ["customers.regions.name"], '
        '"metrics": ["sum(orders.amount)"], "order": [{"field": "sum(orders.amount)", "direction": "desc"}], '
        '"limit": 3})',
        "`query` is a query object, a list of them (stages, the last one returned), or a saved query-backed "
        "dataset's name with optional `refine`. Without a `limit` a response stops at 20 rows. Check the row "
        "count, each aggregate's scope, NULLs and the sort. "
        "Query shapes: inspect(reference='help:json_queries', entity_type='help').",
    ]),
    McpFlavor.SQL: "\n\n".join([
        "\n".join([
            "Run one SLayer SQL statement: a SELECT over the datasets as tables.",
            "- Read a related dataset's field by its path, with no join: customers.regions.name in a statement FROM "
            "orders.",
            "- If you write a JOIN, put every aggregate inside AGG: AGG(SUM(o.amount)).",
            "- Answer one question with one statement. Without a LIMIT it returns 20 rows.",
        ]),
        "query(sql=\"SELECT customers.regions.name AS region, SUM(orders.amount) AS amount FROM orders "
        "GROUP BY 1 ORDER BY 2 DESC LIMIT 3\")",
        "Saved metrics, period comparisons, running totals and the non-standard functions:\n"
        "inspect(reference='help:sql_queries', entity_type='help').",
    ]),
}
#: The JSON flavour's ``sql`` argument description.
SQL_ARGUMENT = "A SLayer SQL statement instead of `query`."
QUERY_ARGUMENT = "A query object, a list of them (stages), or a saved query-backed dataset's name."
REFINE_ARGUMENT = (
    "With a saved query-backed dataset's name only: clauses merged into its final stage; help:json_queries#refinement."
)


RECOMMEND_DESCRIPTION = "\n\n".join([
    "Recommend the population (a query's root dataset) for a list of dataset.field and metric items, with each "
    "item's path from that root, ready to use as a query object's population and references: a joined field "
    "comes back as customers.regions.name, a root-owned one as status.",
    "The root is the field items' dataset that reaches every other one along many-to-one relationships, else "
    "the closest dataset determining them; when none is, population is null and the result says why, with the "
    "best partial roots. An aggregated item no path reaches is flagged unrelated. Call it once the item list is "
    "final.",
])
#: The SQL flavour's descriptions of the other ``query``-toolset tools.
SQL_TOOL_DESCRIPTIONS: dict[str, str] = {
    "recommend_population": "Recommend the FROM dataset for a list of dataset.field and metric items, with each "
                            "item's path from it as a select item: a related field comes back as "
                            "customers.regions.name. Call it once the item list is final.",
    "inspect": "Inspect one entity by reference and kind, a list of same-kind references, or a whole collection when "
               "`reference` is omitted. Before filtering or grouping on a field, inspect it with compact=false and "
               "take literals from its sample values.",
    "search": "Search saved notes, example statements and entities (datasets, fields, metrics) by entity overlap and "
              "by meaning; call it before `query`, then read the hits you need with `inspect`.",
    "datasets_summary": "Summarize every dataset of a datasource: its description, field count, metric names and "
                        "relationship targets.",
    "save_memory": "Save a note about SLayer entities; search returns it beside them.",
}
#: The SQL flavour's descriptions of the listed arguments of the ``query`` toolset; ``None`` lists none.
SQL_ARGUMENT_DESCRIPTIONS: dict[str, dict[str, str | None]] = {
    "query": {"sql": None, "data_source": None},
    "inspect": {
        "reference": "One reference, a list of same-kind references, or omitted for the collection: mydb.orders, "
                     "orders.amount, a path (orders.customers.name), memory:<id> or help:<topic>.",
        "compact": "Default true: descriptions only. False adds sample values and full renders.",
    },
    "search": {
        "question": None,
        "entities": "Entity references; ranks the notes and example statements that name them.",
    },
    "datasets_summary": {"datasource_name": None, "compact": "Default true. False adds the field and metric tables."},
    "save_memory": {
        "learning": "The note. Markdown links such as [amount](orders.amount) link the entities they name.",
    },
    "forget_memory": {"id": None},
}
_QUERY_KIND = {McpFlavor.JSON: "a query object", McpFlavor.SQL: "a SLayer SQL statement"}
SAVE_MEMORY_DESCRIPTION = "\n\n".join([
    "Save an agent memory: a note plus the SLayer entities it concerns. With entity references it is listed among "
    "search's memories; with a query object among its example queries. Deleting a dataset, datasource or metric "
    "strips it from every memory; the note stays.",
    "save_memory(learning=\"orders.status is 'paid' or 'open'\", linked_entities=[\"orders.status\"])",
    'save_memory(learning="Paid revenue by status", linked_entities={"population": "orders", "dimensions": '
    '["orders.status"], "metrics": ["sum(orders.amount)"], "filters": "orders.status = \'paid\'"}, '
    'id="kb.paid-revenue")',
])
LINKED_ENTITIES_ARGUMENT: dict[McpFlavor, str] = {f: (
    "A list of entity references (memory:<id> links another memory), or "
    f"{_QUERY_KIND[f]} stored as an example query, its entities extracted. Optional when the learning links an "
    "entity."
) for f in McpFlavor}
SEARCH_QUERY_ARGUMENT: dict[McpFlavor, str] = {
    f: f"{_QUERY_KIND[f][0].upper()}{_QUERY_KIND[f][1:]} whose entities are searched like `entities`."
    for f in McpFlavor
}
DATASET_QUERY_ARGUMENT: dict[McpFlavor, str] = {
    McpFlavor.JSON: "A query object or a list of stages: the dataset is query-backed, its fields read from the "
                    "result. Excludes source, fields, metrics and aggregations.",
    McpFlavor.SQL: "A SLayer SQL statement, its CTEs stored as stages: the dataset is query-backed, its fields read "
                   "from the result. Excludes source, fields, metrics and aggregations.",
}
SOURCE_QUERIES_ARGUMENT: dict[McpFlavor, str] = {
    McpFlavor.JSON: "Replace the backing query with these stages (all but the last named): the dataset becomes "
                    "query-backed, its source cleared and its fields refreshed.",
    McpFlavor.SQL: "Replace the backing query with a SLayer SQL statement, its CTEs stored as stages: the dataset "
                   "becomes query-backed, its source cleared and its fields refreshed.",
}
