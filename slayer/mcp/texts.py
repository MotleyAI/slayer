"""The flavoured texts of the MCP server: its instructions, description and the shape-topic pointer."""

from __future__ import annotations

from slayer.core.enums import ALL_TRANSFORMS, BUILTIN_AGGREGATIONS, McpFlavor, McpToolset
from slayer.core.keys import SCALAR_SPECS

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
        "Help: inspect(reference=['help:intro', 'help:aggregations', 'help:transforms', 'help:time', "
        f"'help:relationships', '{SHAPE_TOPIC[flavor]}'], entity_type='help').",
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
        "Answer one question with one SLayer SQL statement as `sql`: a SELECT over the datasets as tables, which "
        "SLayer reads as a query and runs, joins included. " + _ONE_QUERY.format(unit="statement"),
        "query(sql=\"SELECT customers.regions.name AS region, SUM(orders.amount) AS amount FROM orders "
        "GROUP BY 1 ORDER BY 2 DESC LIMIT 3\")",
        "Without its own LIMIT a statement returns at most 20 rows. Check the row count, each aggregate's scope, "
        "NULLs and the sort. Statement reference: inspect(reference='help:sql_queries', entity_type='help').",
    ]),
}
_FUNCTIONS = (
    f"Aggregations: {' '.join(sorted(BUILTIN_AGGREGATIONS))}. Transforms: {' '.join(sorted(ALL_TRANSFORMS))}. "
    f"Scalar functions: {' '.join(sorted(SCALAR_SPECS))}."
)
#: The ``sql`` argument's description per flavour: the statement's syntax in the SQL flavour.
SQL_ARGUMENT: dict[McpFlavor, str] = {
    McpFlavor.JSON: "A SLayer SQL statement instead of `query`.",
    McpFlavor.SQL: "\n".join([
        "One SLayer SQL statement. FROM a dataset by name (or <model>.<dataset>); DESCRIBE orders lists its "
        "fields, metrics and relationships.",
        "- Write no join for a related field: customers.regions.name in a statement FROM orders follows the "
        "relationships, and each aggregate runs over its own dataset's rows. A SUM over a JOIN you write counts "
        "joined rows.",
        "- A saved metric reads as AGG(orders.revenue), or bare. AGG takes a saved metric only: AGG(a) / AGG(b).",
        "- A select item missing from GROUP BY is a grouping key. Time: GROUP BY date_trunc('month', "
        "orders.order_date); year(x) is a number, not a time axis.",
        "- cumsum(SUM(x)), change(SUM(x)), change_pct(SUM(x)) and time_shift(SUM(x), -1, 'year') follow the one "
        "date_trunc key. SUM(SUM(x)) OVER () is the grand total, RANK() OVER (ORDER BY SUM(x) DESC) a rank; "
        "OVER (PARTITION BY EXCLUDING k) partitions by the groups less k; QUALIFY filters on window values.",
        "- SUM(x, window='90d') is a trailing window; COUNT(*) FILTER (WHERE orders.status = 'paid') counts the "
        "rows passing the condition.",
        "- AVG(SUM(orders.amount) PER (customers.name)) is each group's average of its customer totals; a PER key "
        "WITH FILL counts values without rows as 0 or NULL. GROUP BY k WITH FILL lists every value of k as a row.",
        "- {name} takes `variables`; $1 or ? takes `parameters`. Settings trail the statement: "
        "... WITH (time_zone = 'UTC').",
        _FUNCTIONS,
    ]),
}
#: The ``query`` argument's description per flavour.
QUERY_ARGUMENT: dict[McpFlavor, str] = {
    McpFlavor.JSON: "A query object, a list of them (stages), or a saved query-backed dataset's name.",
    McpFlavor.SQL: "A query object, a list of them, or a saved query-backed dataset's name, instead of `sql`.",
}
REFINE_ARGUMENT = (
    "With a saved query-backed dataset's name only: clauses merged into its final stage; help:json_queries#refinement."
)


_ROOT_FORM = {
    McpFlavor.JSON: "ready to use as a query object's population and references",
    McpFlavor.SQL: "ready to use as a statement's FROM and select items",
}
RECOMMEND_DESCRIPTION: dict[McpFlavor, str] = {f: "\n\n".join([
    "Recommend the population (a query's root dataset) for a list of dataset.field and metric items, with each "
    f"item's path from that root, {_ROOT_FORM[f]}: a joined field comes back as customers.regions.name, a "
    "root-owned one as status.",
    "The root is the field items' dataset that reaches every other one along many-to-one relationships, else the "
    "closest dataset determining them; when none is, population is null and the result says why, with the best "
    "partial roots. An aggregated item no path reaches is flagged unrelated. Call it once the item list is final.",
]) for f in McpFlavor}
_EXAMPLE_QUERY = {
    McpFlavor.JSON: '{"population": "orders", "dimensions": ["orders.status"], "metrics": ["sum(orders.amount)"], '
                    '"filters": "orders.status = \'paid\'"}',
    McpFlavor.SQL: '"SELECT orders.status, SUM(orders.amount) AS amount FROM orders '
                   'WHERE orders.status = \'paid\' GROUP BY 1"',
}
_QUERY_KIND = {McpFlavor.JSON: "a query object", McpFlavor.SQL: "a SLayer SQL statement"}
SAVE_MEMORY_DESCRIPTION: dict[McpFlavor, str] = {f: "\n\n".join([
    "Save an agent memory: a note plus the SLayer entities it concerns. With entity references it is listed among "
    f"search's memories; with {_QUERY_KIND[f]} among its example queries. Deleting a dataset, datasource or metric "
    "strips it from every memory; the note stays.",
    "save_memory(learning=\"orders.status is 'paid' or 'open'\", linked_entities=[\"orders.status\"])",
    f'save_memory(learning="Paid revenue by status", linked_entities={_EXAMPLE_QUERY[f]}, id="kb.paid-revenue")',
]) for f in McpFlavor}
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
