# mcp/tool-surface Specification

## Purpose
Defines what the MCP server advertises to agents so that, within what Claude Code shows the model (descriptions cut at 2048 chars, input schemas passed whole), an agent learns every query capability and can fetch the long-form reference on demand.

## Requirements

### Requirement: Tool descriptions fit the client description budget
Every MCP tool's advertised description SHALL be at most 2048 characters, SHALL carry no indentation inherited from source formatting, and SHALL contain no per-parameter `Args:` section. Building the server with a description over the budget SHALL fail.

#### Scenario: Every advertised description is within budget and dedented
- **WHEN** a client lists the server's tools
- **THEN** each tool's description is at most 2048 characters, equals its own dedented form, and has no `Args:` section

#### Scenario: An over-budget description fails the server build
- **WHEN** the server is built with a tool whose description exceeds 2048 characters
- **THEN** the build fails with an error naming the tool and its length

### Requirement: Every tool parameter is described in the input schema
Every top-level property of every MCP tool's input schema SHALL carry a non-empty `description`, placed beside the property's type (including a `$ref` / `anyOf` type), not only inside a referenced definition. On a `sql`-flavour server, a listed property of a tool of the `query` toolset whose name and type say what it holds MAY carry no description; a property that takes a reference syntax, an enumerated value or a statement's entities SHALL still carry one.

#### Scenario: All top-level parameters described
- **WHEN** a client lists the tools of a JSON-flavour server, and the tools outside the `query` toolset of a SQL-flavour server
- **THEN** every top-level property of every such tool's input schema has a non-empty description

#### Scenario: A parameter whose type is a referenced model keeps its own description
- **WHEN** a tool parameter's type is a referenced schema definition (such as the `query` tool's `refine`)
- **THEN** the property carries its own description next to the reference

#### Scenario: The SQL flavour describes what a name does not say
- **WHEN** a client reads the listed schemas of the `query` toolset on a SQL-flavour server
- **THEN** `inspect`'s `entity_type` and `reference`, `search`'s `entities` and `kinds` and `save_memory`'s `linked_entities` each carry a description, and `query`'s `sql` carries none

### Requirement: Documented query idioms behave as documented
Every query idiom given as an example in the tool or schema descriptions SHALL execute and return the documented result:
- `change`, `change_pct` and `time_shift(…, -1)` with a `date_range` compare the first in-range bucket against the bucket before the range, and `time_shift(…, 1)` compares the last in-range bucket against the bucket after it;
- `time_shift(…, -1, 'year')` compares each bucket against the same bucket a year earlier;
- an aggregation with `window=` includes rows before the range in the first in-range buckets;
- `cumsum` with a `date_range` accumulates from the range start only;
- `ntile(x, n=4)` puts the lowest values in bucket 1;
- `agg(x) FILTER (WHERE c)` aggregates only the rows where `c` holds: `count(orders.*) FILTER (WHERE orders.status = 'paid')` counts the paid rows;
- a filter `<joined dataset>.<key> is null` keeps exactly the rows with no joined row;
- a query rooted at a model keeps every row of that model, counting 0 where no joined rows exist;
- ordering by an undisplayed aggregate with a `limit` returns the top rows by that aggregate without projecting it;
- a filter on `rank(..., partition_by=customers.regions.name, direction='desc') <= N` keeps the top N per region;
- `x / x(partition_by=customers.regions.name)` and `x / x(partition_by=[])` give the share of region and of grand total;
- a joined model's aggregate sliced by a non-attributable dimension splits per group by association by default, and with `partition_by=[]` repeats its total on every group;
- a nested aggregation averages the inner per-group values within the outer group;
- a granularity call as a dimension (`date_trunc('month', orders.created_at)`) and the time-dimension string `"date_trunc('month', orders.created_at)"` bucket like the equivalent `{"field": ..., "granularity": "month"}` time dimension;
- a computed dimension `iif(sum(orders.amount, partition_by=customers.id) > 150, 'high', 'low')` labels each row by its customer's total;
- an outer stage reads an inner dotted dimension by its flattened `__` name (`customers.regions.name` as `<stage>.customers__regions__name`);
- a monthly time dimension on `time_spine.timestamp` with a `date_range` returns every month of the range, months without rows included (count 0, other aggregates NULL);
- rooted at customers, `sum(orders.amount)` and `sum(returns.amount)` in one query each equal the sum over that child model's own rows;
- rooted at customers and grouped by a parent dimension, a child row without a parent counts in that dimension's NULL row when the population has one and in no row otherwise, and an ungrouped aggregate includes it;
- rooted at customers, `sum(orders.amount) / count(customers.*)` divides the orders' total by the number of customers;
- rooted at customers, `count(events.id) / count(customers.*)` with `events` joined to nothing divides the events' total by the number of customers and warns `unrelated_dataset`;
- a filter on a transform's value (`rank(...) <= N`, `cumsum(...) > X`) applies after the transform, which is computed over every row the other filters keep;
- a time filter on the bucketed time column restricts `cumsum`, `lag`, `lead`, `consecutive_periods`, `rank` / `ntile` over buckets and `partition_by` totals to the kept buckets, while `change`, `change_pct`, `time_shift` and `window=` read past it;
- a filter on a dimension restricts `rank`, `dense_rank`, `ntile`, `partition_by` shares and totals and nested aggregates to the kept peers; a filter on a non-time column restricts the rows `window=` reads, before the range as well;
- an inner stage computing a rank over all rows and an outer stage filtering one row returns that row's rank among all rows;
- a time-point filter is a half-open period: `orders.order_date >= '2025-Q1'` keeps rows from the start of the quarter, `orders.order_date <= '2025-Q1'` rows through its end, and `orders.order_date in '2025-Q1'` rows inside it;
- `items.code ~ '^A[0-9]{3}'` keeps the rows whose value matches the pattern, its braces read as regex text;
- `items.flag IS NOT TRUE` keeps the rows where `flag` is false or NULL, and `items.status IS DISTINCT FROM 'a'` keeps the rows where `status` is NULL or another value;
- over a list column, `contains(items.tags, 'x')` and `items.tags.value = 'x'` keep the rows whose list holds `x`, `contains_any(items.tags, [...])` the rows whose list shares an element with the literal, and `contains_all(items.tags, [...])` the rows whose list holds every element of it;
- a variable inside quotes (`items.status = '{s}'`) binds its text as one string literal; a list variable as the whole right-hand side of `IN` (`items.status in ({statuses})`) keeps the rows whose value is in the list, and an empty list there fails with an error naming the variable, while an empty list as a list-function argument (`contains_all(items.tags, {wanted})`) binds as an empty list.

#### Scenario: Lookback before date_range
- **WHEN** a monthly query with `date_range` `"2025"` measures `change(sum(orders.amount))`
- **THEN** January 2025's change is computed against December 2024

#### Scenario: Year-over-year time shift
- **WHEN** a monthly query with `date_range` `"2025"` measures `time_shift(sum(orders.amount), -1, 'year')`
- **THEN** each month carries the amount of the same month of 2024

#### Scenario: Running total starts at the range
- **WHEN** a monthly query with `date_range` `"2025"` measures `cumsum(sum(orders.amount))`
- **THEN** January 2025's value excludes 2024 amounts

#### Scenario: ntile puts the lowest values first
- **WHEN** a query grouped by customer name measures `ntile(sum(orders.amount), n=4)`
- **THEN** the customers with the lowest totals are in bucket 1 and those with the highest in bucket 4

#### Scenario: A FILTER clause restricts the aggregated rows
- **WHEN** a query on orders measures `count(orders.*) FILTER (WHERE orders.status = 'paid')` and `count(orders.*)`
- **THEN** the first value counts only the paid orders and the second every order

#### Scenario: Anti-join
- **WHEN** a query rooted at customers filters `orders.id is null`
- **THEN** exactly the customers with no orders are returned

#### Scenario: Cross-model aggregate broadcast vs associate
- **WHEN** a query rooted at orders, grouped by order status, measures `sum(customers.credit)`
- **THEN** by default each row carries the credit of the distinct customers with orders in that status with an associated-cells warning, and `sum(customers.credit, partition_by=[])` carries the total credit of all customers on each row with no warning

#### Scenario: Granularity calls bucket like a time dimension
- **WHEN** one query groups by the dimension `date_trunc('month', orders.created_at)`, another by the time dimension `"date_trunc('month', orders.created_at)"`, and a third by `{"field": "orders.created_at", "granularity": "month"}`, each measuring `count(orders.*)`
- **THEN** all three return the same monthly buckets and counts

#### Scenario: A computed dimension over a fixed-grain aggregate
- **WHEN** a query on orders groups by the computed dimension `iif(sum(orders.amount, partition_by=customers.id) > 150, 'high', 'low')` named `spend_band` and measures `count(orders.*)`
- **THEN** each order is counted in the band of its customer's total amount

#### Scenario: Time spine returns empty buckets
- **WHEN** a query buckets `time_spine.timestamp` by month with `date_range` `"2025"` and measures `sum(orders.amount)` and `count(orders.id)`, and one month of 2025 has no orders
- **THEN** twelve rows are returned, the month without orders carrying count 0 and sum NULL

#### Scenario: Several child models in one query
- **WHEN** a query rooted at customers, grouped by customer name, measures `sum(orders.amount)` and `sum(returns.amount)`
- **THEN** each customer's values equal the sums over that customer's own orders and own returns, unmultiplied by the other child model's rows

#### Scenario: Parentless child rows land in the parent dimension's NULL row
- **WHEN** a query rooted at customers, grouped by `regions.name`, measures `sum(orders.amount)`, one customer has no region and some orders have no (or a non-existent) customer
- **THEN** the NULL-region row holds the region-less customer's orders plus the parentless orders, and the same aggregate without dimensions includes the parentless orders

#### Scenario: Parentless child rows without a NULL population row
- **WHEN** the same query runs on data where every customer has a region
- **THEN** no NULL-region row is returned and the parentless orders count in no row

#### Scenario: Cross-model ratio
- **WHEN** a query rooted at customers measures `sum(orders.amount) / count(customers.*)`
- **THEN** the value equals the orders' total divided by the number of customers

#### Scenario: A filter on a transform's value applies after it
- **WHEN** a monthly query over all months measures `cumsum(sum(orders.amount))` and filters on that running total exceeding a threshold
- **THEN** the kept months carry the running total accumulated over every month, not only the kept ones

#### Scenario: A time filter restricts cross-row values except calendar look-backs
- **WHEN** a monthly query filters the bucketed time column to two months and measures one cross-row value
- **THEN** `cumsum`, `lag`, `lead`, `consecutive_periods`, `rank` / `ntile` over months and `sum(orders.amount, partition_by=[])` are computed over the two kept months only, while `change`, `change_pct`, `time_shift` and `window=` equal their values in the unfiltered query

#### Scenario: A dimension filter restricts peer values
- **WHEN** a query grouped by region name and customer name filters one customer and measures a rank, dense rank, ntile, share of region, grand total or nested average
- **THEN** the value is computed over the kept customer only

#### Scenario: Rank among all rows needs a stage
- **WHEN** an inner stage ranks every customer by total amount and an outer stage keeps one customer
- **THEN** that customer carries its rank among all customers

#### Scenario: Unrelated-model ratio
- **WHEN** a query rooted at customers measures `count(events.id) / count(customers.*)` and no join path connects `events` to `customers`
- **THEN** the value equals the number of events divided by the number of customers, and the response carries an `unrelated_dataset` warning

#### Scenario: Time points are half-open periods
- **WHEN** queries on orders measure `count(orders.*)` with the filters `orders.order_date >= '2025-Q1'`, `orders.order_date <= '2025-Q1'` and `orders.order_date in '2025-Q1'` in turn
- **THEN** the first counts the orders from 2025-01-01 on, the second the orders up to and including 2025-03-31, and the third the orders inside the first quarter of 2025

#### Scenario: Regex braces are pattern text
- **WHEN** a query filters `items.code ~ '^A[0-9]{3}'` with no variables supplied
- **THEN** it keeps exactly the rows whose code starts with `A` and three digits

#### Scenario: Null-aware boolean and distinctness tests
- **WHEN** a query filters `items.flag IS NOT TRUE`, and another filters `items.status IS DISTINCT FROM 'paid'`
- **THEN** the first keeps the rows whose `flag` is false or NULL, and the second the rows whose status is NULL or not `paid`

#### Scenario: List-column filters
- **WHEN** queries over `items`, whose list column is `tags`, filter `contains(items.tags, 'x')`, `items.tags.value = 'x'`, `contains_any(items.tags, ['x', 'y'])` and `contains_all(items.tags, ['x', 'y'])` in turn
- **THEN** the first two keep the rows whose list holds `x`, the third the rows whose list holds `x` or `y`, and the fourth the rows whose list holds both

#### Scenario: A quoted variable binds one string literal
- **WHEN** a filter is `items.status = '{s}'` with `variables={"s": "paid"}`
- **THEN** it keeps the rows whose status is `paid`

#### Scenario: A list variable fills a whole IN list
- **WHEN** a filter is `items.status in ({statuses})` with `variables={"statuses": ["paid", "shipped"]}`
- **THEN** it keeps the rows whose status is `paid` or `shipped`

#### Scenario: An empty list variable binds only as a list-function argument
- **WHEN** a filter is `items.status in ({statuses})` with `statuses` set to `[]`, and another is `contains_all(items.tags, {wanted})` with `wanted` set to `[]`
- **THEN** the first fails with an error naming `statuses` as an empty list, and the second keeps every row whose `tags` is not NULL

### Requirement: Optional always-load marking of the query tool
The server SHALL offer an option, off by default, that marks the `query` tool with the `anthropic/alwaysLoad` meta flag so Claude Code keeps it loaded instead of deferring it behind tool search. The option SHALL be settable for both the standalone MCP server and the MCP server embedded in the REST app, by command-line flag and by the `SLAYER_MCP_ALWAYS_LOAD_QUERY` environment variable. No other tool SHALL carry the flag.

#### Scenario: Off by default
- **WHEN** the server is started without the option
- **THEN** no tool carries `anthropic/alwaysLoad`

#### Scenario: Enabled for the embedded server
- **WHEN** the REST app is started with `--always-load-query`
- **THEN** its embedded MCP server's `query` tool carries `anthropic/alwaysLoad` set to true and no other tool does

### Requirement: Cypher filters are time-bounded
A search `cypher_filter` SHALL execute under a fixed time limit and without blocking other requests served by
the same process while it runs. A filter exceeding the limit SHALL fail with an error stating that the
`cypher_filter` timed out and naming the limit. Concurrent filters SHALL never share one in-flight database
connection, and rebuilding the search graph SHALL wait for an in-flight filter to finish.

#### Scenario: A runaway variable-length traversal times out
- **WHEN** a search runs `MATCH (a)-[:RELATIONSHIPS*]->(b) RETURN DISTINCT b.id AS id` over a model graph with cycles
  that would take longer than the limit
- **THEN** the search fails within the limit with the timed-out error

#### Scenario: Other requests proceed during a slow filter
- **WHEN** a slow `cypher_filter` is running and another request is served by the same process
- **THEN** the other request completes without waiting for the filter

#### Scenario: Concurrent filters each return their own result
- **WHEN** two searches with different `cypher_filter` values run concurrently
- **THEN** each returns exactly the ids its own filter selects

### Requirement: The order column's string form is advertised
The query input schema SHALL advertise an order entry's `field` as either a string (a column name or
an expression) or a column-reference object, and SHALL NOT publish the internal `raw_expression` field of
an order entry. Input carrying `raw_expression` — such as a stored query — SHALL still be accepted and
persisted unchanged.

#### Scenario: Schema shows both column forms
- **WHEN** a client lists the server's tools and reads the `query` tool's order entry schema
- **THEN** `field` accepts a string or a column-reference object, and no `raw_expression` property appears

#### Scenario: Stored order expressions still load
- **WHEN** a saved query whose order entry carries `raw_expression` is loaded and executed
- **THEN** it sorts by that expression exactly as before

### Requirement: Database failures are tool errors
When a database failure stops the `query`, `create_dataset`, `validate_datasets` or `ingest_datasource` tool from completing, the tool call SHALL fail as an MCP tool error (`isError: true`) whose text carries the friendly database-error message ("Database error: …"), never return that message as a successful result. A database rejection the tool reports as one of its own findings is not such a failure.

#### Scenario: Query hits a database failure
- **WHEN** a `query` call fails because the database rejects the generated SQL
- **THEN** the result has `isError: true` and its text holds the "Database error:" message

#### Scenario: Model creation hits a database failure
- **WHEN** `create_dataset`, `validate_datasets` or `ingest_datasource` fails because the database is unreachable
- **THEN** the result has `isError: true` and its text holds the "Database error:" message

#### Scenario: Rejected model SQL is a validation finding
- **WHEN** `validate_datasets` runs against a reachable database that rejects a SQL model's own SQL
- **THEN** the result is not an error and reports that model with an `invalid_sql` finding

### Requirement: Documented examples are written qualified
Every query-object, reference and expression example in the tool descriptions, their input schemas, the server instructions and the help topics SHALL be written in the qualified syntax of `queries/references`: every field and dataset metric written as `<dataset>.<name>` (or with an explicit route), every row count as `count(<dataset>.*)`, every later-stage reference as `<stage>.<column>`, and no bare name other than an alias declared by the same example. A SLayer SQL statement example SHALL be written as `lang/statements` reads it, where a name is resolved by the statement's `FROM` and `COUNT(*)` counts its rows.

#### Scenario: No example uses a pre-2.0 spelling
- **WHEN** every example query in the `query` tool description, its input schema, the server instructions and every help topic body, of each flavour, is executed against a datasource seeded with the datasets it names
- **THEN** none emits a `deprecated_input` warning

#### Scenario: Unqualified row counts are not documented
- **WHEN** the same texts are collected
- **THEN** no query-object or expression example contains `count(*)`

### Requirement: create_datasource auto-ingest runs the idempotent ingest
When the `create_datasource` tool auto-ingests, it SHALL ingest the datasource exactly as `ingest_datasource` would with the same scope: it SHALL create missing datasets and additively merge existing ones, never overwriting a stored dataset's user metadata. Its result SHALL be the datasource line ("Datasource '<name>' created" or "replaced", with the connection test message) followed by the same rendering `ingest_datasource` returns, failed key reads included, plus the explore hint when datasets were created. A database failure during the ingest SHALL be reported as "Auto-ingestion failed: <friendly database error>" after the datasource line.

#### Scenario: Fresh create
- **WHEN** `create_datasource` creates a SQLite datasource over a database with tables `a` and `b`
- **THEN** datasets `a` and `b` are stored, and the result names both under the new-datasets section

#### Scenario: Re-create keeps dataset edits
- **WHEN** dataset `a` of datasource `app` is stored with a user-written description, and `create_datasource` is called again for `app`
- **THEN** the result says the datasource was replaced, and dataset `a` keeps its user-written description

#### Scenario: Database failure during ingest
- **WHEN** the ingest fails with a database error after the datasource is saved
- **THEN** the result contains "Auto-ingestion failed:" with the friendly database error, and the datasource is stored

### Requirement: The semantic-model tools fit the surface rules
The tools `create_semantic_model`, `edit_semantic_model` and `delete_semantic_model` SHALL obey every rule of this capability: their descriptions SHALL fit the client description budget, and every parameter SHALL be described in the input schema. `edit_dataset` and `create_dataset` SHALL describe their `semantic_model` behaviour, and `delete_semantic_model` SHALL state that it deletes the document's datasets.

#### Scenario: The new tools fit the budget
- **WHEN** the MCP server lists its tools
- **THEN** each semantic-model tool's description fits the budget and every parameter carries a description

### Requirement: Query guidance names bare model-scoped metrics and AGG
In the `json` flavour, the query tool's schema guidance SHALL state, once, on the field that owns metric references, that a bare name is a query alias or a model-scoped metric and that `AGG(dataset.metric)` evaluates a dataset metric; a help topic SHALL hold the long-form reference for model-scoped metrics, reachable from the server instructions. In the `sql` flavour, `help:sql_queries` SHALL state that a saved metric is read as `AGG(dataset.metric)` or by its bare name, and SHALL be named by the `query` tool description.

#### Scenario: A documented bare-metric query works as documented
- **WHEN** the documented example query naming a model-scoped metric by bare name runs on the demo, and the statement example of `help:sql_queries` reading a saved metric runs against a datasource seeded with the datasets it names
- **THEN** each returns the documented result

### Requirement: Startup preparation never delays the handshake
`slayer mcp` SHALL answer the MCP handshake (`initialize` and `tools/list`) without waiting for startup
preparation. Startup preparation is the demo setup requested by `--demo` followed by the startup ingest
requested by `--ingest-on-startup` or `SLAYER_INGEST_ON_STARTUP`; it SHALL run in the background once the
server starts. Every tool call SHALL wait until preparation has finished and then run normally. While a call
waits, the server SHALL send it progress notifications when the request carries a progress token. A
cancelled call SHALL NOT stop preparation for other calls. When the demo setup fails, the server SHALL keep
running and every tool call SHALL return the error `Failed to set up the Jaffle Shop demo: <reason>`, which
is also written to stderr. A startup-ingest failure — of a datasource or of individual tables — SHALL be
reported on stderr and SHALL NOT fail tool calls. Preparation SHALL write nothing to stdout. Without
startup preparation, tool calls SHALL NOT wait. `slayer serve` SHALL keep finishing its preparation before
it starts serving.

#### Scenario: The handshake answers during the demo build
- **WHEN** `slayer mcp --demo` starts on empty storage and the client sends `initialize` and `tools/list`
  while the demo is still being built
- **THEN** both answer without waiting for the build

#### Scenario: A tool call waits for the demo
- **WHEN** the client calls `query` on the demo while the demo is still being built
- **THEN** the call returns the query's rows once the build has finished

#### Scenario: Progress while waiting
- **WHEN** a tool call carrying a progress token waits for preparation
- **THEN** the client receives progress notifications for that call until it runs

#### Scenario: A cancelled call does not stop preparation
- **WHEN** one of two waiting tool calls is cancelled
- **THEN** preparation continues and the other call returns its result

#### Scenario: A failed demo setup becomes a tool error
- **WHEN** the demo setup fails
- **THEN** the server keeps running, every tool call returns `Failed to set up the Jaffle Shop demo:`
  followed by the reason, and stderr holds the reason

#### Scenario: Startup ingest runs behind the gate
- **WHEN** `slayer mcp --ingest-on-startup` starts and one configured datasource fails to ingest
- **THEN** the handshake answers without waiting for the ingest, stderr reports the failed datasource,
  and tool calls succeed once the ingest has finished

### Requirement: The ontology tools fit the surface rules
The tools `create_ontology`, `edit_ontology`, `delete_ontology`, `create_ontology_mapping`, `edit_ontology_mapping` and `delete_ontology_mapping` SHALL obey every rule of this capability: their descriptions SHALL fit the client description budget, and every parameter SHALL be described in the input schema. `inspect`'s `entity_type` description SHALL list `ontology` and `ontology_mapping`.

#### Scenario: The ontology tools fit the budget
- **WHEN** the MCP server lists its tools
- **THEN** each ontology tool's description fits the budget, every parameter carries a description, and `inspect`'s `entity_type` description names `ontology` and `ontology_mapping`

### Requirement: Search and validate_datasets describe their ontology use within the budget
The `search` tool's description of `entities` SHALL name the `concept:<Concept>` and `concept:<Ontology>.<Concept>` references, and the `validate_datasets` description SHALL state that it also reports ontology findings (identifier, multiplicity, constraint and required-link checks, and what is not checked), each within the client description budget.

#### Scenario: The descriptions fit and name the ontology use
- **WHEN** the MCP server lists its tools
- **THEN** `search`'s `entities` description names `concept:<Concept>`, `validate_datasets`' description names ontology findings, and both fit the budget

### Requirement: Every tool carries a title and behaviour annotations
Every tool in `tools/list` SHALL carry a non-empty human-readable `title` and annotations with all four hints
(`readOnlyHint`, `destructiveHint`, `idempotentHint`, `openWorldHint`) set explicitly, none left to the protocol
default. The hints SHALL follow these criteria, where *stored definitions* are the datasources, datasets (their
cached sampled values excluded), semantic models, ontologies, ontology mappings, memories and the datasource
priority list, and derived state (cached field samples, embeddings, search indexes) is not part of them:

- `readOnlyHint` is true iff the tool changes no stored definition;
- `destructiveHint` is true iff the tool can remove, replace or re-type existing stored content, a same-name
  replace included; a read-only tool sets it false;
- `idempotentHint` is true iff a repeat call with the same arguments leaves the stored definitions as the first
  call left them, a refusal or "not found" on the repeat included; a read-only tool sets it true;
- `openWorldHint` is true iff the tool can connect to a datasource's database; a call to an embedding provider
  does not count.

The tools, their titles and hints (R = read-only, D = destructive, I = idempotent, O = open-world; `-` = false)
SHALL be exactly the following; on a server started with read-only storage (`cli/read-only-storage`) they SHALL be
exactly the rows marked R:

| Tool | Title | R | D | I | O |
|------|-------|---|---|---|---|
| `query` | Query data | R | - | I | O |
| `inspect` | Inspect entity | R | - | I | O |
| `search` | Search memories and entities | R | - | I | O |
| `describe_datasource` | Describe datasource | R | - | I | O |
| `validate_datasets` | Validate datasets | R | - | I | O |
| `datasets_summary` | Summarize datasets | R | - | I | - |
| `list_datasources` | List datasources | R | - | I | - |
| `get_datasource_priority` | Get datasource priority | R | - | I | - |
| `recommend_population` | Recommend population | R | - | I | - |
| `create_dataset` | Create dataset | - | D | I | O |
| `edit_dataset` | Edit dataset | - | D | I | O |
| `create_datasource` | Create datasource | - | D | I | O |
| `ingest_datasource` | Ingest datasource | - | D | I | O |
| `edit_datasource` | Edit datasource | - | D | I | - |
| `set_datasource_priority` | Set datasource priority | - | D | I | - |
| `delete_dataset` | Delete dataset | - | D | I | - |
| `delete_datasource` | Delete datasource | - | D | I | - |
| `create_semantic_model` | Create semantic model | - | D | I | - |
| `edit_semantic_model` | Edit semantic model | - | D | I | - |
| `delete_semantic_model` | Delete semantic model | - | D | I | - |
| `create_ontology` | Create ontology | - | D | I | - |
| `edit_ontology` | Edit ontology | - | D | I | - |
| `delete_ontology` | Delete ontology | - | D | I | - |
| `create_ontology_mapping` | Create ontology mapping | - | D | I | - |
| `edit_ontology_mapping` | Edit ontology mapping | - | D | I | - |
| `delete_ontology_mapping` | Delete ontology mapping | - | D | I | - |
| `forget_memory` | Forget memory | - | D | I | - |
| `save_memory` | Save memory | - | D | - | - |

A tool registered without a title or without its four hints SHALL fail the server build.

#### Scenario: Titles and hints match the table
- **WHEN** a client lists the tools
- **THEN** the set of tool names equals the table's, and each tool's title and four hints equal its row, none of them null

#### Scenario: A read-only server lists the read-only rows
- **WHEN** a client lists the tools of a server started with read-only storage
- **THEN** the set of tool names equals the table's rows marked R, and each tool's title and four hints equal its row

#### Scenario: A tool without metadata cannot be registered
- **WHEN** the server registers a tool without a title or without its hints
- **THEN** building the server fails

### Requirement: Read-only tools leave stored definitions unchanged
A tool whose `readOnlyHint` is true SHALL leave every stored definition (as defined by the annotation criteria)
unchanged; it MAY refresh derived state such as cached field samples, embeddings and search indexes.

#### Scenario: Read-only calls on seeded storage
- **WHEN** each read-only tool is called with valid arguments against storage seeded with a datasource, table-backed and query-backed datasets, a memory and a datasource priority list
- **THEN** a snapshot of the stored definitions, taken without cached sampled values, is identical before and after the call

### Requirement: Closed-world tools open no database connection
A tool whose `openWorldHint` is false SHALL complete without connecting to any datasource's database.

#### Scenario: Closed-world calls with an unreachable database
- **WHEN** each closed-world tool is called with valid arguments against storage seeded with table-backed and query-backed datasets, and every attempt to obtain a database client fails
- **THEN** no database client is requested and the call does not fail for want of one

### Requirement: An undeclared tool argument is refused
A call to any tool with an argument the tool does not declare SHALL be refused with a typed error naming the argument and the tool, before the tool runs, after every pre-2.0 argument name has converted (`compatibility/ossie-vocabulary` › Surfaces follow the vocabulary). No tool SHALL run with part of its arguments dropped.

#### Scenario: An unknown argument is refused
- **WHEN** a raw `tools/call` request for `create_dataset` carries `primaryKey: [id]` beside valid arguments
- **THEN** the call is refused with an error naming `primaryKey` and `create_dataset`, and no dataset is stored

#### Scenario: Every tool refuses
- **WHEN** each registered tool is called with its required arguments and the extra argument `no_such_argument`
- **THEN** each call is refused naming `no_such_argument`

#### Scenario: A converted old argument is not refused
- **WHEN** `edit_dataset` is called with `model_name` and `columns`
- **THEN** it runs as with `dataset_name` and `fields`

### Requirement: Every help reference names a catalog topic
Every help reference in the tool descriptions, the input schemas, the server instructions and the help topic bodies SHALL be written as `help:<topic>` with `entity_type` `help`, and SHALL name a topic of the built-in help catalog of the server's flavour. None of them SHALL use the spelling `memory:help.<topic>`.

#### Scenario: Every help reference resolves
- **WHEN** all `help:<topic>` references are collected from the tool descriptions, input schemas, instructions and help topic bodies of a server of each flavour
- **THEN** each names a topic that flavour's built-in catalog holds, and none of a SQL-flavour server's resolves only through "A topic of the JSON set reads as the statement reference on a SQL catalog" (`help/topics`)

#### Scenario: The old spelling is gone from the surface
- **WHEN** the tool descriptions, input schemas, instructions and help topic bodies are searched for `memory:help.`
- **THEN** nothing is found

### Requirement: The search tool describes kinds and help
In the `json` flavour, the `search` tool description SHALL state, within the description budget, that help topics are searched only when `kinds` includes `help`, and SHALL give the `inspect` call that lists the help topics. In both flavours the `kinds` parameter description SHALL list the valid kinds.

#### Scenario: The description points at kinds and the listing
- **WHEN** the `search` tool description and its input schema are read on a JSON-flavour server, and the `kinds` description on a SQL-flavour server
- **THEN** the JSON flavour's description names `kinds`, `help` and an `inspect` call with `entity_type='help'` and is at most 2048 characters, and the `kinds` description lists the eight kinds in both flavours

### Requirement: Listed input schemas carry no schema noise
Every tool's input schema, wherever the server exposes it (the tool list and the schema it checks request headers against), SHALL contain:
- no `title` keyword at any schema node (a property or definition named `title` is kept);
- no `default: null`, and on a schema node whose default is null no `{"type": "null"}` branch. A union left with one branch is replaced by that branch, unless the branch and the node share a key, in which case the one-branch union is kept so no text is lost;
- no `additionalProperties: true`.

A null branch on a node whose default is not null SHALL be kept, because there null carries meaning. `additionalProperties: false` SHALL be kept. Removing this noise SHALL NOT change which arguments the server accepts or refuses. Because the listed schema advertises omission where null means the same as omission, a client validating against it may refuse an explicit null that the server accepts.

#### Scenario: No titles, null defaults or open additionalProperties
- **WHEN** a client lists the server's tools
- **THEN** no input schema contains a `title` keyword, a `default: null` or an `additionalProperties: true`

#### Scenario: A null-default parameter is listed without its null branch
- **WHEN** a client reads `inspect`'s `descriptions_max_chars` property
- **THEN** it is an integer schema with its description, with no `anyOf`, no null branch and no default

#### Scenario: Meaningful null branches are kept
- **WHEN** a client reads `edit_datasource`'s `time_zone`, `edit_dataset`'s `ai_context` and `meta`, `edit_semantic_model`'s `ai_context`, the bounds of a time dimension's `date_range`, and `query`'s `refine` `limit`, `offset`, `order`, `main_time_dimension` and `time_zone`
- **THEN** each still admits null

#### Scenario: Closed objects stay closed
- **WHEN** a schema node declared `additionalProperties: false` before compaction
- **THEN** the listed schema still declares it

#### Scenario: Explicit null is still accepted
- **WHEN** a client calls `inspect` with `descriptions_max_chars` set to null
- **THEN** the call runs as if the argument were omitted

#### Scenario: One schema per tool
- **WHEN** the schema the server checks a tool's request headers against is compared with the schema it lists for that tool
- **THEN** they are identical

### Requirement: Enumerated parameters advertise their values
`inspect`'s `entity_type`, every tool's `format` parameter and the items of `search`'s `kinds` SHALL advertise their valid values as a JSON Schema `enum`, equal to the values the tool validates against: `entity_type` the ten entity kinds; `query`'s `format` `markdown`, `json` and `csv`; the other `format` parameters `markdown` and `json`; `kinds` the eight search kinds. The server SHALL still accept every spelling it accepts without the enum: the deprecated `entity_type` spellings (with their deprecation warning) and `format` values differing in case or surrounding whitespace.

#### Scenario: Enums are listed
- **WHEN** a client lists the server's tools
- **THEN** `inspect`'s `entity_type`, each `format` parameter and each item of `search`'s `kinds` carries an `enum` equal to its valid values

#### Scenario: Deprecated and differently cased spellings still work
- **WHEN** a client calls `inspect` with `entity_type` `"model"`, and another call passes `format` `"JSON"`
- **THEN** the first runs as `entity_type` `"dataset"` with a deprecation warning, and the second returns JSON

### Requirement: Internal fields and developer docstrings are not advertised
No published JSON schema of a query or dataset entity SHALL list the internal `population_inferred` and `load_warning` fields, and no published schema of a custom granularity SHALL carry its class docstring. This covers the MCP input schemas and the REST API schema. Input carrying `population_inferred` or `load_warning` SHALL still be accepted and behave as before.

#### Scenario: Internals absent from the query schema
- **WHEN** a client reads the `query` tool's input schema
- **THEN** neither `population_inferred` nor `load_warning` appears anywhere in it

#### Scenario: Internals absent from the REST schema
- **WHEN** a client reads the REST API's OpenAPI schema
- **THEN** neither `population_inferred` nor `load_warning` appears in the query or dataset schemas, and the custom-granularity schema carries no description

#### Scenario: Custom granularity without its docstring
- **WHEN** a client reads `create_datasource`'s and `edit_datasource`'s custom-granularity definitions
- **THEN** neither carries a description, and each `granularities` parameter keeps its own description

#### Scenario: A stored query carrying population_inferred still runs
- **WHEN** a saved query whose stored form carries `population_inferred` is loaded and executed
- **THEN** it returns the same rows as before

### Requirement: Tools advertise no output schema
No tool SHALL advertise an `outputSchema`. Tool results SHALL carry their text content and no `structuredContent`; the text, including any deprecation warning lines, SHALL be unchanged.

#### Scenario: No output schemas listed
- **WHEN** a client lists the server's tools
- **THEN** no tool carries an `outputSchema`

#### Scenario: A call returns text only
- **WHEN** a client calls a tool over an MCP session, once with a current argument spelling and once with a deprecated one
- **THEN** each result has text content and no `structuredContent`, and the deprecated call's text carries its deprecation warning

### Requirement: The tool list fits a total size budget
The surface size of a server SHALL be the sum, over its listed tools, of the characters of the tool description, of its input schema serialized as JSON and of its output schema serialized as JSON, if any. For each flavour, the surface size of the server with every tool and otherwise default options SHALL NOT exceed the total budget the test suite pins for that flavour. The pinned budgets SHALL be at most 62,000 characters for either flavour.

#### Scenario: The full surface is within budget
- **WHEN** the surface size of a server with every tool is computed, for each flavour
- **THEN** it is at most that flavour's pinned total budget

### Requirement: A surface-size report
The repository SHALL provide a command that prints, for the tool surface `slayer mcp` would serve, the flavour, toolset and storage mode it measured, each tool's surface size and estimated tokens (characters / 4, rounded up), a subtotal per tool group and the total. The command SHALL accept every option of `slayer mcp` that changes the tool surface, the flavour and the toolset included, and report the surface served under it. Every served tool SHALL belong to exactly one group; a served tool missing from the groups SHALL fail the command.

#### Scenario: The report adds up
- **WHEN** the report runs with no options
- **THEN** it lists every tool once, the group subtotals sum to the total, and the total equals the surface size the budget test computes

#### Scenario: The report follows the server options
- **WHEN** the report runs with the read-only storage option
- **THEN** it lists exactly the read-only tools

#### Scenario: The report takes every surface option
- **WHEN** the options the report accepts are compared with the tool-surface options of `slayer mcp`
- **THEN** they are the same

#### Scenario: The report follows the flavour and the toolset
- **WHEN** the report runs with `--flavor sql --toolset query`
- **THEN** it names that flavour and toolset, lists exactly the seven tools of the `query` toolset, and its total equals the surface size of that server

### Requirement: Server instructions hold the workflow and the one-query rule
The server `instructions` SHALL be shorter than 1000 characters for every combination of flavour, toolset,
read-only storage and ablation switch (`mcp/flavours` › The SQL flavour takes two ablation switches). They SHALL state the order in which the served tools are used to answer a question and SHALL
state once that one question is answered by one `query` call. In the `json` flavour they SHALL give one `inspect`
call with `entity_type='help'` whose references are `help:<topic>` ids of the served catalog; in the `sql` flavour
they SHALL name no help topic, the `query` tool description giving that call. Everything they state SHALL also be
stated by a tool description or a help topic, except the line the capability-list switch adds. Building a server whose instructions reach 1000 characters SHALL fail.

#### Scenario: Instructions within the limit
- **WHEN** a client initializes a session, for each combination of the two flavours, the two toolsets and read-only
  storage on or off
- **THEN** the instructions are shorter than 1000 characters; a JSON-flavour server's contain an `inspect` call with
  `entity_type='help'` whose references resolve in the served catalog, and a SQL-flavour server's contain no `help:`
  reference

#### Scenario: Instructions name the workflow's tools
- **WHEN** a client initializes a session with a default server, and with a SQL-flavour server
- **THEN** each server's instructions name `search`, `inspect` and `query`, in that order

#### Scenario: Over-long instructions fail the build
- **WHEN** a server is built with instructions of 1000 characters or more
- **THEN** the build fails with an error naming the instructions and their length

### Requirement: The query tool description fits its flavour
The `query` tool description SHALL, within the description budget, describe the flavour's query language only: the
query object in the `json` flavour, the SLayer SQL statement in the `sql` flavour. It SHALL state that a response
without a limit stops at 20 rows, SHALL name the flavour's query-shape help topic, and SHALL NOT restate what a
description in its input schema states. In the `sql` flavour it SHALL also state that a related dataset's field is
read by its path with no join, that under a written `JOIN` every aggregate goes inside `AGG`, and that one question
is answered by one statement; it SHALL explain no other construct of the statement.

#### Scenario: The description of each flavour
- **WHEN** a client lists the tools of a server of each flavour
- **THEN** the `query` description is at most 2048 characters, contains `20`, and names `help:json_queries` in the
  `json` flavour and `help:sql_queries` in the `sql` flavour

#### Scenario: Examples in the description run
- **WHEN** each example call in the `query` description of each flavour is run against a datasource seeded with the
  datasets it names
- **THEN** each succeeds

#### Scenario: The SQL description's rules hold
- **WHEN** over a seeded datasource where `orders` joins one-to-many to `order_items`, a statement sums an `orders`
  field through a written join once bare and once inside `AGG`, and a statement `FROM orders` reads
  `customers.regions.name` by its path
- **THEN** the bare sum counts an order once per item with a warning naming `AGG`, the `AGG` sum counts each order
  once with no warning, and the path statement returns the region of each order's customer with no join written

### Requirement: Each language token has one owning field
In the `json` flavour, each construct of the query language that an agent writes as a token (a keyword argument such
as `partition_by=` or `window=`, a clause such as `FILTER (WHERE`, a placeholder form) SHALL be explained in exactly
one description across the `query` tool description and the descriptions in its input schema: the field where the
agent writes it. A field that reuses another field's syntax (a refinement's clauses, a query-scoped metric's
`expression`) SHALL point to the owning field. What a field cannot hold SHALL be cited by the `inspect` call of the
help topic that holds it. In the `sql` flavour no description of the `query` tool or of its input schema SHALL explain
such a token (`window=`, `FILTER (WHERE`, `WITH FILL`, `QUALIFY`, `PARTITION BY EXCLUDING`, `PER (`);
`help:sql_queries` explains each.

#### Scenario: A token has one owner
- **WHEN** the `query` tool description and every description in its input schema are collected, for each flavour
- **THEN** in the `json` flavour each token of the owner table occurs in the description of its owning field and in no
  other, and in the `sql` flavour none of the listed tokens occurs, and `help:sql_queries` holds each

#### Scenario: A refinement clause points to the query field
- **WHEN** a client reads the `refine` argument's `metrics` description in the `json` flavour
- **THEN** it refers to the query object's `metrics` and is at most 120 characters

#### Scenario: Examples group by readable columns
- **WHEN** the same texts and every help topic body are collected
- **THEN** no example groups, partitions or flattens by a column whose name ends in `_id`

### Requirement: Search hits leave out their empty fields
Each hit of the MCP `search` tool's reply SHALL leave out every field whose value is null, an empty string, an empty
list or an empty object, in both flavours, compact or not; a field whose value is `false` or `0` SHALL stay, and so
SHALL the fields nested inside a kept value and the reply's own top-level fields. REST search SHALL be unchanged.

#### Scenario: A compact entity hit
- **WHEN** `search(question='revenue')` returns a compact dataset hit with no description, instructions, query, section, matched entities or heading trail
- **THEN** the hit holds none of those fields, in a `json`-flavour and in a `sql`-flavour server

#### Scenario: A memory hit with a query
- **WHEN** `search` returns a memory hit carrying an example query and an empty `matched_entities`, with `compact=false`
- **THEN** the hit keeps its query whole and leaves out `matched_entities`

#### Scenario: False and zero stay
- **WHEN** a hit has a field whose value is `false` or `0`
- **THEN** the hit keeps that field

#### Scenario: An empty reply keeps its shape
- **WHEN** `search` finds no hit
- **THEN** the reply keeps its top-level fields, its hit list empty
