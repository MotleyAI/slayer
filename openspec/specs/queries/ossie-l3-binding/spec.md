# queries/ossie-l3-binding Specification

## Purpose
The strict Ossie Layer 3 binding: a query run with `conformance="ossie"` is accepted only in the shape of Ossie's wide-table query interface (`wide_table_semantics.md` §3.7), refused with Ossie's §8 error codes in their order, and answered with Ossie's rows through its SQL or JSON result binding, on every query surface.

## Requirements

### Requirement: The conformance is chosen beside the query
Every query surface SHALL take a conformance outside the query object, `slayer` (the default) or `ossie`, `ossie`
selecting the strict binding for a native query: the engine's `execute` argument `conformance`, the client's `query`,
`sql` and `explain` (and their sync twins) argument `conformance`, the REST query route's URL parameter `conformance`,
the MCP `query` tool's wrapper argument `conformance` (`mcp/query-tool`) and `slayer query --conformance`
(`cli/commands`). Each of these surfaces SHALL also take a result binding beside the conformance, under the name
`result_binding` (`--result-binding` on the CLI): `json` (the default) or `sql` (Requirement: The JSON result binding,
Requirement: The SQL result binding). Under `slayer` a query SHALL behave as it does without the arguments, and an
explicit result binding SHALL be refused with an error naming `ossie`, save on MCP, which ignores it with a warning
(`mcp/query-tool` › An inapplicable argument is ignored with a warning). The value `ossie-l3` SHALL be read as
`ossie`, carrying one deprecation warning naming `ossie` through the surface's deprecation channel: the response
warnings of the engine, the clients and REST, the MCP reply, and the CLI's deprecation line. Any other value of either
argument, `ossie-l2` included, SHALL be refused with an error naming its two values, before the query is read; MCP
alone SHALL read `ossie-l2` as `ossie` with the same deprecation warning. The value `ossie` names no Ossie version: it
tracks the newest Layer 3 version SLayer supports.

#### Scenario: Every surface reaches the same binding
- **WHEN** `{"dimensions": ["customers.region"], "metrics": ["orders.total_revenue", "tickets.ticket_count"]}` runs on the Appendix B retail model with `ossie` through the engine, the embedded client, the remote client, REST, MCP and the CLI
- **THEN** each refuses it with `E_PARTIAL_DIMENSION_REACHABILITY`

#### Scenario: REST takes the conformance in the URL
- **WHEN** the body `{"metrics": ["orders.total_revenue"]}` is posted to `/query?conformance=ossie`
- **THEN** the query runs under the strict binding and the body is read as the query alone

#### Scenario: An unknown conformance is refused
- **WHEN** a query runs with `conformance="strict"`, and with `conformance="ossie-l2"` through the engine, REST and the clients
- **THEN** each fails with an error naming `slayer` and `ossie`, and no query is read

#### Scenario: Every surface takes the result binding
- **WHEN** `{"dimensions": ["customers.region"], "metrics": ["orders.total_amount", "returns.total_amount"]}` runs under `ossie` with `result_binding="sql"` through the engine, the embedded client, the remote client, REST (`/query?conformance=ossie&result_binding=sql`), MCP and the CLI
- **THEN** each returns the columns `region`, `total_amount`, `total_amount` with positional rows, and without the argument each returns the columns `customers.region`, `orders.total_amount`, `returns.total_amount`

#### Scenario: A result binding needs the strict conformance
- **WHEN** a query runs under `slayer` with `result_binding="sql"`, or under `ossie` with `result_binding="xml"`, through the engine, the clients, REST and the CLI
- **THEN** the first fails with an error naming `ossie`, the second with an error naming `json` and `sql`, and no query is read

#### Scenario: The deprecated spelling
- **WHEN** `{"metrics": ["orders.no_such_metric"]}` runs with `conformance="ossie-l3"` through the engine, the embedded client, the remote client, REST, MCP and the CLI, and `{"metrics": ["orders.total_revenue"]}` runs so through the engine
- **THEN** each refuses the first with `E_NAME_NOT_FOUND`, and the second returns the rows it returns under `ossie` with exactly one deprecation warning naming `ossie`

### Requirement: Only Ossie's query shape is admitted
Under `ossie` the query as submitted, before any conversion, normalization or migration, SHALL be an object with only the parts `dimensions`, `metrics` and `filters`, each optional: `dimensions` a list whose entries are reference strings or objects with exactly `field` and an optional `alias`, `metrics` a list whose entries are reference strings or objects with exactly `metric` and an optional `alias`, and `filters` a list of expression strings. A reference SHALL be a dotted chain of identifiers; an alias SHALL be one identifier, regular or double-quoted. Anything else SHALL raise `E_INVALID_QUERY`: another key (`filter`, and every SLayer-only part, `population`, `time_dimensions`, `order`, `limit`, `offset`, `extensions`, `variables`, `to_many_handling`, `distinct_dimension_values`, `whole_periods_only`, `main_time_dimension`, `name`, included), a `null` anywhere, a list of queries, a part of the wrong type (a `filters` that is not a list, or an entry of it that is not a string), an entry with another property, a reference that is an expression, call or literal, an alias that is not an identifier, and an entry of `filters` that does not parse or is not an Ossie expression (Requirement: The filter is an Ossie expression); every entry of `filters` SHALL be judged so. An empty `filters` SHALL be the same as no `filters`. A query object built in Python SHALL be judged by the parts and entry properties it sets, its filter conditions counting as the entries of `filters`; one written with a deprecated input form SHALL raise `E_INVALID_QUERY`.

#### Scenario: An unsupported part is malformed
- **WHEN** `{"metrics": ["orders.total_revenue"], "limit": 10}` runs under `ossie`
- **THEN** it fails with `E_INVALID_QUERY`, while under `slayer` it answers

#### Scenario: A null value is malformed
- **WHEN** `{"metrics": ["orders.total_revenue"], "filters": null}` runs under `ossie`
- **THEN** it fails with `E_INVALID_QUERY`, not with a validation error of the native query model

#### Scenario: An expression in metric position is malformed
- **WHEN** `{"metrics": ["sum(orders.amount)"]}` runs under `ossie`
- **THEN** it fails with `E_INVALID_QUERY`

#### Scenario: A list of queries or of filters is malformed
- **WHEN** a list of two query objects, `{"metrics": ["orders.total_revenue"], "filters": "orders.amount > 100"}`, `{"metrics": ["orders.total_revenue"], "filters": [1]}` or `{"metrics": ["orders.total_revenue"], "filter": "orders.amount > 100"}` runs under `ossie`
- **THEN** each fails with `E_INVALID_QUERY`

#### Scenario: An empty filters list is no filter
- **WHEN** `{"dimensions": ["customers.region"], "metrics": ["orders.total_revenue"], "filters": []}` runs under `ossie`, as upstream's case `a24_empty_filters` does
- **THEN** it returns the rows of the same query without `filters`

#### Scenario: Every filters entry is judged before the count
- **WHEN** `{"metrics": ["orders.total_revenue"], "filters": ["orders.status ~ '^c'", "orders.amount > 100"]}` runs under `ossie`
- **THEN** it fails with `E_INVALID_QUERY`

#### Scenario: A deprecated Python input form is malformed
- **WHEN** a query object built in Python with the deprecated `filter` argument runs under `ossie`
- **THEN** it fails with `E_INVALID_QUERY`, and the same object built with `filters` answers

#### Scenario: An alias must be an identifier
- **WHEN** `{"metrics": [{"metric": "orders.total_revenue", "alias": "order amount"}]}` runs under `ossie`
- **THEN** it fails with `E_INVALID_QUERY`; with the alias `"\"order amount\""` it answers, its column named `order amount`

### Requirement: Errors are Ossie's, in Ossie's order
Under `ossie` a query meeting the condition of one or more rows below SHALL raise the code of the first such row, judging each row across the whole query: 1 `E_INVALID_QUERY` (Requirement: Only Ossie's query shape is admitted); 2 `E_DEFERRED_MULTIPLE_FILTERS`, two or more entries in `filters`; 3 `E_EMPTY_AGGREGATION_QUERY`, neither dimensions nor metrics, absent and empty lists alike; 4 `E_NAME_NOT_FOUND`, a dimension, metric or filter reference that resolves to nothing in the model; 5 `E_METRIC_IN_DIMENSIONS`, a dimension naming a metric; 6 `E_FIELD_IN_METRICS`, a metric entry naming a field; 7 `E_AGGREGATE_IN_WHERE`, a filter with an aggregate or a metric reference; 8 `E_WINDOW_IN_WHERE`, a filter with a window function; 9 `E_CROSS_DATASET_FILTER`, a filter reading fields of more than one dataset; 10 `E_UNAGGREGATED_FINER_GRAIN_REFERENCE`, 11 `E_DEFERRED_WINDOWED_METRIC` and 12 `E_AMBIGUOUS_MEASURE_GRAIN` (Requirement: Model-scoped metrics are judged by their components); 13 `E_NO_PATH`, 14 `E_PARTIAL_DIMENSION_REACHABILITY`, 15 `E_NO_ANCHOR`, 16 `E_UNSUPPORTED_FILTER_PATH` and 17 `E_AMBIGUOUS_PATH` (Requirement: Paths decide reachability and ambiguity); 18 `E_UNSUPPORTED_QUERY` (Requirement: Unsupported queries are declined). **The filter** SHALL be the one entry of `filters`, when the query has one. `E_NAME_COLLISION` SHALL be no row of this table: it is an error of the JSON result binding, raised only for a query that raises none of these codes (Requirement: The JSON result binding). A reference SHALL resolve only as `dataset.field`, `dataset.metric` or a bare model-scoped metric name of the model, names matching as everywhere else (`queries/identifier-case`); a path of three or more segments and a bare field name resolve to nothing. The model SHALL be identified after rows 1 to 3. Its datasource SHALL be the query's `data_source`, else the datasource the native resolution picks, an ambiguous pick raising the native error. **The model** SHALL then be the one model document of that datasource (a semantic model, or the datasource model, `models/stored-format`) that holds every dataset the references name and every bare model-scoped metric they name, among those that exist. When those are held by several model documents, of one datasource or of several, the query SHALL raise `E_NAME_NOT_FOUND` naming each such model, before any other row 4 to 18 is judged. A reference naming a dataset or metric no model holds SHALL resolve to nothing in the model. Every `E_NAME_NOT_FOUND` error SHALL name the model, or models, by their names, never by their datasource's name unless it is the datasource model's.

#### Scenario: Malformed before unknown names
- **WHEN** `{"dimensions": ["customers.no_such_field"], "limit": 10}` runs under `ossie`
- **THEN** it fails with `E_INVALID_QUERY`

#### Scenario: Multiple filters before unknown names
- **WHEN** `{"dimensions": ["customers.region"], "metrics": ["orders.total_revenue"], "filters": ["customers.no_such_field = 1", "orders.amount > 100"]}` runs under `ossie`, as upstream's case `e28_order_multiple_filters_before_name` does
- **THEN** it fails with `E_DEFERRED_MULTIPLE_FILTERS`

#### Scenario: Unknown names before filter errors
- **WHEN** `{"dimensions": ["customers.no_such_field"], "filters": ["orders.amount > 100 AND customers.region = 'EAST'"]}` runs under `ossie`
- **THEN** it fails with `E_NAME_NOT_FOUND`

#### Scenario: Unknown names before a window in the filter
- **WHEN** `{"dimensions": ["orders.no_such_field"], "filters": ["ROW_NUMBER() OVER (ORDER BY orders.amount) = 1"]}` runs under `ossie`
- **THEN** it fails with `E_NAME_NOT_FOUND`; with `orders.order_id` in place of the unknown dimension it fails with `E_WINDOW_IN_WHERE`

#### Scenario: Each code on its own
- **WHEN** each of upstream's error cases `e03` to `e19`, `e22` to `e25` and `e27` runs under `ossie` on its fixture
- **THEN** it raises the code its expected error names

#### Scenario: Later rows yield to earlier ones
- **WHEN** a query meets two conditions among two filters and no dimension or metric, an aggregate in the filter and a cross-dataset filter, a dimension no metric reaches and one only some reach, or a filter path the anchor does not reach and an ambiguous path
- **THEN** it raises the earlier row's code of each pair: `E_DEFERRED_MULTIPLE_FILTERS`, `E_AGGREGATE_IN_WHERE`, `E_NO_PATH`, `E_UNSUPPORTED_FILTER_PATH`

#### Scenario: An unknown name names the model, not the datasource
- **WHEN** the retail model document `retail_model` is stored in the datasource `wide_table`, and `{"metrics": ["orders.no_such_metric"]}` runs under `ossie`
- **THEN** it fails with `E_NAME_NOT_FOUND` naming the model `retail_model`

#### Scenario: A datasource model is named after its datasource
- **WHEN** datasets stored on their own in the datasource `shop` (so held by its datasource model) are read by a strict query naming an unknown field of one of them
- **THEN** it fails with `E_NAME_NOT_FOUND` naming the model `shop`

#### Scenario: References in two models of one datasource
- **WHEN** the datasource holds the documents `sales` (with `orders`) and `support` (with `tickets`), and `{"metrics": ["orders.total_revenue", "tickets.ticket_count"]}` runs under `ossie`, then under `slayer`
- **THEN** under `ossie` it fails with `E_NAME_NOT_FOUND` naming the models `sales` and `support`, and under `slayer` it answers

#### Scenario: References in two datasources
- **WHEN** `orders` is held only by the model `sales` of datasource `a` and `tickets` only by the model `support` of datasource `b`, and `{"metrics": ["orders.total_revenue", "tickets.ticket_count"]}` runs under `ossie` with no `data_source`, so no single datasource holds both datasets
- **THEN** it fails with `E_NAME_NOT_FOUND` naming the models `sales` and `support`, not with the native population-inference error

#### Scenario: A moved dataset belongs to its new model
- **WHEN** `orders` is moved from the datasource model `shop` into the semantic model `sales`, and a strict query names an unknown field of `orders`
- **THEN** it fails with `E_NAME_NOT_FOUND` naming the model `sales`

### Requirement: Reachability errors name what fails to reach
An `E_NO_PATH` or `E_PARTIAL_DIMENSION_REACHABILITY` error SHALL name the first dimension in query order whose dataset the condition holds for and the first metric in query order that does not reach it; an `E_UNSUPPORTED_FILTER_PATH` error SHALL name the filter and the first metric in query order, or the anchor, that does not reach the filter's dataset; an `E_AMBIGUOUS_PATH` error SHALL name the two datasets and the paths between them, or the datasets that qualify as the anchor. Each error SHALL suggest a remedy where one exists. The names SHALL also be exposed as the error's `dimension`, `filter`, `metric` and `anchor` attributes.

#### Scenario: Partial reachability names the dimension and the metric
- **WHEN** `{"dimensions": ["customers.region"], "metrics": ["orders.total_revenue", "tickets.ticket_count"]}` runs under `ossie`
- **THEN** the error names `customers.region` and `tickets.ticket_count`

#### Scenario: A filter path names the anchor
- **WHEN** `{"dimensions": ["customers.region"], "filters": ["orders.amount > 100"]}` runs under `ossie`
- **THEN** `E_UNSUPPORTED_FILTER_PATH` names the filter and the anchor `customers`

### Requirement: The strict binding reads the model as an Ossie model
The model SHALL be the identified model document with everything it holds, SLayer-only content included: its datasets, of any source, with their fields and dataset metrics, the relationships between its datasets and their join types, which the model requests explicitly through its `SLAYER` extensions (Ossie §9), and its model-scoped metrics. A relationship between a dataset of the model and a dataset of another model SHALL give no step. An admitted query SHALL be answered over the model alone: no dataset, relationship or model-scoped metric of another model is read. A field SHALL belong to the dataset declaring it; a dataset-scoped metric SHALL be one component homed on its dataset, whatever its expression. An **Ossie step** SHALL cross a relationship in each direction its declared cardinality keeps to-one (Ossie Layer 3 §4): from the declaring dataset to its target for a many-to-one or one-to-one relationship, and from the target to the declaring dataset for a one-to-many or one-to-one relationship. A semantic-model document's relationship is declared on its `from` with the cardinality of its `cardinality` key, `ManyToOne` when absent; its `SLAYER` entry declares neither (an entry written by an earlier release upgrades per `models/stored-upgrade`). A relationship of undetermined cardinality SHALL step towards each side whose declared keys are that side's primary key or a unique key, otherwise it SHALL give no step. A many-to-many relationship and a relationship of a dataset to itself SHALL give no step. A **path** SHALL be a sequence of Ossie steps with no repeated dataset; the path from a dataset to itself SHALL be empty.

#### Scenario: A one-to-many relationship is a backward step
- **WHEN** standalone `customers` declares a one-to-many relationship to `orders` and `{"dimensions": ["customers.region"], "metrics": ["orders.total_revenue"]}` runs under `ossie`
- **THEN** it answers, `orders` reaching `customers` by one step

#### Scenario: A many-to-many relationship gives no path
- **WHEN** the only relationship between `orders` and `customers` is many-to-many and the same query runs under `ossie`
- **THEN** it fails with `E_NO_PATH`

#### Scenario: A document relationship keeps its direction
- **WHEN** a document's `customers_to_visits` (from `customers` to `visits`) declares `cardinality: OneToMany`, and `{"dimensions": ["customers.region"], "metrics": ["visits.visit_count"]}` and then `{"dimensions": ["visits.visit_id"], "metrics": ["customers.customer_count"]}` run under `ossie`
- **THEN** the first answers, `visits` reaching `customers` by one step, and the second fails with `E_NO_PATH`, as upstream's cases `a22` and `e26` require

#### Scenario: A one-to-one relationship steps both ways
- **WHEN** a document's `orders_to_invoices` (from `orders` to `invoices`) declares `cardinality: OneToOne`, and one query reads a metric of `orders` by a field of `invoices` and another a metric of `invoices` by a field of `orders`, under `ossie`
- **THEN** both answer by one step

#### Scenario: A one-to-one step can make a path ambiguous
- **WHEN** `orders` reaches `customers` by a many-to-one relationship and also through `invoices`, by a one-to-one relationship declared from `invoices` to `orders` and a many-to-one relationship from `invoices` to `customers`
- **THEN** a strict query reading a metric of `orders` by a field of `customers` fails with `E_AMBIGUOUS_PATH`

#### Scenario: SLayer-only content is honoured
- **WHEN** `orders` declares a SLayer-only field `customer_region` defined as `customers.region` and a SLayer-only dataset metric `revenue_share` defined with a transform, and `{"dimensions": ["orders.customer_region"], "metrics": ["orders.revenue_share"]}` runs under `ossie`
- **THEN** `customer_region` is a field of `orders`, `revenue_share` one component homed on `orders`, and the query answers as it does under `slayer`, keyed `customer_region`, `revenue_share`

#### Scenario: Another model's dataset is on no path
- **WHEN** model `sales` holds `orders` and `customers`, model `crm` holds `accounts`, the only relationships are many-to-one from `orders` to `accounts` and from `accounts` to `customers`, and a strict query reads a metric of `orders` by a field of `customers`, then the same query runs under `slayer`
- **THEN** under `ossie` it fails with `E_NO_PATH`, and under `slayer` it answers through `accounts`

#### Scenario: Another model's route leaves a strict query unchanged
- **WHEN** model `sales` holds `orders`, `bridges` and `customers`, the many-to-one relationships from `orders` to `bridges` and from `bridges` to `customers`, model `crm` holds `accounts`, with many-to-one relationships from `orders` to `accounts` and from `accounts` to `customers`, and `{"dimensions": ["customers.region"], "metrics": ["orders.total_revenue"]}` runs under `ossie`
- **THEN** it answers through `bridges`, as it does without `crm`, and no message names `crm` or its relationships

### Requirement: The filter is an Ossie expression
Under `ossie` every entry of `filters` SHALL be an OSSIE_SQL_2026 expression (Ossie Layer 3 §1.4). A construct SHALL be admitted only when Ossie Layer 1 defines it and SLayer gives it Ossie's meaning; every other construct SHALL raise `E_INVALID_QUERY`: SLayer's list functions and list children, the regex operator `~`, the JSON operator `->>`, a single-string `IN '…'`, deprecated spellings, transforms, a `{variable}` placeholder left unbound, and a string literal compared with a temporal field that is not an ISO-8601 date or timestamp (period and relative tokens such as `'2025-Q1'` and `'last month'`). A scalar function SHALL be admitted only at an argument count Ossie Layer 1 defines for it (`LOG(base, x)` but not `LOG(x)`, `ROUND(x, d)` but not `ROUND(x)`), and a call at an argument count SLayer does not accept SHALL raise `E_INVALID_QUERY`. `CAST` SHALL be admitted to every target type Ossie Layer 1 names, `TIMESTAMP_NTZ` included. An aggregate SHALL count as an Ossie construct only when Ossie Layer 1 defines its spelling and shape and SLayer evaluates it. An aggregate whose arguments are not Ossie's (one value, `COUNT(*)`, a leading `DISTINCT` only in `COUNT` and `SUM`, two for `APPROX_PERCENTILE`, `PERCENTILE_CONT(p) WITHIN GROUP (ORDER BY x)`, `PERCENTILE_DISC(p) WITHIN GROUP (ORDER BY x)`) SHALL raise `E_INVALID_QUERY`, windowed or not, as SHALL SLayer's own aggregate spellings (`count_distinct`, `sum_distinct`, `avg_distinct`, `percentile`, `percentile_disc(x, p)`, `percentile_approx`). An Ossie construct SLayer does not support yet SHALL raise `E_INVALID_QUERY` as a property the engine does not support (§3.5). Aggregates and metric references SHALL raise `E_AGGREGATE_IN_WHERE` and window functions `E_WINDOW_IN_WHERE`, at their rows. A window function SHALL be read as Ossie Layer 1 writes it, `function(args) OVER ([PARTITION BY …] [ORDER BY … [ASC|DESC] [NULLS FIRST|LAST]] [ROWS|RANGE frame])`, so the rest of the filter and everything inside the window are judged at their own rows before row 8; a malformed window, a function that is not one of Ossie's ranking, offset or aggregate functions (or takes other arguments than Ossie's), a window inside a window and a frame whose bounds are out of ANSI order SHALL raise `E_INVALID_QUERY`. A windowed aggregate SHALL raise `E_WINDOW_IN_WHERE`, not `E_AGGREGATE_IN_WHERE`. A filter with no field references SHALL have no dataset and SHALL apply in every branch. The native conformance SHALL evaluate a window in a filter (`queries/window-functions`); judging a filter under `ossie` SHALL NOT change what the same filter does under `slayer`.

#### Scenario: SLayer-only constructs are refused
- **WHEN** a strict query's filter is `orders.status ~ '^c'`, `contains(orders.tags, 'x')`, `orders.order_date >= '2025-Q1'` or `orders.order_date >= 'last month'`
- **THEN** each fails with `E_INVALID_QUERY`, and each answers under `slayer`

#### Scenario: Ossie constructs are admitted
- **WHEN** a strict query's filter uses comparison, `BETWEEN`, `IN (…)`, `LIKE`, `IS [NOT] NULL`, `IS [NOT] DISTINCT FROM`, `CASE WHEN`, arithmetic, `CAST`, an ISO date literal compared with a date field, or an Ossie scalar function SLayer implements
- **THEN** it answers with the rows Ossie defines

#### Scenario: A filter without fields reaches unconnected metrics
- **WHEN** `{"metrics": ["orders.total_revenue", "tickets.ticket_count"], "filters": ["FALSE"]}` runs under `ossie` on the retail model
- **THEN** it returns one row with `orders.total_revenue` NULL and `tickets.ticket_count` 0

#### Scenario: Ossie's argument counts decide admission
- **WHEN** a strict query's filter is `LOG(10, orders.amount) > 2`, and others are `LOG(orders.amount) > 2`, `ROUND(orders.amount / 120.0) = 1`, `TRUNC(orders.amount / 120.0) = 0`, `SUBSTRING(orders.status, 1) = 'complete'` and `REGEXP_LIKE(orders.status, '^C', 'i')`
- **THEN** the first answers with the rows Ossie defines, and each other fails with `E_INVALID_QUERY` and answers under `slayer`

#### Scenario: A TIMESTAMP_NTZ cast is admitted
- **WHEN** a strict query's filter is `orders.order_date > CAST('2025-01-01 00:00:00' AS TIMESTAMP_NTZ)`
- **THEN** it answers with the rows Ossie defines, as under `slayer`

#### Scenario: Ossie's aggregates are aggregates in the filter
- **WHEN** a strict query's filter is `APPROX_PERCENTILE(orders.amount, 0.5) > 1`, `PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY orders.amount) > 1`, `SUM(DISTINCT orders.qty) > 1`, `sum(distinct orders.qty) FILTER (WHERE orders.region = 'EU') > 1` or `MEDIAN(orders.amount) > 1`
- **THEN** each fails with `E_AGGREGATE_IN_WHERE`

#### Scenario: Aggregates SLayer cannot evaluate are refused
- **WHEN** a strict query's filter is `AVG(DISTINCT orders.amount) > 1`, `MIN(DISTINCT orders.amount) > 1`, `max(distinct orders.amount) > 1`, `sum_distinct(orders.qty) > 1`, `avg_distinct(orders.qty) > 1`, `percentile_disc(orders.amount, 0.5) > 1` or `percentile_approx(orders.amount, 0.5) > 1`
- **THEN** each fails with `E_INVALID_QUERY`, and each answers under `slayer`

#### Scenario: A wrong argument count is refused
- **WHEN** a strict query's filter is `ABS(orders.amount, 1) > 0` or `UPPER(orders.status, 1) = 'X'`
- **THEN** each fails with `E_INVALID_QUERY`, never with an uncoded error

#### Scenario: A malformed window is malformed
- **WHEN** a strict query with the dimension `orders.order_id` has the filter `ROW_NUMBER() OVER (`, `FOO() OVER ()`, `ROW_NUMBER(orders.amount) OVER ()`, `SUM(ROW_NUMBER() OVER ()) OVER ()`, `ROW_NUMBER() OVER (ORDER BY orders.amount ROWS BETWEEN CURRENT ROW AND 1 PRECEDING) = 1` or `ROW_NUMBER() OVER (ORDER BY orders.amount GROUPS UNBOUNDED PRECEDING) = 1`
- **THEN** each fails with `E_INVALID_QUERY`

#### Scenario: Names inside a window resolve before the window
- **WHEN** a strict query with the dimension `orders.order_id` has the filter `ROW_NUMBER() OVER (ORDER BY orders.no_such_field) = 1`
- **THEN** it fails with `E_NAME_NOT_FOUND`; with `SUM(orders.amount) OVER (PARTITION BY orders.total_revenue) > 10` it fails with `E_AGGREGATE_IN_WHERE`

#### Scenario: The rest of a windowed filter is judged
- **WHEN** a strict query with the dimension `orders.order_id` has the filter `orders.status ~ '^c' AND ROW_NUMBER() OVER (ORDER BY orders.amount) = 1`
- **THEN** it fails with `E_INVALID_QUERY`

#### Scenario: A complete window is a window in the filter
- **WHEN** a strict query with the dimension `orders.order_id` has the filter `SUM(orders.amount) OVER (PARTITION BY orders.status) > 10`, `AVG(orders.amount) OVER (ORDER BY orders.amount DESC NULLS LAST ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) > 1`, or `ROW_NUMBER() OVER (ORDER BY orders.amount) = {n}` with the variable `n` bound to 1
- **THEN** each fails with `E_WINDOW_IN_WHERE`

#### Scenario: An aggregate takes Ossie's arguments
- **WHEN** a strict query with the dimension `orders.order_id` has the filter `SUM(orders.amount, orders.amount) > 1` or `SUM(orders.amount, orders.amount) OVER () > 1`
- **THEN** each fails with `E_INVALID_QUERY`; `COUNT(*) > 1` fails with `E_AGGREGATE_IN_WHERE`

#### Scenario: The native binding evaluates a window in the filter
- **WHEN** a query with the dimension `orders.order_id` and the filter `ROW_NUMBER() OVER (ORDER BY orders.amount) = 1` runs under `slayer`, before or after the same filter is judged under `ossie`
- **THEN** under `slayer` it returns the one order with the smallest amount both times, and under `ossie` it fails with `E_WINDOW_IN_WHERE`

### Requirement: Model-scoped metrics are judged by their components
Each aggregate call of a model-scoped metric SHALL be a component homed on the one dataset its arguments read, an `AGG(D.m)` call a component homed on `D`, and the metric's datasets its components' homes; this analysis SHALL cover every model-scoped metric of the model, those of `SLAYER` entries included. A component's `FILTER` SHALL be its own clause together with every `FILTER` enclosing it (`aggregations/functional-form` › FILTER applies to every aggregate-valued term), an `AGG(D.m)` call's included. Under `ossie` a query naming a model-scoped metric SHALL raise `E_UNAGGREGATED_FINER_GRAIN_REFERENCE` when its expression reads a field outside every aggregate, `E_DEFERRED_WINDOWED_METRIC` when it contains a window function, and `E_AMBIGUOUS_MEASURE_GRAIN` when an aggregate's arguments read several datasets or none, or a component's `FILTER` reads another dataset than its home — never the native error a query reading the metric would otherwise raise. A windowed field and a dataset-scoped windowed metric SHALL be evaluated under `ossie` as under `slayer`.

#### Scenario: The model-scoped restrictions
- **WHEN** `amount_less_order`, `running_revenue`, `order_less_return` and `row_count` of the retail model are each queried under `ossie`
- **THEN** they raise `E_UNAGGREGATED_FINER_GRAIN_REFERENCE`, `E_DEFERRED_WINDOWED_METRIC`, `E_AMBIGUOUS_MEASURE_GRAIN` and `E_AMBIGUOUS_MEASURE_GRAIN`

#### Scenario: Components aggregate their own datasets
- **WHEN** `{"metrics": ["revenue_per_customer"]}` runs under `ossie` on the retail model
- **THEN** it returns 162.5 (650 / 4), the customer count including the customer without orders

#### Scenario: A dataset-scoped windowed metric answers under strict
- **WHEN** dataset `orders` of the retail model gains the metric `revenue_rank` with expression `RANK() OVER (ORDER BY SUM(amount) DESC)`, and `{"dimensions": ["orders.customer_id"], "metrics": ["orders.revenue_rank"]}` runs under `ossie` and under `slayer`
- **THEN** both return the same rows, and `{"metrics": ["running_revenue"]}` still raises `E_DEFERRED_WINDOWED_METRIC` under `ossie` while answering under `slayer`

#### Scenario: A filtered AGG is judged by its component's dataset
- **WHEN** the retail model gains the model-scoped metrics `paid` with expression `AGG(orders.total_revenue) FILTER (WHERE orders.status = 'paid')` and `east` with expression `AGG(orders.total_revenue) FILTER (WHERE customers.region = 'EAST')`, and each is queried under `ossie` and under `slayer`
- **THEN** `paid` returns the same rows under both, and `east` raises `E_AMBIGUOUS_MEASURE_GRAIN` under `ossie` while answering under `slayer`

#### Scenario: An enclosing FILTER is judged per component
- **WHEN** the retail model gains the model-scoped metric `per_customer_paid` with expression `(AGG(orders.total_revenue) / COUNT(DISTINCT customers.customer_id)) FILTER (WHERE orders.status = 'paid')` and it is queried under `ossie`
- **THEN** it raises `E_AMBIGUOUS_MEASURE_GRAIN`, the customer count's `FILTER` reading `orders`

### Requirement: Paths decide reachability and ambiguity
Under `ossie` a metric SHALL reach a dataset only when a path leads to it from every one of the metric's datasets. With metrics, the query SHALL raise `E_NO_PATH` when some dimension's dataset no metric reaches, `E_PARTIAL_DIMENSION_REACHABILITY` when some dimension's dataset some but not all metrics reach, and `E_UNSUPPORTED_FILTER_PATH` when the filter has a dataset some metric does not reach. Without metrics, the **anchor** SHALL be the dataset of a dimension from which a path leads to every other dimension's dataset; none SHALL raise `E_NO_ANCHOR`, several `E_AMBIGUOUS_PATH`, and a filter dataset the anchor does not reach `E_UNSUPPORTED_FILTER_PATH`. Two or more paths from a metric's dataset, or from the anchor, to a dimension's or the filter's dataset SHALL raise `E_AMBIGUOUS_PATH`, even when one path is shorter; paths between datasets the query does not join SHALL not matter.

#### Scenario: One-to-many paths are refused
- **WHEN** `{"dimensions": ["orders.order_id"], "metrics": ["customers.customer_count"]}` runs under `ossie`
- **THEN** it fails with `E_NO_PATH` naming `orders.order_id` and `customers.customer_count`, while under `slayer` it answers with a warning

#### Scenario: A shorter path does not settle ambiguity
- **WHEN** `{"dimensions": ["date_dim.year"], "metrics": ["store_sales.total_sales"]}` runs under `ossie` on the `stores_ambiguous` model
- **THEN** it fails with `E_AMBIGUOUS_PATH`, and the same query on `stores` answers

#### Scenario: A second path elsewhere does not matter
- **WHEN** `{"dimensions": ["date_dim.year"], "metrics": ["store_returns.total_returns"]}` runs under `ossie` on `stores_ambiguous`
- **THEN** it answers

#### Scenario: Unconnected metrics without dimensions
- **WHEN** `{"metrics": ["orders.total_revenue", "tickets.ticket_count"]}` runs under `ossie` on the retail model
- **THEN** it returns one row, `total_revenue` 650 and `ticket_count` 0

### Requirement: Admitted queries return Ossie's rows
A query the strict binding admits SHALL be answered by the native evaluation of the same query without a population (`queries/population` › Rows of an inferred query are the row supply), which SHALL return the rows of Ossie's lowering (§5): one row per distinct dimension tuple of the branches, NULLs equal, a missing branch row taking each component's empty-input value, a filter applied in every branch. A saved query run by name SHALL be evaluated from its judged entries exactly as the same query submitted inline. A query type error raised after admission SHALL decline the query (Requirement: Unsupported queries are declined); any other native error raised after admission SHALL propagate unchanged.

#### Scenario: Upstream's row cases
- **WHEN** each of upstream's row cases runs under `ossie` on its fixture, through the result binding its script reads
- **THEN** it returns exactly its expected rows and column names, `a09_aliases` on SQL Server excepted until DEV-2677

#### Scenario: Three branches give each key once
- **WHEN** `{"dimensions": ["customers.region"], "metrics": ["orders.total_revenue", "returns.total_returns", "visits.visit_count"]}` runs under `ossie` on the retail model
- **THEN** it returns `EAST 350 25 0`, `WEST 300 NULL 1`, `NORTH NULL 10 2`

#### Scenario: Entries of one field and one metric answer side by side
- **WHEN** `{"dimensions": ["customers.region", {"field": "customers.region", "alias": "area"}], "metrics": ["orders.total_revenue", {"metric": "orders.total_revenue", "alias": "revenue"}]}` runs under `ossie` with `result_binding="sql"`
- **THEN** it returns the columns `region`, `area`, `total_revenue`, `revenue`, each pair holding equal values

### Requirement: Saved queries run by name under the strict binding
A saved query run by name under `ossie` SHALL be judged and answered by these rules on its stored stages after any `refine` merge: it SHALL have exactly one stage; the stored `name`, `version` and a `population` marked `population_inferred` SHALL be ignored, and the stored filter's conditions SHALL count as the entries of `filters`; any other stored part, an explicit `population` included, SHALL raise `E_INVALID_QUERY`. Its result SHALL follow the run's result binding.

#### Scenario: A saved Ossie-shaped query runs strictly
- **WHEN** a saved query storing `{"dimensions": ["customers.region"], "metrics": ["orders.total_revenue"]}` runs by name under `ossie`, alone and with `refine={"metrics": ["returns.total_returns"]}`
- **THEN** it returns the Ossie rows keyed `customers.region`, `orders.total_revenue` (and `returns.total_returns`), and with `result_binding="sql"` the columns `region`, `total_revenue` (and `total_returns`)

#### Scenario: A saved query with two conditions is deferred
- **WHEN** a saved query storing the filters `["orders.amount > 100", "customers.region = 'EAST'"]` runs by name under `ossie`
- **THEN** it fails with `E_DEFERRED_MULTIPLE_FILTERS`

#### Scenario: A saved query's aliases name its columns
- **WHEN** a saved query storing the metrics `[{"metric": "orders.total_revenue", "alias": "revenue"}, {"metric": "returns.total_returns", "alias": "returned"}]` runs by name under `ossie`
- **THEN** its columns are `revenue` and `returned`

#### Scenario: A saved query with an explicit population is refused
- **WHEN** a saved query naming `population: "customers"` runs by name under `ossie`
- **THEN** it fails with `E_INVALID_QUERY`

### Requirement: Variables bind before the filter is judged
Under `ossie` the run's `variables` SHALL substitute the filter's placeholders as literals before the filter is judged; a query-level `variables` part SHALL raise `E_INVALID_QUERY`.

#### Scenario: A placeholder bound by the run's variables
- **WHEN** `{"metrics": ["orders.total_revenue"], "filters": ["customers.region = '{r}'"]}` runs under `ossie` with `variables={"r": "EAST"}`
- **THEN** it returns 350

### Requirement: Explain and dry runs judge first
Under `ossie` a dry run and an explain SHALL raise what the run would raise, a decline and a JSON result binding's `E_NAME_COLLISION` included; for an admitted query the explain SHALL expose its lowering.

#### Scenario: A refused query is refused by explain
- **WHEN** `{"metrics": ["orders.total_revenue"], "limit": 10}` is explained under `ossie`
- **THEN** it fails with `E_INVALID_QUERY`

#### Scenario: A name collision is raised by a dry run
- **WHEN** upstream's case `e29_json_name_collision` runs as a dry run under `ossie`, and again with `result_binding="sql"`
- **THEN** the first fails with `E_NAME_COLLISION`, and the second returns its SQL

### Requirement: Strict refusals are one typed error on every surface
A strict refusal SHALL be an `OssieQueryError`, a `SlayerError`, exposing `code` (one of the 18 §8 codes, or the JSON result binding's `E_NAME_COLLISION`) and the attributes of Requirement: Reachability errors name what fails to reach, with the first line `OssieQueryError: <code>: <summary>`. REST SHALL answer it with status 400 and a `detail` object holding `code`, `message` and those attributes; the remote client SHALL raise it again as an `OssieQueryError` with the same code and attributes; MCP and the CLI SHALL report its text.

#### Scenario: The REST body carries the code
- **WHEN** `{"metrics": ["orders.no_such_metric"]}` is posted to `/query?conformance=ossie`
- **THEN** the response is 400 with `detail.code` `E_NAME_NOT_FOUND`, and the remote client raises `OssieQueryError` with that code

#### Scenario: The new codes reach every surface
- **WHEN** upstream's case `e27_deferred_multiple_filters`, a declined query (Requirement: Unsupported queries are declined) and upstream's case `e29_json_name_collision` each run under `ossie` through the engine, the embedded client, the remote client, REST, MCP and the CLI
- **THEN** each surface reports `E_DEFERRED_MULTIPLE_FILTERS`, `E_UNSUPPORTED_QUERY` and `E_NAME_COLLISION` respectively, REST in `detail.code` with status 400

### Requirement: The JSON result binding
Under `ossie` with the result binding `json` (the default) the result SHALL have one column for each entry, the dimensions and then the metrics, each in the order of its list. A column's **expression** SHALL be its entry's reference in the model's spelling: the declared names of the dataset and of the field or metric, each double-quoted only when it is not a regular identifier (a model-scoped metric's bare declared name). Its **name** SHALL be its entry's alias, its quotes removed, else its expression; its **SQL name** SHALL be its name in the SQL result binding (Requirement: The SQL result binding). The rows SHALL be keyed by the columns' names. Names SHALL be unique both as strings and after Layer 1 identifier normalization (a regular identifier upper-cased, a quoted one taken exactly); otherwise the query SHALL raise `E_NAME_COLLISION`, naming the colliding columns by position, but only after its rows 1 to 17 are judged and its native evaluation completes without a decline, so a query raising any §8 code raises that code instead.

#### Scenario: Metrics of one name need no alias
- **WHEN** upstream's case `a27_json_same_metric_name` runs under `ossie`
- **THEN** its columns are named `customers.region`, `orders.total_amount`, `returns.total_amount`, with those expressions and the SQL names `region`, `total_amount`, `total_amount`, and its rows keyed by those names equal the expected rows

#### Scenario: Names follow the model's spelling
- **WHEN** upstream's case `a28_json_aliases` runs under `ossie`, its metric written `ORDERS.Total_Amount` and `Revenue_Per_Customer`
- **THEN** its columns are named `area`, `orders.total_amount`, `returned`, `revenue_per_customer`, with the expressions `customers.region`, `orders.total_amount`, `returns.total_amount`, `revenue_per_customer` and the SQL names `area`, `total_amount`, `returned`, `revenue_per_customer`

#### Scenario: A name that is not a regular identifier is quoted
- **WHEN** a model declares the dataset `Order Lines` with the metric `total` and the field `line id`, and `{"dimensions": ["\"Order Lines\".\"line id\""], "metrics": ["\"Order Lines\".total"]}` runs under `ossie`
- **THEN** the columns are named `"Order Lines"."line id"` and `"Order Lines".total`, their SQL names `line id` and `total`

#### Scenario: Equal names collide
- **WHEN** upstream's cases `e29_json_name_collision` (two entries aliased `region`) and `e30_json_repeated_entry` (`orders.total_amount` listed twice) run under `ossie`, and strict queries alias two entries `foo` and `"FOO"`, or `foo` and `"foo"`
- **THEN** each fails with `E_NAME_COLLISION`, and each answers with `result_binding="sql"`

#### Scenario: Section 8 comes before the binding
- **WHEN** upstream's case `e31_json_errors_of_section_8_first` (two entries aliased `amount` and a cross-dataset filter) runs under `ossie`
- **THEN** it fails with `E_CROSS_DATASET_FILTER`

#### Scenario: A decline comes before the binding
- **WHEN** a strict query that the native evaluation declines (Requirement: Unsupported queries are declined) also aliases two entries `amount`
- **THEN** it fails with `E_UNSUPPORTED_QUERY`

### Requirement: The SQL result binding
Under `ossie` with the result binding `sql` the result SHALL have one column for each entry, the dimensions and then the metrics, each in the order of its list, identified by position. A column's name SHALL be its entry's alias, its quotes removed, else the declared name of the field or metric its reference resolves to, in the model's spelling. Equal names SHALL NOT be an error, and no column SHALL be renamed. The rows SHALL be positional, each holding the column values in column order, on every surface: the result's `columns` SHALL hold the names and its `rows` the rows, and it SHALL hold no rows keyed by name.

#### Scenario: Names repeat within a branch
- **WHEN** upstream's case `a25_duplicate_output_names` runs under `ossie` with `result_binding="sql"`
- **THEN** its columns are `customer_id`, `customer_id`, `customer_id` and its positional rows equal the expected rows

#### Scenario: Names repeat across branches
- **WHEN** upstream's case `a26_duplicate_names_across_branches` runs under `ossie` with `result_binding="sql"`
- **THEN** its columns are `region`, `total_returns`, `total_returns`, `total_returns` and its positional rows are `EAST 25 350 0`, `WEST NULL 300 1`, `NORTH 10 NULL 2`

#### Scenario: Default names and aliases
- **WHEN** upstream's case `a09_aliases` runs under `ossie` with `result_binding="sql"`
- **THEN** its columns are `region`, `area`, `total_revenue`, `revenue`, `revenue_per_customer`, `per_customer`

#### Scenario: Names keep their spelling
- **WHEN** a strict query aliases two entries `foo` and `"foo"`, and another writes the metric `ORDERS.Total_Amount`, each with `result_binding="sql"`
- **THEN** the first returns two columns named `foo`, and the second a column named `total_amount`

### Requirement: Strict results carry their columns in order
Under `ossie` the result SHALL carry, for each column in order and under both result bindings, its name, expression, SQL name, label and format, on every surface: the engine's and both clients' responses, the REST response and the MCP and CLI outputs. A column's label and format SHALL be read by its position, never by its name; a table rendered by MCP or the CLI SHALL show the columns in order with their own formats.

#### Scenario: Equal names keep their own formats
- **WHEN** a strict query reads two metrics whose declared formats differ, both aliased `amount`, with `result_binding="sql"`, through the engine, the remote client, REST, MCP and the CLI
- **THEN** each reports both columns named `amount`, the first with the first metric's format and the second with the second's, and the MCP and CLI tables format each column by its own

### Requirement: Unsupported queries are declined
Under `ossie` a query type error raised by the native evaluation of an admitted query (its run, dry run or explain) SHALL raise `E_UNSUPPORTED_QUERY` (§8 row 18), naming the native error and carrying it as its cause; the query SHALL NOT be answered differently. Any other error raised after admission SHALL propagate unchanged.

#### Scenario: An admitted query SLayer cannot evaluate is declined
- **WHEN** a strict query reads a dataset-scoped windowed metric whose window function the datasource's database cannot evaluate, on every surface
- **THEN** each surface reports `E_UNSUPPORTED_QUERY` naming the native error, while under `slayer` the query raises that native error

#### Scenario: An operational failure is not a decline
- **WHEN** an admitted strict query runs on a datasource whose database cannot be reached
- **THEN** the connection error propagates unchanged, with no Ossie code
