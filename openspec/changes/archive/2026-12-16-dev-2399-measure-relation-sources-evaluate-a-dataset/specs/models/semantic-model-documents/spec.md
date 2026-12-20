## MODIFIED Requirements

### Requirement: Entities SLayer cannot evaluate yet still load
A field or metric of a valid document whose expression SLayer cannot evaluate yet SHALL load with a structured load warning naming the entity and the reason. The warning SHALL be visible on `inspect`, `datasets_summary` and search results, and reported by `slayer import-osi`. These entities are:
- a model-scoped metric reading a field unqualified or outside an aggregate;
- an expression whose runnable form SLayer's expression reader cannot parse (for example parentheses nested past the reader's depth limit);
- a dataset-scoped metric that evaluates a measure of its dataset's source with `AGG(source.measure)`, where the dataset's engine or source is not a supported measure relation (`compatibility/measure-relation-sources`). Its reason names the engine or the unsupported source form. Ossie requires a consumer to reject `AGG` on a column that is not a measure, and never to replace it with an ordinary aggregate;
- a dataset-scoped metric whose only runnable form is a non-portable entry qualifying a name by another dataset or by a name the document does not declare (Ossie makes such an entry a warning, not an error);
- any model-scoped metric that reaches such an entity, directly through `AGG(d.m)` or transitively through other model-scoped metrics. Its warning SHALL name the dependency chain.

Every query reading the entity SHALL fail with a typed error naming it and the reason; no other entity SHALL be affected. A save SLayer authors that adds or changes a definition to one SLayer cannot evaluate SHALL be refused with that typed error. An unchanged entity that loaded with a warning SHALL survive saves of other parts of its document.

A window function SHALL NOT make an entity one SLayer cannot evaluate: a windowed field, a windowed metric and a metric reading either SHALL load without a warning and SHALL be evaluated (`queries/window-functions`).

#### Scenario: A windowed field and metric load and evaluate
- **WHEN** a document declares a field `running_total` with expression `SUM(amount) OVER (ORDER BY order_date)` beside a field `amount`, and a model-scoped metric `running` with expression `SUM(SUM(sales.amount)) OVER ()`
- **THEN** the document loads with no warning on either, `slayer import-osi` reports neither as not evaluable, and queries reading `sales.running_total` and `running` return their values; neither fails

#### Scenario: An expression SLayer cannot parse loads not evaluable
- **WHEN** a document declares a field `flag` whose expression is `amount` inside 100 nested parentheses, beside a field `amount`
- **THEN** the document loads, `inspect` shows a warning on `flag` naming the parse failure, `slayer import-osi` reports `flag` as not evaluable, a query of `sum(sales.amount)` succeeds, and a query reading `sales.flag` fails with a typed error naming `flag`

#### Scenario: SQL keywords inside literals stay evaluable
- **WHEN** a document declares a field `kind` with expression `CASE WHEN status IN ('select', 'from') THEN 'where' END`
- **THEN** `kind` loads with no load warning and a query reading it succeeds

#### Scenario: A vendor metric naming another dataset loads not evaluable
- **WHEN** upstream's harvested document whose dataset `orders` declares the metric `total` with only the entry `{dialect: DATABRICKS, expression: "SUM(customers.id)"}`, and no relationship, is imported, stored, loaded, saved unchanged and exported
- **THEN** each step succeeds and reproduces the text, `slayer import-osi` reports `orders.total` as not evaluable, and a query reading `orders.total` fails with a typed error naming it

#### Scenario: A source-measure metric loads and fails only when read
- **WHEN** a document on a DuckDB datasource declares, in dataset `orders`, the metrics `revenue_total` (`AGG(source.revenue)`) and `order_count` (`COUNT(*)`)
- **THEN** the document loads, `inspect` shows on `orders.revenue_total` a warning that it evaluates a measure of its source, which DuckDB does not expose as a measure relation, a query of `orders.order_count` succeeds, and a query reading `orders.revenue_total` fails with a typed error naming `revenue_total` and that reason

#### Scenario: A model-scoped metric over a source-measure metric fails with its chain
- **WHEN** the same document declares the model-scoped metrics `revenue_per_customer` (`AGG(orders.revenue_total) / COUNT(DISTINCT customers.id)`) and `doubled` (`revenue_per_customer * 2`, stored in the `SLAYER` extension)
- **THEN** both load with warnings, and a query naming `doubled` fails with a typed error naming `doubled`, the chain through `revenue_per_customer` to `orders.revenue_total`, and the reason

#### Scenario: Authoring a source-measure metric is refused
- **WHEN** a dataset tool adds the dataset metric `revenue` with expression `AGG(source.revenue)` to dataset `orders` of a DuckDB datasource
- **THEN** the save fails with the typed error naming `revenue` and the reason, and nothing is stored

#### Scenario: An unrelated edit keeps a warned metric
- **WHEN** a dataset tool edits the description of field `orders.order_id` in a document whose `orders.revenue_total` is `AGG(source.revenue)` on a DuckDB datasource
- **THEN** the save succeeds, and the document text keeps `revenue_total` unchanged

## ADDED Requirements

### Requirement: A source that is neither a name nor a query is refused
A dataset `source` string SHALL name a table or view, or be a query. A string that is neither, such as a function call written without `SELECT … FROM`, SHALL be refused on every engine with a typed error that names the dataset, quotes the source, and suggests writing it as `SELECT * FROM <source>`. It SHALL NOT be read as a table name.

#### Scenario: A bare table-function source is refused
- **WHEN** a document declares a BigQuery dataset `orders` with the source `GRAPH_EXPAND('ds.g')`
- **THEN** loading the dataset fails with the typed error naming `orders`, quoting `GRAPH_EXPAND('ds.g')` and suggesting `SELECT * FROM GRAPH_EXPAND('ds.g')`

#### Scenario: Names and queries still load
- **WHEN** documents declare the sources `db.sales.orders` and `SELECT * FROM GRAPH_EXPAND('ds.g')`
- **THEN** both load, the first as a table and the second as a query
