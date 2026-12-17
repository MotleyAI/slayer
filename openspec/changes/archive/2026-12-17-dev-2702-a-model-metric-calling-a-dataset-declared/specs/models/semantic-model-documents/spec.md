## MODIFIED Requirements

### Requirement: Entities SLayer cannot evaluate yet still load
A field or metric of a valid document whose expression SLayer cannot evaluate yet SHALL load with a structured load warning naming the entity and the reason. The warning SHALL be visible on `inspect`, `datasets_summary` and search results, and reported by `slayer import-osi`. These entities are:
- a model-scoped metric reading a field unqualified or outside an aggregate, an aggregate being a built-in aggregate call, `AGG(d.m)`, or a call to an aggregation a dataset of the document declares, recognised by its written name (compared without case); a call named like a library function is that aggregation only where the dataset owning its value declares it, and the library function elsewhere;
- a dataset-scoped or model-scoped metric calling an aggregation that a dataset of the document declares, where the dataset owning the aggregated value does not declare it, or declares it only ambiguously by case. Its reason names the aggregation and that dataset;
- a model-scoped metric applying an aggregation a dataset of the document declares under `OVER`. Its reason is the one a query reading it gives;
- an expression whose runnable form SLayer's expression reader cannot parse (for example parentheses nested past the reader's depth limit);
- a dataset-scoped metric that evaluates a measure of its dataset's source with `AGG(source.measure)`, where the dataset's engine or source is not a supported measure relation (`compatibility/measure-relation-sources`). Its reason names the engine or the unsupported source form. Ossie requires a consumer to reject `AGG` on a column that is not a measure, and never to replace it with an ordinary aggregate;
- a dataset-scoped metric whose only runnable form is a non-portable entry qualifying a name by another dataset or by a name the document does not declare (Ossie makes such an entry a warning, not an error);
- an expression with no form it runs on the datasource and no candidate left after the load translation's skips (written only in dialects SLayer cannot read, such as `DAX` or `MDX`, or only in entries whose translation is skipped). Its warning SHALL name each dialect the expression carries, the datasource's dialect and why each candidate was skipped;
- any model-scoped metric that reaches such an entity, directly through `AGG(d.m)` or transitively through other model-scoped metrics. Its warning SHALL name the dependency chain.

Every query reading the entity SHALL fail with a typed error naming it and the reason; no other entity SHALL be affected. A save SLayer authors that adds or changes a definition to one SLayer cannot evaluate SHALL be refused with that typed error, through every door that saves a dataset. An unchanged entity that loaded with a warning SHALL survive saves of other parts of its document. No expression's text SHALL keep its document from loading, `FILTER` over a function SLayer's readers do not know included.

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

#### Scenario: A metric written only in unreadable dialects loads not evaluable
- **WHEN** a document's dataset metric `order_count` has only the entries `{dialect: DAX, expression: "COUNTROWS(orders)"}` and `{dialect: MDX, expression: "[Measures].[Order Count]"}`
- **THEN** on SQLite and DuckDB the document loads, `inspect` shows a warning on `orders.order_count` naming `DAX`, `MDX` and the datasource's dialect, `slayer import-osi` reports it as not evaluable, and a query reading `orders.order_count` fails with a typed error naming it and that reason

#### Scenario: A model-scoped metric calling a declared aggregation loads and evaluates
- **WHEN** a document on a SQLite or a DuckDB datasource, over the shop seed (`orders.amount` totals 650 over 4 orders, 150 of it `completed`), has dataset `orders` declare in its `SLAYER` entry the aggregations `doubled_total` (`SUM({value}) * 2`), `wsum` (`SUM({value} * {weight})`, parameter `weight` defaulting to `1`) and `round` (`SUM({value}) * 10`), the dataset metric `dt` (`doubled_total(amount)`), and the model-scoped metrics `mdt` (`doubled_total(orders.amount)`), `upper` (`DOUBLED_TOTAL(orders.amount)`), `per_order` (`doubled_total(orders.amount) / COUNT(orders.order_id)`), `with_agg` (`AGG(orders.dt) + doubled_total(orders.amount)`), `weighted` (`wsum(orders.amount, weight = orders.amount)`), `unweighted` (`wsum(orders.amount)`), `shadowing` (`round(orders.amount)`) and `nested` (`SUM(doubled_total(orders.amount))`)
- **THEN** the document loads with no warning on any of them, and queries return `mdt` 1300, `upper` 1300, `per_order` 325, `with_agg` 2600, `unweighted` 650, `shadowing` 6500 and `nested` 1300, and `weighted` the same value as the inline `wsum(orders.amount, weight=orders.amount)`

#### Scenario: A declared aggregation's model-scoped metric evaluates under Ossie Layer 3
- **WHEN** a query with `conformance="ossie-l3"` names `mdt` of that document
- **THEN** it returns 1300, as a query naming `orders.dt` under the same conformance returns 1300

#### Scenario: A FILTER on a declared aggregation evaluates
- **WHEN** that document also declares the model-scoped metric `completed_doubled` with expression `doubled_total(orders.amount) FILTER (WHERE orders.status = 'completed')`
- **THEN** the document loads with no warning on `completed_doubled`, and a query naming it returns 300

#### Scenario: A FILTER over a function SLayer does not know leaves the document loading
- **WHEN** a document on a SQLite or a DuckDB datasource declares the model-scoped metric `odd` with expression `foo(orders.amount) FILTER (WHERE orders.status = 'completed')` beside the model-scoped metric `total` (`SUM(orders.amount)`), where no dataset declares `foo`
- **THEN** the document loads, `odd` loads with a warning, and a query naming `total` returns 650

#### Scenario: A metric calling an aggregation its dataset does not declare loads not evaluable
- **WHEN** a document on a SQLite or a DuckDB datasource has dataset `customers` declare `doubled_total` in its `SLAYER` entry, and dataset `orders`, which declares no aggregation and relates to `customers`, holds the dataset metric `dt` (`doubled_total(amount)`), beside the model-scoped metric `mdt` (`doubled_total(orders.amount)`)
- **THEN** the document loads, `inspect` shows on `orders.dt` and on `mdt` a warning naming `doubled_total` and `orders`, queries reading `orders.dt` or `mdt` fail with a typed error naming the metric and that reason, and a query of `sum(orders.amount)` returns 650

#### Scenario: A library function named like another dataset's aggregation stays the library function
- **WHEN** a document on a SQLite or a DuckDB datasource has dataset `customers` declare `round` (`SUM({value}) * 10`) in its `SLAYER` entry, and `orders`, which declares no aggregation, holds the dataset metric `r` (`round(SUM(amount))`), beside the model-scoped metric `mr` (`round(SUM(orders.amount))`)
- **THEN** the document loads with no warning on `r` or `mr`, and queries reading `orders.r` and `mr` each return 650

#### Scenario: A declaration ambiguous by case loads not evaluable
- **WHEN** a document's dataset `orders` declares both `Doubled` and `doubled` in its `SLAYER` entry and the model-scoped metric `md` has expression `DOUBLED(orders.amount)`
- **THEN** the document loads, `inspect` shows on `md` a warning naming the ambiguous aggregation and `orders`, and a query naming `md` fails with a typed error naming `md` and that reason

#### Scenario: A declared aggregation under OVER loads not evaluable
- **WHEN** a document's dataset `orders` declares `doubled_total` in its `SLAYER` entry and the model-scoped metric `wd` has expression `doubled_total(orders.amount) OVER ()`
- **THEN** the document loads, `inspect` shows on `wd` the warning that `doubled_total` cannot run under `OVER`, and a query naming `wd` fails with a typed error naming `wd` and that reason

#### Scenario: Saving a dataset metric calling an aggregation its dataset does not declare is refused
- **WHEN** dataset `customers` declares `doubled_total` and `orders` declares none, and the dataset metric `dt` with expression `doubled_total(amount)` is added to `orders`, once through a dataset tool and once through the storage API's dataset save
- **THEN** each save fails with the typed error naming `dt`, `doubled_total` and `orders`, and the stored document is unchanged
