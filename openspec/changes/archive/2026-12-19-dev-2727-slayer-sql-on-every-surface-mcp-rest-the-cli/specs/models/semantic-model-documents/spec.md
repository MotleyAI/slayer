## MODIFIED Requirements

### Requirement: Entities SLayer cannot evaluate yet still load
A field or metric of a valid document whose expression SLayer cannot evaluate yet SHALL load with a structured load warning naming the entity and the reason. The warning SHALL be visible on `inspect`, `datasets_summary` and search results, and reported by `slayer import-osi`. These entities are:
- a model-scoped metric reading a field unqualified or outside an aggregate, an aggregate being a built-in aggregate call, `AGG(d.m)`, or a call to an aggregation a dataset of the document declares, recognised by its written name (compared without case); a call named like a library function is that aggregation only where the dataset owning its value declares it, and the library function elsewhere;
- a dataset-scoped or model-scoped metric calling an aggregation that a dataset of the document declares, where the dataset owning the aggregated value does not declare it, or declares it only ambiguously by case. Its reason names the aggregation and that dataset;
- a model-scoped metric applying an aggregation a dataset of the document declares under `OVER`. Its reason is the one a query reading it gives;
- a dataset-scoped or model-scoped metric whose runnable form calls a function SLayer does not know: neither built in, nor a library function, nor an aggregation a dataset of the document declares, at any depth of the expression. The runnable form is the text the load runs: its portable `sql`, a target-native entry, its load translation, or the text a `SLAYER` entry restores or holds. Its reason SHALL be `calls <name>, which SLayer does not know`, naming each such function as written, the reason the load translation gives a candidate it skips for the same call. For a model-scoped metric this reason SHALL take precedence over reading a field outside an aggregate. No such warning SHALL be given for a call whose aggregated value reads a dataset outside the document, whose declarations the load cannot see;
- an expression whose runnable form SLayer's expression reader cannot parse (for example parentheses nested past the reader's depth limit). A call the reader refuses as an unknown function takes the reason above instead;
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
- **WHEN** a query with `conformance="ossie"` names `mdt` of that document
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

#### Scenario: A metric calling a function SLayer does not know loads not evaluable
- **WHEN** a document on a SQLite or a DuckDB datasource, over the shop seed, where no dataset declares `foo` or `bar`, has dataset `orders` hold the dataset metrics `unk` (`foo(amount)`), `upper_unk` (`FOO(amount)`), `nested_unk` (`SUM(foo(amount))`), `empty_unk` (`foo()`) and `two_unk` (`foo(amount) + bar(amount)`), beside the model-scoped metric `munk` (`foo(orders.amount)`)
- **THEN** the document loads; `inspect` shows the warning `calls foo, which SLayer does not know` on `orders.unk`, `orders.nested_unk`, `orders.empty_unk` and `munk`, `calls FOO, which SLayer does not know` on `orders.upper_unk`, and `calls foo, bar, which SLayer does not know` on `orders.two_unk`; `slayer import-osi` reports each as not evaluable; a query reading any of them fails with a typed error naming that metric and its reason; and a query of `sum(orders.amount)` returns 650

#### Scenario: The reason is the load translation's
- **WHEN** a document's dataset metric `tr` has no `sql` and only the entry `{dialect: ANSI_SQL, expression: "foo(amount)"}`, beside the dataset metric `unk` with `sql` `foo(amount)`
- **THEN** `inspect` shows on `orders.tr` a warning naming the skipped candidate with the reason `calls foo, which SLayer does not know`, and on `orders.unk` exactly that reason

#### Scenario: The text the load runs is the one judged
- **WHEN** a document on a SQLite or a DuckDB datasource, over the shop seed, has the dataset metric `p` with `sql` `SUM(amount)` and the entry `{dialect: SNOWFLAKE, expression: "foo(amount)"}`, the dataset metric `n` with no `sql` and only the entry `{dialect: <the datasource's dialect>, expression: "foo(amount)"}`, and the model-scoped metrics `held` (`foo(orders.amount)`, held only in the document's `SLAYER` entry) and `restored` (core text `SUM(orders.amount)`, whose matching `SLAYER` entry restores `foo(orders.amount)`)
- **THEN** `p` loads with no warning and a query reading it returns 650; `n` loads with a warning naming its entry and the reason `calls foo, which SLayer does not know`; and `held` and `restored` load with the warning `calls foo, which SLayer does not know`

#### Scenario: A metric over another model's dataset gets no unknown-function warning
- **WHEN** dataset `orders` of a document relates, through a `SLAYER` relationship, to dataset `ext` of another document that declares the aggregation `foo`, and holds the dataset metric `x` (`foo(ext.amount)`)
- **THEN** `orders.x` loads with no warning naming `foo`

#### Scenario: Saving a metric calling a function SLayer does not know is refused
- **WHEN** the dataset metric `unk` with expression `foo(amount)` is added to dataset `orders`, where no dataset declares `foo`, once through a dataset tool and once through the storage API's dataset save
- **THEN** each save fails with the typed error naming `unk` and the reason `calls foo, which SLayer does not know`, and the stored document is unchanged

#### Scenario: An unrelated edit keeps a metric calling a function SLayer does not know
- **WHEN** a dataset tool edits the description of field `orders.order_id` in a document whose dataset metric `orders.unk` is `foo(amount)` and no dataset declares `foo`
- **THEN** the save succeeds, and the document text keeps `unk` unchanged

#### Scenario: A whole-document save keeps a metric calling a function SLayer does not know
- **WHEN** a document whose dataset metric `orders.unk` is `foo(amount)` and whose model-scoped metric `munk` is `foo(orders.amount)` is saved as whole-document text
- **THEN** the save succeeds, and the document loads with the warning `calls foo, which SLayer does not know` on `orders.unk` and `munk`

### Requirement: Upstream's wide-table cases are the query oracle
Every upstream case script `compliance/wide_table/<case>.ost` SHALL run against the model its script loads, stored as a native document over the SQL data its script connects to, seeded into each Tier-1 database (`compatibility/ossie-compliance`), with the query of its `executeLower` or `executeJson` submitted verbatim under `conformance="ossie"` (`queries/ossie-l3-binding`), an `executeLower` query with `result_binding="sql"` and an `executeJson` query with `result_binding="json"`. A row case (`a*`) of an `executeLower` script SHALL return exactly the script's expected rows, compared by position as a multiset by logical type, with the result columns named and ordered as the expected header, equal names included. A row case of an `executeJson` script SHALL return exactly the columns of the expected JSON result, in order, each with its `name` and `expression`, and with its `sql_name` where the expected column has one, and exactly the expected `rows`, compared as a multiset by logical type with every row keyed by every column's name. An error case (`e*`) SHALL raise the Ossie code its expected error starts with. The script's lowering SQL is not part of the oracle. Every row case SHALL also return exactly the expected rows under the default conformance, compared by position, unless its query gives two entries one alias.

#### Scenario: The model-scoped metric components case
- **WHEN** case `a08_model_metric_components` runs on the `retail` data and `retail_model`
- **THEN** the result equals its expected rows on every Tier-1 database

#### Scenario: Error cases raise their codes under strict
- **WHEN** case `e16_partial_dimension_reachability` runs on the `retail` data and `retail_model` under `conformance="ossie"`
- **THEN** it raises `E_PARTIAL_DIMENSION_REACHABILITY`, while the same query under the default conformance answers

#### Scenario: Output names label the strict result
- **WHEN** case `a09_aliases` runs under `conformance="ossie"` with `result_binding="sql"`
- **THEN** the result columns are named and ordered as its expected header

#### Scenario: Equal names compare by position
- **WHEN** case `a25_duplicate_output_names` runs under `conformance="ossie"` with `result_binding="sql"`
- **THEN** the header `customer_id`, `customer_id`, `customer_id` and each positional row equal the script's

#### Scenario: A NULL group matches on every database
- **WHEN** case `a17_unmatched_home_null_group` runs on SQL Server, ClickHouse and BigQuery
- **THEN** its NULL-keyed row equals the expected row on each

#### Scenario: A quoted cell keeps its text
- **WHEN** an expected table cell is written quoted, such as `"a|b"` or `""`
- **THEN** it is compared as the string it encodes, `a|b` or the empty string, not split or read as NULL

#### Scenario: A JSON result binding case
- **WHEN** case `a27_json_same_metric_name` runs under `conformance="ossie"`
- **THEN** its columns are `customers.region`, `orders.total_amount`, `returns.total_amount` in order, with the script's expressions and SQL names, and its rows keyed by those names hold NULL where the expected JSON holds `null`

#### Scenario: A wrong expression fails a JSON case
- **WHEN** a JSON case's result names its columns as expected but gives a column another `expression` or `sql_name` than the script's
- **THEN** the case fails
