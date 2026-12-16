## MODIFIED Requirements

### Requirement: Datasets decompose into native datasets exposing exactly their declared fields
Each Ossie dataset SHALL be visible as a native dataset of the document's datasource, through every operation that reads datasets (get, load, list, inspect, query, search), exposing exactly its declared fields. Its `source` SHALL be read as a table reference or a query as Ossie defines: a string as `models/table-names` reads it, a `{kind: table, identifier: [...]}` object as `models/table-names` › A structured source names its table by its parts; each field's `expression` as the field's expression (`models/field-expressions`); `primary_key` as the primary-key flag on each named field (a composite key marks every member); a `unique_keys` entry naming one field as that field's `unique` flag; `dimension.is_time` and Ossie's default from `datatype` as the field's time role; dataset-scoped `metrics` as the dataset's metrics; a field's or metric's `display_name` as its display label, and its `extended_metadata` as `models/extended-metadata` specifies. A field's Ossie `label` (a categorization) SHALL NOT be read as its display label, except as `models/stored-upgrade` › Labels a datasource stored before this release keep displaying specifies. A `unique_keys` entry naming several fields SHALL be kept in the document and SHALL NOT be used as a uniqueness proof. A dataset declaring no fields SHALL load exposing nothing. An entity's `description`, `label`, `display_name`, `extended_metadata`, `ai_context` and non-portable extensions of any vendor SHALL be kept in the document unchanged. Each dataset's, field's, dataset metric's and relationship's `ai_context` and non-`SLAYER` non-portable extensions, and each field's Ossie `label`, SHALL also be read into its metadata (`meta.osi_ai_context`, `meta.osi_nonportable_extensions`, `meta.osi_label`), as the 1.x import recorded them, so `inspect` and search show them; a save SHALL NOT write these keys back.

#### Scenario: A field's ai_context reaches inspect and search
- **WHEN** document field `orders.amount` carries `ai_context` synonyms `revenue` and `gross` and a `SNOWFLAKE` non-portable extension
- **THEN** `inspect` of `orders.amount` shows the synonyms, a search for `gross` finds `orders.amount`, its metadata holds the `SNOWFLAKE` entry, and saving `orders` unchanged leaves the document text unchanged

#### Scenario: Undeclared source columns stay invisible
- **WHEN** dataset `orders` has source `sales.public.orders` with columns `o_orderkey` and `o_totalprice`, and declares only the field `order_id` with expression `o_orderkey`
- **THEN** `orders` exposes the field `order_id` only, and a query reading `orders.o_totalprice` fails as an unknown field

#### Scenario: A composite primary key marks every member
- **WHEN** a dataset declares `primary_key: [order_id, line_number]`
- **THEN** both fields carry the primary-key flag and neither is a sole identifier

#### Scenario: display_name is the display label; label is a categorization
- **WHEN** a document imported by this release declares field `amount` with `display_name: Sales Amount` and `label: Finance`, and field `qty` with only `label: Inventory`
- **THEN** `amount` displays as `Sales Amount` in inspect and in query result metadata, `qty` has no display label, `inspect` shows `Finance` and `Inventory` as the fields' Ossie labels, and saving the dataset unchanged leaves the document text unchanged

### Requirement: Every construct the 1.x importer converted keeps its meaning natively
Each Ossie construct `slayer import-osi` converted in 1.x SHALL evaluate natively, from the stored expression, with the meaning the 1.x conversion gave it. These constructs are:
- `agg(x) FILTER (WHERE p)` for every supported aggregation (including `COUNT(*)`, `COUNT(DISTINCT x)` and percentiles), as the aggregation over the rows where `p` holds, never removing result groups;
- `STDDEV_SAMP`, `STDDEV_POP`, `VAR_SAMP`, `VAR_POP`, `CORR`, `COVAR_SAMP`, `COVAR_POP` and `APPROX_COUNT_DISTINCT`;
- `ARRAY_AGG(DISTINCT x)` as `collect(x)`, `ARRAY_CONTAINS(a, v)` and `v = ANY(a)` as `contains(a, v)`, `ARRAY_LENGTH(a)` and `CARDINALITY(a)` as `length(a)`, all with SLayer's NULL conventions. So `ARRAY_AGG(DISTINCT x)` drops NULL inputs, returns an empty list for a cell with no input, and sorts its elements. On a database without lists it is refused with the typed list error;
- non-bare aggregate operands;
- `COUNT(list_field)` counting non-NULL lists;
- date literals compared with temporal fields as instants (a date-only literal at its midnight);
- `source.column` in dataset-scoped metrics.

A field or metric expression with no form SLayer can run on the datasource SHALL be translated in memory at load from the first readable candidate, and SHALL NOT be written back. The candidates are tried in this order: top-level `sql`, an `ANSI_SQL` entry, then any readable SQL dialect entry, in document order within each step. An `OSSIE_SQL_2026` entry is a dialect entry like any other: it is a candidate of the last step only, read with SLayer's reading of Ossie SQL, and it is never the expression's portable form.

A construct the 1.x importer reported as unconverted SHALL load per "Entities SLayer cannot evaluate yet still load".

#### Scenario: A FILTER aggregate keeps every group
- **WHEN** a dataset metric `paid` has expression `SUM(amount) FILTER (WHERE status = 'paid')` and a query groups it by `orders.region` where one region has no paid orders
- **THEN** that region's row is present with NULL for `orders.paid`

#### Scenario: An array function maps to the list library
- **WHEN** a field `tag_count` has expression `CARDINALITY(tags)`
- **THEN** it returns the count of non-NULL elements of `tags`, and NULL for a NULL list

#### Scenario: A metric written only as a dialect entry runs
- **WHEN** a document's model-scoped metric `gross_revenue` has only the entry `{dialect: ANSI_SQL, expression: SUM(orders.total_amount)}`
- **THEN** a query naming `gross_revenue` returns the sum of `orders.total_amount`, and the document's text is unchanged

#### Scenario: An OSSIE_SQL_2026 entry runs as a readable dialect entry
- **WHEN** a stored document's field `n` has only the entry `{dialect: OSSIE_SQL_2026, expression: "amount / 4"}` over the amounts 10, 20 and 5
- **THEN** on SQLite and DuckDB querying `n` returns 2.5, 5 and 1.25, and saving the dataset unchanged leaves the entry as written

#### Scenario: An ANSI_SQL entry is tried before an OSSIE_SQL_2026 entry
- **WHEN** a document's field `n` has no `sql` and the entries `{dialect: OSSIE_SQL_2026, expression: "amount * 2"}` and `{dialect: ANSI_SQL, expression: "amount * 3"}`, in that order
- **THEN** on DuckDB querying `n` returns 30, 60 and 15

#### Scenario: ARRAY_AGG DISTINCT follows collect's NULL conventions
- **WHEN** an imported dataset metric `statuses` has expression `ARRAY_AGG(DISTINCT status)` over the statuses `paid`, `paid`, NULL and `open`, and a query reads it once with no dimension and once grouped by a field that gives one group no rows with a non-NULL status
- **THEN** on DuckDB it returns `['open', 'paid']` with no NULL element, and the empty group gets `[]`; on SQLite the query fails with the typed list error

### Requirement: Entities SLayer cannot evaluate yet still load
A field or metric of a valid document whose expression SLayer cannot evaluate yet SHALL load with a structured load warning naming the entity and the reason, visible on `inspect`, `datasets_summary` and search results, and reported by `slayer import-osi`. These are: a model-scoped metric reading a field unqualified or outside an aggregate; an expression whose runnable form SLayer's expression reader cannot parse (for example parentheses nested past the reader's depth limit); a dataset-scoped metric that evaluates a measure of its dataset's source with `AGG(source.measure)` (SLayer's sources expose no measure columns, and Ossie requires a consumer to reject `AGG` on a column that is not a measure and never to replace it with an ordinary aggregate); a dataset-scoped metric whose only runnable form is a non-portable entry qualifying a name by another dataset or by a name the document does not declare (Ossie makes such an entry a warning, not an error); and any model-scoped metric that reaches such an entity, directly through `AGG(d.m)` or transitively through other model-scoped metrics, whose warning SHALL name the dependency chain. Every query reading the entity SHALL fail with a typed error naming it and the reason; no other entity SHALL be affected. A save SLayer authors that adds or changes a definition to one SLayer cannot evaluate SHALL be refused with that typed error; an unchanged entity that loaded with a warning SHALL survive saves of other parts of its document. A window function SHALL NOT make an entity one SLayer cannot evaluate: a windowed field, a windowed metric and a metric reading either SHALL load without a warning and SHALL be evaluated (`queries/window-functions`).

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
- **WHEN** a document's dataset `orders` declares the metrics `revenue_total` (`AGG(source.revenue)`) and `order_count` (`COUNT(*)`)
- **THEN** the document loads, `inspect` shows on `orders.revenue_total` a warning that it evaluates a measure of its source, which SLayer cannot evaluate yet, a query of `orders.order_count` succeeds, and a query reading `orders.revenue_total` fails with a typed error naming `revenue_total` and that reason

#### Scenario: A model-scoped metric over a source-measure metric fails with its chain
- **WHEN** the same document declares the model-scoped metrics `revenue_per_customer` (`AGG(orders.revenue_total) / COUNT(DISTINCT customers.id)`) and `doubled` (`revenue_per_customer * 2`, stored in the `SLAYER` extension)
- **THEN** both load with warnings, and a query naming `doubled` fails with a typed error naming `doubled`, the chain through `revenue_per_customer` to `orders.revenue_total`, and the reason

#### Scenario: Authoring a source-measure metric is refused
- **WHEN** a dataset tool adds the dataset metric `revenue` with expression `AGG(source.revenue)` to dataset `orders`
- **THEN** the save fails with the typed error naming `revenue` and the reason, and nothing is stored

#### Scenario: An unrelated edit keeps a warned metric
- **WHEN** a dataset tool edits the description of field `orders.order_id` in a document whose `orders.revenue_total` is `AGG(source.revenue)`
- **THEN** the save succeeds, and the document text keeps `revenue_total` unchanged

### Requirement: The native validity check agrees with upstream's validator
SLayer's validity check SHALL report a document invalid exactly when the vendored upstream `validation/validate.py` reports an error for it, on every sqlglot version SLayer supports, at load and at save alike, including:
- In a dataset-scoped `OSSIE_SQL_2026` metric, `AGG` SHALL be valid only as `AGG(source.measure)`: a single column argument qualified by `source` in any case, with no further qualifier, no `*`, a non-empty name and no `FILTER` clause, in a dataset that declares no field named `source`. Any other `AGG` call there SHALL be an error stating that `AGG` in a dataset-scoped metric takes a single `source.measure` reference; a `FILTER` clause and a field named `source` SHALL each be an error stating that cause.
- `AGG` in a field expression SHALL be an error stating that `AGG` is allowed only in metrics, as `AGG(dataset.metric)` in a model-scoped metric and `AGG(source.measure)` in a dataset-scoped metric.
- An alias at the root of an expression (`a AS b`, `a b`) SHALL be an error in every dialect the check parses.
- Only the top-level `sql` is `OSSIE_SQL_2026`. A `nonportable_dialects` entry is opaque whatever its dialect, `OSSIE_SQL_2026` included: no rule for `OSSIE_SQL_2026` below SHALL check it, and an entry of a dialect the check does not parse SHALL be reported as a warning that its expressions went unchecked, never as an error.
- In a dataset-scoped metric, a qualifier other than `source` in the top-level `sql` SHALL be an error naming the metric and the qualifier; in a non-portable entry, a qualifier that is a declared field of the dataset, or a path starting with `source`, SHALL be accepted, and any other qualifier (one naming a dataset the document declares, or a name it does not declare) SHALL be a warning naming the metric and the qualifier, never an error.
- In `OSSIE_SQL_2026` (the top-level `sql`), each of these SHALL be an error naming the construct: `INTERVAL`, an `IN` list with no value, an alias nested in the expression, `DISTINCT` without an argument, a `::` cast, a `[...]` array or subscript, a `{...}` literal, a `?`, `:name` or `@name` parameter, `LIKE ... ESCAPE`, and a `*` or `t.*` outside a function call. Other dialects SHALL be unaffected by these.
- An `OSSIE_SQL_2026` field or metric expression that is a query SHALL be an error with upstream's message stating what made it one: a `SELECT` the text writes, a set operation, a `VALUES` list, a projection list, a clause (`FROM`, `WHERE`, `GROUP BY`, …), or a subquery anywhere in the expression (`EXISTS (SELECT …)` and `x IN (SELECT …)` included). An aggregate's `FILTER (WHERE …)` and a window's `PARTITION BY`, `ORDER BY` and frame SHALL NOT count as clauses. Other dialects SHALL be unaffected.
- In an `OSSIE_SQL_2026` field expression, an aggregate call without an `OVER` clause SHALL be an error naming each such function once, in order, and stating that a field expression is scalar. An aggregate in a window's `PARTITION BY` or `ORDER BY`, or in the windowed call's argument, counts as having no `OVER` clause. `AGG` stays with the `AGG` rule, and a call inside a subquery is not checked. Other dialects SHALL be unaffected.
- Every line of the vendored `compliance/expressions/valid.txt` SHALL pass the syntax check of an `OSSIE_SQL_2026` expression, and every line of `invalid.txt` SHALL fail it.

A stored document that a tightened rule makes invalid SHALL be unloadable with that error, per `models/document-isolation`; SLayer SHALL NOT rewrite the expression.

#### Scenario: A source-measure call is accepted
- **WHEN** a dataset-scoped metric's `sql` is `COALESCE(AGG(source.revenue), 0) - AGG(source.refunds)`
- **THEN** the document is valid

#### Scenario: AGG of a field in a dataset metric is refused
- **WHEN** a dataset-scoped metric `orders.revenue_total` has `sql: AGG(total_usd)` where `total_usd` is a field
- **THEN** the document is invalid with an error naming `orders.revenue_total` and stating that `AGG` in a dataset-scoped metric takes a single `source.measure` reference

#### Scenario: A field named source blocks source measures
- **WHEN** dataset `orders` declares a field named `source` and a metric with `sql: AGG(source.revenue)`
- **THEN** the document is invalid with an error stating that the dataset declares a field named `source`

#### Scenario: Vendor dialects are unaffected
- **WHEN** a dataset-scoped metric has only the entry `{dialect: SNOWFLAKE, expression: "AGG(total_usd)"}` and a field has only `{dialect: POSTGRES, expression: "order_date + INTERVAL '7 days'"}`
- **THEN** the document is valid

#### Scenario: Portable INTERVAL is refused
- **WHEN** a field has `sql: order_date + INTERVAL '7 days'`
- **THEN** the document is invalid with an error stating that `INTERVAL` is not part of `OSSIE_SQL_2026`

#### Scenario: An aggregate in a field is refused
- **WHEN** a field `revenue` has `sql: SUM(amount)`, and separately `sql: amount / SUM(amount) OVER ()`
- **THEN** the first document is invalid with an error stating that `revenue` calls SUM without an OVER clause in a field expression, and the second is valid

#### Scenario: Both sqlglot shapes of AGG are checked
- **WHEN** the same document with a model-scoped metric `AGG(nope)` is checked with `AGG` parsed as a generic function call and as sqlglot's dedicated `AGG` node
- **THEN** both checks report the same error for `AGG(nope)`

#### Scenario: An alias root is refused in a vendor dialect
- **WHEN** a field has only the entry `{dialect: SNOWFLAKE, expression: "amount AS total"}`, and another only `{dialect: POSTGRES, expression: "price quantity"}`
- **THEN** each document is invalid with an error stating that an expression was expected and an alias found, while `{dialect: SNOWFLAKE, expression: "CAST(amount AS NUMBER)"}` is valid

#### Scenario: Vendor syntax in portable sql is refused
- **WHEN** a field has `sql` `amount::int`, `tags[1]`, `ARRAY[1, 2]`, `{'a': 1}`, `:start_date`, `@start_date`, `?`, `name LIKE 'a!%' ESCAPE '!'`, `*` or `orders.*`
- **THEN** each document is invalid with an error naming the construct, the `::` one saying to write `CAST(x AS type)`, while `COUNT(*)`, `CAST(amount AS INT)` and `ARRAY(1, 2)` are valid

#### Scenario: The same vendor syntax in a dialect entry is accepted
- **WHEN** a field has only the entry `{dialect: POSTGRES, expression: "amount::int"}`
- **THEN** the document is valid

#### Scenario: A query in portable sql is refused
- **WHEN** a metric's `sql` is `SELECT a FROM t`, `SELECT SUM(amount)`, `SUM(amount) FROM orders`, `SUM(amount), SUM(qty)`, `SUM(amount) UNION SELECT 1`, `amount > (SELECT AVG(amount) FROM orders)`, `EXISTS (SELECT 1 FROM orders)` or `status IN (SELECT status FROM orders)`
- **THEN** each document is invalid with the error upstream's validator reports for it, and SLayer's verdict on each agrees with upstream's

#### Scenario: Expression modifiers are not clauses
- **WHEN** a metric's `sql` is `SUM(amount) FILTER (WHERE status = 'paid')`, and a field's `sql` is `SUM(amount) OVER (PARTITION BY status ORDER BY order_id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)`
- **THEN** both documents are valid

#### Scenario: A released document with a tightened construct is unloadable
- **WHEN** a document stored by 2.1 holds a field with `sql: amount::int`
- **THEN** the document is unloadable with the `::` error naming the field, its text is unchanged, and the datasource's other documents and datasets load

#### Scenario: An OSSIE_SQL_2026 entry is opaque to the portable rules
- **WHEN** a field has only the entry `{dialect: OSSIE_SQL_2026, expression: "a::int"}`, and a dataset-scoped metric has only the entry `{dialect: OSSIE_SQL_2026, expression: "AGG(total_usd)"}`
- **THEN** each document is valid, with a warning that the `OSSIE_SQL_2026` entries went unchecked

#### Scenario: A vendor metric qualifier is a warning
- **WHEN** dataset `orders` declares a metric `total` with only the entry `{dialect: DATABRICKS, expression: "SUM(custmers.id)"}`, and separately one with only `{dialect: DATABRICKS, expression: "SUM(customers.id)"}` where `customers` is a declared dataset
- **THEN** both documents are valid, each with a warning naming `orders.total` and the qualifier, and the same expressions as the top-level `sql` are errors

