# compatibility/measure-relation-sources Specification

## Purpose
Defines which dataset sources SLayer treats as Ossie measure relations, how it discovers their measures, and how a dataset-scoped `AGG(source.measure)` metric over them is checked and evaluated. Every other engine and source form stays refused with a typed reason.

## Requirements

### Requirement: A BigQuery GRAPH_EXPAND source is the supported measure relation
A dataset's source SHALL be a supported measure relation if and only if both hold:
- its datasource is BigQuery;
- its source (an Ossie `source`, or a native dataset's `sql`) is exactly `SELECT * FROM GRAPH_EXPAND('<graph>')`, optionally with a named `start_node => '<label>'` string argument, a `flatten_results => TRUE` argument, or both.

A dataset-scoped metric calling `AGG(source.m)` SHALL be evaluated only over a supported measure relation (Ossie Metric Scoping rules 7–9).

Every other case SHALL keep the behaviour of `models/semantic-model-documents` › "Entities SLayer cannot evaluate yet still load". This covers any other engine, a table source, a query-backed dataset, and a query over `GRAPH_EXPAND` with any other projection, predicate, CTE, alias, set operator, argument, or `flatten_results => FALSE`. Its reason SHALL state why the source is unsupported:
- on another engine, it SHALL name the engine and refer to the engine-compliance documentation;
- on BigQuery, it SHALL name the deviation from the accepted form and state that form.

#### Scenario: A GRAPH_EXPAND source evaluates its source measure
- **WHEN** a BigQuery dataset `orders` has the source `SELECT * FROM GRAPH_EXPAND('ds.g')`, over a graph whose `Orders` node holds eight orders as (region, date, amount) — (EU, 2024-01-05, 10), (EU, 2024-02-05, 20), (EU, 2024-02-07, 50), (US, 2024-01-09, 30), (US, 2024-02-03, 40), (US, 2024-03-03, 70), (APAC, 2024-03-01, 60), (APAC, 2024-03-02, 80) — with the measure `total_revenue = SUM(amount)`, and declares the metric `revenue` (`AGG(source.Orders_total_revenue)`)
- **THEN** the document loads with no warning on `revenue`, and a query of `orders.revenue` by `orders.Orders_region` returns APAC 140, EU 80, US 140

#### Scenario: Another engine refuses with its name
- **WHEN** a Snowflake dataset whose source is a semantic view declares the metric `revenue` (`AGG(source.total_revenue)`)
- **THEN** the document loads with a warning on `revenue` naming Snowflake, and a query reading `orders.revenue` fails with the typed error naming `revenue` and that reason

#### Scenario: A BigQuery table source refuses
- **WHEN** a BigQuery dataset with the table source `ds.orders` declares the metric `revenue` (`AGG(source.amount)`)
- **THEN** the document loads with a warning on `revenue` stating that the source is not a `GRAPH_EXPAND` relation, and a dataset tool adding the same metric is refused with that typed error

#### Scenario: A filtered GRAPH_EXPAND source refuses with the accepted form
- **WHEN** a BigQuery dataset has the source `SELECT * FROM GRAPH_EXPAND('ds.g') WHERE Orders_amount > 15` and a metric `AGG(source.Orders_total_revenue)`
- **THEN** the metric loads with a warning naming the `WHERE` clause and stating the accepted form, and a query reading it fails with that typed error

#### Scenario: Unflattened results refuse
- **WHEN** a BigQuery dataset has the source `SELECT * FROM GRAPH_EXPAND('ds.g', flatten_results => FALSE)` and a metric `AGG(source.Orders_total_revenue)`
- **THEN** the metric loads with a warning naming `flatten_results => FALSE`, and a query reading it fails with that typed error

### Requirement: Source measures are discovered from the engine's catalog
For a supported measure relation, SLayer SHALL read which columns are measures, and every column's type, from BigQuery's own description of the `GRAPH_EXPAND` result for that graph, `start_node` and flatten mode.
- Each source measure's value type SHALL come from that description, which SHALL also be the type of a metric that is exactly `AGG(source.m)` wherever SLayer reports types, SLayer SQL measure columns included.
- The description SHALL be read at most once per query for each (datasource, graph, `start_node`, flatten mode), and SHALL be reused with the same lifetime as SLayer's live column types.
- A query that needs the description SHALL fail with a typed error naming the datasource and the graph when the read fails; it SHALL NOT evaluate without it.

#### Scenario: The metric's type comes from the catalog
- **WHEN** `inspect` or SLayer SQL discovery reports the metric `orders.revenue` (`AGG(source.Orders_total_revenue)`), whose source measure BigQuery describes as FLOAT64
- **THEN** the reported type is the logical type of FLOAT64

#### Scenario: A failed catalog read fails the query
- **WHEN** a query reads `orders.revenue` and BigQuery's description of the graph cannot be read
- **THEN** the query fails with a typed error naming the datasource and the graph, and no SQL reading the source is executed

### Requirement: Source measures are read only inside AGG
On a supported measure relation (Ossie Metric Scoping rule 9):
- `AGG(source.x)`, where `x` is not a measure column of the source, SHALL be refused with a typed error naming the metric and `x`.
- Any read of a measure column outside `AGG` SHALL be refused with a typed error naming the reading entity and the measure. This covers:
  - a field expression, whether direct or reached through a derived field;
  - a dataset filter;
  - a relationship join key;
  - a primary or unique key;
  - the default time dimension;
  - a metric's text outside `AGG`.
- An ordinary source column read as `source.x` outside `AGG` SHALL keep its current meaning.
- These checks SHALL run when a definition is saved while the engine's client is available. A save whose catalog read fails SHALL skip them without refusing.
- They SHALL run again before SQL generation for every query.

#### Scenario: AGG of a non-measure column is refused
- **WHEN** a dataset tool adds the metric `bad` (`AGG(source.Orders_amount)`) to the BigQuery dataset `orders`, where `Orders_amount` is not a measure, while the engine's client is available
- **THEN** the save fails with the typed error naming `bad` and `Orders_amount`, and nothing is stored

#### Scenario: A field reading a measure is refused
- **WHEN** a dataset tool adds the field `rev` with expression `Orders_total_revenue` to dataset `orders`
- **THEN** the save fails with the typed error naming `rev` and the measure `Orders_total_revenue`

#### Scenario: A dataset filter reading a measure is refused
- **WHEN** dataset `orders` is saved with the filter `Orders_total_revenue > 100`
- **THEN** the save fails with the typed error naming the filter and the measure

#### Scenario: A metric reading a measure outside AGG is refused
- **WHEN** a dataset tool adds the metric `s` (`SUM(source.Orders_total_revenue)`)
- **THEN** the save fails with the typed error naming `s` and the measure

#### Scenario: An unreachable catalog at save defers the check
- **WHEN** the metric `bad` (`AGG(source.Orders_amount)`) is saved while BigQuery cannot be reached, and a query later reads `orders.bad`
- **THEN** the save succeeds, and the query fails with the typed error naming `bad` and `Orders_amount`

#### Scenario: An ordinary source column keeps its meaning
- **WHEN** dataset `orders` declares the metric `paid` (`SUM(source.Orders_amount)`) beside `revenue` (`AGG(source.Orders_total_revenue)`)
- **THEN** a query of `orders.paid` by `orders.Orders_region` returns APAC 140, EU 80, US 140

### Requirement: AGG of a source measure evaluates the engine's measure in the query's context
On a supported measure relation:
- `AGG(source.m)` SHALL be evaluated by the engine's own `AGG`, in the context of the query that evaluates the metric (Ossie rule 8). SLayer SHALL NOT replace it with an ordinary aggregate, nor split it into a per-row pick and a re-aggregation (rule 9).
- The metric's other aggregates SHALL aggregate the dataset's rows.
- The source measure SHALL respond to the query's dimensions, time grains, filters and dataset filters.
- Its value SHALL reach transforms and aggregates over aggregates as an evaluated value.
- It SHALL stay exact through a model-scoped `AGG(dataset.metric)`.
- It SHALL aggregate each of its rows at most once in each group, also when the query reaches the dataset through a join that repeats its rows, or reads it from the many side of a relationship (Ossie measure-relation condition 4).
- A construct the engine cannot evaluate on a measure SHALL be refused with a typed error, never emitted: `AGG … OVER`, `ROLLUP`, `CUBE`, `GROUPING SETS`, `AGG(DISTINCT …)`, or a measure passing through an aggregation or a set operator.

#### Scenario: A mixed metric combines the measure with the dataset's rows
- **WHEN** a query asks for `orders.revenue_per_order` (`AGG(source.Orders_total_revenue) / COUNT(DISTINCT Orders_order_id)`) by `orders.Orders_region`
- **THEN** it returns APAC 70, EU 26.67, US 46.67

#### Scenario: Filters and time grains reach the measure
- **WHEN** a query asks for `orders.revenue` by `orders.Orders_region`, filtered to orders dated on or after 2024-02-01, and another by the month of the order date
- **THEN** the first returns APAC 140, EU 70, US 110, and the second returns 40, 110, 210 for January, February and March 2024

#### Scenario: A model-scoped metric over the source-measure metric
- **WHEN** a model-scoped metric `share` (`AGG(orders.revenue) / 360`) is queried by `orders.Orders_region`
- **THEN** it returns APAC 0.389, EU 0.222, US 0.389

#### Scenario: A join that repeats rows does not duplicate the measure
- **WHEN** `orders` has a one-to-many relationship on its region to a dataset holding (EU, Alice, North), (EU, Bob, North), (US, Carol, South), and a query asks for `orders.revenue` by that dataset's team
- **THEN** it returns North 80 and South 140, not 160 for North

#### Scenario: A to-one dataset's measure read from the many side counts each row once
- **WHEN** a BigQuery `customers` dataset with a `GRAPH_EXPAND` source declares `credit` (`AGG(source.Customers_total_credit)`), and a query rooted at an ordinary `orders` dataset with a to-one relationship to `customers` asks for `customers.credit` by `orders.region`
- **THEN** each region's value equals the sum of the credit limits of that region's customers, each customer counted once

#### Scenario: A transform over the source-measure metric
- **WHEN** a query asks for the running total of `orders.revenue` by month
- **THEN** it returns 40, 150, 360

### Requirement: GRAPH_EXPAND statements bypass the query cache
Every statement SLayer executes that reads a `GRAPH_EXPAND` source SHALL run with BigQuery's cached-result retrieval disabled, because changes to a graph do not invalidate cached results of queries that call `GRAPH_EXPAND`.

#### Scenario: A redefined graph is read fresh
- **WHEN** a query reads `orders.revenue`, the graph is redefined so that `total_revenue` is `SUM(amount) * 2`, and the same query runs again
- **THEN** the second query returns doubled values
