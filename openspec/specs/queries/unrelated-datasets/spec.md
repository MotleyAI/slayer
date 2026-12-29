# queries/unrelated-datasets Specification

## Purpose
How one query combines datasets that no join path connects: an unrelated dataset meets the population as the product `P × D`, read only through aggregates and one-sided filters, so result rows are always the population's and no evaluation is quadratic.

Scenario seed data, unless a scenario says otherwise: `customers` (id 1–3, city A, A, B; no time column) and `events` (id 1–5, amount 10, 20, 30, 40, 50, created_at 2024-01-01, 2024-01-02, 2024-02-01, 2024-02-02, 2024-03-01, kind x, y, x, x, y) in one datasource, with no join between them.

## Requirements

### Requirement: An unrelated dataset is reached by naming it

In a query frame — the main query and every stage of a query list, including the stored stages of a query-backed model — a reference whose anchor (`queries/references`) has no route from the population SHALL resolve through a product hop to that anchor, when the anchor is a model visible to the caller or a query-local stage (the stage spelling taking precedence) in the population's datasource. The product hop SHALL pair every population row with every row of that dataset (`P × D`) and determine nothing across it. Every route resolution SHALL take precedence, and no route search — anchor routing, route counting, population inference, root recommendation's determination probe — SHALL take a product hop. A reference SHALL continue past the product hop over ordinary edges of its explicit route. A first segment naming no visible dataset of the population's datasource SHALL keep its existing error; the time spine and the population itself are anchors with their own rules, never product hops. Stored definitions (`DatasetField.sql`, model filters, saved measures, joins) SHALL refuse a reference with no join path: a saved measure fails when used with the existing no-route error, and a `DatasetField.sql` or model filter is rejected at save time with a typed error naming the definition and the unreachable model, and fails closed with that error at query time when stored without validation.

#### Scenario: A grand-total ratio across unrelated models

- **WHEN** a query with `population: customers` measures `{"metric": "count(events.id) / count(customers.*)", "alias": "events_per_customer"}`
- **THEN** one row is returned with `events_per_customer` = 5 / 3, equal to dividing the two separate single-model answers

#### Scenario: A path continues past the product hop

- **WHEN** `events` joins `users` many-to-one and a query rooted at `customers` measures `count(events.users.id)`
- **THEN** the value equals that of an `events`-rooted query measuring `count(users.id)`

#### Scenario: A query-local stage is an unrelated dataset

- **WHEN** a query list has stages `c` (`population: customers`, measure `count(customers.*)` named `nc`) and `e` (`population: events`, measure `count(events.*)` named `ne`) and a final stage `{"population": "c", "dimensions": ["c.nc"], "metrics": [{"metric": "max(e.ne)", "alias": "ne"}]}`
- **THEN** exactly one row (nc 3, ne 5) is returned

#### Scenario: References in every position are found

- **WHEN** the only reference to `events` in a `customers`-rooted query sits in a filter, an order entry, or an aggregation's `partition_by=[]` measure
- **THEN** it resolves through the product hop exactly as it would in a measure

#### Scenario: Existing paths and routing are unchanged

- **WHEN** a query references a model whose anchor a route reaches from the population
- **THEN** it resolves along that route, and no product hop is taken

#### Scenario: Names that are not reachable datasets keep their errors

- **WHEN** a `customers`-rooted query references `evnts.id` (no such model), a model of another datasource, a model hidden from the caller by its access context, or `customers.id`
- **THEN** the first three fail as unknown datasets, a hidden model being reported as unknown, and `customers.id` reads the population's own field

#### Scenario: Row-level security scopes the unrelated dataset

- **WHEN** an engine-level tenant policy restricts both models to one tenant, owning customers 1–2 and events 1–3, and the grand-total ratio query runs
- **THEN** the ratio is 3 / 2

#### Scenario: Stored definitions keep refusing

- **WHEN** a saved measure on `customers` reads `count(events.id)`, a `customers` column's `sql` reads `events.amount`, or a `customers` model filter reads `events.amount > 1`
- **THEN** using the saved measure fails with the existing no-route error; saving the column or the filter fails with the typed error, and using either one stored without validation fails with the same error

### Requirement: Aggregates across a product hop resolve like unattributable aggregates

An aggregation homed on an unrelated dataset `D` SHALL be counted over `D`'s own rows (restricted by the query's one-sided `D` filters) and SHALL be attributable to no population dimension except a time-spine dimension, which it SHALL attribute through `D`'s own axis. The remaining dimensions SHALL resolve per `to_many_handling`: under `broadcast` the value at the attributable grain repeats across them with the existing `broadcast` warning; when the mode is omitted or `associate`, every cell associates all of `D`'s rows, so it carries the same value with the existing `associated` warning; under `error` the query fails with the existing unattributable-dimension error. An explicit `partition_by` naming a population dimension SHALL follow the existing rule for a dimension unattributable from the aggregate's home. Transforms, nested aggregation, measure-typed filters, order entries and explicitly grained computed dimensions over such aggregates SHALL behave as over any aggregate. In a query omitting `population`, a dataset SHALL be unrelated when no join path connects it to the dataset of any dimension; such an aggregation SHALL never be full-grain (association needs a join path), so its one cell extends to every cell of the dimension anchor (`queries/population` › Rows of an inferred query are the row supply).

#### Scenario: Grouped query broadcasts the unrelated total

- **WHEN** a `customers`-rooted query with `to_many_handling: broadcast` groups by `city` and measures `count(*)` and `count(events.id)`
- **THEN** the rows are A (2, 5) and B (1, 5), with a `broadcast` warning naming `count(events.id)` and `city`

#### Scenario: Associate mode gives the same total

- **WHEN** the grouped query omits the mode, and again sets `to_many_handling: associate`
- **THEN** in both runs the rows are A (2, 5) and B (1, 5), with an `associated` warning and no `broadcast` warning

#### Scenario: Error mode refuses a population dimension

- **WHEN** the grouped query sets `to_many_handling: error`
- **THEN** it fails with the existing unattributable-dimension error naming `count(events.id)` and `city`

#### Scenario: Error mode accepts a dimensionless query

- **WHEN** the grand-total ratio query sets `to_many_handling: error`
- **THEN** it returns 5 / 3

#### Scenario: An unrelated metric in an inferred query supplies the anchor's cells

- **WHEN** a query without `population` groups by `customers.city` and measures `count(events.id)` alone
- **THEN** the rows are A (5) and B (5): every city of `customers`, the dimension anchor

#### Scenario: A spine query attributes through the unrelated dataset's own axis

- **WHEN** a query with `population: customers` groups by `city` and by `time_spine.timestamp` at month with `date_range: ["2024-01-01", "2024-03-31"]` and measures `count(events.id)`
- **THEN** the rows are A and B for each of January–March, each January row reading 2, each February row 2 and each March row 1

#### Scenario: Partitioning by a population dimension

- **WHEN** the grouped query measures `count(events.id, partition_by=[city])`
- **THEN** under `broadcast` and `error` it fails with the existing error for a `partition_by` key unattributable from the aggregate's home, and omitting the mode or under `associate` each city row carries 5

#### Scenario: Composed aggregates

- **WHEN** the grouped query measures `count(events.id) * 2` and `count(*) / count(events.id)`, filters `count(events.id) > 4`, and orders by `count(events.id)`
- **THEN** both rows survive the measure filter, reading A (10, 0.4) and B (10, 0.2)

### Requirement: Other row-level reads across a product hop fail closed

A row-level read of an unrelated dataset that is neither beneath an aggregation whose input lies wholly on that dataset's side, nor a one-sided field filter, nor a read of a singleton SHALL fail with a typed query type error naming the dataset, the reference, the population, and the remedy of aggregating it (for a one-row stage, `max(<stage>.<field>)`). This SHALL cover dimensions, time dimensions, row-level operands of computed dimensions, row-level order keys, and raw-row (`distinct_dimension_values: false`) queries, and SHALL be judged on dependency closures, so a derived column or saved definition reached through the product hop is classified by everything its definition reads. A row-level combination of population and unrelated columns inside one aggregation SHALL fail with the existing input-safety error. A join declared with empty `from_columns` and `to_columns` SHALL remain invalid, with a message naming the same aggregate remedy.

#### Scenario: Unrelated dimension

- **WHEN** a `customers`-rooted query groups by `city` and `events.kind`
- **THEN** it fails with the typed error naming `events`, `events.kind`, `customers` and the aggregate remedy

#### Scenario: Other row-level positions

- **WHEN** a `customers`-rooted query has the time dimension `events.created_at` at month, the computed dimension `{"field": "events.amount * 2", "alias": "a2"}`, the order key `events.amount`, or `distinct_dimension_values: false` with dimension `events.kind`
- **THEN** each fails with the same typed error

#### Scenario: Mixed operands inside one aggregation

- **WHEN** a `customers`-rooted query measures `sum(events.amount * customers.id)`
- **THEN** it fails with the existing input-safety error

#### Scenario: Unrelated derived column in an aggregation

- **WHEN** `events` declares `amount_x2` with `sql: amount * 2` and a `customers`-rooted query measures `sum(events.amount_x2)`
- **THEN** the value is 300

#### Scenario: Empty join pairs

- **WHEN** a stage's `population` extension declares a join with `from_columns: []` and `to_columns: []`
- **THEN** validation fails with a message naming the aggregate remedy

### Requirement: Filters across a product hop are one-sided associations

A field-typed filter conjunct whose dependency closure reads only an unrelated dataset `D` SHALL restrict `D`'s rows for every aggregation homed on `D` and SHALL restrict the population by association — in a query omitting `population`, the rows of every aggregation homed elsewhere and of the dimension anchor — so each keeps every row when at least one row of `D` passes and keeps none otherwise. A conjunct reading only the population side (in a query omitting `population`, only datasets with a join path to a dimension) SHALL restrict each unrelated aggregation's rows by association, which keeps all of `D`'s rows when at least one population row passes and none otherwise. A conjunct whose dependency closure reads both an unrelated dataset and anything outside it SHALL fail with a typed error naming the conjunct and the remedy of splitting it into one-sided conjuncts. An unrelated dataset with no rows and no filter on it SHALL leave the population unchanged, its aggregates taking their empty value.

#### Scenario: A filter on the unrelated dataset

- **WHEN** the grouped query adds the filter `events.amount > 25`
- **THEN** the rows are A (2, 3) and B (1, 3)

#### Scenario: A filter on the population

- **WHEN** the grouped query adds the filter `city = 'A'`
- **THEN** the only row is A (2, 5)

#### Scenario: A filter on the unrelated dataset in an inferred query

- **WHEN** a query without `population` groups by `customers.city`, measures `count(customers.*)` and `count(events.id)`, and filters `events.amount > 1000`
- **THEN** it returns no rows

#### Scenario: Mixed conjuncts are refused

- **WHEN** a `customers`-rooted query measuring `count(events.id)` filters `events.amount > customers.id`, or `city = 'A' or events.amount > 100`
- **THEN** it fails with the typed error naming the conjunct and the split remedy

#### Scenario: A filter no unrelated row passes

- **WHEN** the grouped query filters `events.amount > 1000`, and separately the grand-total ratio query does
- **THEN** the grouped query returns no rows, and the grand-total query returns one row with `count(*)` 0, `count(events.id)` 0 and the ratio NULL

#### Scenario: An empty unrelated dataset

- **WHEN** `events` has no rows and the grouped query has no filter
- **THEN** the rows are A (2, 0) and B (1, 0)

### Requirement: Reading an unrelated dataset is announced

Every query stage in which an aggregation crosses a product hop SHALL carry one warning of kind `unrelated_dataset` per unrelated dataset, naming the dataset, the population, the measures homed on it and the stage location, surfaced both as a Python warning and on the response's warnings, whether or not the stage has dimensions. A stage omitting `population` with no dimensions SHALL instead carry one `unrelated_dataset` warning per metric home when its metric homes fall into two or more groups with no join path between them, naming each home and its metrics with the population `null`, and none otherwise. A stage omitting `population` whose dimension anchor is a product SHALL instead carry one `unrelated_dataset` warning per metric home, naming that home, the population it reports (`customers × tickets`) and the metrics homed there, whatever the order of its dimension groups. The `broadcast` and `associated` warnings SHALL fire independently of it, exactly as for any unattributable aggregate.

#### Scenario: Dimensionless query

- **WHEN** the grand-total ratio query runs
- **THEN** its warnings hold exactly one `unrelated_dataset` entry, naming `events`, `customers` and the measure `events_per_customer`, and no `broadcast` entry

#### Scenario: Grouped query

- **WHEN** the grouped query runs omitting the mode
- **THEN** its warnings hold one `unrelated_dataset` entry and one `associated` entry, and under `to_many_handling: broadcast` one `unrelated_dataset` entry and one `broadcast` entry

#### Scenario: Dimensionless inferred query over unrelated homes

- **WHEN** a query without `population` and without dimensions measures `count(customers.*)` and `count(events.id)`, and another measures `count(customers.*)` and `count_distinct(customers.city)`
- **THEN** the first carries one `unrelated_dataset` entry for `customers` and one for `events`, each with population `null`; the second carries none

#### Scenario: One entry per dataset and stage

- **WHEN** a stage measures `count(events.id)` and `sum(events.amount)`, and a second stage of the same list measures `count(events.id)`
- **THEN** each stage carries exactly one `unrelated_dataset` entry for `events`, listing its own measures

#### Scenario: A product anchor names each metric home

- **WHEN** over the seed of `queries/population` › Rows of an inferred query are the row supply a query without
  `population` groups by `customers.region` and `tickets.priority` and measures `customers.customer_count` and
  `tickets.ticket_count`, and another lists `tickets.priority` first
- **THEN** each carries exactly two `unrelated_dataset` entries: one naming `customers` and
  `customers.customer_count`, one naming `tickets` and `tickets.ticket_count`, each with the population that query
  reports (`customers × tickets`, `tickets × customers`)

### Requirement: Product hops never multiply rows or work

A query reading unrelated datasets SHALL return exactly the rows its population defines, and each of its values SHALL equal the value of the same measure computed alone, regardless of how many unrelated datasets or aggregations it reads and in every `to_many_handling` mode. No emitted relation SHALL join an unrelated dataset's rows with the population's rows or with another unrelated dataset's rows; an unrelated dataset SHALL appear only in its own aggregate producers and in uncorrelated existence tests, and no reference to it SHALL be correlated with a column outside it.

#### Scenario: Three unrelated datasets

- **WHEN** in a separate datasource `customers` has 200 rows over 7 cities, three unrelated models hold 1,000, 3 and 0 rows, and a `customers`-rooted query grouped by `city` measures two aggregates over each of them plus `count(*)`, under `broadcast` and under `associate`
- **THEN** each returns exactly 7 rows, and every value equals the same measure queried alone

#### Scenario: Emitted SQL never pairs unrelated rows

- **WHEN** the three-dataset query, an associate-mode query, a spine query, and a query with one-sided filters on both sides are compiled
- **THEN** each unrelated table occurs only inside its own producers and uncorrelated `EXISTS` subqueries, never in the population's relation, another dataset's producer, or a correlated subquery

### Requirement: Product-anchor metrics resolve the other groups' dimensions per mode

In a query omitting `population` whose dimension anchor is a product, an aggregation homed in one group SHALL resolve
the other groups' dimensions per `to_many_handling` exactly as an aggregation homed on an unrelated dataset resolves
the population's dimensions (Aggregates across a product hop resolve like unattributable aggregates): when the mode
is omitted or `associate`, every cell carries its value at the dimensions its home reaches, with the existing
`associated` warning; under `broadcast` the same values with the existing `broadcast` warning; under `error` the
query fails with the existing unattributable-dimension error naming the metric and those dimensions. A product
anchor SHALL be inferred in every mode, so the query SHALL never fail with a population-inference error for being a
product. A product-anchor query with no metrics SHALL return the anchor's cells in every mode.

The scenarios run over the seed of `queries/population` › Rows of an inferred query are the row supply.

#### Scenario: Associate mode broadcasts by association

- **WHEN** a query groups by `customers.region` and `tickets.priority` and measures `customers.customer_count`,
  omitting the mode and again under `to_many_handling: associate`
- **THEN** both return EAST 2, NORTH 1 and WEST 1 for each priority, with an `associated` warning naming
  `customers.customer_count` and `tickets.priority`

#### Scenario: Broadcast mode returns the same values

- **WHEN** the query, and one measuring `tickets.ticket_count` instead, set `to_many_handling: broadcast`
- **THEN** the first returns the same rows with a `broadcast` warning naming `customers.customer_count` and
  `tickets.priority`, and the second returns `high` 1 and `low` 2 for each region with a `broadcast` warning naming
  `tickets.ticket_count` and `customers.region`

#### Scenario: Error mode refuses with the unattributable-dimension error

- **WHEN** the two queries set `to_many_handling: error`
- **THEN** the first fails with the existing unattributable-dimension error naming `customers.customer_count` and
  `tickets.priority`, the second with the same error naming `tickets.ticket_count` and `customers.region`

#### Scenario: A product anchor with no metrics answers in every mode

- **WHEN** a query groups by `customers.region` and `tickets.priority` with no metrics under
  `to_many_handling: error`
- **THEN** it returns every region paired with every priority

### Requirement: A singleton is read row-level across a product hop

A **singleton** is a stage that aggregates with no dimensions and no time dimensions: it has at most one row by construction. A reference to a singleton's column from a query it is unrelated to SHALL be accepted in every row-level position — dimensions, computed dimensions, filters, order keys, raw-row queries, aggregation inputs — and SHALL read that row's value in every population row, never multiplying or removing a population row. When the singleton has no row (its filter or limit removed it), the reference SHALL read NULL.

Every grain SHALL determine a singleton's column. An expression whose every reference, judged on dependency closures, reads a singleton's column or a literal SHALL therefore be accepted wherever a value at a grain is read — outside an aggregation in a measure, a measure-typed filter or an order key, and as a partition key of a rank or a measure window — and SHALL read the singleton's value in every result cell, NULL when the singleton has no row. It SHALL never add, remove or multiply a result cell, SHALL supply no rows to an inferred population, and SHALL carry no `unrelated_dataset`, `broadcast` or `associated` warning. A query with measures and no dimensions SHALL still return exactly one row, whether or not its population has rows. A filter conjunct combining aggregates with a singleton's column SHALL type as a measure. A data-dependent one-row result — a grouped stage that happens to hold one row — is no singleton.

#### Scenario: A singleton in a raw-row query

- **WHEN** stage `s` (`population: emp`, metric `emp.avg_sal` as `v`) precedes a query on `emp` with `distinct_dimension_values: false`, filter `emp.deptno = 10` and dimensions `emp.ename` and `{"field": "emp.sal - s.v", "alias": "diff"}`
- **THEN** it returns three rows, `diff` being `376.79` for `CLARK`, `2926.79` for `KING` and `-773.21` for `MILLER` to two places

#### Scenario: A singleton in a filter

- **WHEN** the same `s` precedes a query on `emp` grouped by `emp.deptno` with metric `emp.emp_count` and filter `emp.sal > s.v`
- **THEN** it returns `(10, 2)`, `(20, 3)`, `(30, 1)`

#### Scenario: An empty singleton reads NULL

- **WHEN** `s` also carries the filter `emp.avg_sal > 10000` and a raw-row query on `emp` filtered to `emp.deptno = 10` selects `emp.ename` and `s.v`
- **THEN** it returns the three employees of department 10, `s.v` NULL in each

#### Scenario: A grouped stage is no singleton

- **WHEN** a stage grouped by `emp.deptno` is read row-level from an unrelated query
- **THEN** it fails with the typed error of `queries/unrelated-datasets` › Other row-level reads across a product hop fail closed

#### Scenario: A singleton combined with an aggregate in a measure

- **WHEN** the same `s` precedes a query on `emp` grouped by `emp.deptno` with metric `emp.sum_sal / s.v` as `ratio`
- **THEN** it returns `(10, 4.22)`, `(20, 5.25)`, `(30, 4.53)` to two places, with no `unrelated_dataset`, `broadcast` or `associated` warning

#### Scenario: A singleton alone as a measure

- **WHEN** the same `s` precedes a query on `emp` grouped by `emp.deptno` with metrics `s.v` as `t` and `emp.emp_count` as `n`
- **THEN** it returns `(10, 2073.21, 3)`, `(20, 2073.21, 5)`, `(30, 2073.21, 6)` to two places

#### Scenario: A singleton in an order key at the query grain

- **WHEN** the same `s` precedes a query on `emp` grouped by `emp.deptno` with metric `emp.sum_sal` and order `emp.sum_sal / s.v` descending
- **THEN** it returns departments `20`, `30`, `10` in that order

#### Scenario: A measure filter over a singleton leaves a coarser sibling unchanged

- **WHEN** the same `s` precedes a query on `emp` grouped by `emp.deptno` and `emp.job` with metrics `emp.sum_sal` and `sum(emp.sal, partition_by=emp.deptno)` as `dept_total`, and filter `emp.sum_sal > s.v`
- **THEN** it returns the six cells `(10, MANAGER)`, `(10, PRESIDENT)`, `(20, ANALYST)`, `(20, MANAGER)`, `(30, MANAGER)`, `(30, SALESMAN)`, and `dept_total` is `8750`, `10875` and `9400` for departments 10, 20 and 30: every row of each department

#### Scenario: Measure, filter and order agree on a singleton expression

- **WHEN** the same `s` precedes queries on `emp` grouped by `emp.deptno` that use `emp.sum_sal / s.v` as a declared measure, in the filter `emp.sum_sal / s.v > 4.5`, and as a descending order key
- **THEN** the filter keeps exactly the departments whose declared measure exceeds `4.5` (`20` and `30`), and the order follows the declared measure's values

#### Scenario: A singleton as a partition key

- **WHEN** the same `s` precedes a query on `emp` grouped by `emp.deptno` with metric `rank(emp.sum_sal, partition_by=s.v, direction='desc')` as `r`
- **THEN** it returns `(10, 3)`, `(20, 1)`, `(30, 2)`: one partition holding every department

#### Scenario: A grouped stage's column is no partition key

- **WHEN** a stage grouped by `salgrade.grade` precedes a query on `emp` grouped by `emp.deptno` whose metric ranks `emp.sum_sal` partitioned by that stage's column
- **THEN** it fails with a typed error naming that column

#### Scenario: An empty singleton at the query grain reads NULL in every cell

- **WHEN** `s` also carries the filter `emp.avg_sal > 10000` and a query on `emp` grouped by `emp.deptno` declares the metric `emp.sum_sal / s.v` as `ratio`
- **THEN** it returns departments `10`, `20` and `30`, `ratio` NULL in each

#### Scenario: No dimensions over an empty population still returns one row

- **WHEN** the same `s` precedes a query on `emp` with filter `emp.deptno = 99`, no dimensions, and metrics `s.v` as `t` and `emp.emp_count` as `n`
- **THEN** it returns the one row `(2073.21, 0)` to two places

#### Scenario: A singleton measure supplies no rows

- **WHEN** the same `s` precedes a query that omits `population`, groups by `emp.deptno`, and declares the single metric `s.v` as `t`
- **THEN** it returns one row per department of `emp` — `10`, `20`, `30` — each with `t` `2073.21` to two places
