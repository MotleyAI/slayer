## MODIFIED Requirements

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

## ADDED Requirements

### Requirement: A singleton is read row-level across a product hop

A **singleton** is a stage that aggregates with no dimensions and no time dimensions: it has at most one row by construction. A reference to a singleton's column from a query it is unrelated to SHALL be accepted in every row-level position — dimensions, computed dimensions, filters, order keys, raw-row queries, aggregation inputs — and SHALL read that row's value in every population row, never multiplying or removing a population row. When the singleton has no row (its filter or limit removed it), the reference SHALL read NULL.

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
