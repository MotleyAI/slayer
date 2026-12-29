## MODIFIED Requirements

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
