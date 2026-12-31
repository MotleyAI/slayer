## MODIFIED Requirements

### Requirement: Declared measures type at query grain
Every declared measure SHALL be typed at query grain: each row-level reference outside an aggregation SHALL be a query dimension's value (see "A dimension value reads the dimension's grouped value in every position") or a field the query grain determines (semantics Axiom 5) — a singleton's column (`queries/unrelated-datasets` › A singleton is read row-level across a product hop), a field the grain's members pin over provably to-one hops, or a row-level combination of these. The same rule SHALL type an order key and a measure-typed filter. A violation SHALL fail at plan time with the typing error naming the consuming position and the offending row-level references — never an internal error, a render error, or an internal placeholder name. A measure whose every row-level reference is a dimension value or a determined field SHALL be legal whether or not it contains an aggregation, evaluating once per result cell, inside a transform's operand or a window as anywhere else.

A determined field SHALL read, in each result cell, the value the cell's members pin: never as a grouping key and never as an aggregate, unaffected by the query's field filters (the dataset's own filters still apply), NULL where the pinned row is absent. It SHALL supply no rows: adding it to a query SHALL NOT add, remove or multiply a result row. Where the pin rests on a key the planner may not trust (semantics Axiom 4: not unique by construction, enforced by the database, or marked trusted), a cell whose members hold several values of the field SHALL read NULL, and no result row SHALL be repeated.

The typing error SHALL NOT pre-empt an error an existing measure rule raises for the same measure (partition keys, transform inputs, re-aggregation).

#### Scenario: A measure mixing a non-dimension column with an aggregate fails as a typing error
- **WHEN** a query over dimensions `[region]` declares the measure `amount + sum(amount)` named `m`
- **THEN** planning fails with the position typing error at `metric 'm'` naming the row-level reference `amount` as not available at the query grain, and the message contains no internal placeholder name

#### Scenario: An aggregate-free measure over a non-dimension column keeps the aggregation remedy
- **WHEN** a query over dimensions `[region]` declares the measure `round(amount, 2)`
- **THEN** planning fails with the position typing error naming `amount`, whose message says it needs an aggregation inside an expression and suggests wrapping it (e.g. `sum(amount)`)

#### Scenario: A raw time column under a bucketed time dimension is not a dimension value
- **WHEN** a query with a monthly time dimension on `ordered_at` declares a measure combining the raw `ordered_at` column with `count(*)`
- **THEN** planning fails with the position typing error naming `ordered_at`, exactly as the same expression fails as a filter

#### Scenario: A joined column that is not a dimension fails as a typing error
- **WHEN** a `corders` query over dimensions `[customers.regions.name]` declares the measure `customers.region_id * sum(amount)`
- **THEN** planning fails with the position typing error naming `customers.region_id`

#### Scenario: An aggregate-free measure over a dimension is legal
- **WHEN** a query over dimensions `[quantity]` declares the measure `quantity + 1`
- **THEN** the query executes and each row's measure equals its `quantity` plus 1

#### Scenario: A measure combining a singleton's column with an aggregate is legal
- **WHEN** a one-row stage `s` (`population: emp`, metric `emp.avg_sal` as `v`) precedes a query on `emp` over dimensions `[emp.deptno]` that declares the measure `emp.sum_sal / s.v`
- **THEN** the query executes and each row's measure is its department's salary sum divided by the overall average salary

#### Scenario: A measure mixing a singleton's column with a non-dimension column still fails
- **WHEN** the same `s` precedes a query on `emp` over dimensions `[emp.deptno]` that declares the measure `emp.sal / s.v + emp.sum_sal`
- **THEN** planning fails with the position typing error naming `emp.sal`, and not `s.v`, as not available at the query grain

#### Scenario: A field its row's primary key pins is legal beside an aggregate
- **WHEN** a scott query on `emp` over dimensions `[emp.empno]` declares the measure `emp.sum_sal / length(emp.ename)`
- **THEN** the query executes with one row per employee, each its salary divided by the length of its name (`1250` for KING)

#### Scenario: A field a grouping key pins over a to-one hop is legal beside an aggregate
- **WHEN** a scott query on `emp` over dimensions `[emp.deptno]` declares the measure `emp.sum_sal / length(emp.emp_to_dept.dname)`
- **THEN** it returns `875`, `1359.375` and `1880` for departments 10, 20 and 30

#### Scenario: A field the grain does not pin still fails beside a determined one
- **WHEN** a scott query on `emp` over dimensions `[emp.deptno]` declares the measure `emp.sum_sal / length(emp.emp_to_dept.dname) + emp.sal`
- **THEN** planning fails with the position typing error naming `emp.sal`, and not `emp.emp_to_dept.dname`

#### Scenario: A key that is not a cell key pins nothing
- **WHEN** a query's dimensions cover only a unique key with a member not known to be non-null, or reach a dataset only over a hop that is not provably to-one, and a measure reads another field of that dataset beside an aggregate
- **THEN** planning fails with the position typing error naming that field

#### Scenario: Measure, filter and order agree on a determined expression
- **WHEN** a scott query on `emp` over dimensions `[emp.deptno]` reads `emp.sum_sal / length(emp.emp_to_dept.dname)` as a measure, as the measure filter `emp.sum_sal / length(emp.emp_to_dept.dname) > 1000`, and as a descending order key
- **THEN** the measure is `875`, `1359.375`, `1880`; the filter keeps departments 20 and 30; and the order is 30, 20, 10

#### Scenario: A field filter changes the aggregate, never the determined read
- **WHEN** the query of "A field a grouping key pins over a to-one hop" adds the field filter `emp.job = 'CLERK'`
- **THEN** it returns `130`, `237.5` and `190` for departments 10, 20 and 30: the clerks' salaries over the full department names

#### Scenario: A determined read supplies no rows
- **WHEN** a scott query on `emp` over dimensions `[emp.empno]` declares only the aggregate-free measure `length(emp.ename)`, and an inferred query over dimensions `[dept.deptno]` declares `emp.emp_count` and `length(dept.dname)`
- **THEN** the first returns the same 14 rows the query without the measure returns, each with its name's length; the second returns departments 10, 20 and 30 only, with counts `3`, `5`, `6` and lengths `10`, `8`, `5` — not department 40

#### Scenario: A determined read under a product population
- **WHEN** a scott query over dimensions `[emp.deptno, salgrade.grade]` declares the measure `emp.sum_sal / length(emp.emp_to_dept.dname)`
- **THEN** each of the 15 rows carries its department's value (`875`, `1359.375` or `1880`), the same for every grade

#### Scenario: A measure filter over a determined field leaves a coarser sibling unchanged
- **WHEN** a scott query on `emp` grouped by `emp.deptno` and `emp.job` declares the metrics `emp.sum_sal` and `sum(emp.sal, partition_by=emp.deptno)` as `dept_total`, and the filter `emp.sum_sal > length(emp.emp_to_dept.dname) * 250`
- **THEN** it returns the five cells `(10, PRESIDENT)`, `(20, ANALYST)`, `(20, MANAGER)`, `(30, MANAGER)`, `(30, SALESMAN)`, and `dept_total` is `8750`, `10875` and `9400` for departments 10, 20 and 30: every row of each department

#### Scenario: A determined field inside transforms and windows
- **WHEN** a scott query on `emp` over dimensions `[emp.deptno]` declares `rank` of `emp.sum_sal / length(emp.emp_to_dept.dname)` descending, and a measure window summing the same expression over every cell; and a query adding a yearly time dimension on `emp.hiredate` declares `lag` of the same expression
- **THEN** the ranks are 3, 2, 1 for departments 10, 20, 30; the window reads `4114.375` in every row; and each `lag` cell equals the same department's value in its previous year, NULL where there is none

#### Scenario: A coarser time bucket of a member bucket is determined
- **WHEN** a scott query on `emp` over a monthly time dimension on `emp.hiredate` declares a measure combining the yearly bucket of `emp.hiredate` with `emp.emp_count`
- **THEN** the query executes and each month's row reads that month's year

#### Scenario: A declared key the data breaks reads NULL, never a repeated row
- **WHEN** a dataset `t` with primary key `k`, not enforced by the database, holds rows `(k=1, name='a')`, `(k=1, name='bb')` and `(k=2, name='ccc')`, and a query over dimensions `[t.k]` declares the measure `length(t.name) * count(t.*)`
- **THEN** it returns exactly two rows: `k = 1` with the measure NULL, and `k = 2` with `3`
