## ADDED Requirements

### Requirement: A measure past an alias counts the rows its alias reaches
A dataset read through an alias — over a relationship of the alias's operand in either direction, an alias a stage
operand carries, or a relationship a metric's own definition crosses — SHALL hold only the rows the alias's rows reach
there, the alias's rows being those the joined rows passing every field filter derive from. An aggregation homed on
such a dataset SHALL count those rows, each once, in each result row: with no dimension and no filter it SHALL NOT
count a row no row of the alias reaches. It SHALL reach every other alias back along its own written path, through the
joined rows: a dimension or a filter reading another alias groups or restricts it through the joined rows of its own
alias, never through another route between the datasets, and field filters restrict it jointly. A saved metric and the
same aggregation written by hand SHALL return the same figure, in a metric, a filter, an order key and a
re-aggregation alike. The restriction SHALL carry no warning, SHALL hold under every `to_many_handling` mode, and
SHALL read each dataset after its own dataset filters and row-level policy. A dimension the home determines SHALL be
attributed with no warning; one it does not SHALL associate with its warning. A query whose figure this changes SHALL
carry no read-path notice.

In the scenarios, the self-join is `emp e` joined to `emp m` on `e.mgr = m.empno`, `inner` unless stated; stage `s1`
lists the raw rows of `x.empno` over `emp x` `inner`-joined to `dept d` on `x.deptno = d.deptno`, and the stage join is
`emp e` `inner`-joined to `s1 m` on `e.mgr = m.empno`.

#### Scenario: A stored relationship past an alias
- **WHEN** the self-join selects `m.emp_to_dept.dept_count` and `count(m.emp_to_dept.deptno)` with no dimensions
- **THEN** it returns `(3, 3)`: the departments of the six managers, department 40 not among them

#### Scenario: A condition in the join restricts it
- **WHEN** the self-join's `on` is `e.mgr = m.empno AND e.ename = 'SMITH'` and it selects the same two metrics
- **THEN** it returns `(1, 1)`: `SMITH`'s manager `FORD`'s department

#### Scenario: A stage operand that itself joins
- **WHEN** the stage join selects `m.x.sum_sal`, `m.x.emp_count`, `sum(m.x.sal)` and `m.d.dept_count`
- **THEN** it returns `(19275.00, 6, 19275.00, 3)`; with `AND e.ename = 'SMITH'` in its `on`, `(3000.00, 1, 3000.00, 1)`

#### Scenario: Grouped by another alias's field
- **WHEN** the self-join selects `m.emp_to_dept.dept_count` by `e.job`, ordered by `e.job`
- **THEN** it returns `(ANALYST, 1)`, `(CLERK, 3)`, `(MANAGER, 1)`, `(SALESMAN, 1)` with an `associated` warning naming `e.job`: each job's employees' managers' departments

#### Scenario: A stage operand grouped by another alias's field
- **WHEN** the stage join selects `m.x.sum_sal` and `m.x.emp_count` by `e.job`, ordered by `e.job`
- **THEN** it returns `(ANALYST, 2975.00, 1)`, `(CLERK, 11300.00, 4)`, `(MANAGER, 5000.00, 1)`, `(SALESMAN, 2850.00, 1)`; filtered by `e.job = 'CLERK'` with no dimension, `(11300.00, 4)`

#### Scenario: Filters on another alias restrict jointly
- **WHEN** the self-join selects `m.emp_to_dept.dept_count` filtered by `e.ename = 'SMITH'`, and filtered by `e.deptno = 30` and `e.sal > 2900`
- **THEN** they return `1` and `0`

#### Scenario: A plain stage's relationship past its alias
- **WHEN** stage `s` lists the raw rows of `emp.empno` and `emp.deptno` of the clerks, and `s x` is `inner`-joined to `dept d` on `x.deptno = d.deptno`, filtered by `d.dname = 'SALES'`, selecting `x.dept.dept_count` and `x.emp_count`
- **THEN** it returns `(1, 1)`; without the filter, `(3, 4)`

#### Scenario: A null-padded alias reaches nothing
- **WHEN** the `left` self-join selects `m.emp_to_dept.dept_count` by `e.job`
- **THEN** the `PRESIDENT` row is `(PRESIDENT, 0)`, beside `(ANALYST, 1)`, `(CLERK, 3)`, `(MANAGER, 1)`, `(SALESMAN, 1)`

#### Scenario: A left join padded by its condition
- **WHEN** `dept d` is `left`-joined to `emp e` on `e.deptno = d.deptno AND e.job = 'CLERK'`, selecting `e.emp_to_manager.emp_count` by `d.dname`
- **THEN** it returns `(ACCOUNTING, 1)`, `(OPERATIONS, 0)`, `(RESEARCH, 2)`, `(SALES, 1)`: the clerks' managers `CLARK`; `FORD` and `SCOTT`; `BLAKE`

#### Scenario: A full join
- **WHEN** `emp e` is `full`-joined to `dept d` on `e.deptno = d.deptno`, selecting `e.emp_to_dept.dept_count` and `d.dept_count`
- **THEN** it returns `(3, 4)`: department 40 is a row of `d`, and no row of `e` reaches it

#### Scenario: A metric whose definition reads another dataset
- **WHEN** a query extension of `emp` defines `dept_n` as `count(dept.deptno)` and `max_dname` as `max(dept.dname)`, and the self-join selects `m.dept_n` and `m.max_dname`
- **THEN** it returns `(3, SALES)`; with `AND e.ename = 'SMITH'` in its `on`, `(1, RESEARCH)`

#### Scenario: Attributed by a field on its own path
- **WHEN** the self-join selects `m.emp_to_dept.dept_count` by `m.emp_to_dept.dname`, ordered by it, under the default mode and under `to_many_handling: "error"`
- **THEN** each returns `(ACCOUNTING, 1)`, `(RESEARCH, 1)`, `(SALES, 1)` with no warning

#### Scenario: Associated by its alias's own field
- **WHEN** the self-join selects `m.emp_to_dept.dept_count` by `m.job`, ordered by `m.job`
- **THEN** it returns `(ANALYST, 1)`, `(MANAGER, 3)`, `(PRESIDENT, 1)` with an `associated` warning naming `m.job`

#### Scenario: Ungrouped under the error mode
- **WHEN** the self-join selects `m.emp_to_dept.dept_count` with no dimensions under `to_many_handling: "error"`
- **THEN** it returns `3` with no warning

#### Scenario: As a filter and an order key
- **WHEN** the self-join selects `m.emp_to_dept.dept_count` by `e.job` with the filter `m.emp_to_dept.dept_count > 1`, and, without the filter, ordered by that metric descending with limit 1
- **THEN** each returns `(CLERK, 3)`

#### Scenario: Re-aggregated
- **WHEN** the self-join selects the greatest `m.emp_to_dept.dept_count` over the cells of `e.job`, with no dimensions
- **THEN** it returns `3`

#### Scenario: A keyless carried alias
- **WHEN** stage `t` lists the raw rows of `x.k` over `dup x` `inner`-joined to `ids i` on `i.id = x.k`, and `ids e` is `inner`-joined to `t m` on `e.id = m.k`, selecting `m.x.n`
- **THEN** it returns `2`: `dup`'s two equal rows, each once; with `AND e.id = 2` in the outer `on`, `0`

#### Scenario: Under a row-level policy
- **WHEN** a session policy admits only `emp` rows of department 20 and the `left` self-join selects `e.emp_to_dept.dept_count` and `m.emp_to_dept.dept_count`
- **THEN** it returns `(1, 1)`

#### Scenario: A statement and its query objects agree
- **WHEN** the statement `SELECT AGG(m.rev) FROM scott_model.emp e JOIN (SELECT x.empno, x.sum_sal AS rev FROM scott_model.emp x JOIN scott_model.dept d ON x.deptno = d.deptno) m ON e.mgr = m.empno` is run, then with `AND e.ename = 'SMITH'` in the outer `ON`, then with `e.job` selected and grouped by
- **THEN** they return `19275.00`, `3000.00`, and `(ANALYST, 2975.00)`, `(CLERK, 11300.00)`, `(MANAGER, 5000.00)`, `(SALESMAN, 2850.00)`, as the query objects each converts to do

#### Scenario: No read-path notice
- **WHEN** any query of this requirement is run
- **THEN** its response carries no read-path notice

## MODIFIED Requirements

### Requirement: References into a joined relation
A reference whose first segment names an alias of the joined population SHALL be anchored at the joined relation,
the alias its first hop; the rest of its path SHALL follow the alias's operand's relationships as from that operand,
in the direction a relationship is declared and against it. A bare metric name SHALL resolve to the metric of the one
alias whose operand has it, and SHALL fail with a typed error naming the aliases when several have it or none does.

#### Scenario: A path beyond an alias
- **WHEN** the `inner` self-join `emp e` to `emp m` on `e.mgr = m.empno` selects `m.dept.dname` and `e.emp_count` by `m.dept.dname`
- **THEN** each manager's department name groups the employees reporting to that manager, and the counts sum to 13

#### Scenario: An ambiguous bare metric
- **WHEN** the self-join selects the bare metric `sum_sal`
- **THEN** it fails with the typed error naming `e` and `m`

#### Scenario: A relationship walked backwards past an alias
- **WHEN** `dept d` is `inner`-joined to `emp e` on `e.deptno = d.deptno AND e.job = 'PRESIDENT'`, selecting `d.emp.emp_count`, `count(d.emp.empno)`, `d.emp.sum_sal` and `d.dept_count`
- **THEN** it returns `(3, 3, 8750.00, 1)`: the three employees of `KING`'s department, the only one the join reaches
