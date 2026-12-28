## REMOVED Requirements

### Requirement: A plain aggregate over a joined relation counts its rows
**Reason**: It gave one aggregate text two meanings — `sum(x.f)` counted each row of `x` once along a relationship path
and once per joined row through an alias — so a join that repeats a row inflated every plain total with no signal.
**Migration**: `sum(a.f)` over a joined population now counts `a`'s rows once (An aggregation counts the rows of the
aliases it reads once). For the joined-row figure, list the join's rows in a raw-row stage and aggregate over that
stage: `[{"name": "j", "population": <the joined population>, "dimensions": [{"field": "a.f", "alias": "f"}],
"distinct_dimension_values": false}, {"population": "j", "metrics": ["sum(j.f)"]}]`.

## ADDED Requirements

### Requirement: An aggregation counts the rows of the aliases it reads once
A joined relation SHALL have no fields of its own: a field read through an alias, in an aggregation's source, a
dimension, a filter or an order key, SHALL be that alias's field, read over the alias's to-one hop. An aggregation
whose source reads fields of one alias SHALL be evaluated as a metric reached through that alias is (An alias's
measures count their own source rows once): over the alias's source rows from which at least one joined row of the
result row derives, each counted once. One whose source reads fields of several aliases SHALL be evaluated over their
**joint rows**: the distinct combinations of those aliases' source rows from which at least one joined row of the
result row derives, each counted once; a combination MAY be null-padded on some of those aliases, never on all, and
reads NULL for a padded alias's fields. One whose source reads no alias (`count(*)`) SHALL be counted over the joined
rows. A join's `on` SHALL be read against its operands as before.

#### Scenario: A plain sum beside a metric
- **WHEN** the self-join `emp e` to `emp m` on `e.mgr = m.empno` selects `count(e.empno)`, `sum(e.sal)`, `count(m.empno)` and `sum(m.sal)` with no dimensions, as `inner`, `left`, `right`, `full` and `cross`
- **THEN** they return `(13, 24025.00, 6, 19275.00)`, `(14, 29025.00, 6, 19275.00)`, `(13, 24025.00, 14, 29025.00)`, `(14, 29025.00, 14, 29025.00)` and `(14, 29025.00, 14, 29025.00)`: the figures `e.emp_count`, `e.sum_sal`, `m.emp_count` and `m.sum_sal` return

#### Scenario: Grouped by another alias's field
- **WHEN** the `inner` self-join selects `sum(m.sal)` and `avg(m.sal)` by `e.job`, ordered by `e.job`
- **THEN** it returns `(ANALYST, 2975.00, 2975.00)`, `(CLERK, 11300.00, 2825.00)`, `(MANAGER, 5000.00, 5000.00)`, `(SALESMAN, 2850.00, 2850.00)`

#### Scenario: Joint rows
- **WHEN** `emp e` is `inner`-joined to `emp m` on `e.mgr = m.empno` and `cross`-joined to `dept d`, selecting `sum(m.sal + 0 * e.sal)`, `sum(m.sal)` and `count(*)`
- **THEN** it returns `(43650.00, 19275.00, 52)`: the thirteen employee-manager pairs once each, the six managers once each, and the joined rows

#### Scenario: A null-padded combination
- **WHEN** the `left` self-join selects `count(e.empno + m.empno)` and `count(e.empno)`
- **THEN** it returns `(13, 14)`: `KING`'s combination is null-padded on `m`, so its sum is NULL and is not counted

#### Scenario: A value merged from two aliases
- **WHEN** `emp e` is `full`-joined to `dept d` on `e.deptno = d.deptno`, selecting `count(coalesce(e.deptno, d.deptno))`, `count_distinct(coalesce(e.deptno, d.deptno))`, `count(e.empno)` and `count(d.deptno)`
- **THEN** it returns `(15, 4, 14, 4)`: fourteen employee-department pairs and department 40 alone

#### Scenario: Compared with a one-row stage's value
- **WHEN** stage `t` selects `min(emp.sal)` as `lo`, and the `inner` self-join selects `max(m.sal)` by `e.job` with the filter `max(m.sal) > t.lo`, ordered by `e.job`
- **THEN** it returns `(ANALYST, 2975.00)`, `(CLERK, 3000.00)`, `(MANAGER, 5000.00)`, `(SALESMAN, 2850.00)`

#### Scenario: A stored query changes its figure
- **WHEN** a query saved under v2.6.0 whose population is the `inner` self-join and whose metric is `sum(m.sal)` is loaded and run
- **THEN** it returns `19275.00`

### Requirement: A field of an alias is determined by that alias
A dimension, filter or order key reading fields of one alias SHALL be determined by that alias: a metric or
aggregation through the same alias SHALL be attributed to it with no `associated` warning, its result rows adding up
to the ungrouped value, and SHALL run under `to_many_handling: "error"`. One reading fields of another alias SHALL
keep associating, with its warning, and SHALL be refused under `"error"`.

#### Scenario: A metric by its own alias's field
- **WHEN** the `inner` self-join selects `m.sum_sal`, `m.emp_count` and `sum(m.sal)` by `m.job`, ordered by `m.job`, under the default mode and under `to_many_handling: "error"`
- **THEN** each returns `(ANALYST, 6000.00, 2, 6000.00)`, `(MANAGER, 8275.00, 3, 8275.00)`, `(PRESIDENT, 5000.00, 1, 5000.00)` with no warning

#### Scenario: A metric by another alias's field
- **WHEN** the `inner` self-join selects `m.sum_sal` by `e.job`
- **THEN** under the default mode it returns its rows with an `associated` warning naming `e.job`, and under `to_many_handling: "error"` it fails with the typed error naming `e.job`

### Requirement: An aggregation over rows a join may have repeated is warned
A column of a raw-row stage SHALL remember the alias whose rows it reads, when the stage's population is a joined
relation whose joins may repeat that alias's rows: when the other aliases are not each reached from it over a join
that provably matches at most one of their rows — a join whose condition equates, for every field of a primary key or
unique key of the other operand, that field with a value of the aliases already joined. A column of a stage reading
such a column unchanged SHALL remember the same, through any number of raw-row stages, a row limit or offset, a
`union all` any of whose branches remembers it, an `intersect all` any of whose inputs remembers it and none of
whose inputs is a grouped stage or a stage keeping distinct rows, and an `except all` whose first input remembers
it; a grouped stage, a stage keeping distinct rows, and a `union`,
`intersect` or `except` without `all` SHALL forget it, and so SHALL a stored query-backed dataset. A duplicate-sensitive
aggregation whose source reads such a column SHALL keep its value over the stage's rows and SHALL put one
`repeated_rows` warning on the response, naming the aggregation as the query wrote it, its place, the alias and the
join that may repeat its rows, and the fix in the query's language: for a query object, the same aggregation in the
query whose population is the joined relation. Every aggregation SHALL be duplicate-sensitive except `min`, `max`,
`count_distinct`, `count_distinct_approx`, `sum_distinct`, `avg_distinct`, `first`, `last` and `collect`; a custom
aggregation SHALL be duplicate-sensitive. An aggregation whose source reads no such column (`count(*)` included) SHALL
carry no such warning.

#### Scenario: A plain sum over a joined stage
- **WHEN** stage `s` lists raw rows of `e.ename` and `m.sal` (as `m_sal`) of the `inner` self-join `emp e` to `emp m` on `e.mgr = m.empno`, and the next query object selects `sum(s.m_sal)`, `s.m.sum_sal` and `count(*)`
- **THEN** it returns `(43650.00, 19275.00, 13)` with one `repeated_rows` warning naming `sum(s.m_sal)`, alias `m` and the join on `e.mgr = m.empno`

#### Scenario: Through a further stage, a limit and a union
- **WHEN** a raw-row stage `t` reads `s.m_sal` unchanged with limit 100, a stage `u` is `t` `union all` `t`, and query objects select `sum(t.m_sal)` and `sum(u.m_sal)`
- **THEN** they return `43650.00` and `87300.00`, each with the warning

#### Scenario: A stage that forgets
- **WHEN** a stage groups `s` by `s.m_sal`, another keeps the distinct rows of `s.m_sal`, and query objects sum each stage's `m_sal`
- **THEN** each returns its figure with no `repeated_rows` warning

#### Scenario: A join that repeats nothing the aggregation reads
- **WHEN** a raw-row stage lists `e.sal` and `d.deptno` of `emp e` `inner`-joined to `dept d` on `e.deptno = d.deptno`, and the next query object selects the sum of each
- **THEN** it returns `(29025.00, 310)` with one warning, for the sum of `d.deptno`: `deptno` is `dept`'s primary key, so the join repeats no row of `e`

#### Scenario: Aggregations a repeated row cannot change
- **WHEN** the query object of `A plain sum over a joined stage` selects `min`, `max`, `count_distinct`, `count_distinct_approx`, `sum_distinct`, `avg_distinct`, `first`, `last` and `collect` of `s.m_sal`, and `array_agg(s.m_sal)`
- **THEN** each of the first nine returns the value it returns over the six managers' own rows, with no warning, and `array_agg` returns thirteen elements with the warning

#### Scenario: A stored query-backed dataset
- **WHEN** stage `s` is saved as a query-backed dataset `pairs` and a query selects `sum(pairs.m_sal)`
- **THEN** it returns `43650.00` with no `repeated_rows` warning
