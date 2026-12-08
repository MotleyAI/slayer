## ADDED Requirements

### Requirement: A raw-row stage carries its population's measures
A stage listing raw rows (`distinct_dimension_values: false`) SHALL carry the metrics of its population: a later
query object reading the stage SHALL read a metric `m` of the stage's population dataset as `<stage>.m`, and a metric `m`
reached through alias `a` of a joined population as `<stage>.a.m`. Such a metric SHALL be evaluated over the source rows
the stage's returned rows derive from — after the stage's filters, order, limit and offset — each counted once, a
metric reading other datasets through its own relationships included, and further restricted by the reading query's
own filters and grouping. A name that is both a column of the stage and a carried metric SHALL fail with a typed error
naming it.

#### Scenario: A limited stage restricts its measures to the rows it returns
- **WHEN** stage `s` lists raw rows of `emp.deptno` filtered to clerks and salesmen, ordered by `emp.sal` descending, limit 5, and the next query object reads `s` by `s.deptno` with `s.sum_sal` and `s.emp_count`
- **THEN** it returns `(10, 1300.00, 1)` and `(30, 5600.00, 4)`

#### Scenario: A carried metric that reads another dataset
- **WHEN** the same stage is read with the metric `s.max_dname`, where a query extension of `emp` defines `max_dname` as `max(dept.dname)`
- **THEN** it returns `(10, ACCOUNTING)` and `(30, SALES)`

#### Scenario: A measure through a joined stage counts its rows once
- **WHEN** stage `s` lists raw rows of `e.ename` and `m.sal` (as `m_sal`) of the `inner` self-join `emp e` to `emp m` on `e.mgr = m.empno`, filtered to salesmen, and the next query object selects `s.m.sum_sal` and `sum(s.m_sal)`
- **THEN** it returns `(2850.00, 11400.00)`: the four salesmen's manager `BLAKE` counted once by the metric and four times by the plain sum

#### Scenario: A name both a column and a carried metric
- **WHEN** a raw-row stage over `emp` projects a column aliased `sum_sal` and a later query object reads `s.sum_sal`
- **THEN** it fails with the typed error naming `sum_sal`
