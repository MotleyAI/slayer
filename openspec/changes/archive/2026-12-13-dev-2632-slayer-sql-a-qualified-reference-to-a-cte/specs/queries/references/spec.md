## MODIFIED Requirements

### Requirement: A later stage reads a stage by its name and keeps its column names

A later stage SHALL reference an earlier stage's columns through the stage's name, as `<stage>.<column>`. A stage's column names SHALL be its result keys with its population's name — or, when its population is a joined relation, the alias a key starts with — removed from the front and the remaining dots flattened to `__`. An alias SHALL be matched as a reference matches it: an unquoted spelling regardless of case. Every reader of a stage's column names (a later stage, a SLayer SQL statement, the SQL catalog, a saved query-backed dataset) SHALL read these names. They SHALL equal the column names the same stage had before this change, except for an unaliased expression whose references share no anchor and a reference whose anchor was reached by a route longer than its written path. When two entries of a stage that is read by name flatten to one column name, the stage SHALL fail with `NameCollisionError` naming both entries and suggesting an alias.

#### Scenario: Stage columns keep their names
- **WHEN** stage `s1` with `population: "orders"` selects `orders.status`, `customers.region`, `{"metric": "sum(orders.amount)", "alias": "tot"}` and `count(orders.*)`, and the final stage over `s1` selects `s1.status`, `s1.customers__region`, `s1.tot` and `s1._count`
- **THEN** each reference reads the matching stage column, and the columns are named as before this change

#### Scenario: Two anchors flattening to one stage column are refused
- **WHEN** stage `s1` with `population: "orders"` selects `customers.region` and `orders.customers.region`, and a later stage reads `s1`
- **THEN** it fails with `NameCollisionError` naming both entries and suggesting an alias

#### Scenario: A joined stage's columns drop their alias
- **WHEN** stage `s` with the population `emp` aliased `e` `inner`-joined to `dept` aliased `d` on `e.deptno = d.deptno` selects `e.ename`, `d.dname`, `upper(d.dname)`, `sum(e.sal)` and the time dimension `e.hiredate` by `month`, and the final stage over `s` selects `s.ename`, `s.dname`, `s.upper_dname`, `s.sal_sum` and `s.hiredate`
- **THEN** each reference reads the matching stage column, and no column of `s` is named with `e__` or `d__`

#### Scenario: An alias spelled in another case
- **WHEN** stage `s` over `emp` aliased `E` `inner`-joined to `dept` aliased `d` selects `e.ename` and `D.dname`, and the final stage over `s` selects `s.ename` and `s.dname`
- **THEN** each reference reads the matching stage column

#### Scenario: Two aliases' same field are refused in a stage read by name
- **WHEN** stage `s` over `emp` aliased `e` `inner`-joined to `dept` aliased `d` selects `e.deptno` and `d.deptno`, and a later stage reads `s`
- **THEN** it fails with `NameCollisionError` naming `e.deptno` and `d.deptno` and suggesting an alias

#### Scenario: A saved query-backed dataset over a joined relation
- **WHEN** a query-backed dataset `joined_qb` is saved from the query with population `emp` aliased `e` `inner`-joined to `dept` aliased `d` on `e.deptno = d.deptno`, selecting `e.ename` and `d.dname`
- **THEN** it saves with the fields `ename` and `dname`, and `SELECT dname FROM joined_qb WHERE ename = 'KING'` returns `ACCOUNTING`

#### Scenario: A saved query-backed dataset whose final stage joins an earlier stage
- **WHEN** a query-backed dataset is saved from the stages `t` (over `dept`, selecting `dept.deptno` and `dept.dname`) and a final stage over `emp` aliased `e` `inner`-joined to `t` on `e.deptno = t.deptno`, selecting `e.ename` and `t.dname`
- **THEN** it saves with the fields `ename` and `dname`
