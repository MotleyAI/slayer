## ADDED Requirements

### Requirement: A native query or stage list prints as one statement
`slayer.lang.to_slayer_sql` SHALL take a `SlayerQuery`, its dict form, or a list of either (query stages, the final
query last) and return one SLayer SQL statement. It SHALL read no catalog, storage or database, and SHALL return the
same text for equal input. Input that is not a valid query SHALL fail with the query's own validation error. Every
valid query SHALL print; no query field SHALL be dropped or refused, set queries included.

#### Scenario: A query and its dict form
- **WHEN** a `SlayerQuery` and its `model_dump()` are printed
- **THEN** both give the same statement

#### Scenario: A set query prints
- **WHEN** a stage list whose last entry is `{"operation": "union", "inputs": ["a", "b"]}` over two stages is printed
- **THEN** it prints as one statement whose body is `SELECT * FROM a UNION SELECT * FROM b`, and nothing is read

#### Scenario: No catalog is read
- **WHEN** a query naming datasets that exist nowhere is printed
- **THEN** it prints, and no storage or database is read

## MODIFIED Requirements

### Requirement: The printed statement has one canonical form
The printer SHALL write a query as one `SELECT`: its dimensions, a dimension whose field is a `date_trunc` call with
`WITH (dimension = TRUE)`, then its time dimensions as `date_trunc('<granularity>', <field>)`, then its metrics, each
with `AS <alias>` and item metadata where set; `FROM <population>` when it has one, a joined population as its
operands left to right — each `<operand> [AS <alias>]`, the alias written where it differs from the operand's name, a
nested relation in parentheses, an unnest operand as `UNNEST(<path>) AS <alias>[(<column>)]` — joined by `JOIN`,
`LEFT JOIN`, `RIGHT JOIN`, `FULL JOIN` or `CROSS JOIN` with its `ON`, `USING (…)` or `NATURAL`;
`WHERE` holding the filter conjuncts with no aggregate, transform, `AGG` call or window, `HAVING` the conjuncts with
an aggregate, transform or `AGG` call when the query holds no window over aggregates, and `QUALIFY` every other
conjunct, each conjunct holding a top-level `and` in parentheses; `GROUP BY` the ordinals of every dimension and time
dimension when it has metrics, or when it reads names natively and a dimension is an aggregate by its syntax, and
`GROUP BY ()` when it has none and has a metric that is no aggregate by its syntax;
`ORDER BY` with each entry's direction and
`NULLS FIRST`, `NULLS LAST` or `NULLS DEFAULT`; `LIMIT` and `OFFSET`; and trailing settings for every setting not at
its default. A dimension-only query SHALL print `SELECT DISTINCT` when it keeps distinct dimension values and plain
`SELECT` when it does not. Expression text SHALL be copied as written, save that a metric which is one dotted reference
SHALL print as `AGG(<reference>)`, and that over a joined population each outermost aggregation call, in a metric, a
filter or an order entry, SHALL print as `AGG(<call>)`, a window over it staying outside. Query stages SHALL print as CTEs named by their stage names, in list order save
that a stage prints after every stage it reads as its population or as a set query's input, each carrying its own extensions in its `WITH` list.
The printer SHALL set `native_names = TRUE` on every query of a stage list that is no set query, and on a query holding a bare name, an
order entry that names none of its expressions, an aggregate whose argument holds an aggregate, a `{name}` outside a
string literal, or a `{name}`, `{{` or `}}` inside one.

A set query SHALL print as its inputs in order, each as `SELECT * FROM <input>`, joined by `UNION`, `INTERSECT` or
`EXCEPT`, each followed by `ALL` when the set query keeps duplicate rows, with no parentheses; then `ORDER BY` with
each entry's column, direction and `NULLS FIRST`, `NULLS LAST` or `NULLS DEFAULT`; then `LIMIT` and `OFFSET`, a zero
included. A set query that is a stage SHALL print as a CTE whose body is that text, an unnamed one named as an unnamed
query stage is. A final set query SHALL be the statement's body, its `name`, when set, the trailing setting
`WITH (name = '<name>')`. A set query SHALL carry no other setting.

#### Scenario: A grouped query
- **WHEN** `{"population": "emp", "dimensions": ["emp.deptno"], "time_dimensions": [{"field": "emp.hiredate", "granularity": "year", "alias": "y", "date_range": ["1981", "1982"]}], "metrics": [{"metric": "emp.sum_sal", "alias": "s", "label": "Payroll"}, "count(emp.*)"], "filters": ["emp.job <> 'PRESIDENT'", "sum(emp.sal) > 1000"], "order": [{"field": "s", "direction": "desc"}], "limit": 5, "time_zone": "UTC"}` is printed
- **THEN** up to whitespace it is `SELECT emp.deptno, date_trunc('year', emp.hiredate) AS y WITH (date_range = ['1981', '1982']), AGG(emp.sum_sal) AS s WITH (label = 'Payroll'), count(emp.*) FROM emp WHERE emp.job <> 'PRESIDENT' GROUP BY 1, 2 HAVING sum(emp.sal) > 1000 ORDER BY s DESC NULLS DEFAULT LIMIT 5 WITH (time_zone = 'UTC', native_names = TRUE)`

#### Scenario: Dimension-only queries
- **WHEN** `{"population": "emp", "dimensions": ["emp.job"]}` and the same with `"distinct_dimension_values": false` are printed
- **THEN** they are `SELECT DISTINCT emp.job FROM emp` and `SELECT emp.job FROM emp`

#### Scenario: Stages and extensions
- **WHEN** `[{"name": "s", "population": "emp", "extensions": [{"dataset": "emp", "metrics": [{"name": "top_sal", "expression": "max(sal)"}]}], "dimensions": ["emp.deptno"], "metrics": ["emp.top_sal"]}, {"population": "s", "metrics": [{"metric": "min(s.top_sal)", "alias": "m"}]}]` is printed
- **THEN** up to whitespace it is `WITH s AS (WITH EXTEND emp (METRIC top_sal AS max(sal)) SELECT emp.deptno, AGG(emp.top_sal) FROM emp GROUP BY 1 WITH (native_names = TRUE)) SELECT min(s.top_sal) AS m FROM s WITH (native_names = TRUE)`

#### Scenario: A stage reading a later stage
- **WHEN** the stage list `[{"name": "a", "population": "b", "metrics": ["avg(b.amount_sum)"]}, {"name": "b", "population": "orders", "dimensions": ["orders.customer_id"], "metrics": ["sum(orders.amount)"]}, {"population": "a", "metrics": ["max(a.amount_sum_avg)"]}]` is printed
- **THEN** the CTE `b` precedes the CTE `a`, and the statement converts back to a query generating the same SQL

#### Scenario: A root-less query
- **WHEN** `{"dimensions": ["emp.deptno"], "metrics": ["count(dept.*)"]}` is printed
- **THEN** it is `SELECT emp.deptno, count(dept.*) GROUP BY 1`

#### Scenario: A joined population
- **WHEN** `{"population": {"dataset": "emp", "alias": "e", "joins": [{"type": "inner", "dataset": "dept", "alias": "d", "on": "e.deptno = d.deptno"}, {"type": "cross", "unnest": "e.tags", "alias": "u", "column": "tag"}]}, "dimensions": ["d.dname"], "metrics": ["e.emp_count"]}` is printed
- **THEN** up to whitespace it is `SELECT d.dname, AGG(e.emp_count) FROM emp AS e JOIN dept AS d ON e.deptno = d.deptno CROSS JOIN UNNEST(e.tags) AS u(tag) GROUP BY 1`

#### Scenario: Filters reading a window
- **WHEN** `{"population": "emp", "dimensions": ["emp.ename"], "filters": ["emp.deptno = 10", "rank() OVER (ORDER BY emp.sal DESC) <= 2"]}` and `{"population": "emp", "dimensions": ["emp.deptno"], "metrics": ["sum(emp.sal)"], "filters": ["sum(emp.sal) < 10000", "rank() OVER (ORDER BY sum(emp.sal) DESC) = 2"]}` are printed
- **THEN** up to whitespace they are `SELECT DISTINCT emp.ename FROM emp WHERE emp.deptno = 10 QUALIFY rank() OVER (ORDER BY emp.sal DESC) <= 2` and `SELECT emp.deptno, sum(emp.sal) FROM emp GROUP BY 1 QUALIFY sum(emp.sal) < 10000 AND rank() OVER (ORDER BY sum(emp.sal) DESC) = 2`

#### Scenario: An aggregation over a joined population
- **WHEN** `{"population": {"dataset": "emp", "alias": "e", "joins": [{"type": "inner", "dataset": "emp", "alias": "m", "on": "e.mgr = m.empno"}]}, "dimensions": ["e.job"], "metrics": ["sum(m.sal)", "m.sum_sal", "sum(m.sal) / count(m.empno)", "count(*)", "sum(sum(m.sal)) OVER ()"], "filters": ["sum(m.sal) > 1000"]}` is printed
- **THEN** up to whitespace it is `SELECT e.job, AGG(sum(m.sal)), AGG(m.sum_sal), AGG(sum(m.sal)) / AGG(count(m.empno)), AGG(count(*)), sum(AGG(sum(m.sal))) OVER () FROM emp AS e JOIN emp AS m ON e.mgr = m.empno GROUP BY 1 QUALIFY AGG(sum(m.sal)) > 1000`, and it converts back to a query generating the same SQL

#### Scenario: A final set query
- **WHEN** the stage list `[{"name": "a", "population": "emp", "dimensions": [{"field": "emp.deptno", "alias": "deptno"}], "filters": ["emp.job = 'CLERK'"]}, {"name": "b", "population": "emp", "dimensions": [{"field": "emp.deptno", "alias": "deptno"}], "filters": ["emp.job = 'ANALYST'"]}, {"name": "u", "operation": "union", "all": true, "inputs": ["a", "b"], "order": [{"field": "deptno", "direction": "desc"}], "limit": 5, "offset": 0}]` is printed
- **THEN** its CTEs are `a` and `b`, each as that stage prints, and up to whitespace the rest is `SELECT * FROM a UNION ALL SELECT * FROM b ORDER BY deptno DESC NULLS DEFAULT LIMIT 5 OFFSET 0 WITH (name = 'u')`

#### Scenario: Each set operation
- **WHEN** the same `a` and `b` with a final `{"operation": <op>, "all": <all>, "inputs": ["a", "b"]}` are printed for `union`, `intersect` and `except`, each with `all` false and true
- **THEN** the statements' bodies are `SELECT * FROM a UNION SELECT * FROM b`, the same with `UNION ALL`, `INTERSECT`, `INTERSECT ALL`, `EXCEPT` and `EXCEPT ALL`, and none carries a setting

#### Scenario: Three inputs
- **WHEN** the same `a` and `b`, a stage `c` (the same with `'PRESIDENT'`) and a final `{"operation": "except", "inputs": ["a", "c", "b"]}` are printed
- **THEN** the statement's body is `SELECT * FROM a EXCEPT SELECT * FROM c EXCEPT SELECT * FROM b`

#### Scenario: A set query stage read as a population
- **WHEN** the same `a` and `b`, `{"name": "u", "operation": "union", "all": true, "inputs": ["a", "b"]}` and a final `{"population": "u", "metrics": [{"metric": "count(*)", "alias": "n"}]}` are printed
- **THEN** the statement holds the CTE `u AS (SELECT * FROM a UNION ALL SELECT * FROM b)` after `a` and `b`, and its final `SELECT` reads `FROM u`

#### Scenario: A set query declared before its inputs
- **WHEN** the stage list `[{"name": "x", "operation": "except", "inputs": ["y", "c"]}, {"name": "y", "operation": "union", "inputs": ["a", "b"]}, a, b, c, {"population": "x", "dimensions": ["x.deptno"]}]` is printed
- **THEN** its CTEs are in the order `a`, `b`, `y`, `c`, `x`, with `y AS (SELECT * FROM a UNION SELECT * FROM b)` and `x AS (SELECT * FROM y EXCEPT SELECT * FROM c)`

#### Scenario: Names that are no plain identifiers
- **WHEN** a set query over the stages `first stage` and `b`, whose columns are aliased `Dept No`, ordered by `Dept No`, is printed
- **THEN** its body is `SELECT * FROM "first stage" UNION SELECT * FROM b ORDER BY "Dept No" ASC NULLS DEFAULT`

### Requirement: A printed query converts back to an equivalent query
For every valid query or stage list `q`, the statement `to_slayer_sql(q)` SHALL convert, under the `slayer`
conformance against the catalog `q` runs on, to a query whose generated SQL equals the generated SQL of `q` on the same
engine, both compared as parse trees in which every chain of `AND` or of `OR` is flattened, stripped of the
parentheses that only group it, and its operands sorted. Nothing else SHALL differ: result names, stage structure,
filters, NULL placement and every setting SHALL generate the same SQL.

#### Scenario: Filter shape and order
- **WHEN** queries whose filters are `"emp.job = 'CLERK' and emp.sal > 1000"`, `["emp.job = 'CLERK'", "emp.sal > 1000"]` and `["emp.sal > 1000", "emp.job = 'CLERK'"]` are each printed and converted back
- **THEN** each converted query's generated SQL equals its original's under the comparison above

#### Scenario: An alias equal to a field name
- **WHEN** `{"population": "emp", "dimensions": ["emp.deptno"], "metrics": [{"metric": "sum(emp.comm)", "alias": "sal"}], "order": [{"field": "sal", "direction": "desc"}]}` is printed and converted back
- **THEN** the converted query's generated SQL equals the original's, and running both returns the same rows in the same order

#### Scenario: Every query the tests and the docs run
- **WHEN** each query that a test or a documented example runs successfully is printed and converted back on that test's engine
- **THEN** each converted query's generated SQL equals its original's under the comparison above, save a query of a
  family DEV-2571 or DEV-2573 tracks

#### Scenario: Joined populations, unnest operands and window filters
- **WHEN** each query of `queries/joined-relations`' scenarios, and the two queries of the window-filter printing scenario, are printed and converted back
- **THEN** each converted query's generated SQL equals its original's under the comparison above

#### Scenario: Set queries
- **WHEN** each stage list of › The printed statement has one canonical form's set-query scenarios, a set query whose input is a set query stage, and a set query ordered with `nulls` `first`, `last` and unset, is printed and converted back
- **THEN** each converted list holds the same stages under the same names, its generated SQL equals its original's under the comparison above, and running both returns the same rows

#### Scenario: Set queries a statement converts to
- **WHEN** each query list that a statement of `lang/set-operations`' or `lang/grouping-sets`' scenarios converts to is printed and converted back
- **THEN** each converted list's generated SQL equals its original's under the comparison above

## REMOVED Requirements

### Requirement: Every native query prints as one statement
**Reason**: Its scenario "A set query is refused" no longer holds, and a scenario leaves a requirement only with it.
**Migration**: The requirement is › A native query or stage list prints as one statement, where a set query prints.
