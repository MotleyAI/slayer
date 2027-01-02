# lang/printer Specification

## Purpose
The SLayer SQL printer: every native query, or list of query stages, written as one SLayer SQL statement in a canonical
form that converts back to an equivalent query.

## Requirements

### Requirement: Every native query prints as one statement
`slayer.lang.to_slayer_sql` SHALL take a `SlayerQuery`, its dict form, or a list of either (query stages, the final
query last) and return one SLayer SQL statement. It SHALL read no storage or database. It SHALL optionally take a
catalog: the columns of each relation its `FROM` names, and how the query reads each bare name. It SHALL use a
catalog only as › The printed statement has one canonical form states, and SHALL return the same text for equal
input and catalog. Input that is not a valid query SHALL fail with the query's own validation error. Every
valid query SHALL print; no query field SHALL be dropped or refused, save that a stage list holding a native set query
SHALL be refused with an `UnsupportedSlayerSqlError` naming it (printing it is DEV-2570), and a `fill` whose values
are no field SHALL be refused with an `UnsupportedSlayerSqlError` naming them (printing it is DEV-2961).

#### Scenario: A query and its dict form
- **WHEN** a `SlayerQuery` and its `model_dump()` are printed
- **THEN** both give the same statement

#### Scenario: A set query is refused
- **WHEN** a stage list whose last entry is `{"operation": "union", "inputs": ["a", "b"]}` over two stages is printed
- **THEN** it fails with an `UnsupportedSlayerSqlError` naming the set query, and nothing is read

#### Scenario: A fill of written values is refused
- **WHEN** `{"population": "emp", "dimensions": ["fill(emp.deptno, [10, 20])"], "metrics": ["count(*)"]}` is printed
- **THEN** it fails with an `UnsupportedSlayerSqlError` naming `[10, 20]`, and nothing is read

#### Scenario: No catalog is read
- **WHEN** a query naming datasets that exist nowhere is printed with no catalog
- **THEN** it prints, and no storage or database is read

#### Scenario: The catalog changes the text only where FROM would capture a name
- **WHEN** a query whose every bare name is no column of its population is printed with a catalog and with none
- **THEN** both give the same statement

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
dimension when it has metrics, and
`GROUP BY ()` when it has none and has a metric that is no aggregate by its syntax;
`ORDER BY` with each entry's direction and
`NULLS FIRST`, `NULLS LAST` or `NULLS DEFAULT`; `LIMIT` and `OFFSET`; and trailing settings for every setting not at
its default. A dimension-only query SHALL print `SELECT DISTINCT` when it keeps distinct dimension values and plain
`SELECT` when it does not. Query stages SHALL print as CTEs named by their stage names, in list order save
that a stage prints after every stage it reads as its population, each carrying its own extensions in its `WITH` list;
an unaliased item of a stage SHALL print unaliased, even when another item of that stage shares its column name
(`lang/relations`).

Expression text SHALL be copied as written, save that:
- each outermost aggregation call, in a metric, a filter or an order entry, SHALL print as `AGG(<call>)`, in every
  query, a window over it and a transform of it staying outside;
- a metric that is one dotted reference SHALL print as that reference;
- a string literal holding a placeholder SHALL print as parameters: the placeholder alone unquoted (`'{s}'` as
  `{s}`), a longer one as a concatenation (`'%{q}%'` as `'%' || {q} || '%'`), a doubled brace as one brace;
- given a catalog, a bare name the query reads as a name it declares, or as a model-scoped metric, while a column of
  its `FROM` has that name, SHALL print as what it names written out: the declaring entry's expression (with the
  entry's declared type, as a cast to it), or the metric's expression;
- given a catalog, a name headed by a dataset that an alias of the query's population hides SHALL print as the
  alias-qualified path the query reads it by (`customers.name` as `o.customers.name`).

The printer SHALL never write `native_names`.

#### Scenario: A grouped query
- **WHEN** `{"population": "emp", "dimensions": ["emp.deptno"], "time_dimensions": [{"field": "emp.hiredate", "granularity": "year", "alias": "y", "date_range": ["1981", "1982"]}], "metrics": [{"metric": "emp.sum_sal", "alias": "s", "label": "Payroll"}, "count(emp.*)"], "filters": ["emp.job <> 'PRESIDENT'", "sum(emp.sal) > 1000"], "order": [{"field": "s", "direction": "desc"}], "limit": 5, "time_zone": "UTC"}` is printed
- **THEN** up to whitespace it is `SELECT emp.deptno, date_trunc('year', emp.hiredate) AS y WITH (date_range = ['1981', '1982']), emp.sum_sal AS s WITH (label = 'Payroll'), AGG(count(emp.*)) FROM emp WHERE emp.job <> 'PRESIDENT' GROUP BY 1, 2 HAVING AGG(sum(emp.sal)) > 1000 ORDER BY s DESC NULLS DEFAULT LIMIT 5 WITH (time_zone = 'UTC')`

#### Scenario: Dimension-only queries
- **WHEN** `{"population": "emp", "dimensions": ["emp.job"]}` and the same with `"distinct_dimension_values": false` are printed
- **THEN** they are `SELECT DISTINCT emp.job FROM emp` and `SELECT emp.job FROM emp`

#### Scenario: Stages and extensions
- **WHEN** `[{"name": "s", "population": "emp", "extensions": [{"dataset": "emp", "metrics": [{"name": "top_sal", "expression": "max(sal)"}]}], "dimensions": ["emp.deptno"], "metrics": ["emp.top_sal"]}, {"population": "s", "metrics": [{"metric": "min(s.top_sal)", "alias": "m"}]}]` is printed
- **THEN** up to whitespace it is `WITH s AS (WITH EXTEND emp (METRIC top_sal AS max(sal)) SELECT emp.deptno, emp.top_sal FROM emp GROUP BY 1) SELECT AGG(min(s.top_sal)) AS m FROM s`

#### Scenario: A stage reading a later stage
- **WHEN** the stage list `[{"name": "a", "population": "b", "metrics": ["avg(b.amount_sum)"]}, {"name": "b", "population": "orders", "dimensions": ["orders.customer_id"], "metrics": ["sum(orders.amount)"]}, {"population": "a", "metrics": ["max(a.amount_sum_avg)"]}]` is printed
- **THEN** the CTE `b` precedes the CTE `a`, no query of it carries a setting, and the statement converts back to a query generating the same SQL

#### Scenario: Stage items sharing a column name
- **WHEN** a stage list whose first stage, over `orders`, selects `orders.id` and `customers.id` unaliased, and whose final query reads `s.id` and `s.customers__id`, is printed
- **THEN** the stage prints `orders.id, customers.id` unaliased, and the statement converts back to a query generating the same SQL

#### Scenario: A root-less query
- **WHEN** `{"dimensions": ["emp.deptno"], "metrics": ["count(dept.*)"]}` is printed
- **THEN** it is `SELECT emp.deptno, AGG(count(dept.*)) GROUP BY 1`

#### Scenario: A joined population
- **WHEN** `{"population": {"dataset": "emp", "alias": "e", "joins": [{"type": "inner", "dataset": "dept", "alias": "d", "on": "e.deptno = d.deptno"}, {"type": "cross", "unnest": "e.tags", "alias": "u", "column": "tag"}]}, "dimensions": ["d.dname"], "metrics": ["e.emp_count"]}` is printed
- **THEN** up to whitespace it is `SELECT d.dname, e.emp_count FROM emp AS e JOIN dept AS d ON e.deptno = d.deptno CROSS JOIN UNNEST(e.tags) AS u(tag) GROUP BY 1`

#### Scenario: Filters reading a window
- **WHEN** `{"population": "emp", "dimensions": ["emp.ename"], "filters": ["emp.deptno = 10", "rank() OVER (ORDER BY emp.sal DESC) <= 2"]}` and `{"population": "emp", "dimensions": ["emp.deptno"], "metrics": ["sum(emp.sal)"], "filters": ["sum(emp.sal) < 10000", "rank() OVER (ORDER BY sum(emp.sal) DESC) = 2"]}` are printed
- **THEN** up to whitespace they are `SELECT DISTINCT emp.ename FROM emp WHERE emp.deptno = 10 QUALIFY rank() OVER (ORDER BY emp.sal DESC) <= 2` and `SELECT emp.deptno, AGG(sum(emp.sal)) FROM emp GROUP BY 1 QUALIFY AGG(sum(emp.sal)) < 10000 AND rank() OVER (ORDER BY AGG(sum(emp.sal)) DESC) = 2`

#### Scenario: An aggregation over a joined population
- **WHEN** `{"population": {"dataset": "emp", "alias": "e", "joins": [{"type": "inner", "dataset": "emp", "alias": "m", "on": "e.mgr = m.empno"}]}, "dimensions": ["e.job"], "metrics": ["sum(m.sal)", "m.sum_sal", "sum(m.sal) / count(m.empno)", "count(*)", "sum(sum(m.sal)) OVER ()"], "filters": ["sum(m.sal) > 1000"]}` is printed
- **THEN** up to whitespace it is `SELECT e.job, AGG(sum(m.sal)), m.sum_sal, AGG(sum(m.sal)) / AGG(count(m.empno)), AGG(count(*)), sum(AGG(sum(m.sal))) OVER () FROM emp AS e JOIN emp AS m ON e.mgr = m.empno GROUP BY 1 QUALIFY AGG(sum(m.sal)) > 1000`, and it converts back to a query generating the same SQL

#### Scenario: Aggregations over one dataset
- **WHEN** queries over `orders` grouped by `orders.status` with, in turn, the metrics `sum(orders.amount)`, `count(orders.*)`, `avg(sum(orders.amount))`, `cumsum(sum(orders.amount))` over a month, `sum(orders.amount) FILTER (WHERE orders.discount > 1)`, `sum(sum(orders.amount)) OVER ()`, `first(orders.amount)`, `sum(customers.id * 1)`, and one with the filter `sum(orders.amount) > 50` and the order key `count(orders.*)`, are printed and converted back
- **THEN** each prints its outermost aggregation calls as `AGG(…)`, the transform and the window outside, and each converted query generates its original's SQL

#### Scenario: A metric that is one reference
- **WHEN** queries whose one metric is, in turn, a dataset metric (`orders.revenue`), a stage's column (`s.total`), a singleton's field, a composite dataset's metric and a model-scoped metric, with and without dimensions, are printed and converted back
- **THEN** each prints the reference bare, with `GROUP BY` its dimensions' ordinals or `GROUP BY ()`, and each converted query generates its original's SQL

#### Scenario: Placeholders in strings
- **WHEN** queries with the filters `orders.status = '{s}'`, `orders.status like '%{q}%'`, `date_diff('{u}', orders.created_at, orders.created_at) > -1` and `orders.status = '{{x}}'`, and the dimension `orders.created_at + INTERVAL '{days}' DAY`, are printed
- **THEN** they print `orders.status = {s}`, `orders.status like '%' || {q} || '%'`, `date_diff({u}, orders.created_at, orders.created_at) > -1`, `orders.status = '{x}'` and `orders.created_at + {days} * INTERVAL '1 DAY'`, and each converts back to a query generating its original's SQL with the same variables

#### Scenario: A name FROM would capture
- **WHEN** `orders` has a dataset metric `revenue` and the model a model-scoped metric `revenue`, and a query over `orders` with the metric `revenue` is printed with the catalog; and `orders` has a dataset metric `amount_sum` defined as `count(*)`, and a query over `orders` with the dimension `orders.status`, the metric `sum(orders.amount)` and the filter `amount_sum > 100` is printed with the catalog
- **THEN** the first prints the model-scoped metric's expression, the second `HAVING AGG(sum(orders.amount)) > 100`, and each converts back to a query generating its original's SQL; printed with no catalog, the second prints `amount_sum > 100`

#### Scenario: A name headed by a dataset an alias hides
- **WHEN** `orders` relates many-to-one to `customers`, and `{"population": {"dataset": "orders", "alias": "o", "joins": [{"type": "inner", "dataset": "customers", "alias": "c", "on": "c.id = o.customer_id"}]}, "dimensions": ["customers.name"]}` is printed with the catalog and converted back
- **THEN** the dimension prints as `o.customers.name`, and the converted query generates its original's SQL; printed with no catalog it prints `customers.name`, which the statement refuses as named by its alias

### Requirement: A printed query converts back to an equivalent query
For every valid query or stage list `q`, the statement `to_slayer_sql(q)`, printed with the catalog `q` runs on,
SHALL convert, under the `slayer`
conformance against that catalog, to a query whose generated SQL equals the generated SQL of `q` on the same
engine, both compared as parse trees in which every chain of `AND` or of `OR` is flattened, stripped of the
parentheses that only group it, and its operands sorted. Nothing else SHALL differ: stage structure,
filters, NULL placement and every setting SHALL generate the same SQL; the names of projected columns are not
compared, and the statement's result names are those of `lang/result-names`. A query that carries state its JSON form does
not hold SHALL be compared as its JSON form reloaded.

#### Scenario: Filter shape and order
- **WHEN** queries whose filters are `"emp.job = 'CLERK' and emp.sal > 1000"`, `["emp.job = 'CLERK'", "emp.sal > 1000"]` and `["emp.sal > 1000", "emp.job = 'CLERK'"]` are each printed and converted back
- **THEN** each converted query's generated SQL equals its original's under the comparison above

#### Scenario: An alias equal to a field name
- **WHEN** `{"population": "emp", "dimensions": ["emp.deptno"], "metrics": [{"metric": "sum(emp.comm)", "alias": "sal"}], "order": [{"field": "sal", "direction": "desc"}]}` is printed and converted back
- **THEN** the converted query's generated SQL equals the original's, and running both returns the same rows in the same order

#### Scenario: Every query the tests and the docs run
- **WHEN** each query that a test or a documented example runs successfully is printed and converted back on that test's engine
- **THEN** each converted query's generated SQL equals its original's under the comparison above, save a query of a
  family DEV-2570, DEV-2961 or DEV-2967 tracks, and an entry with a declared type that another entry reads,
  which returns the same rows

#### Scenario: Joined populations, unnest operands and window filters
- **WHEN** each query of `queries/joined-relations`' scenarios, and the two queries of the window-filter printing scenario, are printed and converted back
- **THEN** each converted query's generated SQL equals its original's under the comparison above

#### Scenario: No printed statement carries the deprecated setting
- **WHEN** every query of the scenarios above is printed
- **THEN** no statement holds `native_names`

#### Scenario: A window dimension beside a measure filter
- **WHEN** `{"population": "orders", "dimensions": [{"field": "ROW_NUMBER() OVER (PARTITION BY orders.region ORDER BY orders.ordered_at)", "alias": "d"}], "metrics": [{"metric": "sum(orders.amount)", "alias": "m"}], "filters": ["sum(orders.amount) > 80"]}` is printed and converted back, on SQLite and on DuckDB
- **THEN** the converted query's generated SQL equals the original's, and the printed statement returns the rows the query returns

#### Scenario: A zero offset
- **WHEN** a query with `"limit": 2, "offset": 0` and one with `"limit": 0` are printed and converted back
- **THEN** each converted query holds the same `limit` and `offset`, and its generated SQL equals its original's

#### Scenario: Aliases that are no identifiers
- **WHEN** queries aliasing a dimension `a"b`, a metric `Grand Total`, and a metric `a.b%` that an order entry names, and a stage list whose final query reads a stage's column aliased `Grand Total`, are printed and converted back
- **THEN** each converted query holds those aliases unchanged, and its generated SQL equals its original's

#### Scenario: A scalar over a grouping expression
- **WHEN** `{"population": "orders", "dimensions": ["upper(orders.status)"], "metrics": ["count(orders.*)", {"metric": "coalesce(upper(orders.status), upper(orders.status))", "alias": "r"}]}`, and the same over the time dimension `orders.ordered_at` by month with the metric `coalesce(date_trunc('month', orders.ordered_at), date_trunc('month', orders.ordered_at))`, are printed and converted back
- **THEN** each converted query holds `r` as a metric and no added dimension, and its generated SQL equals its original's

#### Scenario: An extension on a composite dataset
- **WHEN** a query whose population is a composite dataset, extended with a relationship from it keyed on a field it exposes, is printed and converted back, for a composite defined by a key, by a shared field, and over a base member
- **THEN** each converts, and its generated SQL equals its original's

#### Scenario: A field named star
- **WHEN** `{"population": "stars", "metrics": [{"metric": "min(stars.\"*\")", "alias": "m"}]}` over a dataset with a field named `*` is printed and converted back
- **THEN** the converted query's generated SQL equals the original's, and the printed statement returns the rows the query returns
