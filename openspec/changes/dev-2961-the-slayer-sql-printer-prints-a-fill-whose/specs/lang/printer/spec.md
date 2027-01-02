## MODIFIED Requirements

### Requirement: Every native query prints as one statement
`slayer.lang.to_slayer_sql` SHALL take a `SlayerQuery`, its dict form, or a list of either (query stages, the final
query last) and return one SLayer SQL statement. It SHALL read no storage or database. It SHALL optionally take a
catalog: the columns of each relation its `FROM` names, and how the query reads each bare name. It SHALL use a
catalog only as › The printed statement has one canonical form states, and SHALL return the same text for equal
input and catalog. Input that is not a valid query SHALL fail with the query's own validation error. Every
valid query SHALL print; no query field SHALL be dropped or refused, save that a stage list holding a native set query
SHALL be refused with an `UnsupportedSlayerSqlError` naming it (printing it is DEV-2570).

#### Scenario: A query and its dict form
- **WHEN** a `SlayerQuery` and its `model_dump()` are printed
- **THEN** both give the same statement

#### Scenario: A set query is refused
- **WHEN** a stage list whose last entry is `{"operation": "union", "inputs": ["a", "b"]}` over two stages is printed
- **THEN** it fails with an `UnsupportedSlayerSqlError` naming the set query, and nothing is read

#### Scenario: A fill of written values is refused
- **WHEN** `{"population": "emp", "dimensions": ["fill(emp.deptno, [10, 20])"], "metrics": ["count(*)"]}` is printed
- **THEN** it prints a statement holding `GROUP BY emp.deptno WITH FILL FROM ([10, 20])`, nothing is read, and the statement is refused when converted with the fill-field error, before any database is read

#### Scenario: No catalog is read
- **WHEN** a query naming datasets that exist nowhere is printed with no catalog
- **THEN** it prints, and no storage or database is read

#### Scenario: A name spelled like a query start prints quoted
- **WHEN** queries reading a bare name `select` or `with` as a dimension, an operand, a fill's values, a filter, an order key and a metric argument are printed
- **THEN** each statement writes the name double-quoted, `"select"` or `"with"`, and parses; over a dataset with a field named `select`, each of the dimension, fill and filter queries, and a metric argument, filter and fill's values spelling it `SELECT` or `SeLeCt`, prints it `"select"` when printed with its catalog and converts back to its query's SQL

#### Scenario: The catalog changes the text only where FROM would capture a name
- **WHEN** a query whose every bare name is no column of its population is printed with a catalog and with none
- **THEN** both give the same statement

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

#### Scenario: An order key over a population whose name needs quotes
- **WHEN** `{"population": "My Orders", "dimensions": [k], "order": [{"field": k, "direction": "desc"}]}` is printed with its catalog and converted back, for `k` each of `order_id` and `select`
- **THEN** the statement orders by `"My Orders".order_id` and `"My Orders".select`, and each converted query's generated SQL equals its original's

#### Scenario: Every query the tests and the docs run
- **WHEN** each query that a test or a documented example runs successfully is printed and converted back on that test's engine
- **THEN** each converted query's generated SQL equals its original's under the comparison above, save a query of a
  family DEV-2570 or DEV-2967 tracks, and an entry with a declared type that another entry reads,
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
