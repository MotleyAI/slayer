## MODIFIED Requirements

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
  family DEV-2570, DEV-2571 or DEV-2573 tracks

#### Scenario: Joined populations, unnest operands and window filters
- **WHEN** each query of `queries/joined-relations`' scenarios, and the two queries of the window-filter printing scenario, are printed and converted back
- **THEN** each converted query's generated SQL equals its original's under the comparison above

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
