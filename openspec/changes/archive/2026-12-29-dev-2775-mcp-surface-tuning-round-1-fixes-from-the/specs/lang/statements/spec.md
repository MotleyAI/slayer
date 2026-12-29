## MODIFIED Requirements

### Requirement: An unknown function is refused at its call
A call whose name no function, aggregation, custom aggregation, transform or granularity of the statement's datasource
resolves SHALL fail as the unknown-function error of
`aggregations/functional-form`, placed at the clause of the call, before any check of that clause: never as a `GROUP
BY` or `ORDER BY` ordinal naming an aggregate, a grouping key that is an aggregate, or an aggregate in `WHERE`. A call
of `UNNEST` in an expression SHALL instead fail at its clause with the typed construct error saying `UNNEST` is a
`FROM` item, its fix `CROSS JOIN UNNEST(<argument>) AS <element>` in `FROM` with the argument as written, and SHALL
list no known functions. Every other refusal of a call SHALL stay as it is.

#### Scenario: An unknown function under a GROUP BY ordinal
- **WHEN** `SELECT DATEPART('month', ordered_at), COUNT(*) FROM orders GROUP BY 1` runs
- **THEN** it fails with the unknown-function error naming `DATEPART`, at `SELECT`, suggesting `Did you mean 'date_part'?`, and never with the `GROUP BY` refusal

#### Scenario: An unknown function in every clause
- **WHEN** `DATEPART('month', ordered_at)` is written in `WHERE`, in `HAVING`, in `ORDER BY` and as a `GROUP BY` expression
- **THEN** each statement fails with the unknown-function error naming `DATEPART` at that clause

#### Scenario: No close function, no guess
- **WHEN** `SELECT XYZZY(order_total) AS x FROM orders` runs
- **THEN** it fails with the unknown-function error naming `XYZZY` and no `Did you mean`

#### Scenario: Custom aggregations still run
- **WHEN** a dataset of the datasource declares a custom aggregation `my_agg`, and one statement calls `my_agg(price)` while another adds the metric `my_top AS my_agg(price)` with `WITH EXTEND` and reads `AGG(my_top)`
- **THEN** each runs as before this change

#### Scenario: UNNEST called as a function
- **WHEN** a dataset `customers` holds the list field `tags` and `SELECT UNNEST(tags) AS tag, COUNT(*) AS n FROM customers GROUP BY 1` runs
- **THEN** it fails at `SELECT` with the typed construct error naming `UNNEST`, its fix naming `CROSS JOIN UNNEST(tags)` in `FROM`, and listing no known functions

#### Scenario: UNNEST called in every position
- **WHEN** `UNNEST(tags)` is called in `WHERE`, `GROUP BY`, `ORDER BY`, nested in another call, inside a CTE and inside a subquery
- **THEN** each statement fails with the same typed construct error at that clause
