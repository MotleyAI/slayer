## ADDED Requirements

### Requirement: A keyword where a relation name stands suggests the fix
Where a relation name stands (after `FROM`, `JOIN` or `DESCRIBE`) and a keyword is written in its place, the statement
SHALL fail with the typed syntax error at the keyword's position, as today, carrying a suggestion: to write the keyword
in double quotes when a dataset in scope has that name ignoring letter case, else the guess `lang/relations` › A name
that names nothing suggests the closest visible name gives for a bare relation name; with neither, no suggestion.

#### Scenario: A keyword near a dataset name
- **WHEN** a store holds `orders` and `SELECT SUM(order_total) FROM order` is run
- **THEN** it fails with the typed syntax error at the offset of `order`, suggesting `Did you mean 'orders'?`

#### Scenario: A keyword that names a dataset
- **WHEN** a store holds a dataset named `order` and `SELECT COUNT(*) AS n FROM order` is run
- **THEN** it fails with the typed syntax error at the offset of `order`, suggesting to write `"order"` in double quotes

#### Scenario: A keyword in a join
- **WHEN** `SELECT 1 AS x FROM customers JOIN order ON TRUE` is run in a store holding `customers` and `orders`
- **THEN** it fails with the typed syntax error at the offset of `order`, suggesting `Did you mean 'orders'?`

### Requirement: An unknown function is refused at its call
A call whose name no function, aggregation, custom aggregation, transform or granularity of the statement's datasource
resolves — the custom aggregations its `WITH EXTEND` entries add included — SHALL fail as the unknown-function error of
`aggregations/functional-form`, placed at the clause of the call, before any check of that clause: never as a `GROUP
BY` or `ORDER BY` ordinal naming an aggregate, a grouping key that is an aggregate, or an aggregate in `WHERE`. Every
other refusal of a call SHALL stay as it is.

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
- **WHEN** a dataset of the datasource declares a custom aggregation `my_agg`, and one statement calls `my_agg(price)` while another adds `my_top` with `WITH EXTEND` and calls it
- **THEN** each runs as before this change
