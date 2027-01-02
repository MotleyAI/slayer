## ADDED Requirements

### Requirement: A window GROUP BY names is a grouping key
A select item holding a window that `GROUP BY` names, by ordinal, by its alias or by an equal expression, SHALL be a
grouping key: its window SHALL be computed over the relation's rows after `WHERE` and before the grouping, and the
statement SHALL return one row per value of it and of the other keys. This SHALL hold whatever else the `SELECT`
holds: with `HAVING`, with `WHERE`, with `QUALIFY`, with a window over the groups beside it, and where the key stands
in `ROLLUP`, `CUBE` or `GROUPING SETS`. A window `GROUP BY` does not name SHALL be computed over the groups, as
before; under `GROUP BY ALL` a select item holding a window SHALL be no grouping key.

#### Scenario: Beside HAVING
- **WHEN** over orders `(region, ordered_at, amount)` whose rows numbered within each region by `ordered_at` sum to `120` for number `1`, under `80` for number `2` and `90` for number `3`, `SELECT ROW_NUMBER() OVER (PARTITION BY orders.region ORDER BY orders.ordered_at) AS d, sum(orders.amount) AS m FROM orders GROUP BY 1 HAVING sum(orders.amount) > 80` runs on SQLite and on DuckDB
- **THEN** it returns `(1, 120)`, `(3, 90)`, as the same statement does with `GROUP BY d` and with the window written out in `GROUP BY`

#### Scenario: The same key with and without HAVING
- **WHEN** that statement is converted with its `HAVING`, without it, and with `WHERE orders.amount > 0` in its place
- **THEN** each converts to one query whose dimension `d` is the window, the `HAVING` one holding the filter `sum(orders.amount) > 80`

#### Scenario: Beside a window over the groups
- **WHEN** `SELECT ROW_NUMBER() OVER (PARTITION BY orders.region ORDER BY orders.ordered_at) AS d, sum(orders.amount) AS m, RANK() OVER (ORDER BY sum(orders.amount) DESC) AS r FROM orders GROUP BY 1 HAVING sum(orders.amount) > 80` runs
- **THEN** it returns `(1, 120, 1)`, `(3, 90, 2)`

#### Scenario: In a grouping set
- **WHEN** the first statement runs with `GROUP BY ROLLUP (1)` and no `HAVING`
- **THEN** it returns one row per value of `d` and one total row whose `d` is NULL

#### Scenario: GROUP BY ALL
- **WHEN** `SELECT orders.region, RANK() OVER (ORDER BY sum(orders.amount) DESC) AS r, sum(orders.amount) AS m FROM orders GROUP BY ALL` runs
- **THEN** it returns one row per region, `r` ranking the regions by `m`

### Requirement: A written row limit converts as written
`LIMIT n` SHALL convert to the query's `limit` `n` and `OFFSET m` to its `offset` `m`, zero included; a statement
with neither SHALL convert to a query with neither.

#### Scenario: OFFSET 0 and LIMIT 0
- **WHEN** `SELECT ename FROM scott_model.emp ORDER BY ename LIMIT 2 OFFSET 0`, the same with `LIMIT 0`, and the same with no row limit are converted
- **THEN** the first holds `limit` `2` and `offset` `0`, the second `limit` `0` and no `offset`, the third neither
