## ADDED Requirements

### Requirement: A naked aggregate over a to-many path in a joined FROM names AGG and UNNEST
In a statement whose `FROM` joins relations, an ordinary aggregate, outside `AGG(…)`, whose argument reads a
relationship path that may reach several rows SHALL fail with the native refusal's error type
(`DistinctDimensionValuesError`), before any database is read: the joined rows hold no value for such a path. Its
place SHALL be the select item, the `HAVING` condition or the `ORDER BY` item holding the aggregate, as written. Its
fix SHALL name both spellings that read those rows, each as the statement writes its path: `AGG(<the aggregate>)`,
and `CROSS JOIN UNNEST(<the path up to its last relationship>)` in `FROM` with the aggregate over that operand's
column. Neither its summary, its place nor its fix SHALL name a name SLayer minted or a part of a query object a
statement does not spell (`lang/entry-point` › A refusal of a statement names its place and its fix in SQL). This
SHALL hold for a statement run, dry-run and described. A path read outside any aggregate SHALL keep the refusal and
the fix it has today.

#### Scenario: A naked sum over a to-many path
- **WHEN** a dataset `customers` holds the list field `tags` and reaches `orders` over a to-many relationship, and `SELECT e AS tag, SUM(customers.orders.amount) AS s FROM customers CROSS JOIN UNNEST(tags) AS e GROUP BY 1` runs, is dry-run and is described
- **THEN** each fails with `DistinctDimensionValuesError` placed at `s`, its fix naming `AGG(SUM(customers.orders.amount))` and `CROSS JOIN UNNEST(customers.orders)`, and no part of the error names `__slayer_`, `sql_stage_`, `_r1` or `distinct_dimension_values`

#### Scenario: Through an alias
- **WHEN** `SELECT e AS tag, SUM(c.orders.amount) AS s FROM customers c CROSS JOIN UNNEST(c.tags) AS e GROUP BY 1` runs
- **THEN** its fix names `AGG(SUM(c.orders.amount))` and `CROSS JOIN UNNEST(c.orders)`

#### Scenario: A path outside an aggregate
- **WHEN** `SELECT e AS tag, c.orders.amount AS a FROM customers c CROSS JOIN UNNEST(c.tags) AS e` runs
- **THEN** it fails with `DistinctDimensionValuesError` whose fix is today's: read the finer dataset in `FROM`, declare the cardinality, or aggregate with `GROUP BY`
