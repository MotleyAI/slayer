# SLayer SQL statements

The `query` tool takes a SLayer SQL statement as `sql`, instead of `query`: pass exactly one of the two. A
statement is SQL over the datasets as tables; {{product}} reads it as a query and runs it, joins included.

```sql
SELECT customers.regions.name AS region, SUM(orders.amount) AS amount, COUNT(*) AS orders
FROM orders GROUP BY 1 ORDER BY 2 DESC
```

## FROM and paths

`FROM` takes the bare dataset name, `<model>.<dataset>`, or `<datasource>.<dataset>`, the id `search` and
`inspect` show. A path reads a related dataset's field with no join: `customers.regions.name` in a statement
`FROM orders`. Each aggregate over a path runs over its own dataset's rows, so it never double counts; a `SUM`
over a `JOIN` you write counts the joined rows, as SQL does, and the reply warns (`repeated_rows`) when the join
may repeat them. `AGG(SUM(x))` counts each row of the tables it reads once; `to_many_handling = 'error'` refuses
the plain form. Joins (`INNER`, `LEFT`, `RIGHT`, `FULL`, `CROSS`,
with `ON`, `USING` or `NATURAL`), subqueries, `EXISTS` and `IN` work as in SQL.

## Metrics

A saved metric is a metric column: `AGG(orders.revenue)`, or the bare name. `AGG` takes a saved metric or an
aggregate: write `AGG(a) / AGG(b)`, never `AGG(a + b)`. Ad-hoc aggregates work as in SQL: `SUM(orders.amount)`, `COUNT(*)`,
`COUNT(DISTINCT orders.customer_id)`. An aggregate over aggregates (`AVG(SUM(x))`) takes the inner value per
group, then the outer over those. `FILTER (WHERE c)` after an aggregate or a metric keeps the rows passing `c`.
A keyword argument works as in a query object: `SUM(orders.amount, window='90d')`.

## Grouping, time and windows

A select item missing from `GROUP BY` is a grouping key; `GROUP BY ALL`, `ROLLUP`, `CUBE` and `GROUPING SETS`
work. Bucket time with `date_trunc('month', orders.order_date)`; `year(x)` and `month(x)` are numbers, not a time
axis. `cumsum`, `change`, `change_pct`, `time_shift` and `lag` / `lead` take an aggregate and follow the one
`date_trunc` key. A look-back (`change`, `time_shift`, a trailing window) still reads rows `WHERE` excludes:
`change(SUM(orders.amount))` with `WHERE orders.order_date >= DATE '2025-01-01'` compares January 2025 with
December 2024.

A window over aggregates sees the groups: `SUM(SUM(orders.amount)) OVER ()` is the grand total and
`OVER (PARTITION BY EXCLUDING k)` partitions by the statement's groups less `k`. `QUALIFY` filters on window
values after `HAVING`:

```sql
SELECT customers.name, SUM(orders.amount) AS amount FROM orders GROUP BY 1
QUALIFY RANK() OVER (ORDER BY SUM(orders.amount) DESC) <= 2
```

## PER and WITH FILL

`AVG(SUM(orders.amount) PER (customers.id))` takes the sum per customer inside each group, then averages those
sums; a nested `PER` adds its keys to the outer one. A `PER` key `WITH FILL` counts values that have no rows, so
they read as 0 or NULL: `customers.name WITH FILL` fills from the field's values, `orders.customer_id WITH FILL FROM
customers.id` from that field's values under the statement's filters on `customers`,
`date_trunc('month', time_spine.timestamp) WITH FILL` from the time spine within the statement's bounds on it. A
`PER` fill never adds a result row; a `GROUP BY` key `WITH FILL [FROM (<query>) | FROM <field>]` does, listing every value as a
row: `GROUP BY tier_last_year WITH FILL, tier_this_year WITH FILL` is the full tier matrix.

```sql
SELECT customers.regions.name, AVG(SUM(orders.amount) PER (customers.id)) AS avg_customer_total
FROM orders GROUP BY 1
```

## CTEs, METRIC and EXTEND

CTEs and subqueries are stages; the outer statement reads their columns by name. `METRIC(<aggregate>) AS name`
makes a metric in a CTE that the outer statement computes per its own groups. `WITH EXTEND <dataset> (METRIC
name AS <aggregate>, RELATIONSHIP name TO <dataset> ON (a) = (b))` adds metrics and relationships to a dataset for
one statement, like a query object's `extensions`. `UNION`, `INTERSECT` and `EXCEPT` combine statements.

```sql
WITH per_customer AS (SELECT customers.id AS id, SUM(orders.amount) AS total FROM orders GROUP BY 1)
SELECT AVG(per_customer.total) AS avg_total FROM per_customer
```

## UNNEST

`UNNEST(<path>) AS alias` joins the rows a path reaches from a table to its left: a list field's elements, one row
each, or a relationship's rows (`UNNEST(c.orders) AS o`), with `CROSS JOIN`, `JOIN … ON` or `LEFT JOIN … ON`.

## Settings

`WITH (k = v, …)` after `ORDER BY` and `LIMIT` sets a query setting: `time_zone`, `main_time_dimension`,
`whole_periods_only`, `distinct_dimension_values`, `to_many_handling`, `variables` (`variables = (floor = 50)`),
`ontology` and `native_names`. After a select item's alias it sets item metadata: `label`, and on a
`date_trunc(…)` item `date_range`. Values are `'text'`, numbers, `TRUE`, `FALSE`, `NULL`, lists `[…]` and maps
`(k = v, …)`. `LIMIT` and `OFFSET` are clauses, never settings.

## Values

- `{name}` placeholders take `variables`, written unquoted: `WHERE orders.status = {s}` with
  `variables={"s": "paid"}`. A placeholder binds a literal of its value's type, as `$1` does: a JSON string is
  text (`"007"` included), a number or boolean itself, a list only as the whole right-hand side of `IN`. `'{s}'`
  is the text `{s}`, never a variable.
- `$1`, `$2`, … (or `?`, numbered in order; one spelling per statement) take `parameters`, a list in placeholder
  order: `WHERE orders.amount > $1` with `parameters=[50]`. A value is bound as a literal, never spliced as text.
  A statement saved as a memory or a dataset cannot hold one.
- A parameter is a JSON string, number, boolean or `null`, or a typed value `{"type": "date", "value":
  "2025-06-01"}`; the types are `date`, `time`, `timestamp` (no zone), `timestamptz` (with its offset) and
  `decimal` (its exact text). A JSON string is always text, never read as a date or a number.

## Conformance

- `conformance="slayer"` (the default) reads {{product}}'s whole superset: bare metrics, paths, `{name}`
  placeholders, query functions, `WITH (…)` settings, the extensions above, and `GROUP BY customers.*` (each
  customer's row, no column).
- `conformance="ossie"` reads Ossie Layer 2 only: a metric only under `AGG(…)`, every expression Ossie's, no
  `{name}` placeholders (pass values as `parameters`), with Ossie's error codes. On a query object it selects
  the strict Ossie Layer 3 binding, and `result_binding` names its columns: `json` (the default) by alias, else
  the whole reference; `sql` by alias, else the final identifier, names possibly repeating.

## DESCRIBE

`DESCRIBE orders` returns one row per field, then per metric, then per relationship, with the columns
`column_name`, `data_type` and `comment`. It reads no database.

## Postgres and BI spellings

BigQuery's `TIMESTAMP_TRUNC` reads as `date_trunc`, `x + n * INTERVAL '1 DAY'` as `date_add`,
`EXTRACT(DOW FROM x)` as the weekday with Sunday 0, `TO_DATE('2025-01-15', 'YYYY-MM-DD')` as the literal date.
Without a `NULLS` option NULL sorts as the largest value; `NULLS DEFAULT` sorts it last in both directions.

## Rows

Without its own `LIMIT` or `FETCH`, a statement returns at most 20 rows, with a notice; add a `LIMIT` for more.
`dry_run`, `explain`, `show_sql` and `format` shape the reply as for a query object; result columns come back
in select-list order.
`data_source` narrows the names the statement reads to the one datasource it names.
