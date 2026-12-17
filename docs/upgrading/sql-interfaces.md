# Upgrading the SQL interfaces

The [SQL API](../interfaces/pg-facade.md) (Postgres wire) and [Flight SQL](../interfaces/flight-sql.md) now read every
data statement as [SLayer SQL](../interfaces/slayer-sql.md), the same way `execute_slayer_sql` does. Joins of every
type, subqueries, CTEs, set operators and `SELECT DISTINCT` work where they were refused or silently dropped before.
Six things changed for existing clients.

## Tables are listed under their model's schema

A relation's schema is now its semantic model's name (the datasource's name for datasets belonging to no model). It was
`public` or the datasource's `postgres_schema` on the SQL API, and the datasource's name on Flight SQL.

- **Stored queries keep running.** The earlier schema names still resolve in statements: `"public"."orders"` reads
  the same dataset as before, unless a model of that name exists (the model is then read). One exception: when two
  datasources each hold a table of that name under the earlier schema and no
  [datasource priority](../concepts/datasets.md) chooses between them, the statement is refused as ambiguous. Name the
  table through its model's schema in the stored query; re-syncing does not rewrite stored SQL.
- **Re-sync your BI tool** to see the tables under the new schemas.

## Generated metric columns and the registries are gone

Columns named for a field and an aggregation (`revenue_sum`), `row_count`, and quoted dotted joined columns
(`"customers.region"`) are no longer listed or resolved. `INFORMATION_SCHEMA.METRICS` and
`INFORMATION_SCHEMA.DIMENSIONS` no longer exist.

| Before | Now |
|---|---|
| `SELECT revenue_sum FROM orders` | `SELECT SUM(revenue) FROM orders` |
| `SELECT row_count FROM orders` | `SELECT COUNT(*) FROM orders` |
| `SELECT "customers.region" FROM orders` | `SELECT customers.region FROM orders` |
| `SELECT * FROM INFORMATION_SCHEMA.METRICS` | `DESCRIBE <relation>`, or `information_schema.columns` where `column_kind = 'MEASURE'` |

A saved dataset metric is still a column of its table: a measure, evaluated with `AGG(<measure>)` or, under the
default conformance, by naming it.

`information_schema.columns.column_kind` now reads `FIELD` or `MEASURE` (it read `DIMENSION` or `METRIC`), and a
measure's `data_type` ends in ` MEASURE`.

## Unaliased result columns are named as written

An unaliased select item is named as SLayer SQL names it: `SELECT job, COUNT(*) …` returns the columns `job` and
`COUNT(*)`. Alias an item to fix its name.

## A `BETWEEN` on a time column is a plain predicate

`WHERE ordered_at BETWEEN '2024-01-01' AND '2024-12-31'` returns the same rows as before. It is no longer turned into
a time dimension's `date_range`; code that inspected the translated query for one reads the statement's filter instead.

## Flight SQL: the dbt Semantic Layer stand-in is removed

Flight SQL is a plain Flight SQL endpoint. The `environmentId` connection parameter is no longer read, and the
connector recipes for the dbt Semantic Layer JDBC driver are gone with the names they relied on. Flight SQL now binds
parameters, and its `GetSqlInfo` answer has the shape the Flight SQL specification defines.

## A top-level `SELECT *` returns measure columns

Under the default `slayer` conformance, a top-level `SELECT *` (or `<relation>.*`) reads as its explicit list: the
relation's fields, then its measure columns, each measure evaluated as a bare measure is. `SELECT * FROM jaffle_shop.orders`
now returns `total_revenue`, `order_count` and the other measures after the fields. Over a relation with measures the
statement is grouped by every field, as the explicit list is, so rows whose fields repeat collapse into one. BI tools
send a star for discovery (`WHERE 1=0`, `LIMIT 0`) and to wrap Custom SQL, and now see the measures there. List the
fields to keep the old shape.

## Primary and foreign keys are listed

`pg_catalog`, `information_schema` and Flight SQL's key commands now list a primary key for each dataset that marks
`primary_key` fields, and a foreign key for each relationship that pairs exactly the key it references. BI tools that
read keys (Metabase, Superset, Tableau) offer those relationships as implicit joins. The `RELATIONSHIP` constraints are
listed as before.

## `TO MEASURE` is deprecated

`<expr> TO MEASURE AS name` still works, with a deprecation warning, and is removed in SLayer 3.0. Write
`METRIC(<expr>) AS name` instead. Under the `ossie-l2` conformance it is refused.
