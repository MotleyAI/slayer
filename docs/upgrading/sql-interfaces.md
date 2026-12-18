# Upgrading the SQL interfaces

Read this page if a BI tool or SQL client already queries an earlier SLayer 2 release, through the
[SQL API](../interfaces/pg-facade.md) (`slayer pg-serve`) or [Flight SQL](../interfaces/flight-sql.md). You can skip it if you only use MCP, REST or Python.

Both servers now run every data statement as [SLayer SQL](../interfaces/slayer-sql.md), the same way
`execute_slayer_sql` does. Joins of every type, subqueries, CTEs, set operators and `SELECT DISTINCT` now work. Before,
they were refused or silently dropped.

## What to do

1. **Re-sync your BI tool.** It then lists the tables under their new schemas, with the new columns and keys.
2. **Fix stored queries that use removed names.** See [What you may need to change](#what-you-may-need-to-change).
3. **Replace `TO MEASURE` with `METRIC(…)`.** The old spelling works until SLayer 3.0.

Stored queries that use the old schema names keep running, so you can do step 2 at your own pace. A re-sync does not
rewrite stored SQL.

## What changes

| Before | Now |
|--------|-----|
| Schema `public`, or the datasource's `postgres_schema`, on the SQL API | The dataset's semantic model. A dataset in no model is under its datasource's name. |
| Schema = the datasource's name, on Flight SQL | The dataset's semantic model, as on the SQL API. |
| `revenue_sum`, `row_count` and `"customers.region"` columns | Gone. Only fields and saved metrics are columns. |
| `INFORMATION_SCHEMA.METRICS`, `INFORMATION_SCHEMA.DIMENSIONS` | Gone. |
| `column_kind` is `DIMENSION` or `METRIC` | `column_kind` is `FIELD` or `MEASURE`. A measure's `data_type` ends in ` MEASURE`. |
| An unaliased select item | It is named as written: `SELECT job, COUNT(*) …` returns `job` and `COUNT(*)`. |
| `SELECT *` returns the fields | It returns the fields, then the measures. See below. |
| No primary or foreign keys | Keys are listed. See below. |
| `<expr> TO MEASURE AS name` | `METRIC(<expr>) AS name`. The old spelling warns. |

A saved dataset metric is still a column of its table. It is a measure: read it with `AGG(<measure>)`. Under the
default `slayer` conformance, naming it works too.

## What you may notice

- **Old schema names still work.** `"public"."orders"` reads the same dataset as before. If a semantic model of that
  name exists, the model is read instead.
- **An old schema name can be ambiguous.** Two datasources may each hold a table of that name under the old schema.
  Without a [datasource priority](../configuration/datasources.md#manage-datasources) to choose, the statement is refused. Name the table through
  its model's schema.
- **A `BETWEEN` on a time column is a plain filter.** `WHERE ordered_at BETWEEN '2024-01-01' AND '2024-12-31'`
  returns the same rows. If your code inspected the translated query, look in its filter, not in a `date_range`.
- **Primary and foreign keys are listed.** `pg_catalog`, `information_schema` and Flight SQL's key commands list a
  primary key for each dataset that marks `primary_key` fields. They list a foreign key for each relationship that
  pairs exactly the key it references. Metabase, Superset and Tableau then offer those joins. The `RELATIONSHIP`
  constraints are listed as before.
- **Flight SQL binds parameters.** Its `GetSqlInfo` answer now has the shape the Flight SQL specification defines.

### A top-level `SELECT *` returns the measures

Under the default `slayer` conformance, a top-level `SELECT *` or `<relation>.*` reads as its explicit list. That is
the relation's fields, then its measures, each evaluated as a bare measure is.

```sql
SELECT * FROM jaffle_shop.orders
```

| Before | Now |
|--------|-----|
| The fields of `orders` only. | The fields, then `total_revenue`, `order_count` and the other measures. Rows whose fields repeat become one row. |

BI tools send a star for discovery, such as `WHERE 1=0` or `LIMIT 0`, and to wrap Custom SQL. They now see the
measures there. To keep the old shape, list the fields.

## What you may need to change

| You wrote | Write now |
|-----------|-----------|
| `SELECT revenue_sum FROM orders` | `SELECT SUM(revenue) FROM orders` |
| `SELECT row_count FROM orders` | `SELECT COUNT(*) FROM orders` |
| `SELECT "customers.region" FROM orders` | `SELECT customers.region FROM orders` |
| `SELECT * FROM INFORMATION_SCHEMA.METRICS` | `DESCRIBE <relation>`, or `information_schema.columns` where `column_kind = 'MEASURE'` |
| `WHERE column_kind = 'METRIC'`, `'DIMENSION'` | `WHERE column_kind = 'MEASURE'`, `'FIELD'` |
| `"public"."orders"`, when it is refused as ambiguous | `<model>.orders` |
| A result column read by its generated name | An alias: `COUNT(*) AS orders` |
| `<expr> TO MEASURE AS name` | `METRIC(<expr>) AS name` |

`TO MEASURE` still works, with a deprecation warning, until SLayer 3.0. Under the `ossie-l2` conformance it is refused.

### Flight SQL: the dbt Semantic Layer stand-in is removed

Flight SQL is now a plain Flight SQL endpoint.

- The `environmentId` connection parameter is no longer read.
- The connector recipes for the dbt Semantic Layer JDBC driver are gone, with the names they relied on. Connect with
  an ADBC or Arrow Flight SQL JDBC driver instead. See [Flight SQL](../interfaces/flight-sql.md).

## Rolling back

Nothing on this page changes your store. To go back, run the earlier release and re-sync your BI tool. If you also
upgraded your store, see [Rolling back](stored-format.md#rolling-back).
