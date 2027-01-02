# Upgrading SLayer SQL names and paths

Read this page if you have SLayer SQL statements from SLayer 2.7 or earlier that aggregate over a path, such as
`SUM(stores.tax_rate)` in a statement over `orders`, or that set `native_names`. You can skip it if you only send JSON
queries.

## What to do

1. **Wrap each plain aggregate over a path in `AGG`.** The refusal names the statement's fix.
2. **Drop `native_names`.** It no longer changes any result.

A saved statement that aggregates over a path fails until you change it. Nothing in your store is rewritten.

## What changes

| Before | Now |
|--------|-----|
| `SUM(stores.tax_rate)` over `orders` counts each store once. | Refused. `AGG(SUM(stores.tax_rate))` returns the old value. |
| `SUM(c.orders.amount)` over a join is refused. | Still refused, with the same fix. |
| `WITH (native_names = TRUE)` reads every name as a JSON query does. | No effect, with a deprecation warning until 3.0. |
| `SET slayer.native_names = on` on the SQL API | No effect, with a deprecation warning until 3.0. |
| `WITH (ontology = …)` needs `native_names = TRUE`. | It works on its own. |

## What you may notice

- **Each name has one reading.** A name that starts with an alias or table of `FROM`, or is one of its columns, reads
  as in SQL. Any other name reads as in a JSON query.
- **The `native_names` warning tells you what to write.** It names each part of the statement the key used to read
  differently, and how to spell it now.
- **To count the rows a path reaches as rows, unnest it.** Write `CROSS JOIN UNNEST(c.orders) AS o`, then
  `SUM(o.amount)`.
