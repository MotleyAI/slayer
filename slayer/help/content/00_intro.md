# {{product}} — conceptual help

{{product}} is a semantic layer for AI agents: describe the data you want — **metrics**, **dimensions**,
**filters** — and {{product}} writes and runs the SQL, joins included. The `query` tool takes a query object
([help:json_queries](help:json_queries)) or a SLayer SQL statement ([help:sql_queries](help:sql_queries)).

One question is one query. A single query puts several grains on one row (a share of its group's total, the
region total next to each city), ranks and keeps the top N per group, compares periods, nests aggregates and
aggregates joined datasets without double counting. Never split an answer into several queries or combine
their results yourself.

```json flavor:json
{"population": "orders", "dimensions": ["customers.regions.name"],
 "metrics": [{"metric": "sum(orders.amount) / sum(orders.amount, partition_by=[])", "alias": "share"}]}
```

```sql flavor:sql
SELECT customers.regions.name, SUM(orders.amount) / SUM(SUM(orders.amount)) OVER () AS share
FROM orders GROUP BY 1
```

## Judgment calls the tool docs can't make for you

1. **Choose the population deliberately.** The population decides which rows exist in the result. Rooted at
   `orders` and enriched from `customers`, customers without orders are absent; rooted at `customers` they
   appear. Omit it and the rows are every dimension combination some metric's rows reach, reported back.
2. **Check a field before trusting it.** `inspect` it with `compact=false` and read `Description:` and
   `Sample values:`. If the samples are all NULL or not what the name suggests, it is the wrong field.
3. **Count rows with `count(<dataset>.*)`** (`count(orders.*)`), never by counting a key field.
4. **Start every reference at its dataset and write no joins.** `orders.amount`, `orders.revenue` (a saved
   metric), `customers.regions.name`: the engine routes each to the population. A bare name is an alias of the
   query, else a model-scoped metric of a semantic model ([help:datasets](help:datasets)).
5. **Group by readable labels.** Group by a name (`customers.regions.name`), never by an id alone unless ids
   are asked for; when a name may repeat (people, products), by its dataset's rows (`customers.*`) and the
   name.
6. **Return only the columns asked for.** Sort by a value without returning it. Add a limit for a top N, and
   for a list asked for in full, one covering it: without a limit a response stops at 20 rows.

## Deep dives

Read several at once with `inspect(reference=["help:<topic>", ...], entity_type="help")`; list them all with
`inspect(entity_type="help")`:

- [help:json_queries](help:json_queries) — the query object: stages, set queries, refinement, extensions,
  joined populations, raw rows, variables.
- [help:sql_queries](help:sql_queries) — the SLayer SQL statement: `FROM`, metrics, CTEs, `EXTEND`, values,
  parameters, conformance.
- [help:aggregations](help:aggregations) — every aggregation, empty-input values, `partition_by`, `window`,
  nesting.
- [help:transforms](help:transforms) — every transform, the time axis, ranking.
- [help:time](help:time) — time points, `date_range` and look-back, running totals, time zones.
- [help:relationships](help:relationships) — dotted paths, choosing the root, joined aggregates, anti-joins.
- [help:workflow](help:workflow) — method, filter literals, verifying a result, error decoder.
- [help:datasets](help:datasets) — authoring datasets: fields, saved metrics, semantic models, relationships,
  filters, query-backed datasets.
