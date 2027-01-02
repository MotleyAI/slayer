# SLayer SQL

SLayer SQL is the SQL that SLayer reads. You write a `SELECT` over your datasets, as if they were tables. SLayer turns
it into a query, runs it on your database and returns the rows.

BI tools and SQL clients send SLayer SQL and get rows back. They connect to [`slayer pg-serve`](pg-facade.md) over
the Postgres protocol, or to [`slayer flight-serve`](flight-sql.md) over Arrow Flight SQL. Your agent usually sends
JSON [queries](../concepts/queries.md) through MCP, but it can send a statement too, in the `query` tool's `sql`
argument.

!!! example "What it looks like"

    ```sql
    SELECT status, AGG(total_revenue) AS revenue, COUNT(*) AS orders
    FROM jaffle_shop.orders
    GROUP BY status
    ORDER BY status;
    ```

    | status | revenue | orders |
    |--------|---------|--------|
    | cancelled | 92078.95 | 8300 |
    | completed | 2725433.72 | 247716 |
    | refunded | 212185.13 | 19149 |

    `total_revenue` is a metric saved on the `orders` dataset. `AGG` computes it for each group.

## The parts

- **Tables** are [datasets](../concepts/datasets.md), named `<semantic model>.<dataset>` or `<datasource>.<dataset>`,
  such as `jaffle_shop.orders`. One statement reads one datasource.
- **Columns** are the dataset's fields, then its metrics.
- **Measures** are the metric columns. `AGG(total_revenue)` computes one for each group.
- **Paths** read a related dataset's field with no join: `stores.name` in a statement over `orders`.
- **Query functions** from JSON queries work too, such as `cumsum` and `change`.
- **Settings** go at the end in `WITH (…)`, such as `WITH (time_zone = 'UTC')`.

The rest is ordinary SQL: joins, subqueries, CTEs, `UNION` and grouping sets.

## Examples

Every example runs on the bundled demo, started with `slayer pg-serve --demo`.

### Follow a relationship

`stores.name` follows the relationship from orders to stores. You write no join.

```sql
SELECT stores.name AS store, AGG(total_revenue) AS revenue
FROM jaffle_shop.orders GROUP BY 1 ORDER BY 1;
```

| store | revenue |
|-------|---------|
| Brooklyn | 1454657.9 |
| Chicago | 149107.18 |
| Philadelphia | 1303962.44 |
| San Francisco | 121970.28 |

### Count each row once over a join

An order has many items. `SUM` adds each order's total once per item, as in SQL. `AGG` counts each order once. It
takes a measure, or an aggregate written out.

```sql
SELECT SUM(o.order_total) AS summed, AGG(SUM(o.order_total)) AS counted_once, AGG(o.total_revenue) AS revenue
FROM jaffle_shop.orders AS o JOIN jaffle_shop.items AS i ON i.order_id = o.id;
```

| summed | counted_once | revenue |
|--------|--------------|---------|
| 8082959.19 | 3029697.8 | 3029697.8 |

The response has a `repeated_rows` warning for `summed`. It names the join that may repeat the rows, and the fix:
`AGG(SUM(o.order_total))`. `MIN`, `MAX`, `COUNT(DISTINCT …)` and `COUNT(*)` get no warning. Neither does a join that
matches at most one row, such as a join to a primary key. Add `WITH (to_many_handling = 'error')` to refuse the
statement instead.

A path reads another dataset's rows, such as `c.orders.amount` for a `customers c` table. An aggregate over it goes
inside `AGG`: `AGG(SUM(c.orders.amount))` adds each order once. You can also add `CROSS JOIN UNNEST(c.orders) AS o`
and write `SUM(o.amount)`. A plain `SUM(c.orders.amount)` is refused, with or without a join.

### Totals with `ROLLUP`

The last row is the total over all stores.

```sql
SELECT stores.name AS store, AGG(order_count) AS orders
FROM jaffle_shop.orders GROUP BY ROLLUP (stores.name) ORDER BY 1 NULLS LAST;
```

| store | orders |
|-------|--------|
| Brooklyn | 132830 |
| Chicago | 13348 |
| Philadelphia | 118138 |
| San Francisco | 10849 |
| | 275165 |

### Define a metric in the statement

`METRIC(…)` makes a new measure in a CTE. The outer `SELECT` computes it per group.

```sql
WITH per_store AS (
  SELECT stores.name AS store, METRIC(AGG(total_revenue) / AGG(order_count)) AS aov
  FROM jaffle_shop.orders
)
SELECT store, ROUND(AGG(aov), 2) AS aov FROM per_store GROUP BY store ORDER BY store;
```

| store | aov |
|-------|-----|
| Brooklyn | 10.95 |
| Chicago | 11.17 |
| Philadelphia | 11.04 |
| San Francisco | 11.24 |

### Running total by month

`date_range` picks the months. `cumsum` adds up the months so far.

```sql
SELECT date_trunc('month', ordered_at) AS month WITH (date_range = 'last 3 months'),
       AGG(total_revenue) AS revenue, cumsum(total_revenue) AS running
FROM jaffle_shop.orders GROUP BY 1 ORDER BY 1;
```

| month | revenue | running |
|-------|---------|---------|
| 2026-09-01 | 237808.85 | 237808.85 |
| 2026-10-01 | 204491.65 | 442300.5 |
| 2026-11-01 | 207829.19 | 650129.69 |

Your months and numbers depend on the day you built the demo.

### Pass a value

A `{name}` takes its value from `variables` in the statement's settings.

```sql
SELECT status, AGG(order_count) AS orders FROM jaffle_shop.orders
WHERE order_total > {floor} GROUP BY status ORDER BY status
WITH (variables = (floor = 50));
```

A saved query takes its variables the same way: end the statement that reads it with `WITH (variables = (...))`.

| status | orders |
|--------|--------|
| cancelled | 178 |
| completed | 4839 |
| refunded | 412 |

## Reference

### Where it runs

| Interface | How |
|-----------|-----|
| [MCP](../reference/mcp.md#query) | The `query` tool's `sql` argument, in place of `query`, with `parameters` and `data_source`. |
| [REST](../reference/rest-api.md#post-sql) | `POST /sql` with `{"sql": ..., "parameters": [...]}`. |
| [CLI](../reference/cli.md) | `slayer query --sql "<statement>"`, `--sql @file` or `--sql -`, with `--parameters`. |
| [CLI, no store](compile.md) | `uvx --from motley-slayer slayer compile --model <document> --dialect <type> --sql "<statement>"` prints the SQL. |
| [Python](../reference/python-client.md#slayer-sql-from-python) | `client.execute_slayer_sql_sync(text)` or `engine.execute_slayer_sql_sync(text)`. |
| [SQL API](pg-facade.md) | `slayer pg-serve`. Any Postgres client or BI tool. |
| [Flight SQL](flight-sql.md) | `slayer flight-serve`. ADBC and Flight SQL JDBC drivers. Results are Arrow tables. |

Use the SQL API for BI tools and Postgres clients. Use Flight SQL when your tool reads Arrow. GraphQL does not take
SLayer SQL.

Only MCP and the SQL API run a refused statement that can mean one thing alone as its fix. MCP reports it as a
`read_as` warning, the SQL API as a NOTICE with SQLSTATE `01P01`.

### Where a query is saved

A statement also works wherever a query is saved or searched by: a memory's example query, the `query` of a search,
and the backing query of a dataset. This holds in MCP, REST, the CLI and Python. SLayer stores the JSON query the
statement becomes, and the statement as you wrote it beside it.

- A saved statement cannot hold `$1` or `?`: write the value in, or use a `{name}` variable.
- A memory holds one query: a `SELECT` without CTEs or `UNION`. A dataset takes CTEs as its stages.
- A dataset keeps the keys its statement keeps. `SELECT c.month, c.region, c.target FROM cells c` keeps the key
  `[month, region]` of `cells`. A `LEFT JOIN` to a CTE grouped by those columns keeps it too. See
  [query-backed datasets](../concepts/datasets.md#query-backed-datasets).
- An MCP server started with `--flavor sql` shows a saved statement in `inspect` and `search` exactly as written.
  A query saved as JSON is shown as the statement it reads as, or as JSON when it has no statement form.
- The JSON query is what runs. When the statement no longer converts to it, for example after a dataset it reads
  changed, `inspect` and `search` add a warning. Save the statement again to fix it.
- Saving JSON stages alone drops the stored statement. Giving both is refused unless the statement converts to them.
- REST, the CLI and Python return the statement as `source_statement` on a dataset and `query_statement` on a memory
  search hit.

### Values for placeholders

Over JSON, through MCP, REST, the CLI's `--parameters` and the Python client over a URL, each `$1` or `?` value is a
JSON string, number, boolean or `null`. A JSON string is always text. For other types, send a typed value:

```json
[{"type": "date", "value": "2024-01-01"}, {"type": "decimal", "value": "19.99"}]
```

| `type` | `value` |
|--------|---------|
| `date` | An ISO date. |
| `time`, `timestamp` | An ISO time or timestamp, without a zone. |
| `timestamptz` | An ISO timestamp with its zone offset. |
| `decimal` | The number's exact digits. |

The Python client sends a `date`, `time`, `datetime` or `Decimal` as its typed value for you.

### Names

| Name | What it reads |
|------|---------------|
| `jaffle_shop.orders` | The dataset `orders` in the semantic model `jaffle_shop`. |
| `orders` | The same, when only one semantic model has a dataset of that name. |
| `<datasource>.orders` | The same dataset, named by its datasource: the id `search` and `inspect` show. |
| `o.status` | A column of the `FROM` item with alias `o`. An alias hides the table's own name. |
| `stores.name` | A field of a related dataset. It works when either dataset has the relationship. In a join, it reads from the one table related to `stores`. Not under `ossie`. |
| `"Custom SQL Query"` | A quoted name, for an alias with any characters. |
| `AS limit` | After `AS`, any keyword but `with` is an alias. Read it back in quotes: `ORDER BY "limit"`. |

A name that starts with an alias or table of `FROM`, or is a column of one, reads as in SQL. Any other name reads as
in a JSON query. A dataset outside any named semantic model is in a model named after its datasource.

### Measures

| Form | What it does |
|------|--------------|
| `AGG(m)` | Computes measure `m` over the rows of each group, after `WHERE`. |
| `AGG(m) FILTER (WHERE …)` | Computes it over the rows that pass the condition. Not under `ossie`. |
| `METRIC(<aggregate>) AS name` | Makes a measure in a subquery or CTE, from aggregates or `AGG` calls. |
| `GROUP BY ALL` | Groups by every select item that is not a measure or an aggregate. |
| `AGG(<aggregate>)` | Counts each row of the datasets the aggregate reads once, over a join or a path: `AGG(SUM(o.order_total))`. Not under `ossie`. |
| `SUM(x)`, `COUNT(*)` and other aggregates | Work as in SQL, over the rows of `FROM`. A sum, count or average over rows a join may repeat gets a `repeated_rows` warning. One over a path is refused: write it inside `AGG`. |
| `AVG(SUM(x))`, `MAX(AGG(m))` | An aggregate over aggregates: the inner value per group, then the outer over those. Not under `ossie`. |

`AGG` takes a measure or an aggregate, not a field. Write `AGG(a) + AGG(b)`, not `AGG(a + b)`. A measure keeps its meaning through
a subquery or CTE. The subquery's `WHERE` and `LIMIT` limit the rows it computes over.

### Clauses

| Clause | Supported |
|--------|-----------|
| `FROM` | Datasets, subqueries, CTEs and [`UNNEST`](#extensions). A `SELECT` without `FROM` is allowed. |
| Joins | `INNER`, `LEFT`, `RIGHT`, `FULL` and `CROSS`, with `ON`, `USING` or `NATURAL`. |
| `WHERE`, `HAVING` | Any condition. |
| `QUALIFY` | A condition after the windows, before `DISTINCT` and `ORDER BY`. Not under `ossie`. |
| `GROUP BY` | Columns, select aliases, positions, `ALL`, `ROLLUP`, `CUBE`, `GROUPING SETS` and `()`. |
| `GROUPING(k, …)` | A bitmask of the keys a row's grouping set leaves out. |
| `ORDER BY` | Aliases, columns and positions, with `ASC`, `DESC`, `NULLS FIRST`, `NULLS LAST` or `NULLS DEFAULT`. |
| `LIMIT`, `OFFSET` | Also `OFFSET m LIMIT n` and `FETCH FIRST n ROWS ONLY`. |
| `DISTINCT` | On the select list. |
| Set operators | `UNION`, `INTERSECT` and `EXCEPT`, each with `ALL` or `DISTINCT`. |
| Subqueries | As a value, and in `IN`, `NOT IN`, `EXISTS`, `ANY`, `SOME` and `ALL`. They can read the outer query. |
| `DESCRIBE <table>` | Lists the fields, then the measures, then the relationships. Reads no database. |
| `$1`, `?` | Placeholders for values the client sends. One spelling per statement. |
| `{name}` | A variable, filled from `variables`. Write it unquoted: `'{name}'` is text. |

`NULLS DEFAULT` sorts NULLs as a JSON query does: last in both directions. Without a `NULLS` option, NULL is the
largest value.

### Postgres and BI spellings

BI tools write some things their own way. SLayer reads these as you would expect:

| Written | Read as |
|---------|---------|
| `timestamptz '…'`, `timestamp with time zone '…'` | A timestamp with a time zone. |
| `TIMESTAMP_TRUNC(x, MONTH)` | `date_trunc('month', x)`. |
| `TO_DATE('2024-01-15', 'YYYY-MM-DD')`, `TO_TIMESTAMP(…)` | The literal date or timestamp. ISO formats only. |
| `EXTRACT(DOW FROM x)` | The weekday, Sunday = 0. |
| `EXTRACT(EPOCH FROM x)` | Seconds since 1970. |
| `x + n * INTERVAL '1 DAY'` | `date_add(x, n, 'day')`. |
| `$$…$$` | A string. |

### Conformances

A conformance sets which rules a statement follows. SLayer SQL follows Ossie Layer 2: SQL plus measure columns.

| Conformance | What it accepts |
|-------------|-----------------|
| `slayer` | The default. Layer 2, plus the shortcuts below and the [extensions](#extensions). |
| `ossie` | Layer 2 only. Each shortcut and extension is refused, with the reason. |

MCP, REST, the CLI and Python take a `conformance` argument. The SQL API sets it with `SET slayer.conformance`,
Flight SQL with a header. The shortcuts under `slayer`:

| Shortcut | Read as |
|----------|---------|
| A bare measure, such as `SELECT status, total_revenue … GROUP BY status` | `AGG(total_revenue)`. |
| A select item reading a column outside the `GROUP BY` keys | A grouping key. |
| `GROUP BY customers.*` | Groups by each customer's row, its primary key, and shows no column. |
| `SELECT *` | The fields, then the measures. |
| `DISTINCT` over measures | The measures are computed first. |
| `FILTER (WHERE …)` on a measure | The measure, over the rows that pass. |
| A measure in `WHERE` | A condition on the groups, like `HAVING`. |
| A select alias in `WHERE` or `HAVING` | The aliased item. |
| Paths, `count(orders.*)`, `{variables}`, query functions, window functions, model metrics | As in a JSON query. |
| An aggregate with `partition_by=` | A value per row. |
| An aggregate of `partition_by=` values, named in `GROUP BY` | A grouping key. |
| A metric whose formula has no aggregate | A value per row. |
| Two unaliased CTE columns with one name, such as `orders.id` and `customers.id` | Each named as a JSON query names it: `s.id` and `s.customers__id`. |
| A statement without `FROM` | A query with no population. |

### Extensions

Extensions say what a JSON query can say and plain SQL cannot. They work under `slayer` only.

**Statement settings.** `WITH (k = v, …)` after `ORDER BY` and `LIMIT` sets the JSON query key of the same name.

| Key | What it sets |
|-----|--------------|
| `name` | The query's name. |
| `time_zone` | The time zone for dates and times. |
| `main_time_dimension` | The date that `change` and similar functions follow. |
| `whole_periods_only` | Leaves out the current, unfinished period. |
| `distinct_dimension_values` | `FALSE` returns every row. |
| `to_many_handling` | `associate` or `error`. |
| `variables` | Values for `{names}`, such as `variables = (floor = 50)`. |
| `population_inferred` | As in a JSON query. |
| `ontology` | Reads names as [concepts](../concepts/ontologies.md#queries-by-concept). |
| `native_names` | Deprecated, with no effect, until 3.0. A warning names what it used to change and how to write that. |

**Item metadata.** `WITH (…)` after a select item's alias.

| Item | Keys |
|------|------|
| A dimension | `label`. |
| A `date_trunc(…)` item | `label`, `date_range`, and `dimension = TRUE` to keep it a plain dimension. |
| A metric | `label`, `description`, `type` and `meta`. |

**`EXTEND`.** In a `WITH` list, it adds metrics and relationships to a dataset for one statement, like a JSON query's
`extensions`:

```sql
WITH EXTEND orders (METRIC biggest AS max(order_total) WITH (label = 'Largest order'))
SELECT status, AGG(orders.biggest) AS biggest FROM jaffle_shop.orders GROUP BY 1 ORDER BY 1;
```

A relationship is `RELATIONSHIP name TO dataset ON (a) = (b)`, and takes `join_type`, `cardinality`, `trusted`,
`description` and `meta`.

**`PER`.** `AVG(SUM(sal) PER (job))` takes the sum per job inside each group, then averages those sums. It is the
JSON query's `partition_by=plus(job)`. A nested `PER` adds its keys to the outer one.

```sql
SELECT deptno, AVG(SUM(sal) PER (job)) AS avg_job_payroll FROM scott_model.emp GROUP BY deptno;
```

**`WITH FILL`.** A `PER` key can fill in values that have no rows, so they count as 0 or NULL:

| Key | Fills from |
|-----|------------|
| `deptno WITH FILL FROM (SELECT deptno FROM scott_model.dept)` | The query's distinct non-NULL values. |
| `deptno WITH FILL FROM dept.deptno` | The field's values, kept by the statement's filters on its dataset. |
| `dept.deptno WITH FILL` | The field's own values. |
| `date_trunc('year', time_spine.timestamp) WITH FILL` | The time spine, within the statement's bounds on `time_spine.timestamp`. |

A `PER` fill never adds a result row. A `GROUP BY` key takes the same forms and lists every value as a row.

**`PARTITION BY EXCLUDING`.** `SUM(AGG(sum_sal)) OVER (PARTITION BY EXCLUDING job)` partitions by the statement's
groups less `job`. It works only on a window over aggregates.

**`QUALIFY`.** It filters on window values, after `HAVING`:

```sql
SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno
QUALIFY RANK() OVER (ORDER BY AGG(sum_sal) DESC) = 1;
```

**`UNNEST`.** `UNNEST(<path>) AS alias` joins the rows a path reaches from a table to its left, or from the outer
query in a subquery's `FROM`. The path can start at a dataset that such a table has a relationship with:
`FROM orders CROSS JOIN UNNEST(customers.tags) AS e`.

| Path | Rows |
|------|------|
| A list field, `UNNEST(c.tags) AS u(tag)` | One per element, NULLs left out. The column is `tag`, else the alias. |
| A relationship, `UNNEST(c.orders) AS o` | The orders of each customer, with the orders' columns. |

It joins with `CROSS JOIN`, `JOIN … ON` or `LEFT JOIN … ON`. Several arguments, `WITH ORDINALITY` and a literal list are
not supported yet.

`tags.value` also reads a list's elements, without repeating rows: beside it `COUNT(*)` counts rows, where after
`UNNEST` it counts elements. It is not read under `ossie`.

**Values** in `WITH (…)` are `'text'`, numbers, `TRUE`, `FALSE`, `NULL`, lists `[…]` and maps `(k = v, …)`.

### Result columns

| Column | Name |
|--------|------|
| With an alias | The alias. |
| A plain reference, such as `AGG(total_revenue)` | Its last part: `total_revenue`. |
| Anything else | Its text. |
| A repeated name | Gets a suffix: `status`, `status_1`. |

Columns come back in select-list order.

### Python functions

To run SLayer SQL from Python, see
[SLayer SQL from Python](../reference/python-client.md#slayer-sql-from-python).

## Worth knowing

- **A rollup total is computed from the rows,** not averaged from the group values.
- **`SUM`, `MIN` and `MAX` over a decimal field keep every digit.** `AVG` returns a float.
- **Through MCP, a statement without its own `LIMIT` returns 20 rows.** A warning says when there are more. A reply
  over 20,000 characters is cut by whole rows, even with a `LIMIT`.
- **A window over aggregates sees only the groups `HAVING` keeps,** and every grouping set's rows together.
- **A look-back still reads rows `WHERE` drops.** `change(m)` with `WHERE` from 1981 on compares 1981 with 1980.

## See also

- [SQL API](pg-facade.md) and [Flight SQL](flight-sql.md): the servers that take SLayer SQL.
- [Queries](../concepts/queries.md): the JSON query each statement becomes.
- [Ossie compliance](ossie-compliance.md): what SLayer supports of Ossie.
