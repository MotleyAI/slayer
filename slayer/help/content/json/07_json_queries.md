# JSON queries

A query object describes the result: `population`, `dimensions`, `time_dimensions`, `metrics`, `filters`,
`order`, `limit`. Each field's description in the `query` tool's schema holds its syntax; this topic holds the
shapes around them.

## Shapes

The `query` tool's `query` argument is one of:

- a query object;
- a list of query objects (stages), the last one returned;
- the name of a saved query-backed dataset, with an optional `refine`.

## Refinement

`refine` merges extra dimensions, time dimensions, metrics, filters, order, limit and settings into a saved
query-backed dataset's final stage when it runs by name, each written as in a query object:
`query(query="monthly_revenue", refine={"dimensions": ["orders.status"]})`. With any other `query` it is
ignored, with a warning.

## Names

Every alias, computed dimension name and time dimension name (and an unaliased entry's result key, such as
`orders.amount_sum`) reads in every position of its query: other metrics (`qty / n`, transforms included),
dimensions, filters, order keys and `partition_by=`, in any declaration order. A time dimension's name reads its
bucket. An entry never reads its own name, and names reading each other in a cycle are refused. Always alias a
conditional aggregate.

## Stages

One stage already does top N per group (a filter on `rank(...)`), shares and totals (`partition_by=`) and
averages of per-entity totals (a nested aggregate). A filter on a transform's value applies after it, which is
computed over every row the other filters keep. A stage is needed only to drop rows a cross-row value must still
see, or to join or reuse a whole result: a row filter or `date_range` applies before a running total, `lag` /
`lead`, `rank`, `ntile`, `consecutive_periods` or a `partition_by=` total (`change`, `change_pct`, `time_shift`
and `window=` still read past `date_range` or a filter on their own time dimension). Compute the value in an
inner stage and filter in the outer one.

Every stage but the last carries a `name`; later stages name it as `population` (or reach it through an
extension's relationship). A stage name shadows a saved dataset of the same name inside its list; a stage sees
only what its source defines or an earlier stage returned.

An outer stage reads the inner result's columns through the stage's name: `running.<column>`. A column is the
inner key without the inner population, dotted paths flattened to `__`: in a stage over `orders`,
`customers.regions.name` is `running.customers__regions__name` and `orders.status` is `running.status`; an alias
is its own name. A stage keeps the relationships of the keys it outputs.

```json
[
  {"name": "per_customer", "population": "orders", "dimensions": ["customers.id"],
   "metrics": [{"metric": "sum(orders.amount)", "alias": "total"}]},
  {"population": "per_customer", "metrics": ["avg(per_customer.total)"]}
]
```

A stage listing raw rows carries its population's metrics: `s.sum_amount` for a metric of its dataset, each
counted over the rows the stage returns.

## Set queries

A stage `{"operation": "union", "inputs": ["a", "b"]}` combines the rows of other named stages, left to right:
`union`, `intersect` or `except`, with `"all": true` to keep duplicates. Its columns are the first input's.

```json
[
  {"name": "paid", "population": "orders", "dimensions": ["customers.name"], "filters": ["orders.status = 'paid'"]},
  {"name": "open", "population": "orders", "dimensions": ["customers.name"], "filters": ["orders.status = 'open'"]},
  {"operation": "intersect", "inputs": ["paid", "open"]}
]
```

## Extensions

`extensions` adds query-scoped metrics and relationships to a dataset the query reads (its population, a joined
dataset or a stage), at most one entry per dataset, visible only in this query object. A metric's `expression`
reads like a query's metrics. A relationship repeating a stored one, in either
direction, is that edge; `"join_type": "inner"` keeps only the rows with a match and never multiplies rows.

```json
{"population": "orders", "dimensions": ["customers.name"], "metrics": ["customers.credit_total"],
 "extensions": [{"dataset": "customers", "metrics": [{"name": "credit_total", "expression": "sum(customers.credit)"}]}]}
```

## Joined population

`population` may join datasets and stages the way SQL's `FROM` does, `{"dataset", "alias", "joins"}`, each join
`{"type", "dataset", "alias", "on"}` (types `inner`, `left`, `right`, `full`, `cross`; `on`, `using` or
`"natural": true`; `unnest` reads a path's rows). References start at an alias. An aggregation
(`sum(o.amount)`) or a metric counts each row of the aliases it reads once per result row, however often the
join repeats it, so a join never inflates it; a count that names no alias counts the joined rows. Prefer
relationships when the model declares them; join for what no relationship expresses (a self-join, a range
condition, a right or full join). The population `{"dataset": "orders", "alias": "o", "joins": [{"type":
"inner", "dataset": "customers", "alias": "c", "on": "o.customer_id = c.id"}]}` reads `c.name` and
`sum(o.amount)`.

## Rows

A dimension `customers.*` groups by each customer's primary key (hidden fields included) and shows no
column: `"dimensions": ["customers.*", "customers.name"]` keeps two customers of one name apart. It
takes no alias or label, and a query needs another dimension or a metric to show.

A query with dimensions only returns distinct combinations; `distinct_dimension_values: false` returns one row
per record (no metrics; a dimension the population reaches over a fanning hop raises
`DistinctDimensionValuesError`). For rows plus a count, keep the default and add `count(<dataset>.*)`. Without a
`limit` the MCP response stops at 20 rows with a notice; for a longer list set a `limit` covering it.

## Every value as a row

A dimension `fill(k)` lists every value of `k` as a row, `fill(k, V)` every value of the field `V`: two filled tiers
give the full matrix, an empty cell reading the empty value (0 for counts; `coalesce(sum(x), 0)` for another).
A row the query has without `fill` is kept. Filters on `V`'s dataset restrict the values; metric filters, order,
limit and transforms apply over the filled rows.

## Functions

Conditions and expressions take one portable function library, the same on every database that translates it
(others refuse the function at plan time): strings, math, regex (`regexp_like(x, 'p')`, `x ~ 'p'`), Ossie's
spellings (`IF`, `NVL`, `NVL2`, `ZEROIFNULL`, `CHARINDEX`, `TO_DATE`), JSON (`json_value(x, '$.a' RETURNING INT)`,
`x ->> 'a'`), lists (`contains`, `contains_any`, `contains_all`, `length`). Text compared with a number reads as a
number. `starts_with`, `ends_with`, `contains`, `replace` and the `split_part` delimiter match literally and
case-sensitively. Casts: `CAST(x AS INT)` or `x::INT`; `TRY_CAST(x AS INT)` gives NULL where a value does not
convert (refused to a number on MariaDB and MySQL before 8.0).

## Variables

`{name}` placeholders in conditions, expressions and `date_range` bounds take values from the tool's
`variables`, a stage's own `variables`, the outer query's `variables` (when a saved query-backed dataset is its
population), or the saved dataset's defaults, in that order. A placeholder binds a literal value only: its text
inside quotes (`'{s}'`), a number, numeric string or boolean in a bare slot, a list as the whole right-hand side
of `IN` (`orders.status in ({statuses})`) or as a list-function argument. A placeholder where a name belongs is an
error. A `date_range` bound takes the value's text unquoted (`["{start}", "{end}"]`).

## Concept queries

With `ontology` set to a stored ontology, a query reads its concepts and relationships instead of datasets:
`{"ontology": "Flights", "dimensions": ["Flight.operated_by.name"], "metrics": ["count(Flight.*)"]}`. Inspect
the ontology to list its concepts; a query reading a member whose rule SLayer does not evaluate fails with its
reason.

## Debugging

`show_sql=true` returns the SQL with the rows and `dry_run=true` only the SQL.
`explain=true` returns the plan the database makes for the generated SQL.
