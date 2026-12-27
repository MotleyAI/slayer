# Queries

## Shapes

The `query` tool takes one of:

- a query object: `population`, `dimensions`, `time_dimensions`, `metrics`,
  `filters`, `order`, `limit`, ... (the fields' descriptions hold the syntax);
- a list of query objects (stages), the last one returned;
- the name of a saved query-backed dataset, with `refine` merging extra dimensions,
  metrics, filters, order or limit into its final stage:
  `query(query="monthly_revenue", refine={"dimensions": ["orders.status"]})`.

## Names

Every alias, computed dimension name and time dimension name (and an unaliased entry's
result key, such as `orders.amount_sum`) reads in every position of its query: other
metrics (`{"metric": "qty / n", "alias": "qty_per_order"}`, transforms included), dimensions,
filters, order keys and `partition_by=`, in any declaration order. A time dimension's name
reads its bucket. An entry never reads its own name, and names reading each other in a
cycle are refused.

## Stages

Every stage but the last carries a `name`; later stages name it as `population`
(or reach it through an inline extension's relationship). A stage name shadows a saved dataset of the
same name inside its list. Define before you reference: a stage sees only what its
source defines or an earlier stage returned.

An outer stage reads the inner result's columns through the stage's name:
`running.<column>`. A column is the inner key without the inner population, dotted
paths flattened to `__` (in a stage over `orders`, `customers.regions.name` is
`running.customers__regions__name` and `orders.status` is `running.status`); an alias is
its own name. Select the columns the outer stage needs, display names included, in the
inner stage. A stage keeps the relationships of the keys it outputs unchanged: grouped
by `orders.customer_id`, a later stage reads `customers.region` with no relationship
declared.

A stage listing raw rows carries its population's metrics: `s.sum_sal` for a metric of
its dataset, `s.m.sum_sal` through alias `m` of a joined population, each counted over the
rows the stage returns.

## Joined population

`population` may join datasets and stages the way SQL's `FROM` does:
`{"dataset": "emp", "alias": "e", "joins": [{"type": "inner", "dataset": "emp", "alias": "m",
"on": "e.mgr = m.empno"}]}` (types `inner`, `left`, `right`, `full`, `cross`; `on`, `using`
or `natural: true`). References start at an alias (`e.job`, `m.dept.dname`). Two counting rules:
an aggregation over joined fields (`sum(m.sal)`) counts the joined rows, a row the
join repeats counted each time; a metric through an alias (`m.sum_sal`) counts each of that
alias's rows once per result row, so a self-join never inflates it. Prefer relationships when the
model declares them; join in `population` for what no relationship expresses (a self-join, a
range condition, a right or full join).

## Rows

A dimension `customers.*` groups by each customer's primary key (hidden fields included) and shows no
column: `"dimensions": ["customers.*", "customers.name"]` keeps two customers of one name apart. It
takes no alias or label, and a query needs another dimension or a metric to show.

A query with dimensions only returns distinct combinations; set
`distinct_dimension_values: false` for raw rows (no metrics allowed; a dimension the population
reaches over a fanning hop, or one with neither a declared cardinality nor a covering unique key,
raises `DistinctDimensionValuesError`). Without a
`limit`, the MCP response stops at 20 rows with a notice; for a longer list set a
`limit` that covers it. Use `limit` for top N, never to cut a list asked for in full.

## Functions

Conditions and expressions take one portable library with the same meaning on every
database that translates it (others refuse the function at plan time): strings (`left`, `split_part`, `concat_ws`, ...), math (`div`, `atan2`, ...),
regex (`regexp_like(x, 'p')`, `x ~ 'p'`, `regexp_extract`, `regexp_replace`, `regexp_count`), Ossie's spellings
(`IF`, `NVL`, `NVL2`, `ZEROIFNULL`, `CHARINDEX`, `TO_DATE`, `EXTRACT(DAYOFWEEK FROM x)` = ISO day), JSON
(`json_value(x, '$.a' RETURNING INT)`, `x ->> 'a'`), lists (`contains(tags, 'x')`,
`contains_any(tags, ['x', 'y'])`, `contains_all(tags, ['x', 'y'])`, `length(tags)`; the
aggregation `collect(x)` builds one per group); text compared with a number reads as
a number (`amount_txt > 100`), except where `TRY_CAST` to a number is refused (below). `starts_with`, `ends_with`, `contains`, `strpos`, `replace`
and the `split_part` delimiter match literally, case- and accent-sensitively, whatever the
collation. Casts: `CAST(x AS INT)` or `x::INT`; `TRY_CAST(x AS INT)` gives NULL where a value
does not convert (on Postgres before 16, or of unknown version, it fails like `CAST`; MariaDB and a MySQL server
reporting a version before 8.0 refuse it to a number).

## Variables

`{name}` placeholders in conditions, expressions and `date_range` bounds take values from
the tool's `variables` argument, a stage's own `variables`, the outer query's
`variables` (when a saved query-backed dataset is its `population`), or the saved
dataset's defaults, in that order of precedence. A placeholder binds a literal value only:
its text inside quotes (`'{s}'`), a number, numeric string or boolean in a bare slot, a
list as the whole right-hand side of `IN` (`items.status in ({statuses})`) or as a list-function
argument (`contains_all(items.tags, {wanted})`, the only place an empty list binds). A
placeholder where a name belongs is an error. A `date_range` bound takes the value's text
unquoted (`"date_range": ["{start}", "{end}"]`). The quoted spelling is a query object's: a SLayer SQL statement
writes a text placeholder unquoted (`job = {j}`), and reads `'{j}'` as text.

## Concept queries

With `ontology` set to a stored ontology, a query reads its concepts and relationships instead of
datasets: `{"ontology": "Flights", "dimensions": ["Flight.operated_by.name"], "metrics": ["count(Flight.*)"]}`.
`inspect(reference="Flights", entity_type="ontology")` lists the concepts; a query reading a member whose rule SLayer
does not evaluate fails with its reason.

## Debugging

`show_sql=true` returns the SQL with the rows; `dry_run=true` only the SQL;
`explain=true` the database plan.
