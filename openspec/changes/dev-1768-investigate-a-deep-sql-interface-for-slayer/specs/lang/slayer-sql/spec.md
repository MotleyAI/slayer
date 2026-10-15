## Purpose

SLayer SQL is a SQL-shaped concrete syntax of `SlayerQuery`: every valid query (or stage list)
prints as SLayer SQL, and every SLayer SQL statement converts to a valid `SlayerQuery` before
anything executes, so the engine's semantics apply unchanged.

Examples below use models `orders` (`id`, `amount`, `status`, `ordered_at`, `customer_id`; saved
measure `aov` = `sum(amount) / count(*)`; stored join to `customers` on
`customer_id = id`), `customers` (`id`, `name`, `region_id`) and `regions` (`id`, `name`).

## ADDED Requirements

### Requirement: A statement converts to a SlayerQuery before execution
The system SHALL convert a SLayer SQL statement into a `SlayerQuery` (one stage) or a stage list
before any planning or execution, and SHALL execute nothing that bypasses that query. Each
expression slot (select item, `WHERE` / `HAVING` conjunct, `ORDER BY` key, `GROUP BY` item) SHALL
be carried into the query as the author's exact source text.

#### Scenario: Flat aggregate statement
- **WHEN** `SELECT status, sum(amount) AS revenue FROM orders GROUP BY status` is converted
- **THEN** the result is a `SlayerQuery` with `source_model = "orders"`, dimensions `[status]`
  and one measure with formula `sum(amount)` and name `revenue`

#### Scenario: Slot text is verbatim
- **WHEN** `SELECT  Sum( amount )  FROM orders` is converted
- **THEN** the measure formula is exactly `Sum( amount )`

#### Scenario: Same data as the JSON query
- **WHEN** a SLayer SQL statement and the `SlayerQuery` it converts to are each executed against
  the same datasource
- **THEN** both return identical rows

### Requirement: CTEs and FROM subqueries are stages
A `WITH name AS (SELECT …)` entry SHALL become a named stage, and `FROM (SELECT …) AS t` (or a
JOIN target of that form) SHALL become a stage named `t`, nested to any depth; the final
`SELECT` SHALL be the last stage. A subquery in `FROM` or `JOIN` without an alias SHALL be a
directive error.

#### Scenario: CTE stage
- **WHEN** `WITH monthly AS (SELECT month(ordered_at), sum(amount) FROM orders GROUP BY month(ordered_at)) SELECT avg(amount_sum) FROM monthly` is converted
- **THEN** the result is a two-stage list whose first stage is named `monthly` and whose final
  stage has `source_model = "monthly"`

#### Scenario: FROM subquery stage
- **WHEN** `SELECT avg(amount_sum) FROM (SELECT status, sum(amount) FROM orders GROUP BY status) AS t` is converted
- **THEN** the result equals the conversion of the same statement written with `WITH t AS (…)`

### Requirement: A statement without FROM infers its population
A statement with no `FROM` clause SHALL convert to a `SlayerQuery` with `source_model = None`.

#### Scenario: FROM-less statement
- **WHEN** `SELECT customers.name, sum(amount) GROUP BY customers.name` is converted
- **THEN** `source_model` is `None`

### Requirement: GROUP BY, DISTINCT and measures decide grouping and classification
A select item SHALL be a dimension when it appears in `GROUP BY` (matched by identical text, by
alias or by ordinal) or when it contains no aggregation, no transform and no reference to a
saved measure; every other item SHALL be a measure. Saved-measure names SHALL be recognised
through the resolver supplied to the converter. The statement SHALL be grouped
(`distinct_dimension_values = true`) when it has `GROUP BY`, `SELECT DISTINCT` or any measure,
and raw rows (`distinct_dimension_values = false`) otherwise. `GROUP BY ALL` SHALL group by every
non-measure item and `GROUP BY ()` SHALL mean a grand total. A non-measure item missing from
`GROUP BY` SHALL be grouped. A `GROUP BY` item that is not projected SHALL be a directive error.

#### Scenario: Saved measure without GROUP BY
- **WHEN** `SELECT status, aov FROM orders` is converted
- **THEN** `status` is a dimension, `aov` is a measure and the query is grouped

#### Scenario: Raw rows
- **WHEN** `SELECT id, amount FROM orders` is converted
- **THEN** both items are dimensions and `distinct_dimension_values` is `false`

#### Scenario: DISTINCT
- **WHEN** `SELECT DISTINCT status FROM orders` is converted
- **THEN** `distinct_dimension_values` is `true`

#### Scenario: Grained aggregate in GROUP BY is a dimension
- **WHEN** `SELECT sum(amount, partition_by=customer_id) AS spend, count(*) FROM orders GROUP BY spend` is converted
- **THEN** `spend` is a computed dimension and `count(*)` is a measure

#### Scenario: Ordinal and ALL
- **WHEN** `SELECT status, sum(amount) FROM orders GROUP BY 1` and `… GROUP BY ALL` are converted
- **THEN** both convert identically to `… GROUP BY status`

#### Scenario: Hidden grouping is refused
- **WHEN** `SELECT sum(amount) FROM orders GROUP BY status` is converted
- **THEN** conversion fails with an error naming `status` and telling the author to project it

### Requirement: Granularity calls in dimension position are time dimensions
A dimension item that is a granularity call — `month(c)`, `date_trunc('month', c)`, or a custom
granularity defined on the datasource — SHALL become a `TimeDimension` on column `c` at that
granularity. A bare time-typed column SHALL stay a plain dimension.

#### Scenario: Both spellings
- **WHEN** `SELECT month(ordered_at), count(*) FROM orders GROUP BY month(ordered_at)` and the
  same statement with `date_trunc('month', ordered_at)` are converted
- **THEN** both yield one `TimeDimension(ordered_at, month)` and no plain dimension

### Requirement: JOIN declares a query extension edge
`[LEFT|INNER] JOIN <model | stage | (SELECT …) AS t> [AS e] ON a = b [AND …]` SHALL convert to a
join in the query's `extensions` on the model the left-hand columns belong to, with the alias as
the edge name (none when unaliased), the `ON` equalities as `join_pairs` and the join type as
written. A join whose left-hand columns belong to a joined alias SHALL extend that alias's model.
The converter SHALL never consult stored joins.

#### Scenario: Aliased join
- **WHEN** `SELECT buyer.name, sum(amount) FROM orders LEFT JOIN customers AS buyer ON orders.customer_id = buyer.id GROUP BY buyer.name` is converted
- **THEN** `extensions` holds an `orders` extension with join `target_model = "customers"`,
  `name = "buyer"`, `join_pairs = [["customer_id", "id"]]`, `join_type = left`

#### Scenario: Chained join extends the joined model
- **WHEN** `… FROM orders JOIN customers AS c ON orders.customer_id = c.id JOIN regions AS r ON c.region_id = r.id` is converted
- **THEN** `extensions` holds a `customers` extension with the `regions` join named `r`

### Requirement: IN (SELECT …) lowers to a semi-join stage
`WHERE x IN (SELECT y …)` SHALL convert to a stage with a collision-free generated name plus a
query-declared INNER join on `x` = the stage's single result column. The subquery SHALL project
exactly one column and SHALL be uncorrelated; otherwise conversion SHALL fail with a directive
error. `NOT IN (SELECT …)`, scalar subqueries and correlated subqueries SHALL be directive errors.

#### Scenario: Top-N filter
- **WHEN** `SELECT status, sum(amount) FROM orders WHERE status IN (SELECT status FROM orders GROUP BY status ORDER BY sum(amount) DESC LIMIT 2) GROUP BY status` is executed
- **THEN** only the two statuses with the largest revenue are returned, each with its full
  revenue

#### Scenario: Two-column subquery refused
- **WHEN** a statement uses `IN (SELECT status, id FROM orders)`
- **THEN** conversion fails with an error stating the subquery must return exactly one column

### Requirement: WHERE and HAVING both become filters
Every top-level conjunct of `WHERE` and of `HAVING` SHALL become one entry of `filters`, verbatim,
with one pair of enclosing parentheses removed when the conjunct is fully parenthesised. A
`BETWEEN` conjunct SHALL stay a filter and SHALL never populate `date_range`.

#### Scenario: Both clauses merge
- **WHEN** `SELECT status, sum(amount) FROM orders WHERE amount > 0 GROUP BY status HAVING sum(amount) > 100` is converted
- **THEN** `filters` contains `amount > 0` and `sum(amount) > 100`

#### Scenario: BETWEEN is not lifted
- **WHEN** `SELECT month(ordered_at), count(*) FROM orders WHERE ordered_at BETWEEN '2025-01-01' AND '2025-06-30' GROUP BY month(ordered_at)` is converted
- **THEN** the time dimension's `date_range` is unset and the conjunct is a filter

### Requirement: Trailing WITH carries query settings
A `WITH (k = v, …)` after the last clause of a `SELECT` SHALL set that stage's
`to_many_handling`, `whole_periods_only`, `main_time_dimension`, `name`, and
`variables.<name>` values (scalars, parenthesised lists as lists, or a JSON string literal). Inside
a CTE it SHALL apply to that stage only. An unknown key SHALL be a directive error.

#### Scenario: Stage-scoped settings
- **WHEN** `WITH s AS (SELECT status, sum(amount) FROM orders GROUP BY status WITH (to_many_handling = 'associate')) SELECT * FROM s` is converted
- **THEN** stage `s` has `to_many_handling = "associate"` and the final stage keeps the default

#### Scenario: List variable
- **WHEN** `SELECT count(*) FROM orders WHERE status IN ({statuses}) WITH (variables.statuses = ('paid', 'shipped'))` is converted
- **THEN** `variables` is `{"statuses": ["paid", "shipped"]}` and the filter text keeps `{statuses}`

### Requirement: Item metadata via WITH
A `WITH (…)` after a select item (after its alias, if any) SHALL set that item's metadata —
`label`, and for measures `description`, `type` and `meta` (a JSON string literal).

#### Scenario: Measure label
- **WHEN** `SELECT sum(amount) AS revenue WITH (label = 'Revenue') FROM orders` is converted
- **THEN** the measure has `name = "revenue"` and `label = "Revenue"`

### Requirement: EXTEND and MODEL declarations
`WITH EXTEND <model> (<item>, …)` SHALL add the declared columns
(`<name> [type] [AS (<raw sql>)] [WITH (…)]`) and measures (`MEASURE <name> AS (<formula>)
[WITH (…)]`) to that model for this stage only. `WITH MODEL <name> (SOURCE <table | (raw sql)>,
<item>, …) [WITH (…)]` SHALL define an inline `SlayerModel` covering every model field, usable as
the stage's `FROM`.

#### Scenario: Extension column
- **WHEN** `WITH EXTEND orders (net AS (amount - discount)) SELECT sum(net) FROM orders` is converted
- **THEN** `extensions` holds an `orders` extension with column `net`, `sql = "amount - discount"`

#### Scenario: Inline model
- **WHEN** `WITH MODEL recent (SOURCE (SELECT * FROM orders WHERE amount > 10), id WITH (primary_key = true), amount) SELECT sum(amount) FROM recent` is converted
- **THEN** `source_model` is an inline `SlayerModel` named `recent` with that SQL and those columns

### Requirement: Root table aliases are lexical
`FROM <model> [AS] a` SHALL make `a.<x>` in every slot of that `SELECT` resolve to the root's
`<x>`; the converter SHALL rewrite only alias-qualifier tokens and SHALL leave every other
character of the slot unchanged.

#### Scenario: Root alias
- **WHEN** `SELECT o.status, sum(o.amount) FROM orders o GROUP BY o.status` is converted
- **THEN** it equals the conversion of `SELECT status, sum(amount) FROM orders GROUP BY status`

### Requirement: Unsupported SQL fails with a directive error
Set operations, raw `OVER (…)`, `RIGHT` / `FULL` / comma / `CROSS` joins and `SELECT *` SHALL fail
conversion with an error that names the construct and the SLayer idiom serving the intent.

#### Scenario: UNION refused
- **WHEN** a statement containing `UNION` is converted
- **THEN** conversion fails naming `UNION` and suggesting separate queries or stages

### Requirement: Every query prints canonically and round-trips
The printer SHALL render any valid `SlayerQuery` or stage list as SLayer SQL, without access to
any catalog, copying every formula, filter and expression string verbatim. For every valid query
`q`, converting `print(q)` SHALL yield a query equal to `q` on its JSON dump, except that
`filters` compare as a multiset and a `date_range` may come back as its equivalent filter. The
printer SHALL emit an explicit `GROUP BY` listing every dimension when the query is grouped and
has dimensions, no `GROUP BY` for raw rows, stages as CTEs, extensions and inline models as
`WITH` declarations, and settings only when they differ from their defaults.

#### Scenario: Corpus round-trip
- **WHEN** every query in the test suite and documentation is printed and converted back
- **THEN** each result equals the original under the contract above

#### Scenario: Generated round-trip
- **WHEN** queries generated from the `SlayerQuery` schema are printed and converted back
- **THEN** each result equals the original under the contract above

#### Scenario: date_range prints as a filter with the same result
- **WHEN** a query whose time dimension has `date_range = ["2025-01-01", "2025-06-30"]` is printed,
  converted and executed
- **THEN** the printed text bounds the column in `WHERE` and the rows equal the original query's

### Requirement: Empty lists equal absent lists
`SlayerQuery` validation SHALL normalise an empty `dimensions`, `time_dimensions`, `measures`,
`filters` or `order` list to `None`.

#### Scenario: Empty dimensions
- **WHEN** a query is built with `dimensions = []`
- **THEN** its `dimensions` is `None`

### Requirement: SQL result columns use SQL names
On SQL surfaces each result column SHALL be named by its item's alias, else by its canonical short
name: the measure's result name (`revenue_sum`, `_count`), the dimension's canonical path
(`customers.name`), or `gran(col)` for a time dimension (`month(ordered_at)`).

#### Scenario: Alias and default names
- **WHEN** `SELECT status, sum(amount), count(*) AS n FROM orders GROUP BY status` executes through
  `execute_slayer_sql`
- **THEN** the result columns are `status`, `amount_sum` and `n`

### Requirement: Python entry points
`engine.execute_slayer_sql(text, variables=…, dry_run=…, explain=…)` SHALL convert and execute a
statement, with `variables` overriding in-text variable values, and SHALL consult storage once to
build the resolver. `to_slayer_sql(query_or_stages)` SHALL return the canonical text.

#### Scenario: Runtime variables override
- **WHEN** a statement with `WITH (variables.min_amount = 10)` executes with
  `variables={"min_amount": 50}`
- **THEN** the query runs with `min_amount = 50`

#### Scenario: Dry run
- **WHEN** `execute_slayer_sql(text, dry_run=True)` is called
- **THEN** the generated SQL is returned without executing it
