# Datasets

A dataset maps a database table (or SQL subquery) to queryable fields and metrics.
Field-level schemas are in the `create_dataset` / `edit_dataset` tool docs; this page
covers the semantics.

Host a field or metric on the dataset whose row grain matches what it describes, not merely one where its inputs
live. Choose relationship keys by the fields' descriptions; on ties take the shortest declared path (long chains
through lookup or log tables fan out rows). Define entities in dependency order and reference defined ones by
name; in row-level SQL parenthesise weighted sums in comparisons (`(a*w1 + b*w2) > t`).

## Source

Exactly one of: `source`, a table name (`"public.orders"`; quote a part to read it exactly,
`'"Sales".orders'`) or a SQL query (`"SELECT ..."`) that becomes the FROM clause at query time; `source_queries`
(a query-backed dataset, see below); `composite` (see Composite datasets).

## Keys

`primary_key` lists the fields identifying each row (`["order_id", "line_no"]` for a composite key);
`unique_keys` lists further field sets unique on each row (`[["email"], ["first_name", "last_name"]]`).
A relationship onto fields covering a key reaches one row; a grain covering the primary key, or a unique
key whose members all hold no NULL (a field's `not_null: true`, or the database's `NOT NULL` that ingestion records in
`enforced_not_null`), determines the dataset's other fields. A key naming a field the dataset lacks is refused;
removing a member drops its key.

## Fields

Row-level SQL expressions; the role (group-by key or aggregation source) is decided
per query. A list field (`datatype: ARRAY`) groups and compares as the set of its distinct elements and
takes only `count` / `count_distinct`; aggregate its elements through `<field>.value` (e.g. `tags.value`).
A field's `expression` is portable SQL (or `{sql, nonportable_dialects: [{dialect, expression}]}`, the entry for the datasource's dialect running first); a bare name reads the source column and `dataset.field` reads a field, with no aggregations or {{product}} transforms. A field `filter` becomes
CASE WHEN inside aggregates — `sum(orders.active_revenue)` counts only matching rows,
without affecting sibling metrics. `allowed_aggregations` whitelists what may
aggregate the field; the field of a one-field primary key is restricted to count / count_distinct / count_distinct_approx / min / max / collect.

A field's expression may be a window function
(`ROW_NUMBER() OVER (PARTITION BY region ORDER BY ordered_at)`): it is computed over the
dataset's filtered rows before any join or query filter, then read as a column.

## Saved metrics and custom aggregations

A dataset's `metrics` list is a library of named expressions (same grammar as query
metrics, read from the dataset itself: a definition names its own fields bare); queries
reference them as `<dataset>.<metric>` (`orders.aov`), and saved expressions may reference
each other (cycles raise). `aggregations` defines custom aggregation functions
(`{value}` placeholder plus params) callable like built-ins:
`trimmed_mean(orders.score, lo=10, hi=90)`.

## Semantic models and model-scoped metrics

A semantic model is an Ossie document of one datasource: its datasets, the relationships
between them and its own top-level metrics. Its datasets query like any other. A
model-scoped metric belongs to the document, not to one dataset, so a query names it bare:
`revenue_per_customer`. Its definition qualifies every reference and
reaches a dataset metric only through `AGG(dataset.metric)`:
`AGG(orders.total_revenue) / COUNT(DISTINCT customers.customer_id)` is 650 of revenue over
4 customers, one row of 162.5 without dimensions. Each aggregate in it runs over its own
dataset's rows. A query alias of the same name shadows it. `AGG` takes a single dataset
metric: `AGG` of a field, of a model-scoped metric, of any other expression or with a
`FILTER` clause is refused. In a document, a dataset metric may call `AGG(source.x)`, where
`x` is an aggregate its source defines; {{product}} loads it but cannot evaluate it yet, so queries
reading it fail. Create and change documents with `create_semantic_model` /
`edit_semantic_model`; `inspect(reference="revenue_per_customer", entity_type="metric")`
shows one.

## Relationships

Declare each edge once — relationships are symmetric: a declared relationship traverses in both
directions with flipped cardinality. Parallel edges between the same pair need a
relationship `name` to disambiguate, or the hop fails closed. When the same dataset is
reachable via two paths (a diamond), each path becomes a separate sub-query alias;
equate them with a dataset filter if the diamond should collapse. Auto-ingestion
creates relationships from foreign keys.

A relationship may add a `condition` the joined rows also meet:
`order_date >= tier_at_sale.valid_from and (tier_at_sale.valid_to is null or order_date < tier_at_sale.valid_to)`
(a bare name reads this dataset, `<relationship name>.field` the target). Against a target's `range_keys` entry
(`{key, start, end}`: per key, ranges never overlap) such a test joins one version per row when the key pairs cover
its `key`. An end is exclusive
unless `end_inclusive: true`, a NULL end is open, and `contiguous: true` declares no gaps between a key's ranges;
`validate_datasets` checks the data against both. `start` and `end` may each be a list of fields compared in
order, such as `start: [date, seq], end: [next_date, next_seq]`; the test is then written out as
`(day > cur.date or (day = cur.date and seq >= cur.seq))`, with `<` for the end, and may test only the first fields.
Inside a condition, `as_of()` is the value the previous versioned hop on the path tested. `as_of(n)` is the n-th
value when that hop tested several; the index counts from 1, so `as_of(2)` reads `seq` after a hop on `(day, seq)`.

## Dataset filters

`filters` are always-applied Mode-A WHERE conditions (`"deleted_at IS NULL"`,
dotted paths allowed). They never reference metrics or transforms.

## Other settings

`default_time_dimension` (else the only date/time field with the time role) names the fallback time
axis for transforms and `first`/`last`, and the dataset's `time_spine` axis; a field's `dimension: {is_time: false}`
takes it out. `hidden: true` excludes the dataset from discovery while keeping it
queryable by name. `ai_context` (a string, or `{instructions, synonyms, examples}`) on a dataset, field, metric or
relationship feeds search and `inspect`; `null` clears it in `edit_dataset`.

## Composite datasets

A composite is built from other datasets, its members: `create_dataset(name=..., data_source=...,
composite={"members": [{"dataset", "alias", "on", "fields", "metrics", "flatten"}], <one row definition>})`. `on` maps
each key part, shared relationship or join field to the member's field. Row definitions:
- `key: [id]`: one row per key value any member holds (an entity).
- `shared: [{name, to, time}]`: every member's rows stacked; each member binds the shared relationships it has.
- `base: orders`: the base member's rows; other members join from it (`from`, `type: left|inner`).
- `relation`: a joined relation, as a query's `population` takes it; members name its aliases.
Its own `fields`, `metrics` and `filters` read members by alias (`profiles.plan`); `{var}` defaults come from
`query_variables`. Query `C.name`, `C.member.name`, `C.shared.name`, `count(C.*)`. A composite is a boundary: a
query reaches only the members, fields and metrics it lists (`fields`/`metrics`: names, `'*'`, `'!name'`).

## Result keys and query-backed datasets

Result columns key by the reference as written, never by the population:
`sum(orders.revenue)` → `orders.revenue_sum`, `count(orders.*)` → `orders._count`,
`customers.regions.name` keeps its path; expression keys are sanitized
(`sum(orders.amount - orders.cost)` → `orders.amount_cost_sum`); an alias keys as itself. Saving a query as a
dataset (`create_dataset` with `query=`, a query object, a list of stages or a statement) makes it
query-backed: its stages are stored as query objects (a statement also as written), dotted paths flatten into `__` field names
(`customers.name` → `customers__name`), and the cached fields refresh only when the dataset is saved again.
It may declare more `fields`, each with an `expression` over its columns (`amount_sum * 2`).
Read one like any dataset, or run it by name with a refinement
([help:json_queries](help:json_queries)).
