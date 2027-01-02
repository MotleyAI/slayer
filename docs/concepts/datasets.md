# Datasets

A dataset in SLayer is a queryable table. It has columns, metrics built on them, and relationships to other
datasets.

You write datasets, and your agent queries them. Queries are made to datasets, not to raw tables in your database.

!!! example "What it looks like"

    ```yaml
    name: sales
    data_source: jaffle_shop
    source: orders
    primary_key: [id]
    fields:
      - {name: id}
      - {name: status}
      - {name: order_total, datatype: Decimal}
      - {name: customer_id}
    metrics:
      - {name: revenue, expression: "sum(order_total)"}
    relationships:
      - {to: customers, from_columns: [customer_id], to_columns: [id]}
    ```

    With this dataset, your agent's [query](queries.md) can ask for `sales.revenue` by `customers.name`. SLayer knows
    which column to sum and which tables to join.

## The parts of a dataset

- **Source**: where the rows come from. Usually a table, but it can be a SQL query, a saved SLayer query, or other
  datasets, in a [composite dataset](composite-datasets.md).
- **Fields**: the columns you can query. A field is a column as it is, or a SQL expression over columns.
- **Keys**: the fields that tell one row from another, such as `id`.
- **Metrics**: saved calculations, such as revenue. Queries use them by name.
- **Relationships**: how this dataset joins to others. Queries follow them to read related fields.
- **Filters**: conditions that always apply, such as leaving out test orders.
- **Descriptions** and **agent context**: what the dataset, each field and each metric mean. Your agent reads them to
  pick the right ones.

A field has no fixed role. One query groups by `status`, another counts distinct values of it.

## Examples

The examples add to the `sales` dataset above and run on the bundled demo. To try one, add it to `sales.yaml` and run
`slayer datasets create sales.yaml`.

### A computed field

A field's `expression` computes a value from the table's columns.

```yaml
fields:
  - {name: is_large, expression: "order_total > 20", datatype: Boolean}
```

<!-- doc-check: needs-setup -->
```json
{"dimensions": ["sales.is_large"], "metrics": ["count(sales.*)"]}
```

### A saved metric

Inside a metric, names refer to the dataset's own fields and metrics. Queries read it as `sales.aov`.

```yaml
metrics:
  - {name: aov, expression: "revenue / count(*)", label: Average order value}
```

<!-- doc-check: needs-setup -->
```json
{"dimensions": ["sales.status"], "metrics": ["sales.aov"]}
```

### A relationship

A relationship joins on key columns. This one links each sale to its store.

```yaml
fields:
  - {name: store_id}
relationships:
  - {to: stores, from_columns: [store_id], to_columns: [id], cardinality: many_to_one}
```

<!-- doc-check: needs-setup -->
```json
{"dimensions": ["stores.name"], "metrics": ["sales.revenue"]}
```

### A relationship that picks a version

A versioned table holds several rows per customer, each valid over a range of dates. A `range_keys` entry says the
ranges never overlap, and a `condition` joins each order to the version valid on its date.

!!! note "Illustrative schema"

```yaml
name: tier_history
range_keys:
  - {key: [customer_id], start: valid_from, end: valid_to}
```

```yaml
name: orders
relationships:
  - name: tier_at_sale
    to: tier_history
    from_columns: [customer_id]
    to_columns: [customer_id]
    condition: "order_date >= tier_at_sale.valid_from and (tier_at_sale.valid_to is null or order_date < tier_at_sale.valid_to)"
```

<!-- doc-check: needs-setup -->
```json
{"dimensions": ["orders.tier_at_sale.tier"], "metrics": ["sum(orders.amount)"]}
```

### A filter that always applies

Every query that reads `sales` now leaves out cancelled orders.

```yaml
filters:
  - "status <> 'cancelled'"
```

### A SQL query as the source

`source` takes a `SELECT` statement as well as a table name. `{floor}` is a [variable](#variables-in-dataset-sql) with a
default.

```yaml
name: large_orders
data_source: jaffle_shop
source: "SELECT id, status, order_total FROM orders WHERE order_total >= {floor}"
query_variables: {floor: 20}
primary_key: [id]
fields:
  - {name: id}
  - {name: status}
  - {name: order_total, datatype: Decimal}
```

<!-- doc-check: needs-setup -->
```json
{"metrics": ["count(large_orders.*)"], "variables": {"floor": 50}}
```

### Context for your agent

`ai_context` tells your agent when to use the dataset, and which other words people use for it. `search` finds the
dataset by its synonyms.

```yaml
ai_context:
  instructions: Use for revenue questions. Cancelled orders are already left out.
  synonyms: [orders, purchases]
```

### A saved query as the source

Use `source_queries`. SLayer works out the fields from the query's result.

```yaml
name: monthly_revenue
data_source: jaffle_shop
source_queries:
  - dimensions: [stores.name]
    time_dimensions:
      - {field: orders.ordered_at, granularity: month}
    metrics:
      - {metric: "sum(orders.order_total)", alias: revenue}
```

<!-- doc-check: needs-setup -->
```json
{"dimensions": ["monthly_revenue.stores__name"], "metrics": ["avg(monthly_revenue.revenue)"]}
```

### Other datasets as the source

Use `composite`. A [composite dataset](composite-datasets.md) reads its member datasets, such as orders and returns
on one date, and reaches only what it lists.

## Create and change datasets

Write the YAML and save it with `slayer datasets create sales.yaml`. Agents use the MCP tools `create_dataset` and
`edit_dataset`, and apps use the [REST API](../reference/rest-api.md).

To start from an existing database, [ingestion](ingestion.md) writes a first dataset for each table, with its columns
and foreign keys. Treat it as a draft. Add the metrics, descriptions and relationships that only you know.

## Reference

### Dataset keys

<a id="fields-at-a-glance"></a>A dataset needs a `name` and exactly one source: `source`, `source_queries` or
`composite`. It also needs `data_source`, unless its source is a saved query.

| Key | Type | What it does |
|-----|------|--------------|
| `name` | string | The dataset's name. Unique in its datasource. |
| `data_source` | string | The database connection it reads. |
| `source` | string | Source: a table or view, such as `public.orders`, or a `SELECT` statement. |
| `source_queries` | list | Source: a saved query. See [Query-backed datasets](#query-backed-datasets). |
| `source_statement` | string | The [SLayer SQL](../interfaces/slayer-sql.md#where-a-query-is-saved) statement `source_queries` was saved from. |
| `composite` | object | Source: other datasets. See [Composite datasets](composite-datasets.md). |
| `primary_key` | list | The fields that identify each row. See [Keys](#keys). |
| `unique_keys` | list of lists | Other sets of fields that are unique on each row. See [Keys](#keys). |
| `range_keys` | list | Ranges that never overlap, such as one per version. See [Range keys](#range-keys). |
| `fields` | list | See [Fields](#fields). |
| `metrics` | list | See [Metrics](#metrics). |
| `relationships` | list | See [Relationships](#relationships). |
| `filters` | list of strings | Conditions every row must pass. See [Dataset filters](#dataset-filters). |
| `aggregations` | list | See [Custom aggregations](#custom-aggregations). |
| `query_variables` | object | Default values for `{variables}`. See [Variables](#variables-in-dataset-sql). |
| `default_time_dimension` | string | The date field that `first`, `last` and the [time spine](time.md#time-spine) use. Default: the only date field with the [time role](#the-time-role). |
| `description` | string | What one row is. |
| `ai_context` | string or object | Notes for your agent. See [Agent context](#agent-context). |
| `hidden` | bool | Leaves the dataset out of listings. It can still be queried. |
| `access_tags` | list of strings | Who can see it, through an [access-filtered store](../configuration/storage-in-python.md#access-filtered-storage). |
| `source_kind` | string | `table`, `view` or `materialized_view`. Set by ingestion. |
| `enforced_keys` | list of lists | Keys the database enforces as unique. Set by ingestion. See [Trusted relationships](#trusted-relationships). |
| `enforced_not_null` | list | Unique-key fields the database keeps `NOT NULL`. Set by ingestion. See [Cell keys](#cell-keys). |
| `nonportable_extensions` | list | Other tools' settings, kept as written. |
| `meta` | object | Any JSON you want to keep with it. |
| `version` | int | The format version. SLayer writes it. |

Datasets are stored inside [semantic models](semantic-models.md).

### Fields

| Key | Type | What it does |
|-----|------|--------------|
| `name` | string | Required. Unique among the dataset's fields and metrics. See [Names](#names). |
| `expression` | string or object | SQL for the value. Default: the column with the same name. See [Field expressions](#field-expressions). |
| `datatype` | string | One of the [data types](#data-types). Default `String`. |
| `filter` | string | A condition. Where it fails, the field is NULL. |
| `label` | string | A display name, returned with results. |
| `format` | object | How to show numbers: `type` (`float`, `integer`, `percent` or `currency`), `precision` and `symbol`. |
| `description` | string | What the field holds. |
| `ai_context` | string or object | Notes for your agent. See [Agent context](#agent-context). |
| `dimension` | object | `{is_time: true}` or `{is_time: false}`. See [The time role](#the-time-role). |
| `hidden` | bool | Leaves the field out of listings. It can still be queried. |
| `not_null` | bool | Says the field never holds NULL. See [Cell keys](#cell-keys). Default `false`. |
| `allowed_aggregations` | list | Limits the aggregations. See [Aggregation eligibility](#aggregation-eligibility). |
| `element_type` | string | The type of the items in an `Array` field. |
| `time_zone` | string | The time zone of a `DateTime` field. See [Time zones](time.md#time-zones). |
| `granularity` | string | The period the values are already cut to, such as `month`. |
| `default_aggregation`, `default_time_granularity` | string | Hints for tools that build queries. |
| `group_labels` | list | Folders for tools that list fields. |
| `db_type` | string | The database's own type. Set by ingestion. |
| `sampled`, `sampled_values`, `distinct_count` | | Sample values, which your agent sees in `inspect` and `search`. SLayer writes them. |
| `meta` | object | Any JSON you want to keep with it. |

### Field expressions

<a id="derived-fields-referencing-other-fields"></a>An `expression` is SQL for one row. A bare name is a column of the
table. A dotted name is a field, such as `sales.is_large` or `customers.name`. SLayer joins what it needs.

An expression cannot aggregate. Use a metric for that. It can use window functions, such as
`ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY ordered_at)`.

It uses SLayer's [portable functions](references.md#the-portable-function-library), so the same text works on every
database. To give one database its own SQL, use the object form:

```yaml
fields:
  - name: rounded_total
    datatype: Decimal
    expression:
      sql: "ROUND(order_total, 0)"
      nonportable_dialects:
        - {dialect: DUCKDB, expression: "round(order_total::DOUBLE)"}
```

### Data types

| Type | Holds |
|------|-------|
| `String` | Text. |
| `Integer` | Whole numbers. |
| `Decimal` | Exact decimals. Sums and products stay exact on every database. |
| `Float` | Floating-point numbers. |
| `Boolean` | True or false. |
| `Date` | A date. |
| `DateTime` | A date and time. |
| `DateTimeTz` | A date and time with a time zone. |
| `Time` | A [time of day](references.md#time-of-day). |
| `Array` | A list of values. See [List fields](filters.md#list-fields). |
| `Opaque` | A value SLayer can show but not compute with, such as a map point. |

Type names are case-sensitive.

### The time role

The time role marks a date that places each row in time, such as when an order was placed. `Date`, `Time`,
`DateTime` and `DateTimeTz` fields have it by default. `dimension: {is_time: false}` takes it away from a date that
does not, such as the day a store opened.

```yaml
fields:
  - name: opened_at
    datatype: Date
    dimension: {is_time: false}
```

A date without the time role can still be grouped by month or year. It is not picked as the dataset's default date for
`first`, `last` and the [time spine](time.md#time-spine), and `default_time_dimension` cannot name it.

### Names

A name can be any text: spaces, dots and capitals included. In a query, put double quotes around a name that is not a
plain word, such as `sales."Order Total"`.

### Keys

`primary_key` lists the fields that identify each row. A key of several fields, such as `[order_id, line_no]`, works
too. `unique_keys` lists other field sets that are unique on each row, such as `[[email]]`.

SLayer uses keys to join without double counting. A one-field primary key can only be counted, not summed. Ingestion
writes the keys it finds in the database.

### Cell keys

A query that groups by a dataset's key gets one row per group, so the other fields have one value each. A unique key
counts for this only when its fields never hold NULL, because several rows can share a NULL. Such a key is a **cell
key**, and so is the primary key.

A unique-key field never holds NULL when:

- it sets `not_null: true`, or
- it is listed in `enforced_not_null`. Ingestion lists each unique-key field the database keeps `NOT NULL`. It skips
  a field with a `filter`, which reads NULL on the rows the filter leaves out.

Without either, a field that the key would decide is treated as unrelated to the group. The query returns an
`associated` warning, or is refused under `to_many_handling: "error"`. The warning names the key and its fields that
lack `not_null`. Joins onto the key are not affected.

SLayer does not check `not_null` against the data. A field that holds NULL anyway can give wrong results. Datasets
ingested by an older SLayer get `enforced_not_null` when you ingest again.

### Agent context

`ai_context` goes on a dataset, a field, a metric or a relationship. It is a string, or an object with these parts:

| Part | What it does |
|------|--------------|
| `instructions` | When and how to use it. `inspect` shows them next to the description. |
| `synonyms` | Other words for it. `search` matches them. |
| `examples` | Sample questions or values. |

### Aggregation eligibility

Each field accepts the aggregations that make sense for its type.

| Field type | Aggregations |
|------------|--------------|
| `Integer`, `Decimal`, `Float`, `Boolean` | All. On a boolean, `sum` counts the true rows. |
| `String`, `Date`, `DateTime`, `DateTimeTz` | Counts, `min`, `max`, `first`, `last`, `percentile_disc`, `collect`, `array_agg`. |
| `Time` | The same, without `percentile_disc`. |
| `Array` | `count`, `count_distinct`. |
| `Opaque` | None. |
| A one-field primary key | Counts, `min`, `max`, `collect`, `array_agg`. |

`allowed_aggregations` narrows a field's list further.

### Metrics

<a id="metrics-named-expressions"></a>A metric is a saved [expression](expressions.md). Queries read it as
`<dataset>.<name>`.

| Key | Type | What it does |
|-----|------|--------------|
| `name` | string | Required. |
| `expression` | string | Required. Such as `sum(order_total)` or `revenue / count(*)`. |
| `label` | string | A display name. |
| `description` | string | What it measures. |
| `ai_context` | string or object | Notes for your agent. See [Agent context](#agent-context). |
| `datatype` | string | Casts the result to this type. |
| `desired_direction` | string | `higher_is_better`, `lower_is_better` or `neutral`. |
| `hidden` | bool | Leaves the metric out of listings. It can still be queried. |
| `group_labels` | list | Folders for tools that list metrics. |
| `meta` | object | Any JSON you want to keep with it. |

<a id="reusing-another-datasets-saved-metric-customersaov"></a>A metric can use a related dataset's metric by its
path, such as `customers.customer_count`. A metric shared by a whole [semantic model](semantic-models.md) is a
[model-scoped metric](semantic-models.md#model-scoped-metrics).

### Custom aggregations

SLayer has [built-in aggregations](expressions.md#aggregations) such as `sum` and `median`. A dataset can add its
own, written as a SQL template. `{value}` is the value being aggregated. Other `{names}` are parameters.

```yaml
aggregations:
  - name: trimmed_mean
    expression: "AVG(CASE WHEN {value} BETWEEN {low} AND {high} THEN {value} END)"
    params:
      - {name: low, sql: "0"}
      - {name: high, sql: "1000"}
```

Queries and metrics call it like a built-in: `trimmed_mean(sales.order_total, high=50)`.

| Key | What it does |
|-----|--------------|
| `name` | Required. A built-in's name changes that built-in for this dataset. |
| `expression` | The SQL template. |
| `params` | Default values, each `{name, sql}`. |
| `datatype` | The result's type. |
| `description`, `meta` | A description, and any JSON you want to keep with it. |

<a id="the-first-and-last-aggregations"></a>The built-ins `first` and `last` return the value from the earliest or
latest row: `last(orders.order_total, orders.ordered_at)`. Without the second argument they use the query's date, then
the dataset's `default_time_dimension`.

### Relationships

A relationship joins this dataset to another on key columns. [Cross-dataset queries](cross-dataset-queries.md) shows
how queries use them.

| Key | Type | What it does |
|-----|------|--------------|
| `to` | string | Required. The other dataset. |
| `from_columns` | list | Key fields on this dataset. Required unless there is a `condition`. |
| `to_columns` | list | Matching key fields on the other dataset. Required unless there is a `condition`. |
| `condition` | string or object | A condition the joined rows must also meet. See [Relationship conditions](#relationship-conditions). |
| `cardinality` | string | `many_to_one`, `one_to_one`, `one_to_many` or `many_to_many`. See [below](#relationship-cardinality). |
| `join_type` | string | `left` (default) or `inner`. |
| `name` | string | A name to use in paths, when two relationships join the same pair. |
| `trusted` | bool | Makes joins faster when you know the keys are unique. See [Trusted relationships](#trusted-relationships). |
| `description`, `ai_context` | | What it means. Your agent sees them when it inspects either dataset. |
| `meta` | object | Any JSON you want to keep with it. |

<a id="bidirectional-traversal"></a>Declare each relationship once. Queries can follow it from either side.

### Relationship cardinality

`cardinality` says how many rows match on each side. `many_to_one` on `sales → customers` means many sales per
customer.

SLayer uses it to avoid double counting. Leave it out if you are not sure. SLayer then treats a join as one-to-one
only when the fields on the far side cover one of its [keys](#keys).

To measure the cardinality from the data, run `slayer validate-datasets --cardinality`.

### Trusted relationships

By default, a join never double counts, even when the data breaks the declared cardinality. That safety costs time
on every query. Set `trusted: true` when you know the keys are unique: queries run faster, but duplicate keys would
then give wrong numbers.

Keys that the database enforces as unique are trusted already.

### Relationship conditions

A `condition` is SQL that the two rows must meet, beside the key fields. A bare name reads this dataset. A name after
the relationship's name, such as `tier_at_sale.valid_from`, reads the other dataset. Without a `name`, use the other
dataset's name.

A condition reads one row of each dataset. It cannot aggregate or reach a third dataset. Like a field's
[expression](#field-expressions), it can have an object form with SQL for one database.

The other dataset can be [query-backed](#query-backed-datasets): the condition reads the columns its query returns.

A row can match several rows of the other dataset. Totals still count it once, but it can appear in several groups.
A condition matches at most one row when it tests one value against both the start and the end of a
[range key](#range-keys), joined by `and`, and the key fields cover the range key's `key`. These spellings work:

| Test | Example |
|------|---------|
| At or after the start | `order_date >= t.valid_from`, or `t.valid_from <= order_date` |
| Before the end | `order_date < t.valid_to` |
| Before the end, or the end is open | `(t.valid_to is null or order_date < t.valid_to)` |
| On or before an inclusive end | `order_date <= t.valid_to`, with `end_inclusive: true` |

The tested value can be a field, a fixed date, `current_date()` or an expression over the row. Any other condition
still works, but it counts like a relationship of unknown cardinality.

A range key can order its rows by several fields, such as a date and a sequence number. Write the test out field by
field:

| Test | Example |
|------|---------|
| At or after the start | `(day > t.date or (day = t.date and seq >= t.seq))` |
| Before the end, or the end is open | `(t.next_date is null or day < t.next_date or (day = t.next_date and seq < t.next_seq))` |

A row with an empty `day` or `seq` matches nothing. You can also test only the first fields, such as a date alone
with `last_day >= t.date and (t.next_date is null or last_day < t.next_date)`. The row then joins the last version of
that date.

<a id="as-of"></a>`as_of()` in a condition is the value the previous versioned hop on the path tested. So
`orders.plan_at_sale.plan.name` finds the plan valid at the order's date, through a plan history in between. A path
with no earlier versioned hop is refused.

When that hop tested several values, `as_of(n)` reads the n-th one. The index counts from 1: after a hop on
`(day, seq)`, `as_of(1)` is `day` and `as_of(2)` is `seq`. `as_of()` is the same as `as_of(1)`.

### Range keys

A range key says that rows with the same `key` fields have ranges that never overlap.

| Key | Type | What it does |
|-----|------|--------------|
| `key` | list | The fields rows of one range share. Empty: all rows. |
| `start` | string or list | The field where a row's range starts, or several fields compared in order. |
| `end` | string or list | The field where it ends, or as many fields as `start`. An empty end means the range never ends. |
| `end_inclusive` | bool | The end belongs to the range. Default `false`. |
| `contiguous` | bool | Each range starts where the one before ends. `validate-datasets` then reports gaps. Default `false`. |

`start` and `end` can be dates, times, numbers or text. An empty end means the range never ends. Test it with
`(t.valid_to is null or order_date < t.valid_to)`: a plain `order_date < t.valid_to` skips rows with an empty end.

A [query-backed](#query-backed-datasets) dataset can have range keys too, over the columns its query returns.

A change log often has several rows on one date, told apart by a sequence number. Give both bounds as lists:
`start: [date, seq], end: [next_date, next_seq]`. The end is open when its first field is empty.

<a id="as-of-keys"></a>A change log stores only each row's start. Give it an `end` field defined as the next start of
the same key: `lead(changed_at) over (partition by customer_id order by changed_at)`. The range key is then an
**as-of key**. Its ranges can never overlap, so its joins need no checks. On DuckDB, MotherDuck, ClickHouse and
Snowflake it runs as the database's own as-of join. Of two rows with the same start, the join picks one. With several
start fields, define each end field the same way, ordered by all of them:
`lead(seq) over (partition by account order by date, seq)`. Mark each start field after the first `not_null` to get the
database's own as-of join.

`slayer validate-datasets` checks each range key against the data. It reports overlaps, repeated starts, ranges that
end before they start, ends with only some of their fields empty and, with `contiguous`, gaps. It changes nothing.

### Dataset filters

`filters` are SQL conditions that every row must pass. They apply wherever the dataset is read, including through a
relationship from another dataset.

### Query-backed datasets

<a id="creating-datasets-from-queries"></a>A dataset with `source_queries` gets its rows from a saved query. Write the
query as a [query list](saved-and-multistage-queries.md#query-lists). SLayer works out the fields when you save it.

Fields are named after the query's columns, with `__` for dots:

| Query column | Field |
|--------------|-------|
| `stores.name` | `stores__name` |
| `sum(orders.order_total)` | `order_total_sum` |
| `count(orders.*)` | `_count` |
| An `alias` such as `revenue` | `revenue` |

You can also run it by name: `slayer query monthly_revenue`.

You can add your own fields to a query-backed dataset. Each has an `expression` over the query's columns:

```yaml
name: monthly_revenue
source_queries:
  - {population: orders, dimensions: [orders.customer_id], metrics: ["sum(orders.amount)"]}
fields:
  - {name: double, expression: "amount_sum * 2", datatype: Decimal}
```

A bare name such as `amount_sum` reads a column of the query. A path reads a field across a relationship.

SLayer keeps your fields as written. It works out the query's columns again on every save.

To add notes to one of the query's columns, list a field under the column's name with no `expression`:

```yaml
fields:
  - {name: customer_id, meta: {provenance: copied}}
```

The column keeps its type, description, place and keys. You can set `meta`, `ai_context`, `group_labels`,
`default_aggregation`, `default_time_granularity`, `allowed_aggregations`, `not_null` and `nonportable_extensions`.
The query sets the rest, such as `datatype`, `label`, `description` and `hidden`, so a save that sets them is refused.

SLayer also works out its keys, so other datasets can join to it:

| Last stage | Key |
|------------|-----|
| Groups, as `dimensions` with metrics do | The grouped columns. |
| Returns raw rows of one dataset | Each key of that dataset whose columns it returns unchanged. |
| Returns raw rows of a join | The keys of the aliases that tell its rows apart. A to-one join keeps the first alias's key. |

A key you declare must be one of these. A cast or other expression over a column drops each key that uses it, and so
does a field of your own that changes the column. Notes on a column keep its keys. A join that can repeat rows drops each key that does not tell
its rows apart. The save then says which column or join
stops a declared key, and in which stage.

### Variables in dataset SQL

A `{name}` in a dataset's SQL is filled in when a query runs. It works in:

- a `source` query and `filters`
- a field's `expression` and `filter`
- a metric's `expression`

A field whose variable has no value fails only the queries that read it.

| Form | What it does |
|------|--------------|
| `{floor}` | A number or a boolean. |
| `'{region}'` | A string. Write the quotes yourself. |
| `IN ({regions})` | A list. SLayer quotes each item. |
| `{? region IN ({regions}) ?}` | An optional condition in a `source` query. It is dropped when the variable has no value. |
| `{{`, `}}` | Literal braces. |

A value comes from the variables passed with the query first, then from the dataset's `query_variables`. A variable
is always a value, never a column name or SQL.

## Worth knowing

- **A field's `filter` blanks values. It does not remove rows.** Use `filters` on the dataset or the query to drop
  rows.
- **Dataset `filters` follow the dataset everywhere**, including through relationships.
- **A bare name means a column in field SQL, and a field in a metric.** To use a field inside a field, write its path:
  `sales.is_large`.
- **A one-field primary key cannot be summed or averaged.**
- **A query-backed dataset's fields are fixed when you save it.** Save it again after changing the query.
