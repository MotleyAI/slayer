# Datasets

A dataset describes one source of rows: a table, a SQL query or a saved query. It declares the fields that queries
read, saved metrics, relationships to other datasets, and filters that always apply. [Ingestion](ingestion.md) creates
datasets from a datasource's tables. You write or edit one, as YAML, to add derived fields, metrics and relationships.

```yaml
name: sales
data_source: jaffle_shop
sql_table: orders
fields:
  - {name: id, primary_key: true}
  - {name: status}
  - {name: ordered_at, datatype: Date}
  - {name: order_total, datatype: Decimal}
metrics:
  - {name: revenue, expression: "sum(order_total)"}
```

A field has no fixed role: one query groups by it, another aggregates it. A saved metric is read by its name.

```json
{"population": "sales", "dimensions": ["sales.status"], "metrics": ["sales.revenue", "avg(sales.order_total)"]}
```

## Examples

The examples run on the bundled demo (`slayer datasources create demo --ingest`). A YAML block without a `name`
shows entries to add to `sales.yaml` from the overview. Create the dataset again after each change.

### Create a dataset from a file

```bash
slayer datasets create sales.yaml   # replaces a dataset of the same name
slayer datasets show sales          # prints the stored definition
```

[MCP](../reference/mcp.md) (`create_dataset`, `edit_dataset`) and the [REST API](../reference/rest-api.md)
(`/datasets`) create and edit datasets too.

### Derive a field

An `expression` is SQL over the source's columns. A bare name is a source column; a path such as `sales.tax_share`
is a field.

```yaml
fields:
  - {name: tax_paid, datatype: Decimal}
  - {name: is_large, expression: "order_total > 20", datatype: Boolean}
  - {name: tax_share, expression: "tax_paid / order_total", datatype: Float}
  - {name: tax_pct, expression: "sales.tax_share * 100", datatype: Float}
```

```json
{"population": "sales", "dimensions": ["sales.is_large"], "metrics": ["count(sales.*)", "avg(sales.tax_pct)"]}
```

### Save a metric

A metric names the fields and other metrics of its dataset without a prefix. A query reads it as `sales.aov`.

```yaml
metrics:
  - {name: aov, expression: "revenue / count(*)", label: Average order value}
```

```json
{"population": "sales", "dimensions": ["sales.status"], "metrics": ["sales.aov"]}
```

### Aggregate only some rows

A field with a `filter` is NULL on the rows that fail the condition, so an aggregation over it skips them.

```yaml
fields:
  - {name: completed_total, expression: order_total, datatype: Decimal, filter: "status = 'completed'"}
```

```json
{
  "population": "sales",
  "metrics": [{"metric": "sum(sales.completed_total) / sales.revenue", "alias": "completed_share"}]
}
```

### Relate two datasets

A relationship joins on key fields. Queries can then follow it in either direction: `customers.name` from `sales`,
or `sales.revenue` from `customers`.

```yaml
fields:
  - {name: customer_id}
relationships:
  - to: customers
    from_columns: [customer_id]
    to_columns: [id]
    cardinality: many_to_one
```

```json
{
  "population": "sales",
  "dimensions": ["customers.name"],
  "metrics": ["sales.revenue"],
  "order": [{"field": "sales.revenue", "direction": "desc"}],
  "limit": 3
}
```

### Always filter the rows

Every query that reads `sales` now leaves out cancelled orders.

```yaml
filters:
  - "status <> 'cancelled'"
```

### Define an aggregation

`{value}` stands for the aggregated field. Every other placeholder is a parameter, and `params` gives its default.

```yaml
aggregations:
  - name: trimmed_mean
    expression: "AVG(CASE WHEN {value} BETWEEN {low} AND {high} THEN {value} END)"
    params:
      - {name: low, sql: "0"}
      - {name: high, sql: "1000"}
```

```json
{
  "population": "sales",
  "metrics": ["trimmed_mean(sales.order_total)", "trimmed_mean(sales.order_total, low=5, high=50)"]
}
```

### Use a SQL query as the source

`{floor}` is a variable. A query sets it; otherwise the default in `query_variables` applies.

```yaml
name: large_orders
data_source: jaffle_shop
sql: "SELECT id, status, order_total FROM orders WHERE order_total >= {floor}"
query_variables: {floor: 20}
fields:
  - {name: id, primary_key: true}
  - {name: status}
  - {name: order_total, datatype: Decimal}
```

```json
{"population": "large_orders", "metrics": ["count(large_orders.*)"], "variables": {"floor": 50}}
```

### Save a query as a dataset

SLayer derives the fields from the query's result: here `stores__name`, `ordered_at` and `revenue`.

```yaml
name: monthly_revenue
data_source: jaffle_shop
source_queries:
  - population: orders
    dimensions: [stores.name]
    time_dimensions:
      - {field: orders.ordered_at, granularity: month}
    metrics:
      - {metric: "sum(orders.order_total)", alias: revenue}
```

```json
{
  "population": "monthly_revenue",
  "dimensions": ["monthly_revenue.stores__name"],
  "metrics": ["avg(monthly_revenue.revenue)"]
}
```

## Reference

### Dataset keys

<a id="fields-at-a-glance"></a>`name` and `data_source` are required, and so is exactly one source: `sql_table`,
`sql` or `source_queries`.

| Key | Type | What it does |
|-----|------|--------------|
| `name` | string | The dataset's name. Unique within its datasource. |
| `data_source` | string | The datasource the dataset reads. |
| `sql_table` | string | Source: a table or view, for example `public.orders`. |
| `sql` | string | Source: a `SELECT` statement. |
| `source_queries` | list of queries | Source: one or more query stages. See [Query-backed datasets](#query-backed-datasets). |
| `source_kind` | string | What `sql_table` names: `table`, `view` or `materialized_view`. Ingestion sets it. |
| `fields` | list | See [Fields](#fields). Generated for a query-backed dataset. |
| `metrics` | list | See [Metrics](#metrics-named-expressions). |
| `aggregations` | list | See [Custom aggregations](#custom-aggregations). |
| `relationships` | list | See [Relationships](#relationships). |
| `enforced_keys` | list of lists | The keys the database enforces as unique. Ingestion sets it. See [Trusted relationships](#trusted-relationships). |
| `filters` | list of strings | SQL conditions that always apply. See [Dataset filters](#dataset-filters). |
| `default_time_dimension` | string | The date or timestamp field that transforms, `first`, `last` and the [time spine](time.md#time-spine) use when a query names none. Default: the dataset's only date or timestamp field. |
| `query_variables` | object | Default values for `{variable}` placeholders. See [Variables in dataset SQL](#variables-in-dataset-sql). |
| `description` | string | What one row is. |
| `hidden` | bool | Leaves the dataset out of listings; it stays queryable. Ingestion sets it on [tool-internal tables](../reference/cli.md#recognised-internals). |
| `access_tags` | list of strings | Access groups. Through an [access-filtered store](../configuration/storage.md#access-filtered-storage), a caller sees the dataset only if it has no tags or shares one. |
| `meta` | object | Arbitrary JSON metadata for your own bookkeeping. |
| `version` | int | The definition format's version. SLayer writes it. |

The YAML and SQLite stores keep every dataset inside a [semantic model](semantic-models.md#the-stored-format).
`slayer validate-datasets` reports datasets that no longer match the database; see [Schema drift](schema-drift.md).

### Fields

| Key | Type | What it does |
|-----|------|--------------|
| `name` | string | Required. Unique among the dataset's fields and metrics. |
| `expression` | string or object | SQL that computes the value. Default: the source column named like the field. See [Field expressions](#field-expressions). |
| `datatype` | string | One of the [data types](#data-types). Default `String`. |
| `element_type` | string | The element type of an `Array` field: any type but `Array`. Required on a table-backed dataset. |
| `db_type` | string | The database's own type, such as `DECIMAL(12,2)`. Ingestion records it where `datatype` loses detail. |
| `primary_key` | bool | Marks the dataset's key. A sole primary key accepts [fewer aggregations](#aggregation-eligibility). |
| `unique` | bool | The field's values are unique. Ingestion sets it from unique constraints. |
| `filter` | string | A SQL condition. Where it fails, the field is NULL, wherever it is read: an aggregation skips those rows, and a dimension puts them in the NULL group. |
| `allowed_aggregations` | list of strings | See [Aggregation eligibility](#aggregation-eligibility). |
| `label` | string | A display name, returned in the response's `attributes`. |
| `format` | object | A number format, returned in `attributes`: `type` (`float`, `integer`, `percent` or `currency`), `precision` and `symbol`. |
| `hidden` | bool | Leaves the field out of listings; it stays queryable. |
| `group_labels` | list of strings | UI groups, such as folders. |
| `default_aggregation` | string | The aggregation to suggest: `sum`, `avg`, `min`, `max`, `count`, `count_distinct`, `median`, `stddev`, `variance` or `none`. |
| `default_time_granularity` | string | The time bucket to suggest: `day`, `week`, `month`, `quarter`, `year` or `auto`. |
| `granularity` | string | The time bucket the values are already cut to, such as `month`. A query cannot bucket the field finer. SLayer sets it on a query-backed dataset. |
| `time_zone` | string | The zone a `DateTime` field's values are stored in: an IANA name, or `civil` for time that is never converted. Overrides the datasource's [time zone](time.md#time-zones). |
| `description`, `meta` | string, object | A description, and arbitrary JSON metadata. |
| `sampled`, `sampled_values`, `distinct_count` | string, list, int | A cached profile: sample text, the most frequent values, and the distinct count when it is at most 50. SLayer writes them on the field's first `inspect`, or on `slayer datasources refresh-samples`. |

`label`, `hidden`, `group_labels`, `default_aggregation` and `default_time_granularity` never change a query's
result.

### Field expressions

An `expression` is a SQL string, or an object that adds entries for single databases:

```yaml
fields:
  - name: rounded_total
    datatype: Decimal
    expression:
      sql: "ROUND(order_total, 0)"
      nonportable_dialects:
        - {dialect: DUCKDB, expression: "round(order_total::DOUBLE)"}
```

- **Which form runs.** The entry for the datasource's own dialect (`POSTGRES`, `DUCKDB`, `SQLITE`, …) if there is
  one, otherwise `sql`. SLayer reads `sql` with its own
  [function library](references.md#the-portable-function-library) and writes it for each database. A dialect entry
  is sent to the database as written.
- <a id="derived-fields-referencing-other-fields"></a>**Names.** A bare name is a column of the source. A path is a
  field: `sales.tax_share` of the same dataset, or `customers.name` of a related dataset, which SLayer joins. A path
  to another dataset must follow [to-one](#relationship-cardinality) relationships.
- **Row level only.** An expression cannot aggregate. Put aggregations in a metric.
- <a id="window-functions-in-a-fields-expression"></a>**Window functions** are allowed:
  `ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY ordered_at)`. The window runs over the dataset's rows, after
  the dataset's filters and before any join or query filter.

### Data types

Type names are case-sensitive.

| Type | Holds |
|------|-------|
| `String` | Text. |
| `Integer` | Whole numbers. |
| `Decimal` | Exact decimal numbers (`NUMERIC`, `DECIMAL`). Behaves as `Float`. |
| `Float` | Floating-point numbers. |
| `Boolean` | True or false. |
| `Date` | A date. |
| `DateTime` | A date and time (`TIMESTAMP`, `DATETIME`). |
| `DateTimeTz` | An instant (`TIMESTAMPTZ`). Behaves as `DateTime`. |
| `Time` | A [time of day](references.md#time-of-day), with no date and no zone. It cannot be a time dimension. |
| `Opaque` | A value SLayer stores and shows but cannot group, aggregate or cast, such as a Postgres `point`. |
| `Array` | A list of `element_type` values, such as `TEXT[]`. See [list fields](filters.md#list-fields). |

### Aggregation eligibility

A field accepts the aggregations of its type. `allowed_aggregations` narrows them: it may list aggregations the type
accepts and the dataset's custom aggregations.

| Field | Aggregations it accepts |
|-------|-------------------------|
| `Integer`, `Decimal`, `Float`, `Boolean` | Every built-in aggregation. |
| `String`, `Date`, `DateTime`, `DateTimeTz` | `count`, `count_distinct`, `count_distinct_approx`, `min`, `max`, `first`, `last`, `percentile_disc`, `collect`, `array_agg` |
| `Time` | The same, without `percentile_disc`. |
| `Array` | `count`, `count_distinct` |
| `Opaque` | None. |
| A sole primary key, of any type | `count`, `count_distinct`, `count_distinct_approx`, `min`, `max`, `collect`, `array_agg` |

A boolean aggregates as 1 and 0: `sum` counts the true rows and `avg` returns their share.

### Metrics (named expressions)

A metric is a saved [expression](expressions.md), written like a [query metric](queries.md#metrics).

| Key | Type | What it does |
|-----|------|--------------|
| `name` | string | Required. Queries read the metric as `<dataset>.<name>`. |
| `expression` | string or object | Required, for example `cumsum(sum(order_total))`. The object form is `{sql: …}`. |
| `datatype` | string | Casts the result to this [data type](#data-types). |
| `label` | string | A display name. |
| `hidden` | bool | Leaves the metric out of listings; it stays queryable. |
| `group_labels` | list of strings | UI groups, such as folders. |
| `desired_direction` | string | `higher_is_better`, `lower_is_better` or `neutral`. |
| `description`, `meta` | string, object | A description, and arbitrary JSON metadata. |

- Inside the expression, a bare name is a field or another metric of the same dataset.
- <a id="reusing-another-datasets-saved-metric-customersaov"></a>A related dataset's metric is read by its path, in
  a query or inside another metric: from `sales`, `customers.customer_count` works as if written out.
- `AGG(sales.aov)` evaluates one metric as a single aggregate, with the same values as `sales.aov`.
- A metric takes a `FILTER` clause: `sales.aov FILTER (WHERE sales.status = 'refunded')` puts the condition on
  every aggregation the metric reads.
- A metric of a semantic model as a whole is a [model-scoped metric](semantic-models.md#model-scoped-metrics).

### Aggregations

An aggregation turns a field, or a row-level expression, into one value per group. These are built in:

| Aggregation | Returns |
|-------------|---------|
| `count(sales.*)` | The number of rows. `*` works only with `count`. |
| `count(x)` | The number of non-NULL values. |
| `count_distinct(x)` | The number of distinct non-NULL values. |
| `count_distinct_approx(x)` | An approximate distinct count. Exact where the database has no approximation. |
| `sum(x)`, `avg(x)`, `min(x)`, `max(x)` | The sum, average, smallest and largest value. |
| `sum_distinct(x)`, `avg_distinct(x)` | The sum and average of the distinct values. |
| `median(x)` | The median. |
| `percentile(x, p=0.95)` | The continuous percentile at fraction `p`. |
| `percentile_disc(x, p=0.95)` | An observed value at fraction `p`. |
| `percentile_approx(x, p=0.95)` | An approximate percentile. Exact where the database has no approximation. |
| `weighted_avg(x, weight=w)` | The average of `x`, weighted by `w`. |
| `stddev_samp(x)`, `stddev_pop(x)` | The sample and population standard deviation. |
| `var_samp(x)`, `var_pop(x)` | The sample and population variance. |
| `corr(x, other=y)` | The correlation of `x` and `y`. |
| `covar_samp(x, other=y)`, `covar_pop(x, other=y)` | The sample and population covariance. |
| `first(x, t)`, `last(x, t)` | The value in the earliest or latest row, ranked by `t`. |
| `collect(x)` | The distinct values, sorted, as a list. See [list fields](filters.md#list-fields). |
| `array_agg(x)`, `array_agg(x ORDER BY y)` | Every value as a list, NULLs kept. |

`stddev`, `var` and `variance` read as the sample versions. Not every database has every aggregation; see
[Database support](../database-support.md).

<a id="the-first-and-last-aggregations"></a>**`first` and `last`** return the value from the earliest or latest
row of each group: `last(sales.order_total, sales.ordered_at)`. The second argument is the date or timestamp to rank
by. Without it, SLayer ranks by the query's first date or timestamp dimension, then by its first time dimension, then
by the dataset's `default_time_dimension`. A row whose ranking value is NULL is never picked. Over an aggregate, they
rank that aggregate's cells; see [Expressions](expressions.md).

#### Custom aggregations

| Key | Type | What it does |
|-----|------|--------------|
| `name` | string | Required. Queries call it like a built-in: `trimmed_mean(sales.order_total)`. |
| `expression` | string | A SQL template. `{value}` is the aggregated expression. Any other `{name}` is a parameter. |
| `params` | list | Parameter defaults, each `{name, sql}`, where `sql` is a field name or a SQL expression. A call must give every parameter that has no default. |
| `datatype` | string | The result's [data type](#data-types). Default: inferred from the expression, else the input's type. |
| `description`, `meta` | string, object | A description, and arbitrary JSON metadata. |

An entry named after a built-in changes that built-in for this dataset: `params` sets its default arguments, and an
`expression` replaces its SQL (not for `first` and `last`).

### Relationships

A relationship joins this dataset to another on one or more pairs of key fields. Ingestion creates one for each
foreign key. Queries follow relationships by path; see [Cross-dataset queries](cross-dataset-queries.md).

| Key | Type | What it does |
|-----|------|--------------|
| `to` | string | Required. The other dataset's name. |
| `from_columns` | list of strings | Required. This dataset's key fields. |
| `to_columns` | list of strings | Required. The other dataset's key fields, in the same order. |
| `join_type` | string | `left` (default) keeps every row of the dataset the query starts from. `inner` keeps only the rows with a match. |
| `cardinality` | string | `one_to_one`, `one_to_many`, `many_to_one` or `many_to_many`. See [Relationship cardinality](#relationship-cardinality). |
| `trusted` | bool | Skips de-duplication on the join. Default `false`. See [Trusted relationships](#trusted-relationships). |
| `name` | string | A name for the relationship, usable as a path segment. |
| `description`, `meta` | string, object | A description, and arbitrary JSON metadata. |

<a id="bidirectional-traversal"></a>**A relationship works in both directions.** With `sales → customers`
declared, a query on `customers` can read `sales.revenue`. Declare each relationship once: the same relationship
declared again from the other side is refused.

**Two relationships between the same pair** make a path through that pair ambiguous, and the query fails. Give each
a `name` and write it in the path, from either side: `orders.billing_customer.name`.

### Relationship cardinality

`cardinality` is read from this dataset to the other: on `sales → customers`, `many_to_one` means many sales for
one customer. Leave it out when you do not know it.

Cardinality does not change the join. It tells SLayer which hops lead to at most one row. A hop is to-one when the
relationship says so in that direction, or when its key on the far side is that dataset's primary key or a `unique`
field. A dimension reached over to-one hops splits a metric exactly. Over any other hop the metric's cells overlap,
and the response carries an `associated` warning; see
[Cross-dataset metrics](cross-dataset-queries.md#cross-dataset-metrics).

Ingestion sets `many_to_one` on a foreign key, or `one_to_one` when the key is also unique. To read it from the data
instead:

```bash
slayer validate-datasets --datasource jaffle_shop --cardinality
```

This scans each side of every relationship in full. Add `--persist-cardinality` to write the result back. The report
also lists the relationships that are not provably to-one. See the
[CLI reference](../reference/cli.md#slayer-validate-datasets).

### Trusted relationships

SLayer does not assume that the data fits a declared cardinality. It de-duplicates the far side of a hop, so a
duplicated row there does not count a row twice. A to-one hop is trusted, and joined without that step, when:

- its relationship sets `trusted: true`; or
- its key on the far side is one of that dataset's `enforced_keys`, which ingestion records from primary-key and
  unique constraints on [databases that enforce them](ingestion.md); or
- its far side is unique by construction, such as the grain of a query stage.

A trusted hop returns the same values on data that fits the declaration. On data that breaks it, the result is
undefined.

### Dataset filters

`filters` is a list of SQL conditions; a row must pass all of them. They apply wherever the dataset's rows are read:
as a query's population, across a relationship, or inside another dataset's metric. A filter is row-level SQL: a bare
name is a source column, a path is a field, and it cannot aggregate.

### Query-backed datasets

A dataset with `source_queries` is query-backed: its rows are the result of the last stage.
<a id="creating-datasets-from-queries"></a>Create one from YAML, as in
[Save a query as a dataset](#save-a-query-as-a-dataset), or pass `query` to the MCP tool `create_dataset`.

- **Stages** are written as in a [query list](saved-and-multistage-queries.md#query-lists). Every stage but the
  last needs a `name`, and a stage can read the stages before it.
- **Fields** come from the last stage's result. Do not write them: SLayer generates them when the dataset is saved.
- **Use** it like any other dataset. It can declare `relationships` and `metrics` on its fields. You can also run
  its query by name and [refine it](saved-and-multistage-queries.md#refining-a-saved-query):
  `slayer query monthly_revenue`.

A generated field is named after its query entry. Dots in a path become `__`.

| Query entry | Field name |
|-------------|------------|
| `orders.customer_id` | `customer_id` |
| `stores.name` | `stores__name` |
| `count(orders.*)` | `_count` |
| `sum(orders.order_total)` | `order_total_sum` |
| An entry with `"alias": "revenue"` | `revenue` |

### Variables in dataset SQL

A `{name}` placeholder takes its value when a query runs. It works in a dataset's `sql` and `filters`, in a field's
`filter` and dialect entries, in a metric's `expression`, and in the stages of a query-backed dataset. For variables
in queries, see [Variables](filters.md#variables).

| Form | What it does |
|------|--------------|
| `{floor}` | Takes a number or a boolean. |
| `'{region}'` | Takes a string. Write the quotes yourself. |
| `IN ({regions})` | Takes a list. SLayer quotes each string in it. An empty list is an error. |
| `{? region IN ({regions}) ?}` | An optional block, in a dataset's `sql`. It becomes a condition that is always true when one of its variables has no value. |
| `{{`, `}}` | Literal braces. |

- **A value comes from**, first match wins: runtime variables (`slayer query --variables`), the query's `variables`
  (a stage's own before the outer query's), then the dataset's `query_variables`.
- **A placeholder without a value fails the query**, but only when the query reads the text that holds it.
- **A value is always a literal.** A variable cannot supply a column name or other SQL.
- `slayer inspect` lists a dataset's variables and marks the required ones.

## Worth knowing

- **A bare name is a source column** in a field's `expression` and `filter` and in dataset `filters`. Only in a
  metric is it a field or metric. To read a field from a field, write the path: `sales.tax_share`.
- **A field `filter` blanks values; it does not remove rows.** `count(sales.*)` still counts every row. To drop rows,
  use dataset `filters` or a query's `filters`.
- **Dataset `filters` follow the dataset everywhere**, also when another dataset reaches it through a relationship.
- **A sole primary-key field cannot be summed or averaged.** See [Aggregation eligibility](#aggregation-eligibility).
- **A query-backed dataset's fields are a snapshot**, refreshed when the dataset is saved, not when it is queried.
