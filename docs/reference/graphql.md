# GraphQL API

SLayer serves a GraphQL API at `POST /graphql`. Its schema comes from your datasets: each dataset is a field you can
query, with its fields and metrics inside it. Each dataset field runs one SLayer [query](../concepts/queries.md).

Apps and front ends that speak GraphQL use it. They send a GraphQL query and get typed JSON back, one object per
group. Your agent uses [MCP](mcp.md) instead. Both run the same queries and return the same numbers.

!!! example "What it looks like"

    ```graphql
    {
      jaffle_shop {
        orders {
          status
          order_count
          total_revenue
        }
      }
    }
    ```

    ```text
    {"data": {"jaffle_shop": {"orders": [
      {"status": "cancelled", "order_count": 8300,   "total_revenue": 92078.95},
      {"status": "completed", "order_count": 247716, "total_revenue": 2725433.72},
      {"status": "refunded",  "order_count": 19149,  "total_revenue": 212185.13}
    ]}}}
    ```

    You get one object per status, not one per order. The field runs the same query as this `POST /query` body:

    ```json
    {
      "population": "orders",
      "dimensions": ["orders.status"],
      "metrics": ["orders.order_count", "orders.total_revenue"]
    }
    ```

## Send a request

`slayer serve` answers GraphQL with no extra setup. Send a JSON body with a `query` string, and `variables` if the
query has any.

```bash
slayer serve --storage ./slayer_data

curl -X POST http://localhost:5143/graphql \
  -H 'Content-Type: application/json' \
  -d '{"query": "{ jaffle_shop { orders { status order_count } } }"}'
```

Add `--graphiql` to also serve GraphiQL, an in-browser query editor, at `GET /graphql`.

## How datasets map to the schema

| In your datasets | In GraphQL | Example |
|------------------|------------|---------|
| Datasource | A field at the root. | `jaffle_shop` |
| Dataset | A field under its datasource. It returns a list, one object per group. | `orders` |
| Field | A field. Selecting it groups the rows. | `status` |
| Date or timestamp field | An object. `value` is the date, and each period is a field. | `ordered_at { month }` |
| Saved metric | A field. It is computed for each group. | `total_revenue` |
| Row count, or an aggregation with no saved metric | Under `aggregate`: the function, then the field. | `aggregate { count sum { order_total } }` |
| Relationship to one row | An object with the other dataset's fields. They group the rows. | `stores { name }` |
| Relationship to many rows | An object with the other dataset's metrics and `aggregate` only. | `orders { order_count }` on `stores` |
| Description or label | The description in the schema, so GraphiQL shows it. | |

The dataset field you start from sets what you count. `stores { name orders { order_count } }` lists every store,
with 0 orders for a store that has none.

A relationship leads to one row when its `cardinality` is `many_to_one` or `one_to_one`, or when it joins on the
other dataset's `primary_key` or one of its `unique_keys`. Otherwise it leads to many rows.

A date field's periods are `day`, `week`, `week_sunday`, `month`, `quarter` and `year`. A timestamp also has `hour`,
`minute` and `second`. Each [custom granularity](../concepts/time.md#custom-granularities) adds one more.

## Examples

Every example runs on the bundled demo (`slayer datasources create demo --ingest`).

### Top stores by revenue

Select `stores { name }` to group orders by store. `orderBy` and `limit` keep the top three.

```graphql
{
  jaffle_shop {
    orders(orderBy: [{total_revenue: DESC}], limit: 3) {
      stores { name }
      total_revenue
    }
  }
}
```

```text
[{"stores": {"name": "Brooklyn"},     "total_revenue": 1454657.9},
 {"stores": {"name": "Philadelphia"}, "total_revenue": 1303962.44},
 {"stores": {"name": "Chicago"},      "total_revenue": 149107.18}]
```

### Revenue by month

Pick the period under the date field. The `where` keeps the last six months.

```graphql
{
  jaffle_shop {
    orders(where: {ordered_at: {value: {gte: "last 6 months"}}}) {
      ordered_at { month }
      total_revenue
    }
  }
}
```

### Filter rows

The entries in one `where` object must all hold. Nest through relationship fields to filter on another dataset.

```graphql
{
  jaffle_shop {
    orders(where: {status: {eq: "completed"}, stores: {name: {in: ["Brooklyn", "Chicago"]}}}) {
      stores { name }
      order_count
    }
  }
}
```

```text
[{"stores": {"name": "Brooklyn"}, "order_count": 119582},
 {"stores": {"name": "Chicago"},  "order_count": 12058}]
```

### Filter groups by a metric

A filter on a metric or on `aggregate` keeps or drops whole groups, like SQL `HAVING`.

```graphql
{
  jaffle_shop {
    orders(where: {total_revenue: {gt: 1000000}}) {
      stores { name }
      total_revenue
    }
  }
}
```

```text
[{"stores": {"name": "Brooklyn"},     "total_revenue": 1454657.9},
 {"stores": {"name": "Philadelphia"}, "total_revenue": 1303962.44}]
```

### Aggregate a field without a saved metric

Put the function under `aggregate`, then the field. Aliases give one function several arguments.

```graphql
{
  jaffle_shop {
    orders {
      status
      aggregate {
        count
        sum { order_total }
        median: percentile(p: 0.5) { order_total }
        p90: percentile(p: 0.9) { order_total }
      }
    }
  }
}
```

The first object. `sum` is a `Decimal`, so it comes back as a string:

```text
{"status": "cancelled",
 "aggregate": {"count": 8300, "sum": {"order_total": "92078.95"},
               "median": {"order_total": 6.36}, "p90": {"order_total": 21.2}}}
```

### Metrics from a related dataset

On `stores`, the `orders` field holds metrics for each store's orders.

```graphql
{
  jaffle_shop {
    stores(orderBy: [{name: ASC}], limit: 3) {
      name
      orders { order_count total_revenue }
    }
  }
}
```

```text
[{"name": "Brooklyn",    "orders": {"order_count": 132830, "total_revenue": 1454657.9}},
 {"name": "Chicago",     "orders": {"order_count": 13348,  "total_revenue": 149107.18}},
 {"name": "Los Angeles", "orders": {"order_count": 0,      "total_revenue": null}}]
```

### GraphQL variables and a time zone

Pass values as GraphQL variables, as in any GraphQL API. `timeZone` reads dates in that zone.

```graphql
query ($status: String, $tz: String) {
  jaffle_shop {
    orders(where: {status: {eq: $status}}, timeZone: $tz, orderBy: [{ordered_at: {day: DESC}}], limit: 7) {
      ordered_at { day }
      order_count
    }
  }
}
```

Send `{"status": "completed", "tz": "America/New_York"}` as `variables`.

## Reference

### Arguments

Every dataset field takes these arguments. All are optional.

| Argument | What it does |
|----------|--------------|
| `where` | Filters rows or groups. See [Filters](#filters). |
| `orderBy` | A list of sort entries. See [Order](#order). |
| `limit` | The most objects to return. Default 10,000, maximum 100,000. `limit: 0` returns none. |
| `offset` | Objects to skip. Default 0. |
| `timeZone` | An IANA zone, such as `America/New_York`. See [Time zone](#time-zone). |
| `variables` | Values for the dataset's `{variables}`. Present only when there is one. See [Query variables](#query-variables). |

A field without `limit` that has more objects stops at 10,000 and gets a [`truncated` warning](#responses-and-errors).
Page through the rest with `limit` and `offset`.

### Filters

`where` has the same shape as the object you select:

- One entry per field and saved metric, with operators such as `{status: {eq: "completed"}}`.
- One entry per relationship field, nested the same way.
- An `aggregate` entry, such as `{aggregate: {sum: {order_total: {gt: 0}}}}`.
- A date field takes `value` or a period: `{ordered_at: {month: {eq: "last month"}}}`.
- `and`, `or` and `not` at every level.

Below a relationship to many rows, a filter takes only metrics and `aggregate`.

| Filter type | Operators |
|-------------|-----------|
| `StringFilter`, `ValueFilter` | `eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `in`, `notIn`, `isNull`, `like`, `notLike`, `ilike` |
| `LongFilter`, `DecimalFilter`, `FloatFilter` | `eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `in`, `notIn`, `isNull` |
| `DateFilter`, `LocalTimeFilter`, `DateTimeFilter`, `DateTimeTzFilter` | The same as numbers. |
| `BooleanFilter` | `eq`, `ne`, `isNull` |
| A list filter, such as `StringListFilter` | `eq`, `ne`, `isNull`. It compares whole lists. |

| Operator | Means |
|----------|-------|
| `eq`, `ne`, `gt`, `gte`, `lt`, `lte` | `=`, `!=`, `>`, `>=`, `<`, `<=`. `eq: null` means `IS NULL`. |
| `in`, `notIn` | The value is, or is not, in the list. |
| `isNull` | `true` keeps only nulls, `false` drops them. |
| `like`, `notLike`, `ilike` | SQL patterns. `%` matches any text, `_` one character. `ilike` ignores case. |

A date operand takes any [time point](../concepts/time.md#time-points) that `POST /query`
takes: `"2025-03"`, `"2025-03-01T10:00:00"` or `"last 3 months"`. Relative points follow the server's clock.

SLayer compares every filter value as the literal you give. A value is never read as SQL.

### Order

Each `orderBy` entry names one field with `ASC` or `DESC`: `{stores: {name: ASC}}` or
`{aggregate: {sum: {order_total: DESC}}}`.

- To sort by a period, such as `ordered_at { month }`, select that period too.
- You can sort by a field or metric you did not select.
- Nulls come last in both directions.
- Selected fields that no entry names sort after your entries, ascending, so pages never overlap.

### Aggregation functions

`aggregate` has `count`, the number of rows, and one function per [aggregation](../concepts/expressions.md#aggregations).
Each function lists the fields it suits. `sum` and `avg` list number fields, for example.

- Each [custom aggregation](../concepts/datasets.md#custom-aggregations) of the dataset is one more function.
- `first` and `last` appear only when the dataset has a default time dimension.
- A field's `allowed_aggregations` limits the functions that list it.

Some functions take arguments. The arguments apply to every field you select under the function.

| Argument | Type |
|----------|------|
| `p` of `percentile`, `percentile_disc` and `percentile_approx` | `Float` |
| `weight` of `weighted_avg`, `other` of `corr`, `covar_samp` and `covar_pop` | A number field of the dataset, from an enum. |
| A custom aggregation's parameter whose default is a field | A field of the dataset, from an enum. |
| Any other custom aggregation's parameter | `Float` |

An argument is optional when the dataset gives it a default. In `where` and `orderBy`, write it next to the field:
`{aggregate: {percentile: {p: 0.9, order_total: {gt: 0}}}}`.

### Time zone

Without `timeZone`, dates and times are read as stored. With it, periods, filters and returned
times use that zone's clock, as with a query's `time_zone`. See [Time zones](../concepts/time.md#time-zones).

Each dataset field has its own zone, so one request can read two zones.

### Query variables

A dataset can use `{variables}` in its SQL, filters or saved metrics. Its field then takes a `variables` argument,
with one key per variable.

!!! note "Illustrative schema"
    The demo datasets use no variables. Here `shop.orders` has a saved metric that reads `{floor}`.

```
{
  shop {
    orders(variables: {floor: 100}) {
      status
      big_orders
    }
  }
}
```

A variable with a default is optional. A variable with no default that the dataset's SQL or filters use is required.
Values keep their JSON type: text, number, boolean or a list.

### Types

| Data type | GraphQL type | Returned as |
|-----------|--------------|-------------|
| `String` | `String` | A string. |
| `Integer` | `Long` | A number. |
| `Decimal` | `Decimal` | A string with the exact digits, such as `"92078.95"`. |
| `Float` | `Float` | A number. NaN and Infinity are `null`. |
| `Boolean` | `Boolean` | A boolean. |
| `Date` | `Date` | An ISO 8601 date. |
| `Time` | `LocalTime` | An ISO 8601 time. |
| `DateTime` | `DateTime` | An ISO 8601 date and time, with no offset. |
| `DateTimeTz` | `DateTimeTz` | An RFC 3339 date and time, with the database's offset. |
| `Array` | A list of the item type, such as `[String]` | An array. |
| Any other, or none | `Value` | The value's own JSON type. |

A metric's type comes from the value its query returns. Over a `Decimal` field, `sum` and `max` are `Decimal`, and
`avg` is `Float`. A saved metric with the type `Decimal` is `Decimal`. On the demo, `total_revenue` is `Float`.

### Names in the schema

Type names start with the datasource and the dataset: `jaffle_shop_orders` for the object and
`jaffle_shop_orders_Aggregate` for a relationship to many rows.

A datasource or dataset name that GraphQL cannot use is adjusted. Each character outside `A-Z`, `a-z`, `0-9` and `_`
becomes `_`, so `sales-eu` is `sales_eu`. A name that still clashes is left out.

A field, metric, relationship or aggregation is left out, never renamed, when:

- Its name is not a valid GraphQL name, or starts with `__`.
- GraphQL uses the name itself: `aggregate`, `and`, `or`, `not`, `null`, `true` or `false`.
- It clashes with another name of the same type.
- It is a relationship back to its own dataset, or one of two unnamed relationships between the same datasets.

REST, MCP and SLayer SQL still read a left-out name. Saving the dataset through `slayer serve` returns a
`graphql_name` warning for it, and the server logs it.

`_meta` at the root lists what was adjusted or left out, and why:

```graphql
{
  _meta {
    schemaHash
    adjusted { datasource dataset original name }
    skipped { datasource dataset member kind reason detail }
  }
}
```

| `_meta` field | What it holds |
|---------------|---------------|
| `schemaHash` | A value that changes when the schema changes. Compare it to know when to read the schema again. |
| `adjusted` | Each adjusted name, with its original. |
| `skipped` | Each left-out name. `kind` is what it is, such as `dataset` or `field`. `detail` explains, or is `null`. |

| `reason` | Means |
|----------|-------|
| `invalid name` | The name is not a valid GraphQL name, or starts with `__`. |
| `reserved name` | GraphQL or SLayer uses the name itself. |
| `collision` | Another name of the same type is the same. |
| `coinciding type names` | Two datasets would get the same type name. |
| `needs a variable` | It needs a variable that a GraphQL request cannot pass. |
| `not a simple path` | The relationship leads back to its own dataset. |
| `unaddressable relationship` | Two relationships between the same datasets have no names to tell them apart. |
| `failed to load` | The stored dataset, datasource or semantic model cannot be loaded. |
| `failed to build` | The dataset's GraphQL types failed to build. |

### Schema updates

The schema follows your datasets, with no restart. The first request after you save, change or delete a dataset
still gets the previous schema. Later requests get the new one once it is ready.

A dataset that fails to load or build is left out and listed in `_meta`. The rest of the schema still works.

### Responses and errors

The server follows the GraphQL over HTTP specification. Send one request per body, as
`application/json`. A failed dataset field is `null` in `data`, with an entry in `errors`. The other fields keep their
data.

```text
{"data": {"jaffle_shop": {"orders": null, "stores": [{"store_count": 6}]}},
 "errors": [{"message": "jaffle_shop.orders: TimeZoneError: Unknown time zone 'Mars/Base' ...",
             "path": ["jaffle_shop", "orders"], "extensions": {"code": "BAD_QUERY"}}]}
```

Warnings are under `extensions.warnings`, by dataset field. Each is a [query warning](../concepts/queries.md#response):

```text
{"extensions": {"warnings": {"jaffle_shop.orders": [
  {"kind": "truncated", "returned_rows": 10000, "hint": "pass limit and offset to page through the rest"}]}}}
```

| Case | HTTP status |
|------|-------------|
| Any method but `POST`, or a `GET` that is not for GraphiQL | 405, with an `Allow` header. |
| A `Content-Type` other than `application/json` | 415. |
| A body that is too large, not JSON, a list, or has no `query` | 400. |
| A persisted query without `query` | 400. |
| No schema built yet | 503, with a `Retry-After` header. |
| A document that does not parse or validate | 400 with `Accept: application/graphql-response+json`. 200 otherwise. |
| The query ran | 200, with `errors` for any field that failed. |

Every answer is a GraphQL response with at least `errors`. Each error has a code in `extensions.code`:

| Code | Means |
|------|-------|
| `INVALID_QUERY` | The request is not valid GraphQL, or it breaks a [limit](#limits). |
| `METHOD_NOT_ALLOWED` | The HTTP method is not allowed. |
| `PERSISTED_QUERY_NOT_SUPPORTED` | The body is a persisted query. |
| `BAD_QUERY` | SLayer refused the query. The message is the one `POST /query` gives. |
| `SCHEMA_DRIFT` | The database no longer matches the dataset. See [Schema drift](../concepts/schema-drift.md). |
| `DATABASE_ERROR` | The database failed. `extensions.kind` says how, as in REST. |
| `INTERNAL` | A server error. The server log has the details. |

## Limits

SLayer refuses a request that breaks a limit before any query runs. Set a limit with an environment variable before
you start the server.

| Variable | Default | Limits |
|----------|---------|--------|
| `SLAYER_GRAPHQL_MAX_REQUEST_BYTES` | `1048576` | Bytes in the request body. |
| `SLAYER_GRAPHQL_MAX_DOCUMENT_BYTES` | `65536` | Bytes in the query document. |
| `SLAYER_GRAPHQL_MAX_FIELDS` | `1000` | Fields selected in the operation. |
| `SLAYER_GRAPHQL_MAX_ROOT_FIELDS` | `10` | Dataset fields in one request. |
| `SLAYER_GRAPHQL_MAX_ALIASES` | `50` | Aliases in one request. |
| `SLAYER_GRAPHQL_MAX_DEPTH` | `5` | Relationship fields nested below a dataset field. |
| `SLAYER_GRAPHQL_DEFAULT_LIMIT` | `10000` | Objects a dataset field returns without `limit`. |
| `SLAYER_GRAPHQL_MAX_LIMIT` | `100000` | The largest `limit`. |
| `SLAYER_GRAPHQL_MAX_ROWS` | `100000` | Objects of all dataset fields in one request. |
| `SLAYER_GRAPHQL_MAX_CONCURRENT_FIELDS` | `4` | Dataset fields of one request that run at the same time. |
| `SLAYER_GRAPHQL_MAX_LIST_VALUES` | `1000` | Values in one list operand, or in one list in `variables`. |
| `SLAYER_GRAPHQL_MAX_WHERE_CONDITIONS` | `100` | Conditions in one `where`. |
| `SLAYER_GRAPHQL_REBUILD_BACKOFF_SECONDS` | `10` | Seconds before a failed schema build is tried again. |
| `SLAYER_GRAPHQL_INTROSPECTION_CACHE_BYTES` | `67108864` | Bytes of memory for answering a repeated introspection request without running it again. |
| `SLAYER_GRAPHQL_INTROSPECTION` | `on` | `off` refuses introspection and `_meta`. |

When fields without `limit` share a request, they split the rows that `SLAYER_GRAPHQL_MAX_ROWS` leaves. A field cut
short gets a `truncated` warning. The server does not start if a value is not valid.

## Not in GraphQL

Use [`POST /query`](rest-api.md) for these:

- `date_range` and `whole_periods_only`.
- Every row instead of one per group: `"distinct_dimension_values": false`.
- Query lists, and saved queries run by name.
- `dry_run` and `explain`.
- [Transforms](../concepts/expressions.md#transform-functions) and filter text. Save a transform as a metric to use it.
- The count of one field's non-null values. Save it as a metric to use it.
- Strict [Ossie Layer 3](../interfaces/ossie-layer-3.md) mode.
- [SLayer SQL](../interfaces/slayer-sql.md) statements. Send them to [`POST /sql`](rest-api.md#post-sql).

## Security

`/graphql` has the same access as `/query`. The server has no authentication, so run it only on a trusted network.

- `hidden` removes a dataset or field from the schema only. It is not access control: `POST /query` still reads it.
- `SLAYER_GRAPHQL_INTROSPECTION=off` refuses `__schema`, `__type` and `_meta`, and errors stop suggesting names.
- `/graphql` sends no CORS headers. A browser app on another origin calls it through its own backend or a proxy.

## Observability

[Usage reporting](usage-reporting.md) counts a GraphQL request as the route `/graphql`.

With [OpenTelemetry](opentelemetry.md) on, a request is one REST request span. Each dataset field is a
`slayer.graphql.root_field` span under it, with its query span below.

| Attribute | On | Holds |
|-----------|----|-------|
| `graphql.operation.type` | Request span | `query`, `mutation` or `subscription`. |
| `slayer.graphql.root_field.path` | Root-field span | The field's schema path, such as `jaffle_shop.orders`, even under an alias. |
| `error.type` | Root-field span | The error code, when the field failed. |
| `graphql.operation.name`, `graphql.document` | Request span | The operation name and the document. Only with content capture. |
| `slayer.graphql.root_field.alias` | Root-field span | The client's alias. Only with content capture. |
| `slayer.graphql.root_field.query` | Root-field span | The `POST /query` body the field ran. Only with content capture. |

Content capture is `SLAYER_OTEL_CAPTURE_CONTENT=on`. Filter values and aggregation arguments stay out of the captured
query body. They appear as variables such as `{w0}`.

## Worth knowing

- **Selected fields are the query.** A field you select groups the result. Aliases and fragments change only the
  response's shape.
- **Start from the dataset you want one object per.** `stores { orders { order_count } }` lists stores with no
  orders. `orders { stores { name } }` does not.
- **`Decimal` values are strings,** so no digits are lost. REST returns them as numbers.
- **`ne`, `notIn` and `not` skip nulls,** as in `POST /query`. Add `isNull: true` in an `or` to keep them.
- **A request without `limit` stops at 10,000 objects per field,** with a `truncated` warning. `POST /query` has no
  default limit.

## See also

- [Queries](../concepts/queries.md): what each dataset field runs.
- [Datasets](../concepts/datasets.md): where the schema comes from.
- [REST API](rest-api.md) and [MCP](mcp.md): the other ways to query.
