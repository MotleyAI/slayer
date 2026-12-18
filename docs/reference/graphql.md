# GraphQL API

`slayer serve` answers read-only GraphQL queries at `POST /graphql`. The schema is generated from your stored
models, so a GraphQL client gets typed fields, autocomplete and introspection without extra configuration. Each
dataset field runs one SLayer query through the same execution path as `POST /query`, so both return the same results
for the same question.

## Start

Every install of SLayer includes GraphQL. Start the server as usual:

```bash
slayer serve --storage ./slayer_data
```

To open the GraphiQL page (an in-browser query editor) at `GET /graphql`, start the server with `--graphiql`:

```bash
slayer serve --graphiql --storage ./slayer_data
```

The page loads GraphiQL from its public CDN. It is served only to a `GET` whose `Accept` header names `text/html`
itself, as a browser's does; `*/*` and `text/*` do not count. The page posts to `graphql` relative to its own address,
so it also works behind a path prefix. Its `Content-Security-Policy` allows only the GraphiQL scripts and requests to
the same origin, and no framing. Without `--graphiql`, `GET /graphql` serves no page: it answers HTTP 405 with
`Allow: POST`. With `--graphiql`, a `GET` that does not ask for the page answers HTTP 405 with `Allow: GET, POST`.

## Schema

The query root has one field per datasource. Each datasource field has one field per dataset. A dataset field
returns a list of objects, one object per group: the dimensions you select group the rows, as in a `POST /query`
body with those dimensions. A selection of `status` only returns one object per status, not one per order.

Each dataset has two types. The object type, such as `jaffle_shop_orders`, has these fields:

- Each field of the dataset, such as `status`.
- Each saved metric of the dataset, such as `total_revenue`.
- `aggregate`, for aggregations that the model does not name (see below).
- One field for each relationship, such as `stores` or `items`.

The aggregate type, such as `jaffle_shop_orders_Aggregate`, has the same saved metrics, `aggregate` and relationship
fields, and no dimensions.

Only saved metrics get a name of their own, as in SLayer SQL, where you evaluate a saved metric with `AGG(m)`. To
aggregate a field that no metric covers, select it under `aggregate`. The function comes first, then the field:

```graphql
{
  jaffle_shop {
    orders {
      status
      aggregate {
        count
        sum { order_total }
        avg { order_total subtotal }
      }
    }
  }
}
```

`count` is the number of rows, like SQL `COUNT(*)`. Each other field of `aggregate` is one aggregation function, and
it lists the fields that the function suits:

- The function must suit the field's data type, as in REST. For example, `sum` and `avg` take numbers.
- A field that is the dataset's only primary key offers only `count_distinct`, `count_distinct_approx`, `min`, `max`
  and `collect`, and no custom aggregation.
- If the field has `allowed_aggregations`, only those functions offer it.
- `first` and `last` appear only when the dataset has a default time dimension.
- Each custom aggregation of the dataset is one more function.
- An aggregation with parameters takes them as arguments on the function field. See
  [Aggregation arguments](#aggregation-arguments).
- `weighted_avg`, `corr`, `covar_samp` and `covar_pop` take a field of the dataset as an argument, so they appear only
  when the dataset has a numeric field to pass.
- `collect` returns, for each group, the list of the field's values in that group, for example `collect { status }`.
  It works only on a database with native lists, as in REST, and you cannot filter or sort by it.

GraphQL does not offer the count of non-null values of one field. Use REST or SLayer SQL for that, or save it as a
metric of the dataset.

A relationship field holds one object, never a list:

- If each row joins at most one row of the target (a to-one join), the field has the target's object type. On
  `orders`, the field `stores` lets you select `stores { name }`, and the store name becomes a dimension.
- Otherwise (a to-many join), the field has the target's aggregate type. On `stores`, the field `orders` lets you
  select `orders { aggregate { sum { order_total } } }`, the order total of each store. Every relationship field below an aggregate
  type also has an aggregate type.

A join counts as to-one when its relationship declares the cardinality `many_to_one` or `one_to_one`, or when its
join columns on the target cover the target's primary key or another unique key set. To make a join to-one, declare
the cardinality, or declare the target's key fields its `primary_key` or one of its `unique_keys`.

You can nest relationship fields as deep as the depth limit allows. A path that visits the same dataset twice, such
as `orders { customers { orders { ... } } }`, is refused.

A date or timestamp dimension is an object. Its `value` field is the dimension itself. Its other fields truncate it
to a granularity: `day`, `week`, `week_sunday`, `month`, `quarter` and `year`, and also `hour`, `minute` and `second`
for a timestamp. Each [custom granularity](../concepts/time.md#custom-granularities) of the datasource that the
dimension supports is one more field, named by the granularity. A dimension whose field sets a `granularity` offers
only that granularity and the ones it nests into: `month` gives `month`, `quarter` and `year`.

Field types follow the model's data types:

| Data type | GraphQL type | JSON form |
| -- | -- | -- |
| `String` | `String` | string |
| `Integer` | `Long` | number |
| `Decimal` | `Decimal` | string with the exact digits; REST writes a JSON number |
| `Float` | `Float` | number; NaN and Infinity are `null` |
| `Boolean` | `Boolean` | boolean |
| `Date` | `Date` | ISO 8601 date string |
| `Time` | `LocalTime` | ISO 8601 time string |
| `DateTime` | `DateTime` | ISO 8601 string with no offset |
| `DateTimeTz` | `DateTimeTz` | RFC 3339 string with the offset the database returns |
| `Array` | a list of the element's type, such as `[String]`; `[Value]` when the element type is unknown | array |
| other, or a field or metric with no data type | `Value` | the value's JSON form |

A saved metric or a function under `aggregate` is typed from the value its query returns, not from the field's data
type. Over a `Decimal` field, `sum` and `max` are `Decimal` and `avg` is `Float`, because the engine computes an average
as a floating-point number; a metric declared `Decimal` is `Decimal`.

A `Value` field is filtered with `ValueFilter`. Its operand keeps its JSON type: `note: {eq: "007"}` compares with the
text `007`, and `note: {eq: 7}` with the number 7. A value that a field's type cannot represent, such as text in a
`Long` field, makes that field `null` with an `INTERNAL` error. The error never holds the value.

A dataset root field is a nullable list of non-null objects, such as `[jaffle_shop_orders!]`. The datasource fields,
`_meta`, `aggregate`, each function under it, each time dimension object and each relationship field are non-null.
Every dimension and metric field, `count`, each field under a function, `value` and each granularity field are
nullable, and `collect` and an `Array` field are nullable lists of nullable values. A time dimension with no value is
an object whose fields are all `null`, and a to-one relationship with no
matching row is an object whose fields are all `null`. The scalars `Date`, `LocalTime` and `DateTimeTz` give RFC 3339
section 5.6 as their `specifiedByURL`, and `DateTime` gives ISO 8601.

A `DateTimeTz` value is written as `POST /query` writes it, with the offset the database returns. The granularity
fields of a `DateTimeTz` dimension, such as `month`, are typed `DateTime` and carry no offset, because `POST /query`
returns a truncated timestamp as a wall-clock value.

An `Array` field returns a list for each group. Its filter is the list filter of its element type, such as
`StringListFilter`, or `ValueListFilter` when the element type is unknown. It takes `eq` and `ne` with a list, compared
as `POST /query` compares two lists, and `isNull`. An `Array` field has no `orderBy` entry.

The schema carries the descriptions from your models, so GraphiQL and other clients show them:

- A dataset's description is on its types and its root field.
- A field's or metric's label and description are on its field. If it has both, the label comes first, then a blank
  line, then the description.
- A relationship's description is on its relationship field.
- A saved metric that needs a time dimension, such as `cumsum(revenue)` with no `order_by=`, ends its description with a note that it
  needs a selected time granularity. Selecting it without one fails that root field with `BAD_QUERY`, as `POST /query`
  refuses the same query.
- A custom aggregation's description is on its function under `aggregate`.

The built-in parts, such as `where`, `orderBy`, `limit`, each filter operator, `aggregate`, `count` and `_meta`, also
have descriptions.

A datasource or dataset name that is not a valid GraphQL name is adjusted: each character outside `[A-Za-z0-9_]`
becomes `_`, and a leading digit gets a `_` prefix. For example, the datasource `sales-eu` is the field `sales_eu`.
If another datasource is already named `sales_eu`, that one keeps the name and `sales-eu` is left out. If two adjusted
names are the same, such as `eu-west` and `eu west`, both are left out. Give datasources valid GraphQL names to avoid
this.

A field, metric, relationship or custom aggregation is left out of GraphQL, never renamed, if one of these is true:

- Its name is not a valid GraphQL name, such as `order total`, or it starts with `__`.
- Its name is `aggregate`, `and`, `or`, `not`, `null`, `true` or `false`. GraphQL uses these names itself. The
  comparison is exact, so a field named `Not` stays.
- It collides with an earlier field of the same type. Dimensions come first, then metrics, then relationships.
- It is a relationship that leads back to its own dataset, or one of two relationships between the same datasets
  that have no name of their own.

A relationship with no name of its own is named after the dataset it leads to. When GraphQL adjusts that dataset's
name, the relationship field takes the adjusted name: a relationship to `order-items` is the field `order_items`. A
relationship whose own name is not a valid GraphQL name, such as `line-items`, is left out.

REST, MCP and SLayer SQL still read a left-out name. You learn about it in three places:

- Saving the dataset through `slayer serve`, over REST or its mounted MCP server, returns a `graphql_name` warning for
  each such name. Standalone `slayer mcp`, the CLI and an engine you build in Python return none; to get it on your
  own engine, call `slayer.graphql.register_name_warnings(engine)`.
- `slayer serve` logs a warning for each left-out name when it builds the schema.
- The root field `_meta` lists each adjusted name with its original, and each left-out name with the reason:

```graphql
{
  _meta {
    schemaHash
    adjusted { datasource dataset original name }
    skipped { datasource dataset member kind reason detail }
  }
}
```

  `_meta`, `adjusted` and `skipped` are never `null`. In each entry, `dataset` is `null` for a datasource, a semantic
  model or a model-scoped metric, and `member` is `null` for a dataset or datasource. `kind` is `datasource`,
  `dataset`, `semantic_model`, `field`, `metric`, `relationship`, `aggregation` or `granularity`. `detail` names the
  rival of a collision, gives advice, names the semantic model whose failure left a dataset out, or is `null`.
  `schemaHash` is the lowercase hexadecimal SHA-256 of the printed schema, so a client can tell cheaply when the
  schema changed. With `SLAYER_GRAPHQL_INTROSPECTION=off`, `_meta` is refused like introspection.

  `reason` is one of these:

  | Reason | Meaning |
  | -- | -- |
  | `invalid name` | The name is not a valid GraphQL name, or it starts with `__`. For an aggregation, this can also be a parameter without a default whose name is such a name. |
  | `reserved name` | GraphQL uses the name itself: a member named `aggregate`, `and`, `or`, `not`, `null`, `true` or `false`, a custom aggregation named `count`, a custom granularity named `value`, a datasource named `_meta`, or a dataset with a query variable that starts with `__slayer_`. |
  | `collision` | Another name of the same type, or another adjusted datasource or dataset name, is the same. A field with the name of an aggregation parameter is also listed with this reason: it is left out of the `where` and `orderBy` inputs of that function only (see [Aggregation arguments](#aggregation-arguments)). |
  | `coinciding type names` | Two datasets, or a dataset and a fixed type, would get the same type name. |
  | `needs a variable` | The dataset's SQL, a filter or a field, or one of its saved metrics (`metric`), needs a variable that has no default and whose name is not a valid GraphQL name or starts with `__`, which a GraphQL request cannot pass. |
  | `not a simple path` | The relationship leads back to its own dataset. |
  | `unaddressable relationship` | The relationships between two datasets have no name of their own to tell them apart. |
  | `failed to load` | The stored document of the datasource, dataset, semantic model, relationship or model-scoped metric cannot be loaded. A semantic model that fails lists each dataset it holds, or itself as `semantic_model` when those cannot be read. |
  | `failed to build` | The dataset's types failed to build, or the engine cannot read an aggregation's expression on the datasource's dialect. |

Type names come from exact names, so they never depend on the order of members or datasets. A dataset's types start
with the datasource's GraphQL name, an underscore and the dataset's name, as in `jaffle_shop_orders` and
`jaffle_shop_orders_Aggregate`. An aggregation function's type and a time dimension's type also carry their exact name,
as in `jaffle_shop_orders_Aggregate_sum` and `jaffle_shop_orders_Time_ordered_at`. A datasource's own type is
`Namespace_jaffle_shop`. Adding a member never changes an existing type name. If two datasets would still produce the
same type name, for example `orders` and `orders_Aggregate`, both are left out and `_meta` lists them. The suffixes
`_NumericField`, `_Field` and `_Variables` are taken the same way, for the types of
[aggregation arguments](#aggregation-arguments) and [query variables](#query-variables).

A dataset whose query uses a variable, such as a `{region}` in its SQL or a `{floor}` in a saved metric, takes the
value in the `variables` argument of its field. See [Query variables](#query-variables). A request cannot pass a
variable whose name is not a valid GraphQL name or starts with `__`, such as a declared `bad-name` or `__limit`. If that
variable has a default, the default applies.
If it has none and the dataset's SQL, a filter or a field uses it, the dataset is left out. If only saved metrics use
it, those metrics are left out and the dataset stays; `_meta` and the save warning name each of them. Query them with
REST and `variables`. A dataset stored with a query variable that starts with `__slayer_`, which
GraphQL uses for its own filter and argument values, is left out as a reserved name.

The schema follows the stored models, and you do not have to restart the server. The first schema is built in the
background when the server starts. After you save, change or delete a dataset, the next request starts a new build
and is answered with the last schema; requests after that build finishes see the new schema. A stored document that
fails to load, or a dataset whose types fail to build, is left out and listed in `_meta`, and the rest of the schema
is built. A dataset whose types fail GraphQL's own schema validation is left out the same way. A write that changes
no model, such as a saved memory, builds no new schema, and a new build types only the datasets that changed and
those related to them. The build runs in a worker thread, so the server keeps answering meanwhile. If the stored
models cannot be read, the server logs the failure once and keeps answering with the last
schema it built. It tries again when the stored models change, and at the latest after
`SLAYER_GRAPHQL_REBUILD_BACKOFF_SECONDS`. If no schema was ever built, requests answer HTTP 503 with an `INTERNAL`
error and a `Retry-After` header.

## Queries

This query returns the order count and order total per store for completed and placed orders on the demo data:

```graphql
{
  jaffle_shop {
    orders(
      where: {status: {in: ["completed", "placed"]}}
      orderBy: [{stores: {name: ASC}}]
      limit: 20
    ) {
      stores { name }
      aggregate {
        count
        sum { order_total }
      }
    }
  }
}
```

It runs the same query as this `POST /query` body, pinned to the `jaffle_shop` datasource:

```json
{
  "population": "orders",
  "dimensions": ["orders.stores.name"],
  "metrics": ["count(orders.*)", "sum(orders.order_total)"],
  "filters": ["orders.status in ('completed', 'placed')"],
  "order": [{"field": "orders.stores.name", "direction": "asc"}],
  "limit": 20
}
```

The selected dimensions become the query's dimensions, the selected granularity fields its time dimensions, and the
selected metrics its metrics, each read through the relationship fields it is nested in. A dataset field that
selects no dimension and no metric, for example only `__typename`, runs a `count(*)` query. Aliases and fragments
change only the shape of the response, never the query that runs. `@skip` and `@include` apply before the query is
built: a field they leave out is not part of the query, so a dimension they leave out does not group the result.

Each root field is pinned to its datasource. Two datasources can have a dataset with the same name, and each one
answers under its own datasource field.

Each root field sends no `to_many_handling`, so it runs in the default mode, as a `POST /query` body without
`to_many_handling` does. See
[Cross-dataset metrics](../concepts/cross-dataset-queries.md#cross-dataset-metrics).

GraphQL leaves these to `POST /query`:

- `date_range` and `whole_periods_only`.
- Raw rows (`"distinct_dimension_values": false`). A GraphQL list always holds one object per group.
- Multi-stage queries, and saved queries run by name.
- `dry_run` and `explain`.
- The strict [Ossie Layer 3 binding](../interfaces/ossie-layer-3.md) (`POST /query?conformance=ossie-l3`).
- [Transforms](../concepts/expressions.md#transform-functions) and raw filter text. To use a transform, save it as a
  metric on the dataset.

### Arguments

A dataset field takes these arguments:

| Argument | Description |
| -- | -- |
| `where` | A filter shaped like the object type, nested through relationship fields the same way. See [Filters](#filters). |
| `orderBy` | A list of entries shaped like the object type, `aggregate` included. Each entry names exactly one field with `ASC` or `DESC`. See [Order](#order). |
| `limit` | The row limit. The default is 10,000 and the maximum is 100,000. `limit: 0` returns no rows, and `limit: null` is the same as no `limit`. If a field without `limit` has more rows than its limit, its list stops there and `extensions.warnings` has a `truncated` warning for that field: `{"kind": "truncated", "returned_rows": 10000, "hint": "pass limit and offset to page through the rest"}`. A field without `limit` can get less than the default when the request has several dataset fields (see [Limits](#limits)). `POST /query` has no default row limit, and the MCP `query` tool stops at 20 rows. |
| `offset` | The number of rows to skip. The default is 0. |
| `timeZone` | An IANA time zone name, such as `America/New_York`. See [Time zone](#time-zone). |
| `variables` | The values of the dataset's query variables. A dataset field has this argument only when there is a variable to pass. See [Query variables](#query-variables). |

A negative `limit` or `offset`, a value above the maximum limit, and a `limit` or `offset` variable of another type
are refused with `INVALID_QUERY` before any query runs. `POST /query` passes a negative `limit` or `offset` to the
database instead.

### Aggregation arguments

An aggregation with parameters takes them as arguments on its function field under `aggregate`. The arguments apply
to every field you select under that function. Use aliases to get several values of one function:

```graphql
{
  jaffle_shop {
    orders {
      aggregate {
        median: percentile(p: 0.5) { order_total }
        p90: percentile(p: 0.9) { order_total }
        weighted_avg(weight: subtotal) { order_total }
      }
    }
  }
}
```

Each call is one metric of the query, with the meaning of the same call on `POST /query`, such as
`percentile(orders.order_total, p=0.9)`.

- The parameters are the names the engine reads in the aggregation's expression on the datasource's dialect: a
  placeholder inside an SQL comment is none, and `{ step }` with spaces is one.
- A parameter whose name is not a valid GraphQL name, or starts with `__`, is no argument. If it has a default, the
  default always applies. If it has none, the function is left out, and `_meta` lists it with the reason
  `invalid name`.
- An argument is optional when the dataset gives the parameter a default, and required when it gives none. If you
  leave out an optional argument, or pass `null`, the default applies. The description of each argument names its
  default.
- A parameter is a number or a field of the dataset, and its definition decides which. It never takes text.

  | Parameter | Type |
  | -- | -- |
  | `p` of `percentile`, `percentile_disc` and `percentile_approx` | `Float` |
  | `weight` of `weighted_avg`, `other` of `corr`, `covar_samp` and `covar_pop` | A numeric field of the dataset, from the enum `<dataset type>_NumericField` |
  | A parameter of a custom aggregation whose default is a field of the dataset | A field of the dataset, from the enum `<dataset type>_Field` |
  | Every other parameter of a custom aggregation | `Float` |

- A parameter of a custom aggregation that you want to give as a number in one query and as a field in another stays
  on REST.
- The type of a function's value is planned once, when the schema is built. For a custom aggregation with a field
  parameter it is the type with the default field. If another field can change the type, declare `datatype` on the
  aggregation.
- SLayer refuses a missing required argument, an unknown argument and a value of the wrong type with `INVALID_QUERY`
  before any query runs. A value that only the engine can judge, such as `p: 1.5`, fails its dataset field with
  `BAD_QUERY` and the text of `POST /query`.

In `where` and `orderBy`, the parameters are keys of the function's object, next to its field keys. They apply to
every field key of that object:

```graphql
{
  jaffle_shop {
    orders(
      where: {aggregate: {percentile: {p: 0.9, order_total: {gt: 0}}}}
      orderBy: [{aggregate: {percentile: {p: 0.5, order_total: DESC}}}]
      limit: 3
    ) {
      store_id
      aggregate { percentile(p: 0.5) { order_total } }
    }
  }
}
```

A parameter key is not a field to sort by, so an `orderBy` entry still names exactly one field, and it is not a
condition of the [limit](#limits) on `where`. If a field of the dataset has the name of a parameter of a function,
the key means the parameter. You can still select that field under the function, and filter or sort by it under every
other function, but not under that one. `_meta` lists the field with the reason `collision`; saving the dataset does
not warn, because the field stays in the API.

### Query variables

A dataset can use query variables: a `{floor}` in a saved metric, or a `{region}` in its SQL or a filter. The dataset
field passes their values in `variables`, an object with one key for each variable:

!!! note "Illustrative schema"
    The dataset `shop.orders` is not part of the demo datasets: its saved metric `big_orders` reads `{floor}`, and
    `status_revenue` reads `{wanted}`.

```
{
  shop {
    orders(variables: {floor: 100, wanted: "paid"}) {
      status
      big_orders
      status_revenue
    }
  }
}
```

The values are the `variables` of the `POST /query` body, and a value keeps its JSON type: text, a number, a boolean
or a list of those. To send two values of one variable in one request, select the dataset field twice under aliases.

- A variable with a default is optional. If you leave it out, or pass `null`, the default applies.
- A variable with no default that the dataset's SQL or a filter uses is required, and then `variables` itself is
  required. SLayer refuses a request without the value with `INVALID_QUERY`, as `POST /query` refuses the same body.
- A variable with no default that only the dataset's fields use is optional. Selecting a field that reads it without
  the value fails with `BAD_QUERY`, as `POST /query` refuses the same body; selecting other fields runs.
- A variable with no default that only saved metrics use is optional, and its description names those metrics. A
  dataset field that reads one of them without the value fails with `BAD_QUERY` and the undefined-variable error of
  `POST /query`; one that reads none of them runs.
- The object also has a key for each variable in the SQL, a filter, a field or a saved metric of a dataset that you
  can reach through relationship fields. Such a key is always optional, and its description names the dataset. A
  saved metric read through a relationship takes your value, else its own dataset's default. If that dataset gives the
  variable no default and you read it without a value, the field fails with `BAD_QUERY` and the undefined-variable
  error of `POST /query`.
- The schema types each saved metric and each function under `aggregate` with a stand-in for each variable that the
  dataset or a related one uses outside a `{? ?}` block without a default: the dataset's own default, else `0`. A
  stand-in never reaches a request.
- One value in `variables` holds at most `SLAYER_GRAPHQL_MAX_LIST_VALUES` list elements, counted through every level
  of nesting.

### Time zone

Without `timeZone`, a field reads timestamps as they are stored. With it, the field runs as a `POST /query` body with
the same `time_zone`: time buckets, comparisons, relative operands such as `"today"` and returned timestamps use the
wall clock of that zone. See [Time zones](../concepts/time.md#time-zones).

```graphql
query ($tz: String) {
  jaffle_shop {
    orders(timeZone: $tz, where: {ordered_at: {value: {gte: "last month"}}}) {
      ordered_at { day }
      aggregate { count }
    }
  }
}
```

- Each dataset field has its own zone, so one request can read two zones. The zone applies to every relationship
  field nested in that dataset field.
- An unknown zone name fails that field with `BAD_QUERY`. The other fields keep their data.
- A `DateTime` field with no declared source zone is read as stored, and `extensions.warnings` has a
  `time_zone_undeclared` warning for the field. Declare the zone on the field or on the datasource.
- Under a zone, a `DateTimeTz` value is the wall clock of that zone with no offset, as `POST /query` returns it.
  Without a zone, it carries the offset that the database returns.
- The response does not repeat the zone.

### Filters

`where` takes one entry per dimension and saved metric, an `aggregate` entry shaped like the `aggregate` field, one
entry per relationship field, and `and`, `or` and `not` at every level. A time dimension's entry takes `value` and
one entry per granularity, such as `ordered_at: {month: {eq: "2024-03"}}`. A granularity entry compares the truncated
value and works whether or not that granularity is selected. The entries of one object, and the operators of one
leaf, must all hold. An empty filter `{}` and `and: []` always hold; `or: []` and `not: {}` never hold.

Each leaf takes the operators of its filter type:

| Filter type | Operators |
| -- | -- |
| `StringFilter`, `ValueFilter` | `eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `in`, `notIn`, `isNull`, `like`, `notLike`, `ilike` |
| `LongFilter`, `DecimalFilter`, `FloatFilter`, `DateFilter`, `LocalTimeFilter`, `DateTimeFilter`, `DateTimeTzFilter` | `eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `in`, `notIn`, `isNull` |
| `BooleanFilter` | `eq`, `ne`, `isNull` |
| The list filter of an `Array` field, such as `StringListFilter` | `eq`, `ne`, `isNull` |

The operators mean this:

| Operator | Meaning |
| -- | -- |
| `eq`, `ne`, `gt`, `gte`, `lt`, `lte` | `=`, `!=`, `>`, `>=`, `<`, `<=`. `eq: null` means `IS NULL` and `ne: null` means `IS NOT NULL`. |
| `in`, `notIn` | The value is, or is not, in the list. |
| `isNull` | `true` means `IS NULL`, `false` means `IS NOT NULL`, and `null` adds no condition. |
| `like`, `notLike`, `ilike` | The SQL pattern match, as the `like`, `not like` and `ilike` filters of `POST /query`. `%` matches any text and `_` one character. Write `\` before `%` or `_` to match the character itself: `{like: "50\\%"}` in a document matches the text `50%`. |

`ne`, `notIn` and `not` do not match a row whose value is null, as in `POST /query`. An empty list (`in: []`) and a
list with a `null` element are passed to the query as they are, and the root field gets the answer that `POST /query`
gives the same filter. When `POST /query` refuses it, the root field is `null` with a `BAD_QUERY` error.

A variable set to `null` is a `null` operand, so with `query($s: String)`, `status: {eq: $s}` and `"s": null` keeps the
rows whose `status` is null. When the request does not set `s` at all, the operand is left out and the entry adds no
condition.

SLayer passes every filter value to the query as a query variable, so a value is always compared as the literal you
give. A `Value` operand keeps its JSON type: `note: {eq: "007"}` compares with the text `007`, and `note: {eq: 7}`
with the number 7. A `Decimal` operand keeps all its digits, also when you write it as a JSON number.

A filter on a saved metric or on `aggregate` filters the groups, like SQL `HAVING`, and does not change the values of
the groups it keeps. The metric does not have to be selected. Below a to-many relationship field, a filter takes only
metrics and `aggregate`. An `or` or `not` that combines a group condition with a dimension condition is evaluated for
each row, as `POST /query` evaluates the same filter text, so it can change the values of the groups it keeps.

#### Time operands

A time operand is passed to the filter as the text you send, and it is compared as `POST /query` compares the same
text. GraphQL does not read or check it. So a time operand takes every form of a
[time point](../concepts/time.md#time-points), for example:

- `"2025-03"`, the whole month of March 2025.
- `"last 3 months"`, a [relative token](../concepts/time.md#relative-tokens). It follows the server's clock.
- `"2025-03-01T10:00:00"`, one instant.

An operand that `POST /query` refuses, such as `"2025-13-45"`, makes that root field `null` with a `BAD_QUERY` error.
The other root fields keep their results.

You can send back a time value that you read from a response. To filter by a value of a granularity field, such as
`ordered_at { month }`, use `eq` on the same granularity: `ordered_at: {month: {eq: $m}}`. `in` and `notIn` with a value
you read work only on a database with native timestamps. On a database that stores timestamps as text, such as SQLite,
they compare the text as the database stores it, which can differ from the text GraphQL writes. A `DateTimeTz` value
sent back to `eq` is refused, as `POST /query` refuses it, because a time literal takes no offset.

### Order

Each `orderBy` entry names one field, as in `{stores: {name: ASC}}` or `{aggregate: {sum: {order_total: DESC}}}`. An
entry that names no field or two fields is refused with `INVALID_QUERY`.

- You can order by a dimension that is not selected. Each group then sorts by its smallest value of that dimension
  for `ASC`, and by its largest for `DESC`, as `POST /query` does.
- To order by a time granularity, such as `ordered_at { month }`, select that granularity too. Otherwise the root field
  is `null` with a `BAD_QUERY` error, as `POST /query` refuses the same order. Ordering by an unselected `value` works
  as for any dimension.
- Nulls are placed as `POST /query` places them for an order item without `nulls`: last in both directions. See
  [Ordering by something you don't project](../concepts/queries.md#ordering-by-something-you-dont-project).
- After your entries, every selected dimension and granularity that no entry names, except `Array` fields, sorts
  ascending in document order, so rows that tie keep one order and pages do not overlap. `POST /query` adds no such
  columns.
- Without `orderBy`, the query has no `order`, and the list is in the order that `POST /query` gives a body without
  one.

## Responses and errors

The server follows the GraphQL over HTTP specification. Send one request per body, as `application/json`, with a
`query` string and optional `variables`, `operationName` and `extensions`; other keys are ignored. A list of requests
(batching) and a persisted query without `query` are refused; the latter with `PERSISTED_QUERY_NOT_SUPPORTED`. The
checks run in this order: method, media type, body size, body shape, schema, document.

The response media type follows the request's `Accept` header. A missing `Accept`, `*/*`, or one that allows neither
type gives `application/json`. The status depends on the case and on that media type:

| Case | `application/graphql-response+json` | `application/json` |
| -- | -- | -- |
| A method other than `POST`, or a `GET` that does not ask for the GraphiQL page | 405 with `METHOD_NOT_ALLOWED` and an `Allow` header | same |
| `Content-Type` other than `application/json` | 415 with `INVALID_QUERY` | same |
| Body larger than `SLAYER_GRAPHQL_MAX_REQUEST_BYTES` | 400 with `INVALID_QUERY` | same |
| Body is not JSON, is a list, has no `query` string, or has a key of the wrong type | 400 with `INVALID_QUERY` | same |
| Persisted query | 400 with `PERSISTED_QUERY_NOT_SUPPORTED` | same |
| No schema was ever built | 503 with an `INTERNAL` error and a `Retry-After` header | same |
| Document does not parse or fails validation, a mutation or a refused limit included | 400, `errors` and no `data` | 200, `errors` and no `data` |
| Execution started | 200 with `data`, and `errors` when a field failed | same |

The `Allow` header is `POST`, or `GET, POST` when the server runs with `--graphiql`. Every answer is a GraphQL response
with at least `errors`, the 405, 415 and 503 answers included.

GraphiQL and current GraphQL clients send `Accept: application/graphql-response+json`. When a root field fails, it
is `null` in `data`, `errors` has an entry with its `path`, and the other root fields keep their results.

Each error has `extensions.code`. The REST column gives the status that `POST /query` answers for the same failure:

| Code | Meaning | REST |
| -- | -- | -- |
| `INVALID_QUERY` | The body or the document is not a valid GraphQL request, or it exceeds a limit. | 400 or 422 |
| `METHOD_NOT_ALLOWED` | The method is not allowed. | 405 |
| `PERSISTED_QUERY_NOT_SUPPORTED` | The body is a persisted query without `query`. | none |
| `SCHEMA_DRIFT` | The database does not match the model. `extensions.datasets` lists the datasets that drifted. See [Schema Drift](../concepts/schema-drift.md). | 422 |
| `BAD_QUERY` | The engine refused the query, for example an order by an unselected granularity or a `where` nested too deeply. The message holds the text `POST /query` gives, with GraphQL paths for the query's names. | 400 or 422 |
| `DATABASE_ERROR` | The database failed. `extensions.kind` names the failure class, as REST's `kind` does: `unavailable`, `authentication`, `refused`, `not_found`, `timeout` or `query_failed`. The message names no host, credential or SQL; the server log has the details. | 502 |
| `INTERNAL` | An unexpected error, or a value the field's type cannot represent. The server log has the details; for a value, it names the field and its type, never the value. | 500 |
| `INTERNAL` | A server setup error that the caller cannot fix: `MissingDriverError`, `UnsupportedDriverError`, `ReadOnlyConnectionError` or `DatasourceFieldError`. | 400 |

Engine warnings for a root field are listed under `extensions.warnings`, keyed by the response path of the root
field, for example `jaffle_shop.orders`. Each warning is REST's warning object, with GraphQL paths for the query's
names. The `truncated` warning is the one the MCP `query` tool sends at its row cap.

## Limits

SLayer refuses a request before any query runs when it exceeds a limit. Set each limit with an environment variable
before you start the server:

| Variable | Default | Limit |
| -- | -- | -- |
| `SLAYER_GRAPHQL_MAX_REQUEST_BYTES` | `1048576` | Size of the whole request body in bytes, `variables` included |
| `SLAYER_GRAPHQL_MAX_DOCUMENT_BYTES` | `65536` | Size of the query document in bytes |
| `SLAYER_GRAPHQL_MAX_FIELDS` | `1000` | Field selections in the operation, fragments expanded |
| `SLAYER_GRAPHQL_MAX_ROOT_FIELDS` | `10` | Dataset fields in the operation that runs |
| `SLAYER_GRAPHQL_MAX_ALIASES` | `50` | Aliases in the operation that runs |
| `SLAYER_GRAPHQL_MAX_DEPTH` | `5` | Relationship fields nested below a dataset field |
| `SLAYER_GRAPHQL_DEFAULT_LIMIT` | `10000` | Rows when a dataset field has no `limit` |
| `SLAYER_GRAPHQL_MAX_LIMIT` | `100000` | Largest `limit` a dataset field accepts |
| `SLAYER_GRAPHQL_MAX_ROWS` | `100000` | Rows of all dataset fields of one request together |
| `SLAYER_GRAPHQL_MAX_CONCURRENT_FIELDS` | `4` | Dataset fields of one request that run at the same time |
| `SLAYER_GRAPHQL_REBUILD_BACKOFF_SECONDS` | `10` | Seconds before a failed schema build is tried again with unchanged models |
| `SLAYER_GRAPHQL_MAX_LIST_VALUES` | `1000` | Values in one `in`, `notIn`, or list `eq` or `ne` operand of a dataset field's `where`, and the list elements of one value of its `variables`, at every level of nesting |
| `SLAYER_GRAPHQL_MAX_WHERE_CONDITIONS` | `100` | Conditions in a dataset field's `where`: one per operator on a member, one per value of an `in` or `notIn` on a time field or a granularity |
| `SLAYER_GRAPHQL_INTROSPECTION_CACHE_BYTES` | `67108864` | Bytes of encoded introspection answers kept per schema, at most 32 answers; the least recently used goes first, and a larger answer is not kept |
| `SLAYER_GRAPHQL_INTROSPECTION` | `on` | `off` refuses introspection queries and `_meta`, and errors then suggest no names; `on`/`off` and `1`/`0`/`true`/`false` in any case |

Identical fields merge before SLayer counts root fields and aliases, so `orders { id }` written twice counts once.
The explicit `limit`s of one request must add up to at most `SLAYER_GRAPHQL_MAX_ROWS`. Dataset fields without `limit`
share the rest equally, rounded down, each at most `SLAYER_GRAPHQL_DEFAULT_LIMIT`; a field cut at its share has a
`truncated` warning. Each value must be a whole number from 1 to 2,147,483,647. The default limit may not exceed the
maximum limit, and the document size may not exceed the request size; an unset default limit is lowered to the
maximum. If a value is not valid, the server does not start, and the error names the variable.

Each dataset field's `where` is counted on its own, after GraphQL reads the variables, so a `where` passed as a
variable counts the same as one written in the document. Each value of an `in` or `notIn` list on a time field
counts as a condition, because it is written to the filter as a value of its own.

One request runs at most `SLAYER_GRAPHQL_MAX_CONCURRENT_FIELDS` dataset fields at a time; the others wait for a free
slot. Decoding and parsing the request, validation, translation, shaping the rows and encoding the response run in a
worker thread; only the queries themselves run on the server's event loop, so the server keeps answering other
requests meanwhile.

## Security

`/graphql` has the same access as `/query`: every caller sees the same schema, and the server has no authentication.
Run it only on a trusted network, as you do the REST API.

- `hidden` on a dataset or member removes it from the GraphQL schema only. It is not access control: `POST /query`
  still reads hidden datasets.
- With `SLAYER_GRAPHQL_INTROSPECTION=off`, `__schema`, `__type` and `_meta` are refused and errors suggest no names.
  Type names stay visible, in `__typename` and in validation errors, as in every GraphQL server.
- Like `POST /query`, `/graphql` sends no CORS headers. A browser application on another origin calls it through its
  own backend or a proxy.

## Observability

Usage reporting counts a GraphQL request as the REST route `/graphql`. It counts the request as failed when one of
its root fields failed, and a request that reads only the schema never counts as a first successful query. See
[Usage reporting](usage-reporting.md).

With [OpenTelemetry](opentelemetry.md) on, a GraphQL request is one REST request span with
`graphql.operation.type`. Each dataset root field is one `slayer.graphql.root_field` span under it, with the field's
schema path in `slayer.graphql.root_field.path` (for example `jaffle_shop.orders`, also when the client aliases it),
and the field's query span is under
the root-field span. A root field that fails has status ERROR and its error code in `error.type` on its root-field
span, also when it fails before a query runs. The operation name (`graphql.operation.name`) and the document
(`graphql.document`, recorded only when it is within the size limit) are sent only with
`SLAYER_OTEL_CAPTURE_CONTENT=on`. With the same setting, each root-field span also carries
`slayer.graphql.root_field.alias`, the alias the client gave the field when it has one, and `slayer.graphql.root_field.query`, the
`POST /query` body that the field ran, as JSON. Filter values and the number arguments of aggregations are not in
it. They stay `{__slayer_w0}`-style variables, so to run the body again on `POST /query`, add a `variables` object.
