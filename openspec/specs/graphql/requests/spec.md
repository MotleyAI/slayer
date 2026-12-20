# graphql/requests Specification

## Purpose
Defines how `slayer serve` answers GraphQL requests: how each root field becomes a query, how filters bind user values, the response and error shapes, the validation limits, and the optional GraphiQL page.

## Requirements

### Requirement: Every REST app serves GraphQL
The REST app SHALL accept GraphQL requests at `POST /graphql`, as an `application/json` body, in every install. The media type SHALL be compared without case and without parameters, so `application/json; charset=utf-8` is accepted; a body with another media type SHALL answer HTTP 415 and run nothing. The endpoint SHALL accept queries only; a mutation or subscription operation SHALL be refused as invalid GraphQL. In these requirements a *query root field* is a field of the query root (a datasource namespace field or `_meta`), and a *dataset root field* is a field of a namespace type, which runs one query.

Scenario data for this capability: the scenario data of `graphql/schema`, with `orders` also holding the fields `note Opaque` and `ratio Float` and the saved metric `running = cumsum(revenue)` on `orders`. Scenarios that name `demo` use the demo models.

#### Scenario: Default install
- **WHEN** the app starts from a default install and a client posts `{ __typename }` to `/graphql`
- **THEN** the answer is HTTP 200 with `{"data": {"__typename": "Query"}}`

#### Scenario: Mutation refused
- **WHEN** a client posts `mutation { x }`
- **THEN** the request is refused with an `INVALID_QUERY` error and no query runs

#### Scenario: Media type parameters
- **WHEN** a client posts `{ __typename }` with `Content-Type: Application/JSON; charset=utf-8`
- **THEN** the answer is HTTP 200 with `{"data": {"__typename": "Query"}}`

### Requirement: The request body and the operation that runs
A request body SHALL be a JSON object with a string `query`, an optional `variables` that is an object or null, an optional `operationName` that is a string or null, and an optional `extensions` object; `extensions` and any other key SHALL be ignored. A body that breaks this rule SHALL answer HTTP 400 with an `INVALID_QUERY` error whose message names the key at fault. A lone UTF-16 surrogate in `query`, `operationName` or `variables` SHALL make the body not a GraphQL request, answered HTTP 400 with an `INVALID_QUERY` error. A JSON array body SHALL answer HTTP 400 with an `INVALID_QUERY` error saying that batched requests are not supported. A body with `extensions.persistedQuery` and no `query` SHALL answer HTTP 400 with an error whose code is `PERSISTED_QUERY_NOT_SUPPORTED`. When the document holds several operations, `operationName` SHALL choose the one that runs. A document with several operations and no `operationName`, an `operationName` that names no operation, or a document with no operation SHALL be refused with `INVALID_QUERY` and a message that names the case. The limits on field selections, root fields, aliases, depth and rows, and the usage key, SHALL be computed on the operation that runs, after `@skip` and `@include` are applied.

#### Scenario: variables of the wrong type
- **WHEN** a client posts `{"query": "{ __typename }", "variables": [1]}`
- **THEN** the answer is HTTP 400 with one `INVALID_QUERY` error whose message names `variables`

#### Scenario: A batched body
- **WHEN** a client posts a JSON array of two GraphQL requests
- **THEN** the answer is HTTP 400 with one `INVALID_QUERY` error saying that batched requests are not supported, and no query runs

#### Scenario: A persisted query
- **WHEN** a client posts `{"extensions": {"persistedQuery": {"version": 1, "sha256Hash": "abc"}}}`
- **THEN** the answer is HTTP 400 with one error whose code is `PERSISTED_QUERY_NOT_SUPPORTED`

#### Scenario: Several operations and no name
- **WHEN** a document holds `query A { __typename }` and `query B { __typename }` and the body has no `operationName`, and again with `operationName: "C"`
- **THEN** both are refused with `INVALID_QUERY`; the first message says that `operationName` is required, the second names `C` as unknown

#### Scenario: An operation that does not run does not count
- **WHEN** a document holds `query A { shop { orders { id } } }` and an operation `B` that selects eleven aliased dataset root fields, and `operationName` is `A`
- **THEN** the request runs `A` and is not refused for `B`'s root fields

#### Scenario: A document with no operation
- **WHEN** a client posts a document that holds only `fragment F on Query { __typename }`
- **THEN** the request is refused with `INVALID_QUERY` whose message says the document has no operation

#### Scenario: extensions and a null operationName
- **WHEN** a client posts `{"query": "{ __typename }", "operationName": null, "extensions": {"trace": true}}`
- **THEN** the answer is HTTP 200 with `{"data": {"__typename": "Query"}}`

#### Scenario: A lone surrogate
- **WHEN** a client posts a body whose `query` holds the JSON escape `\ud800` in a comment, and again with it in a `variables` value
- **THEN** each answer is HTTP 400 with one `INVALID_QUERY` error, under either `Accept`, and no query runs

### Requirement: Each root field is one query with the meaning of POST /query
Each selected dataset root field SHALL run as exactly one query in the query language, through the shared query function that `POST /query` also calls, with the dataset's datasource pinned through that function's `data_source`. A root field SHALL get the answer the shared query function gives the same body and variables with the datasource pinned. That is the answer of `POST /query` when the dataset name is unique across datasources, or when the field's datasource comes first in the datasource priority list (`PUT /datasources/priority`). Wherever these requirements compare a root field with `POST /query`, or a scenario names a `POST /query` body "pinned to" a datasource, they mean this answer. Its population SHALL be the dataset; its dimensions SHALL be the selected dimension fields, its time dimensions the selected granularity fields, and its metrics the selected saved-metric fields and the selected fields under `aggregate` (`count` as `count(*)` of its dataset, a function's field as that function of that field), each at the relationship path of the fields it is nested in. Each object of the list SHALL be one group, one combination of the selected dimensions, as each row of `POST /query` is. A dataset root field whose selection names no member SHALL run as a query for `count(*)` only. A relationship field or `aggregate` whose selection names no member SHALL be an empty object. Every member and relationship name SHALL be written into the query by the query language's own writer, so that no name can change what the query means. Its list SHALL hold one object per result row of the equivalent `POST /query` body, whose `limit` is the field's effective limit and whose `order` is as "Order and paging" gives it: the client's `orderBy` entries followed by the tie-breakers, or no `order` when there is no `orderBy`. The list SHALL hold those rows in the same order and with the same values. A dataset root field SHALL run on the server's engine, as `POST /query` on the same server runs. GraphQL SHALL add no way to run a query outside that engine, so it SHALL return no row that the pinned `POST /query` body does not return. Aliases and fragments SHALL change only the response shape, never the query that runs. `@skip` and `@include` SHALL be applied before translation: a field they leave out is not part of the query, so a dimension left out does not group the result. The arguments of a dataset root field SHALL be `where`, `orderBy`, `limit`, `offset` and `timeZone`.

#### Scenario: Same rows as REST
- **WHEN** a client asks `shop { orders(where: {status: {eq: "paid"}}, orderBy: [{revenue: DESC}], limit: 5) { customers { region } revenue } }`
- **THEN** the `orders` list equals, object for row and value for value, the `data` of `POST /query` with `{"population": "orders", "dimensions": ["customers.region"], "metrics": ["revenue"], "filters": ["status = 'paid'"], "order": [{"field": "revenue", "direction": "desc"}, {"field": "customers.region", "direction": "asc"}], "limit": 5}` pinned to `shop`

#### Scenario: One object per group
- **WHEN** a client selects `shop { orders { status } }` and five orders have three statuses
- **THEN** the list holds three objects, one per status

#### Scenario: Fragments change nothing
- **WHEN** the same selection is sent once inline and once through a named fragment with an alias on `revenue`
- **THEN** both run the same query body, and the responses differ only by the alias key

#### Scenario: A skipped dimension does not group
- **WHEN** a client runs `query($s: Boolean!) { shop { orders { status customers @skip(if: $s) { region } } } }` with `s` true, then with `s` false
- **THEN** with `s` true the list holds one object per status, as `POST /query` with the dimension `status` returns; with `s` false it holds one object per pair of status and region

#### Scenario: No member selected
- **WHEN** a client selects `shop { orders { __typename } }`
- **THEN** one query runs for `count(*)`, and the list holds one object

#### Scenario: Nested object with no member
- **WHEN** a client selects `shop { orders { id customers { __typename } aggregate { __typename } } }`
- **THEN** each object's `customers` and `aggregate` are empty objects, never `null`

#### Scenario: A field named like a literal
- **WHEN** `orders` has a field `true` that is not exposed, and a field `note` whose saved values include `true`
- **THEN** the save warns about the field `true`, and filtering `note: {eq: "true"}` compares the text `true`

#### Scenario: Ad hoc aggregation has the meaning of REST
- **WHEN** a client selects `shop { orders { status aggregate { count sum { amount } count_distinct { customer_id } } } }`
- **THEN** the `orders` list equals the `data` of `POST /query` with `{"population": "orders", "dimensions": ["status"], "metrics": ["count(orders.*)", "sum(orders.amount)", "count_distinct(orders.customer_id)"]}` pinned to `shop`

#### Scenario: Every offered aggregation runs as REST runs it
- **WHEN** each function field under `aggregate` of each dataset of the demo models is selected
- **THEN** each value equals the value `POST /query` returns for that function of that field on that dataset

#### Scenario: collect returns a list per group
- **WHEN** a client selects `shop { orders { customer_id aggregate { collect { status } } } }` on a database with native lists
- **THEN** each object's `collect.status` is the list `POST /query` returns for `collect(status)` grouped by `customer_id`

#### Scenario: collect on a database without lists
- **WHEN** a client selects `shop { orders { aggregate { collect { status } } } }` on SQLite
- **THEN** the root field is `null` with a `BAD_QUERY` error, as `POST /query` refuses the same query, and the other root fields keep their data

#### Scenario: Metric through a to-many relationship
- **WHEN** a client selects `shop { customers { region orders { revenue } } }`
- **THEN** one query runs on `customers` with the dimension `region` and the metric `revenue` at the path `orders`, and each object's `orders.revenue` equals that region's revenue from `POST /query`

#### Scenario: A dataset name shared by two datasources
- **WHEN** datasources `a` and `b` both have a dataset `orders` and a client selects `a { orders { aggregate { count } } }`
- **THEN** the query runs on `a`'s `orders` and no ambiguity error is raised

### Requirement: A root field takes a time zone
A dataset root field SHALL take an optional argument `timeZone: String`, an IANA zone name. When it is given, the field's query SHALL carry it as `time_zone`, and the root field SHALL get the answer `POST /query` gives the same body with that zone, as `queries/time-zones` defines it: time buckets, comparisons, relative operands and returned timestamps SHALL use the zone's wall clock, at every relationship path of the field. A root field without `timeZone`, or with `timeZone: null`, SHALL run with no query zone. Each root field SHALL have its own zone, so two root fields of one request can run in two zones. GraphQL SHALL NOT check the zone name: a zone that `POST /query` refuses SHALL make the root field `null` with a `BAD_QUERY` error at its path, and the other root fields SHALL keep their data. The `time_zone_undeclared` warning of `queries/time-zones` SHALL reach `extensions.warnings` under the root field's path, naming the GraphQL field. The response SHALL carry no zone of its own.

#### Scenario: A local day
- **WHEN** `ordered_at` holds UTC wall-clock values, the datasource declares `time_zone: UTC`, and a client selects `orders(timeZone: "America/New_York") { ordered_at { day } aggregate { sum { amount } } }`
- **THEN** the objects are the rows of `POST /query` for the same body with `time_zone: America/New_York`: an order stored at `2025-01-01 03:30` is in the day `2024-12-31`

#### Scenario: No zone
- **WHEN** a client selects `orders { ordered_at { day } }`, and again with `timeZone: null`
- **THEN** each query body has no `time_zone`, and the days are those of the stored values

#### Scenario: Two root fields, two zones
- **WHEN** one request selects `ny: orders(timeZone: "America/New_York") { ordered_at { day } }` and `tokyo: orders(timeZone: "Asia/Tokyo") { ordered_at { day } }`
- **THEN** each root field holds the rows of `POST /query` with its own zone

#### Scenario: A relative operand in the zone
- **WHEN** the clock reads the instant `2025-01-01T03:30:00Z` and a client filters `orders(timeZone: "America/New_York", where: {ordered_at: {value: {eq: "today"}}})`
- **THEN** the rows are the orders of `2024-12-31` in New York, as `POST /query` returns them with the same zone

#### Scenario: The zone as a variable
- **WHEN** a client sends `query($tz: String) { shop { orders(timeZone: $tz) { ordered_at { day } } } }` with `{"tz": "Asia/Tokyo"}`
- **THEN** the query body carries `time_zone: Asia/Tokyo`

#### Scenario: An unknown zone
- **WHEN** one request selects `orders(timeZone: "Mars/Olympus") { id }` and `customers { id }`
- **THEN** `orders` is `null` with a `BAD_QUERY` error at its path whose message names `Mars/Olympus`, and `customers` holds its rows

#### Scenario: A field with no declared source zone
- **WHEN** the datasource declares no `time_zone` and a client selects `orders(timeZone: "America/New_York") { ordered_at { day } }`
- **THEN** the days are those of the stored values, and `extensions.warnings` holds one `time_zone_undeclared` warning under the root field's path that names `ordered_at`

### Requirement: One aggregation check for REST and GraphQL
The engine and the GraphQL schema SHALL decide whether an aggregation applies to a field with one shared check. A built-in aggregation whose parameters the dataset sets SHALL go through the data type check like every other built-in. `POST /query` SHALL refuse such an aggregation of a field whose data type does not allow it when the query is checked, with HTTP 400, before any SQL runs.

#### Scenario: weighted_avg of a text field
- **WHEN** `orders` defines `weighted_avg` with its `weight` set to `amount`, and `POST /query` asks for `weighted_avg(orders.status)`, where `status` is a `String`
- **THEN** the answer is HTTP 400 with an `AggregationNotAllowedError` naming `weighted_avg` and `status`, and `weighted_avg(orders.customer_id)` still runs

### Requirement: Paths that revisit a dataset are refused
Before any query runs, a request SHALL be refused with `INVALID_QUERY` when a selection, `where` or `orderBy` follows relationship fields that visit the same dataset twice from a dataset root field. The error message SHALL name the path and the dataset. This refusal is GraphQL's own: `POST /query` accepts such a path and collapses the revisit, so a nested selection would not mean what it shows.

#### Scenario: A path back to the root dataset
- **WHEN** a client selects `shop { orders { customers { orders { revenue } } } }`
- **THEN** the request is refused with `INVALID_QUERY` naming the path `customers.orders` and the dataset `orders`, and no query runs

#### Scenario: A revisit inside where
- **WHEN** a client filters `shop { customers(where: {orders: {customers: {aggregate: {count: {gt: 1}}}}}) { region } }`
- **THEN** the request is refused with `INVALID_QUERY` and no query runs

### Requirement: Filters bind every value as a variable
A dataset root field's `where` argument SHALL be a typed input with one entry per dimension and saved metric of the object type, an `aggregate` entry shaped like the `aggregate` field (`count`, and per function one entry per field), one nested entry per relationship field shaped like the type that field leads to, and `value` and granularity entries for time dimensions, plus `and`, `or` and `not` at every level. An input object SHALL mean the conjunction of its entries, the operators of one leaf included, and the combinators SHALL have their logical meaning: `{}` and `and: []` are true, `or: []` and `not: {}` are false. A filter that is true SHALL add no condition, and one that is false SHALL return no rows. Each leaf SHALL take the operators its filter type offers, as `graphql/schema` "Filter inputs offer the operators of their type" lists them. `eq: null` and `ne: null` SHALL mean `IS NULL` and `IS NOT NULL`. `isNull: true` SHALL mean `IS NULL`, `isNull: false` SHALL mean `IS NOT NULL`, and `isNull: null` SHALL add no condition. GraphQL SHALL add no reading and no check of its own on an operand value beyond the GraphQL type of its scalar, except three that `POST /query` has no way to say: the source text of a `Decimal` operand, the null tests of `eq` and `ne`, and the folding of empty combinators. Each root field SHALL get the answer that "Each root field is one query with the meaning of POST /query" defines for the same body and variables. An operand that `POST /query` refuses SHALL make the root field `null` with a `BAD_QUERY` error at its path. An empty `in: []` or `notIn: []`, and an `in` or `notIn` list with a `null` element, SHALL be answered as `POST /query` answers the same body. Comparisons SHALL treat null as `POST /query` does: `ne`, `notIn` and `not` SHALL NOT match a row whose value is null. `like`, `notLike` and `ilike` SHALL take the pattern, and SHALL match, as the `like`, `not like` and `ilike` filters of `POST /query` do (`queries/string-matching`). A granularity entry such as `ordered_at: {month: {eq: ...}}` SHALL compare the dimension truncated to that granularity, as the filter `date_trunc('month', ordered_at) = ...` does in `POST /query`; it SHALL be allowed whether or not that granularity is selected, and SHALL NOT add a dimension. A time operand SHALL be passed to the filter as the text the client sent, as `graphql/schema` "Scalar inputs and how they are read" states. `eq`, `ne`, `lt`, `lte`, `gt` and `gte` on a time field SHALL become the same comparison in the `POST /query` filter, and `in` and `notIn` on a time field SHALL become a parenthesized list in the `POST /query` filter. A time operand SHALL be compared as the same filter in `POST /query` compares it, each element of `in` and `notIn` included. A `Value` operand SHALL keep the JSON type the client sent: a JSON string SHALL be bound as text and a JSON number as a number; text compared with a numeric member SHALL be compared as `POST /query` compares text with a number (`queries/mixed-type-coercion`). Each operand SHALL be passed to the query as a query variable and SHALL be treated as a literal value; a `Decimal` operand SHALL keep its exact digits, alone and in a list; no operand text SHALL become part of the filter's syntax. The filter SHALL be written by the query language's own writer; nested `and` and `or` of the same kind SHALL be flattened and a double `not` removed, and a `where` whose written filter `POST /query` refuses SHALL make the root field `null` with a `BAD_QUERY` error naming the root field. A condition with only saved-metric or `aggregate` entries SHALL filter the groups of the selected dimensions, whether or not that metric is selected, and SHALL change no value of a group it keeps. A condition that combines such an entry with a dimension condition in `or` or `not` SHALL be evaluated as `POST /query` evaluates the same filter (`queries/partitioned-aggregates`), so it can change the values of the groups it keeps. There SHALL be no argument that takes raw filter text.

#### Scenario: Hostile string is a literal
- **WHEN** a client filters `status: {eq: "x' or 1=1 --"}`, `status: {eq: "{__slayer_w0}"}`, `status: {eq: "{_w0}"}` and `status: {like: "50\\%"}`
- **THEN** each operand is bound as given and never read as filter syntax: each `eq` filter returns only rows whose `status` is that exact string, the `like` filter returns only rows whose `status` is `50%`, and no extra rows appear

#### Scenario: List membership
- **WHEN** a client filters `customers: {region: {in: ["EU", "US"]}}`
- **THEN** only rows whose customer region is `EU` or `US` are returned

#### Scenario: Decimal list keeps its digits
- **WHEN** a client filters `amount: {in: ["12345678901234567.89"]}` on a database with exact decimals, and a row has that amount
- **THEN** that row is returned, as it is for `amount: {eq: "12345678901234567.89"}`

#### Scenario: Empty operands keep their logical meaning
- **WHEN** a client filters `or: [{}, {status: {eq: "open"}}]`, then `not: {}`, then `or: []`, on five orders
- **THEN** the first returns all five, the second and the third return none

#### Scenario: A mixed or applies per row
- **WHEN** a client selects `customers { region } revenue aggregate { count }` on `orders` and filters `or: [{status: {eq: "open"}}, {revenue: {gt: 50}}]`, where region `EU` has one open order and a revenue of 50 or less
- **THEN** the groups and every value equal what `POST /query` returns with the filter `status = 'open' or revenue > 50`, and `EU` is kept with the revenue and count of its open order only

#### Scenario: A Value operand keeps its JSON type
- **WHEN** `note` has the data type `Opaque`, so its filter is a `ValueFilter`, and a client filters `note: {eq: "007"}`, then `note: {eq: 7}`
- **THEN** the first returns only rows whose `note` is the text `007`, and the second compares `note` with the number 7

#### Scenario: Metric filter
- **WHEN** a client filters `revenue: {gt: 100}` with `customers { region }` selected
- **THEN** only regions whose revenue exceeds 100 are returned

#### Scenario: Filter and order on an aggregation that is not selected
- **WHEN** a client asks `shop { orders(where: {aggregate: {sum: {amount: {gt: 100}}}}, orderBy: [{aggregate: {sum: {amount: DESC}}}]) { customers { region } aggregate { count } } }`
- **THEN** only regions whose summed `amount` exceeds 100 are returned, largest sum first, each with its order count, as `POST /query` returns them with the filter `sum(orders.amount) > 100` and that order

#### Scenario: ne does not match null
- **WHEN** one of five orders has no `status` and a client filters `status: {ne: "paid"}`
- **THEN** the rows equal those of `POST /query` with the filter `status != 'paid'`, and the order with no `status` is not returned

#### Scenario: A granularity entry compares bucket starts
- **WHEN** a client selects only `status` and filters `ordered_at: {month: {eq: "2025-01-01T00:00:00"}}`, then `ordered_at: {month: {eq: "2025-01-15T00:00:00"}}`
- **THEN** the first returns the statuses of the January orders, the second returns no rows, and neither adds a month dimension

#### Scenario: like, notLike and ilike follow REST
- **WHEN** a client filters `status: {like: "pa%"}`, `status: {like: "pai_"}`, `status: {notLike: "pa%"}` and `status: {ilike: "PA%"}`
- **THEN** each returns the rows of `POST /query` with `status like 'pa%'`, `status like 'pai_'`, `status not like 'pa%'` and `status ilike 'PA%'`

#### Scenario: A time notIn list matches what POST /query matches
- **WHEN** on SQLite a client reads `ordered_at.value` of an order from a response, then filters `ordered_at: {value: {in: [that value]}}` and `ordered_at: {value: {notIn: [that value]}}`, and again with `"2025-03"` in place of that value
- **THEN** with the value read, `in` returns no rows and `notIn` keeps that order, as `POST /query` does with that text, because SQLite stores the timestamp with a space where GraphQL writes a `T`; with `"2025-03"`, `in` and `notIn` return the rows that `POST /query` returns with `ordered_at in ('2025-03')` and `ordered_at not in ('2025-03')`

#### Scenario: A time in list matches what POST /query matches
- **WHEN** a client filters `ordered_at: {value: {in: ["2025-01-01"]}}`, and sends `ordered_at in ('2025-01-01')` to `POST /query` on the same data
- **THEN** both return the same orders

#### Scenario: Null tests
- **WHEN** one of five orders has no `status`, and a client filters `status: {eq: null}`, then `status: {ne: null}`, then `status: {isNull: true}`, then `status: {isNull: false}`, then `status: {isNull: null}`
- **THEN** the first and third return the order with no `status`, the second and fourth return the other four, and the fifth returns all five

#### Scenario: An eq variable set to null
- **WHEN** one of five orders has no `status`, and a client runs `query($s: String) { shop { orders(where: {status: {eq: $s}}) { id } } }` with `s` set to null, then with `s` omitted
- **THEN** the first returns the order with no `status`, and the second returns all five

#### Scenario: An empty list
- **WHEN** a client filters `status: {in: []}`, then `status: {notIn: []}`
- **THEN** the request passes validation, and each root field gets the answer `POST /query` gives the filters `status in ({__slayer_w0})` and `status not in ({__slayer_w0})` with `__slayer_w0` bound to the empty list: the same rows, or `null` with a `BAD_QUERY` error at its path when `POST /query` refuses the body

#### Scenario: A null element of a list
- **WHEN** a client filters `status: {in: ["paid", null]}`, then `status: {notIn: ["paid", null]}`
- **THEN** the request passes validation, and each root field gets the answer `POST /query` gives the same filter with the list `["paid", null]` bound as a variable: the same rows, or `null` with a `BAD_QUERY` error at its path when `POST /query` refuses the body

#### Scenario: A period operand is the whole period
- **WHEN** a client filters `ordered_at: {value: {eq: "2025-03"}}`, then `ordered_at: {value: {gte: "2025"}}`
- **THEN** the rows equal those of `POST /query` with the filters `ordered_at = '2025-03'` and `ordered_at >= '2025'`: every order of March 2025, then every order from 2025-01-01 on

#### Scenario: A relative operand follows the server clock
- **WHEN** `SLAYER_NOW` is `2025-04-15T12:00:00` and a client filters `ordered_at: {value: {eq: "last month"}}`
- **THEN** the rows are the orders of March 2025, as `POST /query` returns them with the filter `ordered_at = 'last month'`

#### Scenario: A deeply nested where
- **WHEN** a `where` nests `or` 40 levels deep, then alternates `and` and `or` 66 levels deep, which writes 33 levels of brackets in the `POST /query` filter, one more than its parser takes
- **THEN** the first returns the rows of the flattened filter; in the second the root field is `null` with a `BAD_QUERY` error naming the root field, as `POST /query` refuses the same filter

### Requirement: Order and paging
`orderBy` SHALL be a list of inputs shaped like the object type, with an `aggregate` entry shaped like the `aggregate` field, nested through relationship fields as the object type is, each naming exactly one leaf with `ASC` or `DESC` (`{aggregate: {sum: {amount: DESC}}}` names one leaf). An entry naming several leaves SHALL be refused at validation with `INVALID_QUERY` naming the root field's response path and the leaves; an entry naming none SHALL be refused naming the root field's response path. Ordering by a time granularity the selection does not include SHALL be answered as `POST /query` answers the same body: the root field is `null` with a `BAD_QUERY` error naming the field. A time object's `value` is the dimension itself: ordering by an unselected `value` SHALL be allowed as for any dimension. Ordering by a dimension that is not selected SHALL be allowed, and SHALL order each group by that dimension's smallest value for `ASC` and largest for `DESC`, as `POST /query` does. Nulls SHALL be placed as `POST /query` places them for an order item without `nulls`. When `orderBy` names at least one entry, every selected dimension and selected time granularity, at every relationship path, that no entry names and that is not a list field SHALL follow the entries as an ascending tie-breaker, in document order after fragments are expanded, so that pages neither repeat nor skip a group while the data does not change. `POST /query` appends no columns to an explicit `order`, so these tie-breakers are GraphQL's own. With no `orderBy`, the body SHALL carry no `order`, and the list SHALL be ordered as `POST /query` orders a body without one (`queries/result-order`). `limit` SHALL default to the configured default limit, or to the root field's share of the row budget when that is lower, when it is not passed or is `null`; a negative `limit` or `offset` SHALL be refused at validation. This refusal is GraphQL's own, because the row budget is computed from the limits at validation. `POST /query` passes a negative `limit` or `offset` to the database. When a root field without `limit` has more rows than that limit, its list SHALL hold that many objects and `extensions.warnings` SHALL hold a `truncated` warning for that field's response path, with a hint to pass `limit` and `offset`. `limit` SHALL return no objects when it is 0, and SHALL be refused above the configured maximum; a `limit` or `offset` variable of the wrong type SHALL be refused at validation, never as an internal error; `offset` SHALL default to 0.

#### Scenario: Default limit
- **WHEN** a client selects a dataset with more rows than the default limit and passes no `limit`
- **THEN** the list holds exactly the default limit's number of objects, and `extensions.warnings` holds a `truncated` warning under that field's path

#### Scenario: Exactly the default limit
- **WHEN** a client passes no `limit` and the dataset has exactly the default limit's number of rows
- **THEN** the list holds all of them and no `truncated` warning is sent

#### Scenario: An explicit limit is not announced
- **WHEN** a client passes `limit: 5` and the dataset has more rows
- **THEN** the list holds 5 objects and no `truncated` warning is sent

#### Scenario: Pages do not overlap
- **WHEN** a client orders `customers` by `aggregate { count }` with `region` selected, where two regions have the same count, and asks `limit: 1` with `offset: 0`, then `offset: 1`
- **THEN** the query's order is the client's entry followed by `region` ascending, and the two pages hold two different regions

#### Scenario: A null limit is no limit
- **WHEN** a client passes `limit: null`
- **THEN** the field behaves as with no `limit`: the default limit applies and a cut is announced

#### Scenario: Limit zero
- **WHEN** a client passes `limit: 0`
- **THEN** the list is empty

#### Scenario: Order by a granularity that is not selected
- **WHEN** a client asks `shop { orders(orderBy: [{ordered_at: {month: DESC}}]) { status } }`
- **THEN** the root field is `null` with a `BAD_QUERY` error at its path naming `ordered_at { month }`, as `POST /query` refuses the same body

#### Scenario: Months break ties
- **WHEN** a client selects `orders { ordered_at { month } revenue }` ordered by `revenue`, where two months have the same revenue, and asks `limit: 1` with `offset: 0`, then `offset: 1`
- **THEN** the two pages hold two different months

#### Scenario: No orderBy keeps the default order
- **WHEN** a client selects `shop { orders { ordered_at { month } status } }` with no `orderBy`
- **THEN** the query body carries no `order`, and the list is in the order `POST /query` returns for the same body, ordered by `status` first

#### Scenario: Order by a dimension that is not selected
- **WHEN** a client asks `shop { orders(orderBy: [{amount: DESC}]) { status } }`
- **THEN** the statuses are ordered by the largest `amount` of each, as `POST /query` orders them with the dimension `status` and the order `amount` descending

#### Scenario: An entry with two leaves
- **WHEN** a client asks `shop { orders(orderBy: [{status: ASC, id: DESC}]) { status } }`
- **THEN** the request is refused with `INVALID_QUERY` whose message names `shop.orders`, `status` and `id`, and no query runs

#### Scenario: An empty entry
- **WHEN** a client asks `shop { orders(orderBy: [{}]) { status } }`
- **THEN** the request is refused with `INVALID_QUERY` whose message names `shop.orders`, and no query runs

#### Scenario: Limit above the maximum
- **WHEN** a client passes a `limit` above the configured maximum
- **THEN** the request is refused at validation with `INVALID_QUERY` and no query runs

#### Scenario: Order by an unselected time value
- **WHEN** a client asks `shop { orders(orderBy: [{ordered_at: {value: DESC}}]) { status } }`
- **THEN** the statuses are ordered by the latest `ordered_at` of each, as `POST /query` orders them with the dimension `status` and the order `ordered_at` descending

#### Scenario: Negative paging
- **WHEN** a client passes `limit: -1`, then `offset: -1`
- **THEN** each request is refused at validation with `INVALID_QUERY`, and no query runs

#### Scenario: A paging variable of the wrong type
- **WHEN** a client declares `$l: Int` and passes `{"l": "ten"}` as `limit`
- **THEN** the request is refused at validation with `INVALID_QUERY`, never with an `INTERNAL` error, and no query runs

#### Scenario: Offset defaults to zero
- **WHEN** a client passes `limit: 2` and no `offset`, and again with `offset: 0`
- **THEN** both lists hold the same two objects

### Requirement: GraphQL over HTTP responses and error codes
The response media type SHALL be chosen from `application/graphql-response+json` and `application/json` by the request's `Accept` header under the rules of RFC 9110: media types compared without case, a quality of 0 meaning not acceptable, the higher quality winning, and `application/graphql-response+json` winning a tie. A missing `Accept`, `*/*`, or an `Accept` that allows neither type SHALL mean `application/json`. When the chosen type is `application/graphql-response+json`, a document that cannot be parsed or fails validation, including the limits, SHALL answer HTTP 400 with `errors` and no `data` key. When it is `application/json`, every request whose document is read SHALL answer HTTP 200, a refused document with `errors` and no `data` key. A body that is not a GraphQL request SHALL answer HTTP 400 in both cases. Once execution starts, the answer SHALL be HTTP 200 with `data`, and with `errors` when a field failed. When no schema can be built and none was built before, the answer SHALL be HTTP 503 with an `INTERNAL` error and a `Retry-After` header holding the seconds until the next build attempt. An execution result without `data` SHALL answer HTTP 200 with `data: null` and an `INTERNAL` error, the request span SHALL carry `error.type=INTERNAL`, and usage SHALL count the request as failed with `internal`. Every answer of `POST /graphql`, SHALL be a GraphQL response in the chosen media type; the 400, 415 and 503 answers SHALL hold `errors` and no `data`. The checks SHALL run in this order, and the first that fails SHALL give the answer: the method, the media type, the body size, the body shape, whether a schema is available, then the document. A refused document SHALL carry at most 10 validation errors, each with at most 5 `locations`. A failed root field SHALL be `null` in `data` and SHALL NOT affect the other root fields. Each error SHALL carry `message` and `extensions.code`; an error at a field SHALL also carry `path`, written with response keys (aliases), and `locations`; a request error SHALL carry no `path`. The codes SHALL be `INVALID_QUERY` (invalid GraphQL, a refused body key, a refused limit, a body that is not a GraphQL request, a body over the size limit, and another media type answered HTTP 415), `METHOD_NOT_ALLOWED` (the HTTP 405 answer of "GraphiQL page on request"), `PERSISTED_QUERY_NOT_SUPPORTED`, `SCHEMA_DRIFT` (the database no longer matches the model), `BAD_QUERY` (the engine refused the query, as `POST /query` answers it with HTTP 400 or 422), `DATABASE_ERROR` (the database failed, with `extensions.kind` naming the failure class as REST's `kind` does), and `INTERNAL` (anything else). A root field's exception SHALL be mapped in this order. `SchemaDriftError` SHALL be checked first and SHALL be `SCHEMA_DRIFT`. `SqlClientError` and SQLAlchemy errors SHALL be `DATABASE_ERROR`. `MissingDriverError`, `UnsupportedDriverError`, `ReadOnlyConnectionError` and `DatasourceFieldError` SHALL be `INTERNAL`. This mapping is GraphQL's own: `POST /query` answers these four with HTTP 400, and GraphQL reports them as `INTERNAL` because the caller cannot fix them. Every other `SlayerError`, `QueryInputError`, `UnknownKeyError` and any other `ValueError` SHALL be `BAD_QUERY`, as `POST /query` answers each of them with HTTP 400 or 422. Any other exception SHALL be `INTERNAL`. A `BAD_QUERY` or `SCHEMA_DRIFT` message SHALL name the error's class and the GraphQL path of the field, and SHALL hold the text `POST /query` gives for the same refusal (for `SCHEMA_DRIFT` its summary, never the database's own text), with each column alias and variable name written as the GraphQL path of the field or operand it stands for, by the rewrite that warnings use. A `ValueError` that is not one of SLayer's own error classes SHALL be answered the same way, with its text. A message SHALL never hold a column alias or a variable name of the translator. A `SCHEMA_DRIFT` error SHALL carry `extensions.datasets`, the datasets `POST /query` lists as drifted. A `DATABASE_ERROR` or `INTERNAL` error SHALL NOT carry the exception's text or any result value; the text SHALL go to the server log. A leaf value its field's type cannot represent SHALL make that leaf `null` with an `INTERNAL` error at its path, one error per such leaf; the server log SHALL hold one line per schema field within one root field, and these errors SHALL count as a failure of that root field. No server log line SHALL hold a result value, whatever the field's type: the log line for a value that could not be written SHALL name the field's path and its type and SHALL NOT hold GraphQL's own message for the value, and the GraphQL document SHALL NOT be logged. Engine warnings for a root field SHALL be listed under `extensions.warnings`, an object whose keys are the root field's response path joined with `.` (aliases used) and whose values are lists of warning objects with `kind`. A `truncated` warning SHALL be the `ResponseTruncationWarning` object that MCP sends at its row cap. Every other warning SHALL be REST's warning object, with each column alias and variable name written as the GraphQL path of the field or operand it stands for, and advice written in the query language replaced with GraphQL wording. A root field that fails SHALL still report its warnings.

#### Scenario: Media type follows Accept
- **WHEN** a client posts `mutation { x }` once with `Accept: application/graphql-response+json` and once with `Accept: application/json`
- **THEN** the first answer is HTTP 400 with media type `application/graphql-response+json`, the second HTTP 200 with `application/json`, and both hold one `INVALID_QUERY` error and no `data`

#### Scenario: Another content type
- **WHEN** a client posts a query as `application/x-www-form-urlencoded`
- **THEN** the answer is HTTP 415 with one `INVALID_QUERY` error, and no query runs

#### Scenario: The order of the checks
- **WHEN** no schema was ever built and the back-off has not passed, and a client posts a body that is not JSON as `text/plain`, then the same body as `application/json`, then `{ __typename }` as `application/json`
- **THEN** the answers are HTTP 415, HTTP 400 and HTTP 503, each with one error

#### Scenario: No schema yet
- **WHEN** the first schema build fails
- **THEN** the request answers HTTP 503 with a GraphQL response holding one `INTERNAL` error and a `Retry-After` header, and the server log has the failure

#### Scenario: One field fails, one succeeds
- **WHEN** one request selects `shop { orders { status } r: orders { status running } }`, where `running` (a cumulative metric) has no time granularity selected, so the engine refuses the second query
- **THEN** the answer is HTTP 200, `orders` has its objects, `r` is `null`, and `errors` has one entry with `BAD_QUERY` and the path `shop.r`, whose message names `TimeAxisError` and holds the explanation `POST /query` gives for the same body, with no `__slayer_`

#### Scenario: Database down
- **WHEN** the database is unreachable during a request
- **THEN** each affected root field is `null` with a `DATABASE_ERROR` error whose `extensions.kind` is `unavailable` and whose message names no host, credential or SQL text

#### Scenario: Schema drift
- **WHEN** the schema was built, the column behind `status` is then dropped from the table of `orders`, and a client selects `shop { orders { status } }`
- **THEN** `orders` is `null` with a `SCHEMA_DRIFT` error that names `shop.orders`, carries `extensions.datasets` listing the datasets `POST /query` lists as drifted for the same body, and holds no SQL text

#### Scenario: An execution result without data
- **WHEN** a request selects `_meta` and a dataset root field, and the resolver of `_meta` raises, so execution returns no `data`
- **THEN** the answer is HTTP 200 with `data: null` and one `INTERNAL` error, the request span has `error.type=INTERNAL`, and `rest:/graphql` gains one error under the token `internal`

#### Scenario: A failed root field keeps its warnings
- **WHEN** the engine returns a warning for a root field whose query then fails
- **THEN** the field is `null` with its error, and `extensions.warnings` still holds that field's warning

#### Scenario: Validation errors are capped
- **WHEN** a document selects 30 unknown fields, and selects the alias `x` 20 times, alternately as `id` and as `status`, under `Accept: application/graphql-response+json`
- **THEN** the answer is HTTP 400 with at most 10 errors, each with at most 5 `locations`

#### Scenario: A value the type cannot represent
- **WHEN** on SQLite, whose column type affinity lets a numeric column hold text, a `Float` field and a `Long` field each hold the text `secret-text`
- **THEN** each field is `null` with an `INTERNAL` error at its path whose message does not contain `secret-text`, the other fields of the same object keep their values, and no server log line contains `secret-text`

#### Scenario: Accept is read by its rules
- **WHEN** a client posts `mutation { x }` with `Accept: application/graphql-response+json;q=0, application/json`, then with `Accept: Application/GraphQL-Response+JSON`
- **THEN** the first answer is HTTP 200 with `application/json`, and the second HTTP 400 with `application/graphql-response+json`

#### Scenario: Warnings name GraphQL fields
- **WHEN** a client selects `shop { orders { id customers { aggregate { count } } } }` and the engine returns an `associated` warning
- **THEN** `extensions.warnings["shop.orders"]` holds one `associated` warning whose `metric` is `customers.aggregate.count` and whose `dimensions` are `["id"]`, and no part of the response contains `__slayer_`

#### Scenario: Engine text stays in the log
- **WHEN** the engine raises an exception that is not a `ValueError`, such as a `RuntimeError`, with the text `SELECT secret`
- **THEN** the root field is `null` with an `INTERNAL` error whose message does not contain `SELECT secret`, and the server log has the text

#### Scenario: A plain value error
- **WHEN** the shared query function raises a `ValueError` that is not a `SlayerError`, with the text `no such thing as x`
- **THEN** the root field is `null` with a `BAD_QUERY` error whose message names the field's path and holds `no such thing as x`, as `POST /query` answers the same body with HTTP 400 and that text

#### Scenario: A malformed time operand explains itself
- **WHEN** a client filters `ordered_at: {value: {eq: "2025-13-45"}}`
- **THEN** the root field is `null` with a `BAD_QUERY` error whose message names `TimeLiteralError` and the root field's path `shop.orders`, and holds REST's text `'2025-13-45' is not a time point`, which names the field `ordered_at`, and no `__slayer_w`

#### Scenario: One error per field
- **WHEN** a `Float` field of one root field holds a value it cannot represent in 100 rows
- **THEN** `errors` holds 100 `INTERNAL` errors, one at each row's path, the server log holds one line for that field, and the request counts as failed

#### Scenario: A where nested too deeply explains itself
- **WHEN** a client sends a `where` whose written filter is nested past the query language's nesting limit
- **THEN** the root field is `null` with a `BAD_QUERY` error whose message holds the text `POST /query` gives for the same filter

#### Scenario: A text or boolean value the type cannot represent
- **WHEN** on SQLite a `String` field holds the bytes `SECRET1` and a `Boolean` field holds the text `SSN-123-45-6789`
- **THEN** each field is `null` with an `INTERNAL` error at its path, and no error message and no server log line contains `SECRET1` or `SSN-123-45-6789`

#### Scenario: A statement that times out
- **WHEN** a root field's statement is cancelled at the statement timeout
- **THEN** the root field is `null` with a `DATABASE_ERROR` error whose `extensions.kind` is `timeout`

### Requirement: Validation limits are configurable
Before the document is parsed, a request body larger than the maximum request size, or nested too deeply to read, SHALL be refused as a body that is not a GraphQL request. Before any query runs, a request SHALL be refused with `INVALID_QUERY` when its document exceeds the maximum size or is nested too deeply to parse; when its operation has more field selections than the maximum, counted with every fragment spread expanded and before GraphQL's own validation runs; when the operation selects more dataset root fields than the maximum; when it uses more aliases than the maximum; when a selection, `where` or `orderBy` nests more relationship fields below a dataset root field than the maximum depth, where neither `aggregate` nor a time object counts as a relationship field; or when the explicit `limit` values of its dataset root fields add up to more than the row budget. The field maximum SHALL be an upper bound: a document under it that GraphQL's own validation cannot finish SHALL be refused with `INVALID_QUERY` and a message saying it selects too many fields to validate. The field walker SHALL refuse, with the same error, a document whose repeated fields exceed the overlapping-fields budget of graphql-core 3.3 (`MAX_COMPLEXITY_BUDGET`), on graphql-core 3.2 and 3.3 alike, so the refusal does not depend on the installed release line. Root fields and aliases SHALL be counted after identical fields merge. The dataset root fields without `limit` SHALL share what the explicit limits leave of the row budget: each share SHALL be that remainder divided by the number of such fields, rounded down, and capped at the default limit; rows that a capped share leaves over SHALL NOT be given to the other fields. When a share is less than one row, the request SHALL be refused with `INVALID_QUERY`. One request SHALL run at most the configured number of dataset root fields at a time. While one request is validated or its response is encoded, the server SHALL answer other requests. The defaults SHALL be 1,048,576 bytes per request, 65,536 bytes per document, 1,000 field selections, 10 root fields, 50 aliases, a depth of 5, a default row limit of 10,000, a maximum row limit of 100,000, a row budget of 100,000 per request, 4 root fields at a time, and a rebuild back-off of 10 seconds. Each SHALL be set by an environment variable: `SLAYER_GRAPHQL_MAX_REQUEST_BYTES`, `SLAYER_GRAPHQL_MAX_DOCUMENT_BYTES`, `SLAYER_GRAPHQL_MAX_FIELDS`, `SLAYER_GRAPHQL_MAX_ROOT_FIELDS`, `SLAYER_GRAPHQL_MAX_ALIASES`, `SLAYER_GRAPHQL_MAX_DEPTH`, `SLAYER_GRAPHQL_DEFAULT_LIMIT`, `SLAYER_GRAPHQL_MAX_LIMIT`, `SLAYER_GRAPHQL_MAX_ROWS`, `SLAYER_GRAPHQL_MAX_CONCURRENT_FIELDS` and `SLAYER_GRAPHQL_REBUILD_BACKOFF_SECONDS`. Each SHALL be a positive integer no larger than 2,147,483,647. When `SLAYER_GRAPHQL_DEFAULT_LIMIT` is not set and the maximum row limit is below 10,000, the default row limit SHALL be the maximum. A `SLAYER_GRAPHQL_DEFAULT_LIMIT` that is set and above the maximum row limit, or a maximum document size above the maximum request size, SHALL fail the server at startup. `SLAYER_GRAPHQL_INTROSPECTION` SHALL take `on`, `off`, `true`, `false`, `1` and `0`, compared without case; introspection SHALL be on by default. With it off, `__schema`, `__type` and `_meta` SHALL be refused with `INVALID_QUERY`, `__typename` SHALL keep working, and no error message SHALL suggest a field, argument or type name. An invalid setting SHALL fail the server at startup with a message naming the variable.

#### Scenario: Too many root fields
- **WHEN** a request selects 11 dataset root fields under the default limits
- **THEN** the request is refused with `INVALID_QUERY` and no query runs

#### Scenario: Too many field selections
- **WHEN** a document repeats `status` 9,000 times under one dataset root field
- **THEN** the request is refused with `INVALID_QUERY` before GraphQL's own validation runs, and a request sent while it is checked is answered

#### Scenario: Request too large
- **WHEN** a request's `variables` make the body larger than the maximum request size
- **THEN** the answer is HTTP 400 and no query runs

#### Scenario: Merged fields count once
- **WHEN** a document selects `orders { id }` eleven times without aliases
- **THEN** it counts as one root field and runs

#### Scenario: Too deep
- **WHEN** a request nests six relationship fields below a dataset root field under the default limits
- **THEN** the request is refused with `INVALID_QUERY` and no query runs

#### Scenario: Too deep inside where and orderBy
- **WHEN** a `where`, and in another request an `orderBy` entry, nests six relationship fields below a dataset root field under the default limits, and then five
- **THEN** each request with six is refused with `INVALID_QUERY` and no query runs, and each request with five is not refused

#### Scenario: Introspection off
- **WHEN** `SLAYER_GRAPHQL_INTROSPECTION=off` and a client sends `{ __schema { types { name } } }`, then `{ _meta { skipped { reason } } }`, then `{ __typename shop { __typename } }`, then a selection of the misspelled field `ordrs`, then a `where` variable holding the misspelled key `stauts`
- **THEN** the first two are refused with `INVALID_QUERY`, the third is answered, and the last two are refused with errors that suggest neither `orders` nor `status`

#### Scenario: Fragments count expanded
- **WHEN** a fragment selects 300 fields and four aliased dataset root fields each spread it
- **THEN** the request is refused with `INVALID_QUERY`, because the operation selects 1,200 fields

#### Scenario: Explicit limits over the row budget
- **WHEN** under the default limits a request selects two dataset root fields with `limit: 60000` each
- **THEN** the request is refused with `INVALID_QUERY` and no query runs

#### Scenario: Fields without limit share the row budget
- **WHEN** under the default limits a request selects one dataset root field with `limit: 95000` and two without `limit`, on datasets with more rows
- **THEN** the two fields without `limit` hold 2,500 objects each and each has a `truncated` warning

#### Scenario: Four root fields at a time
- **WHEN** a request selects six dataset root fields whose queries each wait until released
- **THEN** at most four of the queries run at the same time

#### Scenario: Settings that contradict
- **WHEN** the server starts with `SLAYER_GRAPHQL_MAX_DOCUMENT_BYTES=2000000` and the default request size, again with `SLAYER_GRAPHQL_MAX_LIMIT=5000`, and again with `SLAYER_GRAPHQL_DEFAULT_LIMIT=20000` and `SLAYER_GRAPHQL_MAX_LIMIT=5000`
- **THEN** the first fails at startup with a message naming `SLAYER_GRAPHQL_MAX_DOCUMENT_BYTES`; the second starts, and a root field without `limit` returns at most 5,000 objects; the third fails at startup with a message naming `SLAYER_GRAPHQL_DEFAULT_LIMIT`

#### Scenario: Fields GraphQL validation cannot finish
- **WHEN** a document selects `status` 900 times under one dataset root field
- **THEN** on graphql-core 3.2 and 3.3 the field walker refuses it at the graphql-core 3.3 threshold, and the answer is one `INVALID_QUERY` error saying the operation selects too many fields to validate

#### Scenario: Repeated fields under the validation threshold
- **WHEN** a document selects `status` 700 times under one dataset root field
- **THEN** the answer is the rows, one object per status

#### Scenario: A share that does not divide evenly
- **WHEN** `SLAYER_GRAPHQL_MAX_ROWS` is 5,000 and a request selects three dataset root fields without `limit`, on datasets with more rows
- **THEN** each field holds 1,666 objects and has a `truncated` warning

#### Scenario: Too many aliases
- **WHEN** a request uses 51 aliases under the default limits
- **THEN** the request is refused with `INVALID_QUERY` and no query runs

#### Scenario: Document too large
- **WHEN** a request's `query` is larger than `SLAYER_GRAPHQL_MAX_DOCUMENT_BYTES` and the body is within the request size
- **THEN** the request is refused with `INVALID_QUERY` and no query runs

#### Scenario: A document nested too deeply to parse
- **WHEN** a document nests 10,000 selection sets
- **THEN** the request is refused with `INVALID_QUERY`, and the server keeps answering other requests

#### Scenario: Introspection setting values
- **WHEN** the server starts with `SLAYER_GRAPHQL_INTROSPECTION=OFF`, and again with `SLAYER_GRAPHQL_INTROSPECTION=maybe`
- **THEN** the first starts with introspection off; the second fails at startup with a message naming `SLAYER_GRAPHQL_INTROSPECTION`

### Requirement: GraphiQL page on request
`GET /graphql` SHALL never run a query. When `slayer serve` runs with `--graphiql` and the request's `Accept` names `text/html` with a quality above 0, under the rules of RFC 9110 (`*/*` and `text/*` do not count), it SHALL serve the GraphiQL page with a `Content-Security-Policy` that allows scripts only from the pinned CDN files and the page's own inline script, allows connections only to the same origin, and forbids framing with `frame-ancestors 'none'`. Every other `GET /graphql`, and every method other than `GET` and `POST`, SHALL answer HTTP 405 with a GraphQL response holding one `METHOD_NOT_ALLOWED` error; its `Allow` header SHALL be `GET, POST` when `--graphiql` is on and `POST` otherwise. The page SHALL load each script and style sheet from its CDN at an exact version, with a subresource-integrity hash, so a browser refuses a file that changed. The page SHALL send its requests to the `POST /graphql` of the address it was loaded from, a path prefix included.

#### Scenario: Off by default
- **WHEN** `slayer serve` runs without `--graphiql` and a client sends `GET /graphql`
- **THEN** the answer is HTTP 405 with `Allow: POST` and a GraphQL response with one error, and no page is served

#### Scenario: A query in the URL
- **WHEN** `slayer serve --graphiql` runs and a client sends `GET /graphql?query={__typename}` with `Accept: application/json`, and again with `Accept: */*`
- **THEN** each answer is HTTP 405 with `Allow: GET, POST` and one `METHOD_NOT_ALLOWED` error, and no query runs

#### Scenario: Page headers
- **WHEN** `slayer serve --graphiql` runs and a browser sends `GET /graphql` with `Accept: text/html`
- **THEN** the answer is the page, with a `Content-Security-Policy` that holds `frame-ancestors 'none'` and `connect-src 'self'`

#### Scenario: Pinned files
- **WHEN** `slayer serve --graphiql` runs and a browser loads the page
- **THEN** every script and style sheet the page loads from another origin names an exact version and carries an `integrity` hash

#### Scenario: Behind a path prefix
- **WHEN** `slayer serve --graphiql` runs behind a proxy that serves it under `/analytics/`, and a browser loads `/analytics/graphql`
- **THEN** the page's fetcher URL is relative, and its requests reach `POST /analytics/graphql`

#### Scenario: Another method
- **WHEN** a client sends `PUT /graphql`, with and without `--graphiql`
- **THEN** each answer is HTTP 405 with one `METHOD_NOT_ALLOWED` error, and `Allow` is `GET, POST` with the flag and `POST` without it

### Requirement: The translator never reads a member by an alias
Every `order` key of a root field's query, a client's `orderBy` entry and a tie-breaker alike, SHALL be the qualified text of the member it orders by, as the query language's writer writes it; a column alias SHALL be only a result key, and every query variable the translator adds SHALL start with `__slayer_` and SHALL differ from every query variable of the datasets the schema is built from and from every variable the client passes. A dataset member of any name SHALL therefore be selected, filtered and ordered as `POST /query` selects, filters and orders it, whatever other members are selected beside it. With the content capture, `slayer.graphql.root_field.query` SHALL carry these keys and aliases.

#### Scenario: A field named like an old alias
- **WHEN** dataset `t` has the fields `id` and `_d1` with the rows (1, 30), (2, 20) and (3, 10), and a client selects `ds { t(orderBy: [{id: DESC}]) { _d1 id } }`, then the same with `id: ASC`
- **THEN** the ids come back as 3, 2, 1 and then as 1, 2, 3, and `extensions` holds no warning

#### Scenario: A field named like an old metric alias
- **WHEN** dataset `t` has the field `_m0` and the saved metric `total` (`sum(_m0)`), and a client selects `ds { t(orderBy: [{total: DESC}]) { id total } }`, then filters `where: {_m0: {gt: 5}}`
- **THEN** each answer equals the answer of `POST /query` for the same question

#### Scenario: A tie-breaker named like a field
- **WHEN** dataset `t` has the fields `id` and `_d1` with the rows (3, 10), (2, 10) and (1, 30), and a client selects `ds { t(orderBy: [{_d1: ASC}]) { _d1 id } }`
- **THEN** the ids come back as 2, 3, 1, and `extensions` holds no warning

#### Scenario: A dataset variable named like a translator variable
- **WHEN** dataset `orders` has the filter `status <> '{__slayer_w0}'` with the default `cancelled` for `__slayer_w0`, and a client selects `ds { orders(where: {amount: {gt: 5}}) { id } }`
- **THEN** the answer equals the answer of `POST /query` for the filter `amount > 5` with no variables passed, and the query's variables hold `5` under a name other than `__slayer_w0`

### Requirement: A where is bounded
Before any query runs, a request SHALL be refused with `INVALID_QUERY`, naming the dataset root field's response path and the limit, when one `in`, `notIn`, or list `eq` or `ne` operand of that root field's `where` holds more elements than the maximum list size, or when the `where` holds more conditions than the maximum. A condition SHALL be one operator on one member. Each element of an `in` or `notIn` list on a `Date`, `DateTime`, `DateTimeTz` or `LocalTime` field, or on a granularity of one, SHALL count as one condition, because each is written to the filter as a value of its own. Both SHALL be counted per dataset root field, on the variables as GraphQL coerces them, so a `where` passed as a variable is counted as one written in the document. The defaults SHALL be 1,000 list elements and 100 conditions, set by `SLAYER_GRAPHQL_MAX_LIST_VALUES` and `SLAYER_GRAPHQL_MAX_WHERE_CONDITIONS`. Each SHALL be a positive integer no larger than 2,147,483,647, and an invalid value SHALL fail the server at startup with a message naming the variable.

#### Scenario: A list at the maximum
- **WHEN** a client filters `id: {in: [...]}` with 1,000 integers
- **THEN** the query runs

#### Scenario: A list over the maximum
- **WHEN** a client filters `id: {in: [...]}` with 1,001 integers, written in the document and then passed as a variable
- **THEN** each request is refused with `INVALID_QUERY` naming `shop.orders` and the list maximum, and no query runs

#### Scenario: Too many conditions
- **WHEN** a client sends `or: [...]` with 101 entries of `{id: {eq: n}}`
- **THEN** the request is refused with `INVALID_QUERY` naming `shop.orders` and the condition maximum, and no query runs

#### Scenario: A time list counts each element
- **WHEN** a client filters `ordered_at: {value: {in: [...]}}` with 101 time strings, then with 100
- **THEN** the first request is refused with `INVALID_QUERY` naming the condition maximum, and the second runs

#### Scenario: Each root field is counted alone
- **WHEN** one request has two dataset root fields whose `where` each holds 60 conditions
- **THEN** both run

#### Scenario: A setting that is not a positive integer
- **WHEN** the server starts with `SLAYER_GRAPHQL_MAX_LIST_VALUES=0`
- **THEN** startup fails with a message naming `SLAYER_GRAPHQL_MAX_LIST_VALUES`

### Requirement: A request's work does not block the server
While a GraphQL request's body is decoded, its document parsed and validated, its root fields translated, its rows shaped, its result completed and its response encoded, the server SHALL answer other requests. This SHALL hold for an introspection operation as for one that runs queries. Only waiting, for the body, for the schema and for each root field's query, SHALL happen on the server's event loop.

#### Scenario: Slow completion does not stall the server
- **WHEN** writing one value of a result is made to take 300 milliseconds of processor time, for an introspection operation and then for a dataset root field, while a second task wakes every 10 milliseconds on the server's event loop
- **THEN** in both cases no two wake-ups of that task are more than 100 milliseconds apart

#### Scenario: Request steps run off the event loop
- **WHEN** a request that selects one dataset root field and `__schema` is answered
- **THEN** its document was parsed, validated and translated, its rows were shaped and its response was encoded on a thread other than the event loop's

### Requirement: Aggregation arguments are part of the call
A function field selected with arguments SHALL mean, for each field selected under it, the aggregation of that field with those arguments, and the root field SHALL get the answer `POST /query` gives the same call. An argument that is left out, or is `null`, SHALL send no argument, so the dataset's default applies. A `Float` argument SHALL be bound as a query variable whose name starts with `__slayer_`, in a number slot and never inside quotes, as "Filters bind every value as a variable" binds an operand, and SHALL NOT be written into the query text. A field argument SHALL be written as a reference to that field of the dataset, qualified by the relationship path the `aggregate` field is nested in. The arguments SHALL be read when the root field is translated, on the variables as GraphQL coerces them, before any query runs. A call SHALL be one member of the query, written as its qualified text with its bound arguments wherever the query names it, as "The translator never reads a member by an alias" says of every member. Calls of one function of one field with equal arguments, in the selection, in `where` and in `orderBy`, SHALL be one metric of the query. Two selections of one function field with different arguments SHALL each return their own value: a value SHALL be found by the function and its arguments, not by the function's name alone. An unknown argument, a missing non-null argument, a value of the wrong GraphQL type and a field that is not a value of its enum SHALL be refused at validation with `INVALID_QUERY`, and no query SHALL run. A value that only the engine can refuse, such as a percentile `p` outside `[0, 1]`, SHALL fail that root field with `BAD_QUERY` and the text of `POST /query`. An error or a warning SHALL name a bound argument by the GraphQL path of its argument, as it names a filter operand.

Scenario data: the parameter scenario data of `graphql/schema`, with the rows `orders(id, status, amount, quantity)`: `(1, paid, 10, 1)`, `(2, paid, 20, 3)`, `(3, open, 30, 2)`, `(4, paid, 40, 1)`, `(5, open, 150, 5)` and `(6, paid, 200, 2)`.

#### Scenario: Defaults, both arguments and one argument
- **WHEN** a client selects `orders { aggregate { a: trimmed_mean { amount } b: trimmed_mean(low: 15, high: 100) { amount } c: trimmed_mean(high: 100) { amount } } }`
- **THEN** `a`, `b` and `c` hold `75.0`, `30.0` and `25.0`, the values `POST /query` gives `trimmed_mean(orders.amount)`, `trimmed_mean(orders.amount, low=15, high=100)` and `trimmed_mean(orders.amount, high=100)`

#### Scenario: One argument set covers every field
- **WHEN** a client selects `orders { aggregate { trimmed_mean(high: 100) { amount quantity } } }`
- **THEN** the query has the metrics `trimmed_mean(orders.amount, high=...)` and `trimmed_mean(orders.quantity, high=...)` with the same bound value

#### Scenario: A required argument
- **WHEN** a client selects `orders { aggregate { share_above(threshold: 40) { amount } } }`, and then `orders { aggregate { share_above { amount } } }`
- **THEN** the first holds `0.5`, the value of `POST /query` for `share_above(orders.amount, threshold=40)`, and the second is refused at validation with `INVALID_QUERY` and runs no query

#### Scenario: A built-in with an argument
- **WHEN** a client selects `orders { aggregate { percentile { amount } median: percentile(p: 0.5) { amount } percentile_disc(p: 0.5) { amount } } }`
- **THEN** the values are `175.0`, `35.0` and `30.0`, as `POST /query` gives `percentile(orders.amount)`, `percentile(orders.amount, p=0.5)` and `percentile_disc(orders.amount, p=0.5)`

#### Scenario: A field argument
- **WHEN** a client selects `orders { aggregate { weighted_avg(weight: quantity) { amount } per_unit { amount } by_id: per_unit(by: id) { amount } } }`
- **THEN** the query has the metrics `weighted_avg(orders.amount, weight=orders.quantity)`, `per_unit(orders.amount)` and `per_unit(orders.amount, by=orders.id)`, and the values equal those of `POST /query`

#### Scenario: A field argument through a relationship
- **WHEN** a client selects `customers { region orders { aggregate { weighted_avg(weight: quantity) { amount } } } }`
- **THEN** the query has the metric `weighted_avg(customers.orders.amount, weight=customers.orders.quantity)`, and the values equal those of `POST /query`

#### Scenario: Two argument sets grouped by a dimension
- **WHEN** a client selects `orders { status aggregate { all: trimmed_mean { amount } mid: trimmed_mean(low: 15, high: 100) { amount } } }`
- **THEN** the `open` object holds `all: 90.0` and `mid: 30.0`, and the `paid` object holds `all: 67.5` and `mid: 30.0`

#### Scenario: An argument as a GraphQL variable
- **WHEN** a client sends `query ($hi: Float) { shop { orders { aggregate { trimmed_mean(high: $hi) { amount } } } } }` with `{"hi": 100}`, and again with no `hi`
- **THEN** the first holds `25.0` and the second holds `75.0`, the default

#### Scenario: An argument is bound in a number slot
- **WHEN** a client selects `orders { aggregate { share_above(threshold: 40) { amount } } }`
- **THEN** the query's metric is `share_above(orders.amount, threshold={__slayer_w0})`, with the variable outside quotes, and the query's variables hold `40` under that name

#### Scenario: A value only the engine refuses
- **WHEN** a client selects `orders { aggregate { percentile(p: 1.5) { amount } } }` next to another root field
- **THEN** `orders` is `null` with a `BAD_QUERY` error at its path that carries the text of `POST /query`, which says that `p` must be in `[0, 1]`, and the other root field keeps its data

#### Scenario: An unknown argument and a wrong type
- **WHEN** a client selects `trimmed_mean(top: 5) { amount }`, and then `trimmed_mean(high: "abc") { amount }`
- **THEN** each request is refused at validation with `INVALID_QUERY`, and no query runs

### Requirement: Aggregation parameters in where and orderBy
In `where` and `orderBy`, a parameter key of a function's input object SHALL give that parameter's value for every field key of the same object, with the meaning that the argument has in the selection. An input object that names no parameter key SHALL use the dataset's defaults. A parameter key SHALL NOT be a leaf: an `orderBy` entry SHALL name exactly one leaf, not counting parameter keys, and an entry with parameter keys and no leaf SHALL be refused as an entry that names no leaf. A function's `where` object with parameter keys and no field key SHALL add no condition, as an empty object does. A parameter key SHALL NOT count as a condition of "A where is bounded", which counts one condition per operator on a member. A condition or an order item SHALL be the same call as an equal call in the selection, so the engine computes it once.

#### Scenario: A filter with a parameter
- **WHEN** a client selects `orders(where: {aggregate: {share_above: {threshold: 40, amount: {gt: 0.3}}}}) { status }`
- **THEN** the root field gets the rows `POST /query` gives the filter `share_above(orders.amount, threshold=40) > 0.3`, with `40` and `0.3` bound as variables

#### Scenario: An order with a parameter
- **WHEN** a client selects `orders(orderBy: [{aggregate: {trimmed_mean: {high: 100, amount: DESC}}}]) { status }`
- **THEN** the query's `order` names the qualified text `trimmed_mean(orders.amount, high={__slayer_w0})` descending, followed by the tie-breakers of "Order and paging", and the list is `open`, then `paid`

#### Scenario: Defaults without a parameter key
- **WHEN** a client selects `orders(where: {aggregate: {trimmed_mean: {amount: {gt: 50}}}}) { status }`
- **THEN** the root field gets the rows `POST /query` gives the filter `trimmed_mean(orders.amount) > 50`

#### Scenario: A required parameter key
- **WHEN** a client sends `where: {aggregate: {share_above: {amount: {gt: 0.3}}}}`
- **THEN** the request is refused at validation with `INVALID_QUERY`, because `threshold` is non-null

#### Scenario: The same call in the selection and the filter
- **WHEN** a client selects `orders(where: {aggregate: {share_above: {threshold: 40, amount: {gt: 0.3}}}}) { status aggregate { share_above(threshold: 40) { amount } } }`
- **THEN** the query has one metric for `share_above(orders.amount, threshold=...)`, and its filter names the same call

#### Scenario: Parameter keys and no leaf in orderBy
- **WHEN** a client sends `orderBy: [{aggregate: {trimmed_mean: {high: 100}}}]`
- **THEN** the request is refused at validation with `INVALID_QUERY`, naming the root field's response path, as an entry that names no leaf

#### Scenario: Two field keys share the parameter
- **WHEN** a client sends `where: {aggregate: {trimmed_mean: {high: 100, amount: {gt: 20}, quantity: {lt: 3}}}}`
- **THEN** the filter is the conjunction of `trimmed_mean(orders.amount, high=...) > 20` and `trimmed_mean(orders.quantity, high=...) < 3`, with one bound value for `high`

#### Scenario: Parameter keys are not conditions
- **WHEN** the condition maximum is 100, and a client sends `or: [...]` with 100 entries of `{aggregate: {trimmed_mean: {high: 100, amount: {gt: n}}}}`
- **THEN** the request runs, because it holds 100 conditions

### Requirement: A root field passes query variables
The fields of a root field's `variables` argument SHALL be the `variables` of that root field's query, by name, and the root field SHALL get the answer `POST /query` gives the same body with those variables. A field that is left out, or is `null`, SHALL send no value, so the dataset's default applies. A value SHALL keep the JSON type the client sent: text, a number, a boolean or a list of those. The `variables` argument SHALL be read with the root field's other arguments, on the variables as GraphQL coerces them, before the root field is translated. A value of a field whose lists hold, counted through every level of nesting, more elements than the maximum list size of "A where is bounded" SHALL be refused with `INVALID_QUERY`, naming the root field's response path and the limit, before any query runs; a flat list of exactly the maximum SHALL be accepted. The query SHALL carry the client's variables together with the `__slayer_` variables that the translator binds. Each root field of a request SHALL carry its own variables, so two root fields can give one variable two values. A missing non-null field SHALL be refused at validation with `INVALID_QUERY`. A value that the engine refuses SHALL fail that root field with `BAD_QUERY` and the text of `POST /query`.

Scenario data: the variable scenario data of `graphql/schema`, with the rows above.

#### Scenario: A default and a replaced default
- **WHEN** a client selects `orders(variables: {max_amount: 1000, wanted: "paid"}) { big_orders }`, and then the same with `floor: 100`
- **THEN** the values are `4` and `2`, as `POST /query` gives `orders.big_orders` with the same `variables`

#### Scenario: Several variables and several metrics
- **WHEN** a client selects `orders(variables: {floor: 100, max_amount: 100, wanted: "paid"}) { big_orders band_orders status_revenue }`
- **THEN** the values are `2`, `4` and `270.0`, and the query's `variables` hold `floor`, `max_amount` and `wanted` with those values

#### Scenario: A required variable is missing
- **WHEN** a client selects `orders { status }`, and then `orders { status status_revenue }`, giving no `wanted`
- **THEN** the first runs, because no metric it reads needs `wanted`, and the second root field is `null` with a `BAD_QUERY` error at its path that carries the undefined-variable text of `POST /query` for the same body

#### Scenario: A metric with a variable in where and orderBy
- **WHEN** a client selects `orders(variables: {floor: 100, max_amount: 1000, wanted: "paid"}, where: {big_orders: {gt: 0}}, orderBy: [{big_orders: DESC}]) { status big_orders }`
- **THEN** the root field gets the rows `POST /query` gives the filter `orders.big_orders > 0` and that order with the same `variables`

#### Scenario: Two root fields with two values
- **WHEN** a client selects `paid: orders(variables: {max_amount: 1000, wanted: "paid"}) { status_revenue } open: orders(variables: {max_amount: 1000, wanted: "open"}) { status_revenue }`
- **THEN** `paid` holds `270.0` and `open` holds `180.0`, each from its own query

#### Scenario: A value the engine refuses
- **WHEN** a client selects `orders(variables: {floor: "abc", max_amount: 1000, wanted: "paid"}) { big_orders }`
- **THEN** the root field is `null` with a `BAD_QUERY` error at its path that carries the text of `POST /query` for the same body

#### Scenario: Variables beside filter operands
- **WHEN** a client selects `orders(variables: {floor: 100, max_amount: 1000, wanted: "paid"}, where: {status: {eq: "paid"}}) { big_orders }`
- **THEN** the query's `variables` hold `floor`, `max_amount`, `wanted` and one `__slayer_` variable with the value `paid`

#### Scenario: A list variable
- **WHEN** `orders` has the saved metric `picked = count(*) FILTER (WHERE id IN {ids})` with the default `ids: [1]`, and a client selects `orders(variables: {ids: [1, 2, 3], max_amount: 1000, wanted: "paid"}) { picked }`, and then the same with a list of 1,001 ids
- **THEN** the first holds `3`, as `POST /query` gives the same `variables`, and the second is refused with `INVALID_QUERY` naming `shop.orders` and the list maximum, and no query runs

#### Scenario: Nested lists count together
- **WHEN** the list maximum is 1,000, and a client sends `ids` as one list that holds one list of 1,001 ids, and then as two lists of 600 ids each
- **THEN** each request is refused with `INVALID_QUERY` naming `shop.orders` and the list maximum, and no query runs

#### Scenario: A list at the maximum
- **WHEN** the list maximum is 1,000, and a client sends `ids` as a flat list of 1,000 ids
- **THEN** the request is not refused for its size

### Requirement: A related dataset's variables get the answer of POST /query
A value that a root field's `variables` argument gives for a query variable in the SQL or a filter of a dataset read through a relationship SHALL reach that dataset, and a variable with a default SHALL take its default when the root field gives no value, as `POST /query` applies both. GraphQL SHALL add no check of its own on the variables of a dataset read through a relationship. A root field that reads such a dataset, or a field of it whose SQL or filter uses the variable, with no value for a variable that has no default SHALL get the answer of `POST /query` for the same body: the root field is `null` with a `BAD_QUERY` error at its path that carries the undefined-variable text of `POST /query`, and no query runs. A root field that does not read that dataset, or reads it but not the field that uses the variable, SHALL run. A value that the `variables` argument gives for a query variable of a saved metric read through a relationship SHALL reach that metric, and the metric's dataset's default SHALL apply when the root field gives no value, as `POST /query` binds both; a root field that reads such a metric with no value for a variable that has no default SHALL get the undefined-variable answer of `POST /query`.

Scenario data: the variable scenario data of `graphql/schema`, with the `region` filter on `customers`.

#### Scenario: The variable is given
- **WHEN** a client selects `orders(variables: {max_amount: 1000, wanted: "paid", region: "EU"}) { customers { region } big_orders }`
- **THEN** the root field gets the rows `POST /query` gives the same query with `region` set to `EU`

#### Scenario: The variable has a default
- **WHEN** `region` has the default `EU`, and a client selects `orders(variables: {max_amount: 1000, wanted: "paid"}) { customers { region } big_orders }`
- **THEN** the root field gets the rows `POST /query` gives the same query with no `region`, which are the rows of `region` set to `EU`

#### Scenario: The variable is missing
- **WHEN** `region` has no default, and a client selects `orders(variables: {max_amount: 1000, wanted: "paid"}) { customers { region } big_orders }`
- **THEN** the root field is `null` with a `BAD_QUERY` error at its path that carries the undefined-variable text `POST /query` gives the same body, naming `region`

#### Scenario: The related dataset is not read
- **WHEN** a client selects `orders(variables: {max_amount: 1000, wanted: "paid"}) { status big_orders }`
- **THEN** the request runs, and its query carries no `region`

#### Scenario: A metric with a variable through a relationship
- **WHEN** a client selects `customers(variables: {region: "EU"}) { region orders { big_orders } }`, then the same with `floor: 100`, then `customers(variables: {region: "EU"}) { region orders { status_revenue } }` with no `wanted`
- **THEN** the first two get the rows `POST /query` gives `customers.orders.big_orders` by region with the default `floor` of `25` and with `floor` set to `100`, though `wanted` and `max_amount` have no value, and the third root field is `null` with a `BAD_QUERY` error at its path that carries the undefined-variable text of `POST /query` naming `wanted`

#### Scenario: Aggregating a related dataset needs none of its metric variables
- **WHEN** a client selects `customers(variables: {region: "EU"}) { region orders { aggregate { count sum { amount } } } }`
- **THEN** the request runs, and the root field gets the rows `POST /query` gives `count(customers.orders.*)` and `sum(customers.orders.amount)` by region with `region` set to `EU`

#### Scenario: A metric without a variable through a relationship
- **WHEN** a client selects `customers(variables: {region: "EU"}) { region orders { revenue } }`
- **THEN** the request runs, as it does when `orders` has no query variable

#### Scenario: A related field that uses a variable
- **WHEN** `customers` has no `region` filter and the field `tagged` with SQL `region || '{tag}'` and no default for `tag`, and a client selects `orders(variables: {max_amount: 1000, wanted: "paid"}) { customers { region } big_orders }`, and then the same with `customers { tagged }`
- **THEN** the first runs and gets the rows of `POST /query` for the same body, and the second is `null` with a `BAD_QUERY` error at its path naming `tag`
