## MODIFIED Requirements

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
