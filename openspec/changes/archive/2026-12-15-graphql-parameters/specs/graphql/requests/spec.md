## MODIFIED Requirements

### Requirement: Each root field is one query with the meaning of POST /query
Each selected dataset root field SHALL run as exactly one query in the query language, through the shared query function that `POST /query` also calls, with the dataset's datasource pinned through that function's `data_source`. A root field SHALL get the answer the shared query function gives the same body and variables with the datasource pinned. That is the answer of `POST /query` when the dataset name is unique across datasources, or when the field's datasource comes first in the datasource priority list (`PUT /datasources/priority`). Wherever these requirements compare a root field with `POST /query`, or a scenario names a `POST /query` body "pinned to" a datasource, they mean this answer. Its population SHALL be the dataset; its dimensions SHALL be the selected dimension fields, its time dimensions the selected granularity fields, and its metrics the selected saved-metric fields and the selected fields under `aggregate` (`count` as `count(*)` of its dataset, a function's field as that function of that field with the arguments of its function field, as "Aggregation arguments are part of the call" says), each at the relationship path of the fields it is nested in. Each object of the list SHALL be one group, one combination of the selected dimensions, as each row of `POST /query` is. A dataset root field whose selection names no member SHALL run as a query for `count(*)` only. A relationship field or `aggregate` whose selection names no member SHALL be an empty object. Every member and relationship name SHALL be written into the query by the query language's own writer, so that no name can change what the query means. Its list SHALL hold one object per result row of the equivalent `POST /query` body, whose `limit` is the field's effective limit and whose `order` is as "Order and paging" gives it: the client's `orderBy` entries followed by the tie-breakers, or no `order` when there is no `orderBy`. The list SHALL hold those rows in the same order and with the same values. A dataset root field SHALL run on the server's engine, as `POST /query` on the same server runs. GraphQL SHALL add no way to run a query outside that engine, so it SHALL return no row that the pinned `POST /query` body does not return. Aliases and fragments SHALL change only the response shape, never the query that runs. `@skip` and `@include` SHALL be applied before translation: a field they leave out is not part of the query, so a dimension left out does not group the result. The arguments of a dataset root field SHALL be `where`, `orderBy`, `limit`, `offset` and `timeZone`, and `variables` when `graphql/schema` "A root field takes the dataset's query variables" gives the field one.

#### Scenario: Same rows as REST
- **WHEN** a client asks `shop { orders(where: {status: {eq: "paid"}}, orderBy: [{revenue: DESC}], limit: 5) { customers { region } revenue } }`
- **THEN** the `orders` list equals, object for row and value for value, the `data` of `POST /query` with `{"population": "orders", "dimensions": ["customers.region"], "metrics": ["revenue"], "filter": ["status = 'paid'"], "order": [{"field": "revenue", "direction": "desc"}, {"field": "customers.region", "direction": "asc"}], "limit": 5}` pinned to `shop`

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
- **WHEN** each function field under `aggregate` of each dataset of the demo models is selected, with a value for each of its non-null arguments
- **THEN** each value equals the value `POST /query` returns for that function of that field on that dataset with the same arguments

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

## ADDED Requirements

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
- **WHEN** a client selects `orders { status }`, and then `orders(variables: {wanted: "paid"}) { status }`
- **THEN** each request is refused at validation with `INVALID_QUERY`, and no query runs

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
A value that a root field's `variables` argument gives for a query variable in the SQL or a filter of a dataset read through a relationship SHALL reach that dataset, and a variable with a default SHALL take its default when the root field gives no value, as `POST /query` applies both. GraphQL SHALL add no check of its own on the variables of a dataset read through a relationship. A root field that reads such a dataset with no value for a variable that has no default SHALL get the answer of `POST /query` for the same body: rows in which the placeholder was compared as text, or a database error. A saved metric that uses a query variable and is read through a relationship SHALL get the answer of `POST /query`, which passes no value into such a metric, with or without a default and whatever `variables` holds.

Scenario data: the variable scenario data of `graphql/schema`, with the `region` filter on `customers`.

#### Scenario: The variable is given
- **WHEN** a client selects `orders(variables: {max_amount: 1000, wanted: "paid", region: "EU"}) { customers { region } big_orders }`
- **THEN** the root field gets the rows `POST /query` gives the same query with `region` set to `EU`

#### Scenario: The variable has a default
- **WHEN** `region` has the default `EU`, and a client selects `orders(variables: {max_amount: 1000, wanted: "paid"}) { customers { region } big_orders }`
- **THEN** the root field gets the rows `POST /query` gives the same query with no `region`, which are the rows of `region` set to `EU`

#### Scenario: The variable is missing
- **WHEN** `region` has no default, and a client selects `orders(variables: {max_amount: 1000, wanted: "paid"}) { customers { region } big_orders }`
- **THEN** the request runs, and the root field gets the rows `POST /query` gives the same body, in which `customers.region` is `null` in every object

#### Scenario: The related dataset is not read
- **WHEN** a client selects `orders(variables: {max_amount: 1000, wanted: "paid"}) { status big_orders }`
- **THEN** the request runs, and its query carries no `region`

#### Scenario: A metric with a variable through a relationship
- **WHEN** a client selects `customers(variables: {region: "EU"}) { region orders { big_orders } }`
- **THEN** the root field is `null` with a `BAD_QUERY` error at its path that carries the text of `POST /query` for `customers.orders.big_orders`

#### Scenario: Aggregating a related dataset needs none of its metric variables
- **WHEN** a client selects `customers(variables: {region: "EU"}) { region orders { aggregate { count sum { amount } } } }`
- **THEN** the request runs, and the root field gets the rows `POST /query` gives `count(customers.orders.*)` and `sum(customers.orders.amount)` by region with `region` set to `EU`

#### Scenario: A metric without a variable through a relationship
- **WHEN** a client selects `customers(variables: {region: "EU"}) { region orders { revenue } }`
- **THEN** the request runs, as it does when `orders` has no query variable
