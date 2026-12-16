## MODIFIED Requirements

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
A value that a root field's `variables` argument gives for a query variable in the SQL or a filter of a dataset read through a relationship SHALL reach that dataset, and a variable with a default SHALL take its default when the root field gives no value, as `POST /query` applies both. GraphQL SHALL add no check of its own on the variables of a dataset read through a relationship. A root field that reads such a dataset with no value for a variable that has no default SHALL get the answer of `POST /query` for the same body: rows in which the placeholder was compared as text, or a database error. A value that the `variables` argument gives for a query variable of a saved metric read through a relationship SHALL reach that metric, and the metric's dataset's default SHALL apply when the root field gives no value, as `POST /query` binds both; a root field that reads such a metric with no value for a variable that has no default SHALL get the undefined-variable answer of `POST /query`.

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
- **WHEN** a client selects `customers(variables: {region: "EU"}) { region orders { big_orders } }`, then the same with `floor: 100`, then `customers(variables: {region: "EU"}) { region orders { status_revenue } }` with no `wanted`
- **THEN** the first two get the rows `POST /query` gives `customers.orders.big_orders` by region with the default `floor` of `25` and with `floor` set to `100`, though `wanted` and `max_amount` have no value, and the third root field is `null` with a `BAD_QUERY` error at its path that carries the undefined-variable text of `POST /query` naming `wanted`

#### Scenario: Aggregating a related dataset needs none of its metric variables
- **WHEN** a client selects `customers(variables: {region: "EU"}) { region orders { aggregate { count sum { amount } } } }`
- **THEN** the request runs, and the root field gets the rows `POST /query` gives `count(customers.orders.*)` and `sum(customers.orders.amount)` by region with `region` set to `EU`

#### Scenario: A metric without a variable through a relationship
- **WHEN** a client selects `customers(variables: {region: "EU"}) { region orders { revenue } }`
- **THEN** the request runs, as it does when `orders` has no query variable

