## MODIFIED Requirements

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
