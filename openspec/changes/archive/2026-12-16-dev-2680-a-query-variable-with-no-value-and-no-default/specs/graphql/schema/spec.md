## MODIFIED Requirements

### Requirement: One object type and one aggregate type per dataset
The GraphQL schema SHALL be generated from the stored models. The query root SHALL have one field per datasource that has at least one exposed dataset, named by the datasource's GraphQL name (see "Names GraphQL cannot expose are skipped and announced"); each datasource field SHALL resolve to a namespace type with one root field per exposed dataset of that datasource, named by the dataset's GraphQL name. An exposed dataset is a non-hidden dataset that this capability does not skip. Each dataset SHALL have an object type and an aggregate type. The object type SHALL have one field per non-hidden field of that dataset (a dimension), one field per saved metric of that dataset, the field `aggregate`, and one field per addressable relationship to a non-hidden dataset, named by the relationship's canonical token. A relationship SHALL be addressable when the engine names it from that dataset by a canonical token, reverse hops included; a path through a hidden dataset SHALL NOT be offered. A relationship whose target is its own dataset SHALL NOT be offered, because selecting it from its own root visits the dataset twice, which `graphql/requests` "Paths that revisit a dataset are refused" refuses, and `_meta` SHALL list it as skipped with the reason `not a simple path`. The aggregate type SHALL have the same saved-metric fields, `aggregate` and relationship fields, and no dimension fields. The schema SHALL generate no other metric fields. A dataset root field SHALL return a nullable list of the dataset's object type. A dataset whose query, or one of whose saved metrics, uses a query variable SHALL be exposed, and a client SHALL pass the variable's value as "A root field takes the dataset's query variables" says. A dataset SHALL be skipped and listed in `_meta` with the reason `needs a variable` only when a query variable that its SQL or one of its filters uses has no default and a name that starts with `__`, because GraphQL cannot name that variable and no query on the dataset is right without its value. A saved metric that uses such a variable SHALL be skipped as a member: it SHALL be absent from every type of its dataset, `where` and `orderBy` included, and `_meta` SHALL list it with the kind `metric` and the reason `needs a variable`, while its dataset stays exposed, because only a query that reads that metric needs the value. A field whose own SQL or filter, or the definition of a field it reads, uses such a variable SHALL be skipped the same way, with the kind `field`, and SHALL get no save warning, as a dataset skip for `needs a variable` caused by its SQL or a filter gets none. A variable that starts with `__slayer_` skips its dataset first, as "Names GraphQL cannot expose are skipped and announced" says. A saved metric that needs a time dimension (a cumulative or `time_shift` metric) SHALL be offered, and its description SHALL end with a note that it needs a selected time granularity, placed as "The schema carries the model's descriptions" says. A root field that selects such a metric without a time granularity SHALL fail with `BAD_QUERY`, as `POST /query` refuses the same query. The names of member fields (dimensions, saved metrics, relationships and aggregation functions) SHALL be the models' names, unchanged.

Scenario data for this capability: datasource `shop` with datasets `orders(id Integer, amount Decimal, status String, ordered_at DateTime, customer_id Integer)` and `customers(id Integer primary key, region String, signed_up Date)`, a relationship `customers` on `orders` from `customer_id` to `customers.id`, and a saved metric `revenue = sum(amount)` on `orders`.

#### Scenario: Root, namespace and object fields
- **WHEN** a client introspects the schema of the scenario data
- **THEN** the query root has the field `shop`; its type has the fields `orders` and `customers`, each a list; the `orders` object type has exactly `id`, `amount`, `status`, `ordered_at`, `customer_id`, `revenue`, `aggregate` and the relationship field `customers`

#### Scenario: Aggregate type has no dimensions
- **WHEN** a client introspects the aggregate type of `orders`
- **THEN** it has exactly `revenue`, `aggregate` and the relationship field `customers`

#### Scenario: Hidden datasets and fields are absent
- **WHEN** the dataset `customers` is hidden, and the field `status` of `orders` is hidden
- **THEN** the `shop` namespace type has no field `customers`, the `orders` object type has no relationship field `customers`, and `status` is absent from the `orders` object type, its `where` and `orderBy` inputs and every function under `aggregate`

#### Scenario: A metric that needs a variable
- **WHEN** `orders` has the saved metric `above`, whose filter uses the query variable `threshold` with no default
- **THEN** the schema has the `orders` root field with the metric field `above`, the root field has a nullable `variables` argument whose input has the nullable field `threshold`, and `_meta` does not list `orders` as skipped

#### Scenario: A metric with a variable GraphQL cannot name
- **WHEN** `orders` has the saved metric `above`, whose filter uses the query variable `__threshold` with no default
- **THEN** the `shop` namespace type has the field `orders`, `above` is absent from the `orders` object type, its aggregate type and its `where` and `orderBy` inputs, and `_meta` lists `above` of `orders` with the kind `metric` and the reason `needs a variable`

#### Scenario: A dataset that needs a variable
- **WHEN** the dataset `big_orders` of `shop` has SQL that uses the query variable `min_amount` with no default
- **THEN** the `shop` namespace type has the field `big_orders`, whose `variables` argument is required and has the non-null field `min_amount`

#### Scenario: A variable GraphQL cannot name
- **WHEN** the dataset `big_orders` of `shop` has SQL that uses the query variable `__min` with no default
- **THEN** the `shop` namespace type has no field `big_orders`, and `_meta` lists `big_orders` as skipped with the reason `needs a variable`

#### Scenario: A metric that needs a time dimension
- **WHEN** `orders` has the saved metric `running = cumsum(revenue)` with no label or description, and a client selects `orders { status running }`
- **THEN** the `running` field's description is the note that it needs a selected time granularity, and the root field is `null` with a `BAD_QUERY` error, as `POST /query` refuses the same query

#### Scenario: A relationship to its own dataset
- **WHEN** `customers` has the relationship `referrer` from `referrer_id` to `customers.id`
- **THEN** the `customers` object type has no field `referrer`, and `_meta` lists it as skipped with the reason `not a simple path`

#### Scenario: Same members as the SQL interface
- **WHEN** the schema and the SQL-interface catalog are built from the same models
- **THEN** each dataset's object type has a dimension field for each field and a metric field for each measure the catalog lists for that relation, with the same names, and no other dimension or metric fields, except the names `_meta` lists as skipped

#### Scenario: A field that needs a variable GraphQL cannot name
- **WHEN** the dataset `orders` of `shop` has the field `scaled` with SQL `amount * {__k}`, the field `scaled_plus` with SQL `scaled + 1`, and no default for `__k`
- **THEN** the `shop` namespace type has the field `orders`, the `orders` object type, `where` and `orderBy` have no `scaled` and no `scaled_plus`, and `_meta` lists both as skipped with the kind `field` and the reason `needs a variable`


### Requirement: A root field takes the dataset's query variables
A dataset root field SHALL take the argument `variables` when the dataset's variables input has at least one field. The input SHALL be an input object named by the dataset's type stem with the suffix `_Variables`. It SHALL have one field, named by the variable and typed `Value`, for each query variable of the dataset, and for each query variable that the SQL, a filter, a field or a saved metric of a dataset the schema reaches from it through relationship fields uses. A variable whose name is not a valid GraphQL name, or starts with `__`, SHALL NOT be a field, whether the dataset declares it or only uses it; when it has a default, the default SHALL always apply, and it SHALL NOT keep its dataset or any other dataset out of the schema. A field SHALL be non-null when the root dataset's SQL or a filter uses that variable and the root dataset gives it no default, and then the `variables` argument SHALL be non-null. Every other field SHALL be nullable: a variable with a default, a variable that only the root dataset's fields or saved metrics use, because only a query that reads such a field or metric needs the value, and a variable of a reached dataset. Variables of one name in several of those datasets SHALL be one field. Saved metric fields SHALL take no arguments, in the output and in the `where` and `orderBy` inputs. The type name SHALL be a name of every dataset for the rules of "Names GraphQL cannot expose are skipped and announced" and "Type names do not depend on order", whether or not the input is generated.

Scenario data for the variable requirements: `orders` with the saved metrics `big_orders = count(*) FILTER (WHERE amount >= {floor})`, `band_orders = count(*) FILTER (WHERE amount BETWEEN {min_amount} AND {max_amount})` and `status_revenue = sum(amount) FILTER (WHERE status = '{wanted}')`, and the query-variable defaults `floor: 25` and `min_amount: 0`. Where a scenario says so, `customers` has the filter `region = '{region}'` with no default.

#### Scenario: Required and optional variables
- **WHEN** a client introspects the `orders` root field and the input `shop_orders_Variables`
- **THEN** the argument is `variables: shop_orders_Variables`, nullable, and the input has `floor: Value`, `min_amount: Value`, `max_amount: Value` and `wanted: Value`, each nullable because only saved metrics use them

#### Scenario: A variable of the root dataset's SQL with no default
- **WHEN** `orders` also has the filter `status <> '{excluded}'` with no default, and a client introspects the input `shop_orders_Variables`
- **THEN** the argument is `variables: shop_orders_Variables!`, the input has `excluded: Value!`, and `floor`, `min_amount`, `max_amount` and `wanted` stay nullable

#### Scenario: All variables have defaults
- **WHEN** the defaults also set `max_amount` and `wanted`
- **THEN** the argument is `variables: shop_orders_Variables`, nullable, and every field of the input is nullable

#### Scenario: No variables, no argument
- **WHEN** a client introspects the root field of a dataset that has no query variable and reaches no dataset whose SQL or filter uses one
- **THEN** it has no `variables` argument

#### Scenario: A reached dataset's variable is optional
- **WHEN** `customers` has the `region` filter, and a client introspects the `variables` argument of `orders` and of `customers`
- **THEN** the input of `orders` has `region: Value`, nullable, and the input of `customers` has `region: Value!`

#### Scenario: A reached dataset's metric variables are not fields
- **WHEN** `customers` has the `region` filter, and a client introspects the input `shop_customers_Variables`
- **THEN** it has the non-null field `region` and the nullable fields `floor`, `min_amount`, `max_amount` and `wanted`

#### Scenario: Metric fields take no arguments
- **WHEN** a client introspects the field `big_orders` of the `orders` object type
- **THEN** it has no arguments

#### Scenario: A defaulted variable GraphQL cannot name
- **WHEN** a dataset uses the query variable `__limit` with the default `10`, and no other variable
- **THEN** the dataset is exposed with no `variables` argument, and its queries run with `__limit = 10`

#### Scenario: A declared variable GraphQL cannot name
- **WHEN** `orders` also declares the query-variable default `bad-name: 1`, which no SQL, filter or saved metric uses
- **THEN** the schema is built, the input `shop_orders_Variables` has no field `bad-name`, and its other fields are those of "Required and optional variables"

#### Scenario: A variable that only a field uses is optional
- **WHEN** `orders` also has the field `scaled` with SQL `amount * {k}` and no default for `k`, a client introspects `shop_orders_Variables`, and then selects `orders(variables: {max_amount: 1000, wanted: "paid"}) { status }` and `orders(variables: {max_amount: 1000, wanted: "paid"}) { scaled }`
- **THEN** the input has `k: Value`, nullable; the first selection runs, and the second is `null` with a `BAD_QUERY` error at its path naming `k`, as `POST /query` refuses the same body
