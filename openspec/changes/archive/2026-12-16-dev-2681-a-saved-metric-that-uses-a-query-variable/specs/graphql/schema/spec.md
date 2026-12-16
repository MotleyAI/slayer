## MODIFIED Requirements

### Requirement: One object type and one aggregate type per dataset
The GraphQL schema SHALL be generated from the stored models. The query root SHALL have one field per datasource that has at least one exposed dataset, named by the datasource's GraphQL name (see "Names GraphQL cannot expose are skipped and announced"); each datasource field SHALL resolve to a namespace type with one root field per exposed dataset of that datasource, named by the dataset's GraphQL name. An exposed dataset is a non-hidden dataset that this capability does not skip. Each dataset SHALL have an object type and an aggregate type. The object type SHALL have one field per non-hidden field of that dataset (a dimension), one field per saved metric of that dataset, the field `aggregate`, and one field per addressable relationship to a non-hidden dataset, named by the relationship's canonical token. A relationship SHALL be addressable when the engine names it from that dataset by a canonical token, reverse hops included; a path through a hidden dataset SHALL NOT be offered. A relationship whose target is its own dataset SHALL NOT be offered, because selecting it from its own root visits the dataset twice, which `graphql/requests` "Paths that revisit a dataset are refused" refuses, and `_meta` SHALL list it as skipped with the reason `not a simple path`. The aggregate type SHALL have the same saved-metric fields, `aggregate` and relationship fields, and no dimension fields. The schema SHALL generate no other metric fields. A dataset root field SHALL return a nullable list of the dataset's object type. A dataset whose query, or one of whose saved metrics, uses a query variable SHALL be exposed, and a client SHALL pass the variable's value as "A root field takes the dataset's query variables" says. A dataset SHALL be skipped and listed in `_meta` with the reason `needs a variable` only when its SQL, a filter or a field uses a query variable that has no default and a name that starts with `__`, because GraphQL cannot name that variable and no query on the dataset is right without its value. A saved metric that uses such a variable SHALL be skipped as a member: it SHALL be absent from every type of its dataset, `where` and `orderBy` included, and `_meta` SHALL list it with the kind `metric` and the reason `needs a variable`, while its dataset stays exposed, because only a query that reads that metric needs the value. A variable that starts with `__slayer_` skips its dataset first, as "Names GraphQL cannot expose are skipped and announced" says. A saved metric that needs a time dimension (a cumulative or `time_shift` metric) SHALL be offered, and its description SHALL end with a note that it needs a selected time granularity, placed as "The schema carries the model's descriptions" says. A root field that selects such a metric without a time granularity SHALL fail with `BAD_QUERY`, as `POST /query` refuses the same query. The names of member fields (dimensions, saved metrics, relationships and aggregation functions) SHALL be the models' names, unchanged.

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

### Requirement: A save warns about names GraphQL cannot expose
In a process that serves GraphQL, saving a dataset SHALL succeed and SHALL return one warning for each name that the GraphQL API skips in that dataset, and for each name in another dataset that the save causes the GraphQL API to skip, by the rules of "Names GraphQL cannot expose are skipped and announced", "Type names do not depend on order" and "Aggregation functions take their parameters as arguments", decided by the same function the schema build uses, with the parameters of each aggregation read for the dialect of its dataset's datasource, over every dataset that the app's storage shows: a field, saved metric, relationship (by its canonical token, reverse hops included) or custom aggregation whose name is not a valid GraphQL name or starts with `__`; a field, saved metric or relationship named exactly `aggregate`, `and`, `or`, `not`, `null`, `true` or `false`; a name that collides with an earlier one in the same type; an aggregation with a parameter that has no default and a name that is not a valid GraphQL name or starts with `__`, which leaves the aggregation out; a relationship the engine cannot address; a relationship whose target is its own dataset; a saved metric whose query uses a variable that has no default and whose name starts with `__`, which leaves that metric out; a custom aggregation named `count` in any case; and a dataset that is skipped because its name or its type names collide. A saved metric whose query uses any other variable SHALL get no warning, because a GraphQL client passes the value. Skips caused by datasource names or custom granularities SHALL NOT be warned at a dataset save; the server log and `_meta` list them. A hidden dataset SHALL get no warning for its own members. Each warning SHALL name the dataset, the member when there is one, its kind and the reason, and SHALL say that only the GraphQL API leaves it out. The warning SHALL be returned on the save responses of REST and of the MCP server mounted in the same app, through the save-warning providers of `models/save-validation`. A save in a process that does not serve GraphQL, such as standalone `slayer mcp`, the CLI, or an engine an application builds itself, SHALL return no such warning; an application SHALL be able to register the same warning on an engine of its own. The warning for a saved metric that needs a variable GraphQL cannot name SHALL name every such metric of the dataset. A field with the name of a parameter of a function that allows it SHALL get no warning, because the GraphQL API leaves it out of two inputs of that function only, and `_meta` lists it. The warning for an aggregation with a parameter GraphQL cannot name SHALL name the parameter. A save SHALL decide the rules that read one dataset's members only for the saved dataset and for the datasets with a relationship to or from it; for every other dataset it SHALL use what it decided while that dataset was last unchanged. The name SHALL keep working on every other surface.

#### Scenario: Reserved field name at save
- **WHEN** a dataset with a field named `not` is saved over REST
- **THEN** the save succeeds and its response carries one warning naming the dataset, the field `not`, the reason "reserved name" and the GraphQL API, and a `POST /query` on that field runs as before

#### Scenario: Invalid name
- **WHEN** a dataset with a field named `order total`, a custom aggregation named `__geo` and a custom aggregation named `__trim` with a defaulted parameter is saved
- **THEN** the save succeeds with one warning for each

#### Scenario: Collision within a type
- **WHEN** a dataset with a field named `customers` and a relationship named `customers` is saved
- **THEN** the save warns about the relationship `customers` for the collision

#### Scenario: Exact case
- **WHEN** a dataset with a field named `Not` is saved
- **THEN** the save carries no such warning

#### Scenario: A save that makes another dataset's name collide
- **WHEN** `customers` has a field `orders`, and `orders` is saved with a relationship `customers` from `customer_id` to `customers.id`
- **THEN** the save of `orders` warns that the relationship field `orders` on `customers` (the reverse hop) is skipped for the collision

#### Scenario: A metric that needs a variable at save
- **WHEN** a dataset with the saved metric `above`, whose filter uses the query variable `threshold` with no default, is saved
- **THEN** the save succeeds with no GraphQL name warning

#### Scenario: A metric with a variable GraphQL cannot name
- **WHEN** a dataset with the saved metric `above`, whose filter uses the query variable `__threshold` with no default, is saved
- **THEN** the save succeeds with one warning naming the metric `above` with the reason `needs a variable`, saying that GraphQL cannot pass the variable and leaves the metric out

#### Scenario: A field with the name of a parameter at save
- **WHEN** a dataset with the numeric field `weight` is saved over REST
- **THEN** the save succeeds with no GraphQL name warning, and `_meta` lists the field `weight` as "A field with the name of a parameter" says

#### Scenario: An aggregation with a parameter GraphQL cannot name at save
- **WHEN** a dataset with the aggregation `plus`, whose expression is `sum({value}) + {__x}` and which gives `__x` no default, is saved over REST
- **THEN** the save succeeds with one warning naming the aggregation `plus`, the reason "invalid name" and the parameter `__x`

#### Scenario: A relationship to its own dataset at save
- **WHEN** `customers` is saved with the relationship `referrer` from `referrer_id` to `customers.id`
- **THEN** the save warns that the relationship `referrer` is left out of the GraphQL API because it leads back to its own dataset

#### Scenario: A hidden dataset
- **WHEN** a hidden dataset with a field named `not` is saved
- **THEN** the save carries no GraphQL name warning

#### Scenario: Coinciding type names
- **WHEN** datasource `sales_eu` has the dataset `orders`, and the dataset `eu_orders` is saved in datasource `sales`
- **THEN** the save warns that both datasets are skipped because their type names coincide, naming both

#### Scenario: A custom aggregation named count at save
- **WHEN** a dataset with the aggregation `count` and its own expression is saved
- **THEN** the save succeeds with one warning naming the aggregation `count` and the reason "reserved name"

#### Scenario: Relationships that cannot be addressed at save
- **WHEN** dataset `y` has an unnamed relationship to `x`, and `x` is saved with an unnamed relationship to `y`
- **THEN** the save warns about the pair and advises naming the relationships

#### Scenario: Saved over the mounted MCP server
- **WHEN** a dataset with a field named `not` is saved through the MCP server mounted in a `slayer serve` app
- **THEN** the save's response carries the warning naming the field `not` and the GraphQL API

#### Scenario: Standalone MCP
- **WHEN** the same dataset is saved through a standalone MCP server, which serves no GraphQL
- **THEN** the save succeeds with no GraphQL name warning

#### Scenario: A bare engine
- **WHEN** the same dataset is saved through an engine built in Python with no provider registered
- **THEN** the save succeeds with no GraphQL name warning

#### Scenario: An application registers the warning
- **WHEN** an application registers the GraphQL name warning on its own engine and saves the same dataset through it
- **THEN** the save carries the warning

#### Scenario: Two metrics that need a variable
- **WHEN** a dataset with the saved metrics `above` and `below`, each using a query variable with no default whose name starts with `__`, is saved over REST
- **THEN** the warning with the reason `needs a variable` names `above` and `below`, in model order

#### Scenario: An unrelated dataset is not decided again
- **WHEN** datasource `shop` holds `orders`, `customers` (related to `orders`) and `products` (related to neither), all saved before, and `orders` is saved again
- **THEN** the save reads the members of `orders` and `customers` to decide their names, and does not read the members of `products`

### Requirement: A root field takes the dataset's query variables
A dataset root field SHALL take the argument `variables` when the dataset's variables input has at least one field. The input SHALL be an input object named by the dataset's type stem with the suffix `_Variables`. It SHALL have one field, named by the variable and typed `Value`, for each query variable of the dataset, and for each query variable that the SQL, a filter, a field or a saved metric of a dataset the schema reaches from it through relationship fields uses. A variable whose name is not a valid GraphQL name, or starts with `__`, SHALL NOT be a field, whether the dataset declares it or only uses it; when it has a default, the default SHALL always apply, and it SHALL NOT keep its dataset or any other dataset out of the schema. A field SHALL be non-null when the root dataset's SQL, a filter or a field uses that variable and the root dataset gives it no default, and then the `variables` argument SHALL be non-null. Every other field SHALL be nullable: a variable with a default, a variable that only the root dataset's saved metrics use, because only a query that reads such a metric needs the value, and a variable of a reached dataset. Variables of one name in several of those datasets SHALL be one field. Saved metric fields SHALL take no arguments, in the output and in the `where` and `orderBy` inputs. The type name SHALL be a name of every dataset for the rules of "Names GraphQL cannot expose are skipped and announced" and "Type names do not depend on order", whether or not the input is generated.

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

### Requirement: Arguments and variables carry descriptions
Each argument of a function field, and each parameter key of a function's `where` and `orderBy` input objects, SHALL carry a description. The description of a parameter with a default SHALL name the default. The description of a parameter of a built-in aggregation SHALL also say what the parameter is. The `variables` argument SHALL carry a description. Each field of a variables input SHALL carry a description that names the variable's default when it has one, and the datasets that use the variable when the root dataset is not the only one. When one of those datasets gives the variable no default, the description SHALL say what needs the value: a query that reads that dataset, when its SQL, a filter or a field uses the variable, or a query that reads one of the saved metrics it names, when only that dataset's saved metrics use it. A default SHALL be written as JSON by the encoder that writes result values, so a default that is a date, a time or a decimal is written as that encoder writes it and never fails the schema build.

#### Scenario: A default in the description
- **WHEN** a client introspects the argument `low` of `trimmed_mean`, and the argument `p` of `percentile`
- **THEN** the description of `low` names the default `0`, and the description of `p` says that it is the fraction between 0 and 1 and names the default `0.9`

#### Scenario: A variable names its default and its dataset
- **WHEN** `customers` has the `region` filter, and a client introspects the fields `floor` and `region` of `shop_orders_Variables`
- **THEN** the description of `floor` names the default `25`, and the description of `region` names the dataset `customers` and says that a query that reads `customers` needs the value

#### Scenario: A metric variable names its metrics
- **WHEN** `customers` has the `region` filter, and a client introspects the field `wanted` of `shop_orders_Variables` and of `shop_customers_Variables`
- **THEN** each description says that a query that reads the saved metric `status_revenue` of `orders` needs the value, and the second also names the dataset `orders`

#### Scenario: A default that is a date
- **WHEN** a stored dataset gives the query variable `since` the date `2026-01-01` as its default
- **THEN** the schema is built, and the description of the field `since` names the default `"2026-01-01"`

