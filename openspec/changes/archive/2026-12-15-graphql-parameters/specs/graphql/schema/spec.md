## MODIFIED Requirements

### Requirement: One object type and one aggregate type per dataset
The GraphQL schema SHALL be generated from the stored models. The query root SHALL have one field per datasource that has at least one exposed dataset, named by the datasource's GraphQL name (see "Names GraphQL cannot expose are skipped and announced"); each datasource field SHALL resolve to a namespace type with one root field per exposed dataset of that datasource, named by the dataset's GraphQL name. An exposed dataset is a non-hidden dataset that this capability does not skip. Each dataset SHALL have an object type and an aggregate type. The object type SHALL have one field per non-hidden field of that dataset (a dimension), one field per saved metric of that dataset, the field `aggregate`, and one field per addressable relationship to a non-hidden dataset, named by the relationship's canonical token. A relationship SHALL be addressable when the engine names it from that dataset by a canonical token, reverse hops included; a path through a hidden dataset SHALL NOT be offered. A relationship whose target is its own dataset SHALL NOT be offered, because selecting it from its own root visits the dataset twice, which `graphql/requests` "Paths that revisit a dataset are refused" refuses, and `_meta` SHALL list it as skipped with the reason `not a simple path`. The aggregate type SHALL have the same saved-metric fields, `aggregate` and relationship fields, and no dimension fields. The schema SHALL generate no other metric fields. A dataset root field SHALL return a nullable list of the dataset's object type. A dataset whose query, or one of whose saved metrics, uses a query variable SHALL be exposed, and a client SHALL pass the variable's value as "A root field takes the dataset's query variables" says. A dataset SHALL be skipped and listed in `_meta` with the reason `needs a variable` only when one of its query variables has no default and a name that starts with `__`, because GraphQL cannot name that variable and no query on the dataset is right without its value. A variable that starts with `__slayer_` skips its dataset first, as "Names GraphQL cannot expose are skipped and announced" says. A saved metric that needs a time dimension (a cumulative or `time_shift` metric) SHALL be offered, and its description SHALL end with a note that it needs a selected time granularity, placed as "The schema carries the model's descriptions" says. A root field that selects such a metric without a time granularity SHALL fail with `BAD_QUERY`, as `POST /query` refuses the same query. The names of member fields (dimensions, saved metrics, relationships and aggregation functions) SHALL be the models' names, unchanged.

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
- **THEN** the schema has the `orders` root field with the metric field `above`, the root field has a required `variables` argument whose input has the non-null field `threshold`, and `_meta` does not list `orders` as skipped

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

### Requirement: Ad hoc aggregation under aggregate
The `aggregate` field SHALL hold the field `count`, the number of rows (`COUNT(*)`), typed `Long`, and one field per aggregation function offered for the dataset, named by the function. A function SHALL be offered when at least one field allows it, and SHALL hold one field per non-hidden field that allows it, named by the field. A function SHALL hold a field exactly when the engine runs that aggregation of that field: the built-in and custom aggregations its `allowed_aggregations` lists when it has them, and otherwise the built-ins its data type allows (every built-in when it has no data type) and the dataset's custom aggregations. For a sole primary key, the engine runs only `count_distinct`, `count_distinct_approx`, `min`, `max` and `collect`, and no custom aggregation. The per-field `count` that the engine also allows on a primary key SHALL NOT be offered, because `count` is the row count. The schema SHALL take this rule from the check the engine applies when it runs the query. A function that has parameters SHALL be offered with them as arguments, as "Aggregation functions take their parameters as arguments" says, whether or not the dataset sets them; a function with a field parameter that has no default SHALL NOT be offered when no field of the dataset can be its value. `first` and `last` SHALL be offered only when the dataset has a default time dimension. `collect` SHALL be offered in the output only, typed as a list of the field's type, and SHALL be absent from the `where` and `orderBy` inputs. A dataset aggregation whose name equals a built-in aggregation's name, compared without case, SHALL be that built-in, offered once under the built-in's name, except one named `count` in any case, which SHALL be skipped and listed in `_meta` with the reason `reserved name`, and its save SHALL warn as `models/save-validation` says. Each function field SHALL be typed from the type of the value the query returns for that aggregation of that field (its projection cast), not from a declared or inferred data type; an aggregation the engine computes as a floating-point number SHALL be `Float`, also over a `Decimal` field. The type SHALL be planned with each parameter at its default, and with a stand-in for a parameter that has none: `0.5` for a percentile's `p`, `0` for any other number parameter, and the first value of its enum for a field parameter. A stand-in SHALL be used only to plan the type and SHALL NOT reach a query that a request runs. A stand-in SHALL come from the dataset alone, so the types that "A rebuild repeats only what changed" keeps for a dataset stay valid for as long as that requirement says. Selecting a function's field SHALL mean that aggregation of that field, with the arguments of the function field, at the relationship path the `aggregate` field is nested in.

#### Scenario: Functions follow each field's type
- **WHEN** a client introspects the `aggregate` field of `orders`
- **THEN** it has `count`, `sum`, `avg`, `min`, `max` and `count_distinct`, among others; `sum` has `amount` and no `status`; `min` has `amount`, `status` and `ordered_at`; `count_distinct` has `customer_id` and `status`

#### Scenario: A primary key only counts and bounds
- **WHEN** a client introspects the `aggregate` field of `customers`
- **THEN** `count_distinct`, `min` and `max` have `id`, and `sum` and `avg` do not

#### Scenario: A primary key takes no custom aggregation
- **WHEN** `customers` defines the custom aggregation `geomean` with no parameter
- **THEN** no function under `aggregate` of `customers` has the field `id` except `count_distinct`, `count_distinct_approx`, `min`, `max` and `collect`, and selecting `geomean { id }` is refused at validation as an unknown field

#### Scenario: A built-in name in another case
- **WHEN** `orders` defines the aggregation `Sum` with the expression `MAX({value})`
- **THEN** `aggregate` of `orders` has `sum` and no `Sum`, and `sum { amount }` equals `POST /query`'s `sum(amount)`

#### Scenario: A dataset aggregation named count
- **WHEN** `orders` defines the aggregation `Count` with its own expression
- **THEN** `aggregate` of `orders` has one `count`, the row count, and `_meta` lists `Count` as skipped with the reason `reserved name`

#### Scenario: Aggregation types follow the engine's result
- **WHEN** the engine computes `sum` and `max` of the `Decimal` field `amount` as floating-point numbers
- **THEN** the `amount` fields under `sum` and `max` are typed `Float`, and their values equal those of `POST /query`

#### Scenario: A metric declared Decimal and computed as a float
- **WHEN** on DuckDB `orders` has the saved metric `exact_rev = sum(amount)` with the data type `Decimal`, and the query casts its value to a float
- **THEN** the `exact_rev` field is typed `Float`, and its value equals that of `POST /query`

#### Scenario: A field that lists its allowed aggregations
- **WHEN** the field `amount` of `orders` sets `allowed_aggregations` to `max` and the custom aggregation `geomean`
- **THEN** under `aggregate` of `orders` only `max` and `geomean` hold `amount`, and both run

#### Scenario: Custom aggregation without a parameter
- **WHEN** `orders` defines the aggregation `geomean` with no parameter
- **THEN** `aggregate` of `orders` has `geomean` with the fields it allows, and the `geomean` field has no arguments

#### Scenario: Custom aggregation with a defaulted parameter
- **WHEN** `orders` defines the aggregation `trimmed_mean` whose parameter `p` defaults to `0.1`
- **THEN** `aggregate` of `orders` has `trimmed_mean` with the fields it allows and the optional argument `p`, and selecting it with no argument uses `p = 0.1`

#### Scenario: Built-in with a parameter the dataset sets
- **WHEN** `orders` defines `weighted_avg` with its `weight` set to `amount`
- **THEN** `aggregate` of `orders` has `weighted_avg` with the fields it allows and an optional argument `weight`; without that definition it has `weighted_avg` with a non-null argument `weight`

#### Scenario: collect in the output only
- **WHEN** a client introspects `aggregate` of `orders` and the `aggregate` entries of its `where` and `orderBy` inputs
- **THEN** the output has `collect` with `status` typed as a list of `String`, and neither input has `collect`

#### Scenario: Not offered
- **WHEN** a dataset has only `String` fields, and defines no `weighted_avg`, `corr`, `covar_samp` or `covar_pop`
- **THEN** its `aggregate` has none of them, because no field can be the value of their field parameter, and no per-field `count` field

#### Scenario: Built-ins with a parameter are offered
- **WHEN** `orders` defines no `percentile`, `percentile_disc`, `percentile_approx`, `corr`, `covar_samp` or `covar_pop`
- **THEN** `aggregate` of `orders` has each of them with a non-null argument (`p`, or `other`) and the fields it allows

#### Scenario: A required parameter is planned with a stand-in
- **WHEN** `orders` defines no `percentile_disc`, and a client introspects `percentile_disc` under `aggregate` of `orders`
- **THEN** its `amount` field has the type that `POST /query` returns for `percentile_disc(orders.amount, p=0.5)`

#### Scenario: first and last need a default time dimension
- **WHEN** `orders` has no default time dimension, and then `ordered_at` is made its default time dimension
- **THEN** `aggregate` of `orders` has no `first` or `last` before, and has both after

### Requirement: A save warns about names GraphQL cannot expose
In a process that serves GraphQL, saving a dataset SHALL succeed and SHALL return one warning for each name that the GraphQL API skips in that dataset, and for each name in another dataset that the save causes the GraphQL API to skip, by the rules of "Names GraphQL cannot expose are skipped and announced", "Type names do not depend on order" and "Aggregation functions take their parameters as arguments", decided by the same function the schema build uses, with the parameters of each aggregation read for the dialect of its dataset's datasource, over every dataset that the app's storage shows: a field, saved metric, relationship (by its canonical token, reverse hops included) or custom aggregation whose name is not a valid GraphQL name or starts with `__`; a field, saved metric or relationship named exactly `aggregate`, `and`, `or`, `not`, `null`, `true` or `false`; a name that collides with an earlier one in the same type; an aggregation with a parameter that has no default and a name that is not a valid GraphQL name or starts with `__`, which leaves the aggregation out; a relationship the engine cannot address; a relationship whose target is its own dataset; a saved metric whose query uses a variable that has no default and whose name starts with `__`, which leaves its whole dataset out; a custom aggregation named `count` in any case; and a dataset that is skipped because its name or its type names collide. A saved metric whose query uses any other variable SHALL get no warning, because a GraphQL client passes the value. Skips caused by datasource names or custom granularities SHALL NOT be warned at a dataset save; the server log and `_meta` list them. A hidden dataset SHALL get no warning for its own members. Each warning SHALL name the dataset, the member when there is one, its kind and the reason, and SHALL say that only the GraphQL API leaves it out. The warning SHALL be returned on the save responses of REST and of the MCP server mounted in the same app, through the save-warning providers of `models/save-validation`. A save in a process that does not serve GraphQL, such as standalone `slayer mcp`, the CLI, or an engine an application builds itself, SHALL return no such warning; an application SHALL be able to register the same warning on an engine of its own. The warning for a saved metric that needs a variable GraphQL cannot name SHALL name every such metric of the dataset. A field with the name of a parameter of a function that allows it SHALL get no warning, because the GraphQL API leaves it out of two inputs of that function only, and `_meta` lists it. The warning for an aggregation with a parameter GraphQL cannot name SHALL name the parameter. A save SHALL decide the rules that read one dataset's members only for the saved dataset and for the datasets with a relationship to or from it; for every other dataset it SHALL use what it decided while that dataset was last unchanged. The name SHALL keep working on every other surface.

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
- **THEN** the save succeeds with one warning naming the metric `above` with the reason `needs a variable`, saying that GraphQL cannot pass the variable and leaves the whole dataset out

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

## ADDED Requirements

### Requirement: Aggregation functions take their parameters as arguments
Each function field under `aggregate` SHALL take one GraphQL argument per parameter of its aggregation, named by the parameter. A parameter that the dataset gives a default SHALL be a nullable argument, and a parameter with no default SHALL be a non-null argument. This SHALL hold for a custom aggregation and for a built-in, whose default is the one that a dataset aggregation of the built-in's name sets. The arguments SHALL be in a fixed order: for a built-in its parameter order, and for a custom aggregation its declared parameters, then the other placeholders of its expression in the order they first appear. `value` and `window` SHALL NOT be arguments, and a function with no parameters SHALL have no arguments. In the `where` and `orderBy` inputs, the input object of each function SHALL have one key per parameter, next to its field keys, with the name, type and nullability of the argument. A selection or an input that names no argument and no parameter key SHALL mean the aggregation with the dataset's defaults, so every document that is valid without arguments keeps its meaning. The parameters of an aggregation SHALL be the names the engine accepts as arguments of that aggregation on the dialect of the dataset's datasource, read by the engine and not by GraphQL: a placeholder the engine does not read, such as one inside an SQL comment, is no parameter, and a placeholder written with spaces inside its braces is one. A parameter whose name is not a valid GraphQL name, or starts with `__`, SHALL NOT be an argument or a parameter key. When the dataset gives such a parameter a default, the default SHALL always apply. When it gives none, the function SHALL NOT be offered for that dataset, and `_meta` SHALL list it as skipped with the kind `aggregation`, the reason `invalid name` and a `detail` that names the parameter. An aggregation whose expression the engine cannot read SHALL NOT be offered, and `_meta` SHALL list it with the kind `aggregation` and the reason `failed to build`. Neither case SHALL keep another function or another dataset out of the schema.

Scenario data for the parameter requirements: `orders` of the capability's scenario data with the field `quantity Integer`, and these aggregations: `trimmed_mean` with the expression `avg(CASE WHEN {value} BETWEEN {low} AND {high} THEN {value} END)` and the parameters `low` defaulting to `0` and `high` defaulting to `1000`; `share_above` with the expression `avg(CASE WHEN {value} >= {threshold} THEN 1.0 ELSE 0.0 END)` and no declared parameter; `capped_sum` with the expression `sum(LEAST({value}, {cap})) * {factor}` and the parameter `factor` defaulting to `1`; `per_unit` with the expression `sum({value}) / sum({by})` and the parameter `by` defaulting to `quantity`; and `percentile` with the parameter `p` defaulting to `0.9`.

#### Scenario: Arguments of a custom aggregation with defaults
- **WHEN** a client introspects `trimmed_mean` under `aggregate` of `orders`
- **THEN** it has exactly the arguments `low: Float` and `high: Float`, both nullable

#### Scenario: A parameter with no default is required
- **WHEN** a client introspects `share_above` and `capped_sum` under `aggregate` of `orders`
- **THEN** `share_above` has exactly `threshold: Float!`, and `capped_sum` has exactly `factor: Float` and `cap: Float!`

#### Scenario: A built-in with and without a dataset default
- **WHEN** a client introspects `percentile` and `percentile_disc` under `aggregate` of `orders`
- **THEN** `percentile` has `p: Float` and `percentile_disc` has `p: Float!`

#### Scenario: The same keys in where and orderBy
- **WHEN** a client introspects the `share_above` entry of the `aggregate` entry of the `where` and `orderBy` inputs of `orders`
- **THEN** each has the key `threshold: Float!` and one key per field that `share_above` allows

#### Scenario: A function without parameters is unchanged
- **WHEN** a client introspects `sum` under `aggregate` of `orders` and its entry in the `where` input
- **THEN** the field has no arguments, and the input has only field keys

#### Scenario: A placeholder inside a comment is no parameter
- **WHEN** `orders` defines the aggregation `noted` with the expression `sum({value}) /* {note} */`
- **THEN** `noted` has no arguments, and `orders { aggregate { noted { amount } } }` returns the value of `POST /query` for `noted(orders.amount)`

#### Scenario: A placeholder with spaces is a parameter
- **WHEN** `orders` defines the aggregation `raised` with the expression `sum({value}) + { step }`
- **THEN** `raised` has exactly `step: Float!`, and `raised(step: 1) { amount }` returns the value of `POST /query` for `raised(orders.amount, step=1)`

#### Scenario: A defaulted parameter GraphQL cannot name
- **WHEN** `orders` defines the aggregation `plus` with the expression `sum({value}) + {__x}` and the parameter `__x` defaulting to `1`
- **THEN** `plus` has no arguments, `orders { aggregate { plus { amount } } }` returns the value of `POST /query` for `plus(orders.amount)`, and every other function and dataset is in the schema

#### Scenario: A required parameter GraphQL cannot name
- **WHEN** `orders` defines the aggregation `plus` with the expression `sum({value}) + {__x}` and no default for `__x`
- **THEN** `aggregate` of `orders` has no `plus` and has its other functions, and `_meta` lists the aggregation `plus` as skipped with the reason `invalid name` and a `detail` that names `__x`

#### Scenario: An aggregation whose expression cannot be read
- **WHEN** a stored dataset `orders` has an aggregation whose expression the engine cannot read on the datasource's dialect
- **THEN** `aggregate` of `orders` has its other functions and not that one, `_meta` lists the aggregation as skipped with the reason `failed to build`, and every other dataset is in the schema

### Requirement: Each aggregation parameter has one kind
Each parameter SHALL have one GraphQL type, decided by its definition: a number or a field of the dataset. The parameter `p` of `percentile`, `percentile_disc` and `percentile_approx` SHALL be a `Float`. The parameter `weight` of `weighted_avg` and the parameter `other` of `corr`, `covar_samp` and `covar_pop` SHALL be the dataset's numeric-field enum. A parameter of a custom aggregation SHALL be the dataset's field enum when its default is the name of a field of the dataset, with or without the dataset's name as a qualifier. Every other parameter of a custom aggregation SHALL be a `Float`: one whose default is a number, one whose default is any other expression, and one with no default. No parameter SHALL take text, because `POST /query` reads a quoted parameter value as an expression and not as a text value. The numeric-field enum, named by the dataset's type stem with the suffix `_NumericField`, SHALL hold one value per exposed field of the dataset whose data type is numeric or that has no data type, named by the field. The field enum, with the suffix `_Field`, SHALL hold one value per exposed field. An enum SHALL be generated only for a dataset with a function that uses it. Both type names SHALL be names of every dataset for the rules of "Names GraphQL cannot expose are skipped and announced" and "Type names do not depend on order", whether or not the enum is generated, so adding an aggregation never changes which datasets those rules skip.

#### Scenario: A built-in field parameter
- **WHEN** a client introspects `weighted_avg` under `aggregate` of `orders` and the enum `shop_orders_NumericField`
- **THEN** the argument is `weight: shop_orders_NumericField!`, and the enum has `id`, `amount`, `customer_id` and `quantity`, and no `status` or `ordered_at`

#### Scenario: A custom parameter whose default is a field
- **WHEN** a client introspects `per_unit` under `aggregate` of `orders` and the enum `shop_orders_Field`
- **THEN** the argument is `by: shop_orders_Field`, and the enum has every exposed field of `orders`

#### Scenario: A custom parameter whose default is another expression
- **WHEN** `orders` defines the aggregation `scaled` with the expression `sum({value}) * {rate}` and the parameter `rate` defaulting to `1.0 / 3`
- **THEN** the argument is `rate: Float`

#### Scenario: Text is not an argument value
- **WHEN** a client selects `orders { aggregate { scaled(rate: "2") { amount } } }`
- **THEN** the request is refused at validation with `INVALID_QUERY`, and no query runs

#### Scenario: A text field is not a weight
- **WHEN** a client selects `orders { aggregate { weighted_avg(weight: status) { amount } } }`
- **THEN** the request is refused at validation with `INVALID_QUERY`, and no query runs

#### Scenario: No enum without a use
- **WHEN** a dataset has no function with a field parameter that any field allows
- **THEN** the schema has no `_NumericField` or `_Field` type for it

#### Scenario: A dataset named like an enum type
- **WHEN** datasource `shop` has the datasets `orders` and `orders_Field`
- **THEN** both are skipped and listed in `_meta` with the reason `coinciding type names`, whether or not `orders` has a function with a field parameter

### Requirement: A field with the name of a parameter
When a non-hidden field of a dataset has the name of a parameter of a function that allows the field, the parameter SHALL keep the name in that function's `where` and `orderBy` input objects, and the field SHALL be absent from those two input objects. The field SHALL stay under the function field in the output, where arguments and fields cannot meet, and in the inputs of every other function. `_meta` SHALL list the field once as skipped, with the kind `field`, the reason `collision` and a `detail` that names each such function and its parameter, and saving the dataset SHALL return no warning for it, because the field stays in the API. This is the one exception to the rule of "Names GraphQL cannot expose are skipped and announced" that a skipped member is absent from every type of its dataset. The rule SHALL be decided per dataset, with the rules that read one dataset's members.

#### Scenario: A field named weight
- **WHEN** `orders` has the numeric field `weight`, and a client introspects `weighted_avg` in the output and in the `where` and `orderBy` inputs
- **THEN** the output function has the field `weight`; each input has the key `weight` typed as the numeric-field enum and no filter or direction key `weight`; and `_meta` lists the field `weight` with the reason `collision` and a `detail` naming `weighted_avg` and its parameter `weight`

#### Scenario: The field stays selectable
- **WHEN** a client selects `orders { aggregate { weighted_avg(weight: quantity) { weight } } }`
- **THEN** the value equals that of `POST /query` for `weighted_avg(orders.weight, weight=orders.quantity)`

#### Scenario: Other functions keep the field
- **WHEN** a client introspects `sum` in the `where` input of the same dataset, and the `where` input of `orders` itself
- **THEN** each has the key `weight`

#### Scenario: One field under several functions
- **WHEN** `orders` has the numeric field `p`, and defines no percentile function
- **THEN** `_meta` lists the field `p` once, with a `detail` that names `percentile`, `percentile_approx` and `percentile_disc` and their parameter `p`

### Requirement: A root field takes the dataset's query variables
A dataset root field SHALL take the argument `variables` when the dataset's variables input has at least one field. The input SHALL be an input object named by the dataset's type stem with the suffix `_Variables`. It SHALL have one field, named by the variable and typed `Value`, for each query variable of the dataset, and for each query variable that the SQL or a filter of a dataset the schema reaches from it through relationship fields uses. A query variable that only the saved metrics of a reached dataset use SHALL NOT be a field, because `POST /query` passes no value into a saved metric that it reaches through a relationship. A variable whose name is not a valid GraphQL name, or starts with `__`, SHALL NOT be a field, whether the dataset declares it or only uses it; when it has a default, the default SHALL always apply, and it SHALL NOT keep its dataset or any other dataset out of the schema. A field SHALL be non-null when the root dataset has that variable with no default, and then the `variables` argument SHALL be non-null. Every other field SHALL be nullable: a variable with a default, and a variable of a reached dataset. Variables of one name in several of those datasets SHALL be one field. Saved metric fields SHALL take no arguments, in the output and in the `where` and `orderBy` inputs. The type name SHALL be a name of every dataset for the rules of "Names GraphQL cannot expose are skipped and announced" and "Type names do not depend on order", whether or not the input is generated.

Scenario data for the variable requirements: `orders` with the saved metrics `big_orders = count(*) FILTER (WHERE amount >= {floor})`, `band_orders = count(*) FILTER (WHERE amount BETWEEN {min_amount} AND {max_amount})` and `status_revenue = sum(amount) FILTER (WHERE status = '{wanted}')`, and the query-variable defaults `floor: 25` and `min_amount: 0`. Where a scenario says so, `customers` has the filter `region = '{region}'` with no default.

#### Scenario: Required and optional variables
- **WHEN** a client introspects the `orders` root field and the input `shop_orders_Variables`
- **THEN** the argument is `variables: shop_orders_Variables!`, and the input has `floor: Value`, `min_amount: Value`, `max_amount: Value!` and `wanted: Value!`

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
- **THEN** it has exactly the field `region`, and no `floor`, `min_amount`, `max_amount` or `wanted`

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
Each argument of a function field, and each parameter key of a function's `where` and `orderBy` input objects, SHALL carry a description. The description of a parameter with a default SHALL name the default. The description of a parameter of a built-in aggregation SHALL also say what the parameter is. The `variables` argument SHALL carry a description. Each field of a variables input SHALL carry a description that names the variable's default when it has one, and the datasets that use the variable when the root dataset is not the only one. When one of those datasets gives the variable no default, the description SHALL say that a query that reads that dataset needs the value. A default SHALL be written as JSON by the encoder that writes result values, so a default that is a date, a time or a decimal is written as that encoder writes it and never fails the schema build.

#### Scenario: A default in the description
- **WHEN** a client introspects the argument `low` of `trimmed_mean`, and the argument `p` of `percentile`
- **THEN** the description of `low` names the default `0`, and the description of `p` says that it is the fraction between 0 and 1 and names the default `0.9`

#### Scenario: A variable names its default and its dataset
- **WHEN** `customers` has the `region` filter, and a client introspects the fields `floor` and `region` of `shop_orders_Variables`
- **THEN** the description of `floor` names the default `25`, and the description of `region` names the dataset `customers` and says that a query that reads `customers` needs the value

#### Scenario: A default that is a date
- **WHEN** a stored dataset gives the query variable `since` the date `2026-01-01` as its default
- **THEN** the schema is built, and the description of the field `since` names the default `"2026-01-01"`
