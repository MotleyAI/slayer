## MODIFIED Requirements

### Requirement: Names GraphQL cannot expose are skipped and announced
A datasource or dataset name that is not a valid GraphQL name SHALL be adjusted: each character outside `[A-Za-z0-9_]` becomes `_`, and a leading digit gets a `_` prefix; a name that then starts with `__` SHALL be skipped. When an adjusted name equals a name that needs no adjusting in the same type, the unadjusted one SHALL keep it and the adjusted one SHALL be skipped; when two adjusted names collide, both SHALL be skipped, so the result does not depend on storage order. A field, saved metric, relationship or custom aggregation SHALL be skipped, never renamed, when its name is not a valid GraphQL name or starts with `__`; a field, saved metric or relationship SHALL also be skipped when its name is exactly `aggregate`, `and`, `or`, `not`, `null`, `true` or `false`, or collides with an earlier name in the same type, where dimensions come first, then saved metrics, then relationships. Names SHALL be compared with exact case. A skipped member SHALL be absent from every type of its dataset, `where` and `orderBy` included. One failing name SHALL never fail the schema. Every generated type name SHALL be checked by the same rule; a dataset whose type name would not be a valid GraphQL name, or would start with `__`, SHALL be skipped and listed in `_meta` with the reason `invalid name`, and a built schema SHALL NOT be used unless it passes GraphQL's own schema validation. Only datasources with at least one exposed dataset, and only exposed datasets, SHALL take part in the name comparison, and `_meta` SHALL list an adjusted name only when that name is in the schema. A relationship that the engine cannot address by a canonical token, such as two unnamed relationships between the same two datasets, SHALL be listed in `_meta` with the reason and the advice to name it. A datasource whose GraphQL name is `_meta` SHALL be skipped and listed in `_meta` as a reserved name. The query root SHALL have a field `_meta` that lists every adjusted name with its original and every skipped name with its actual cause, in the shape and with the reasons that "`_meta` has a fixed shape" gives. The canonical token of a relationship SHALL be the name the rule checks, with one exception: a token that is the name of the dataset on the relationship's far side, which is the token of a relationship with no name of its own, SHALL be replaced by that dataset's GraphQL name. The relationship field SHALL take that name, in the output types and in `where` and `orderBy`, and a query through it SHALL read the relationship by its token. A relationship whose own name is not a valid GraphQL name SHALL stay skipped. A dataset with a query variable whose name starts with `__slayer_`, declared or referenced in its SQL, with or without a default, SHALL be skipped and listed in `_meta` with the reason `reserved name`, before the check for a variable the caller must supply. A schema build SHALL log each skipped name that the previous build did not skip, once, at warning level, with its datasource, the dataset when there is one, and the reason. The rule SHALL be the same one that decides the save warning ("A save warns about names GraphQL cannot expose").

#### Scenario: Adjusted datasource name
- **WHEN** a datasource is named `sales-eu`
- **THEN** its query-root field is `sales_eu`, and `_meta` lists `sales-eu` as adjusted to `sales_eu`

#### Scenario: Adjusted name collides
- **WHEN** datasources `sales-eu`, `sales_eu`, `eu-west` and `eu west` exist
- **THEN** the query root has `sales_eu` for the datasource `sales_eu`, and no field for `sales-eu`, `eu-west` or `eu west`; `_meta` lists the three as skipped for the collision, and the server log has one warning for each

#### Scenario: Reserved field name
- **WHEN** `orders` has fields named `not` and `aggregate`
- **THEN** the `orders` object type, `where` and `orderBy` have no member field for either, `aggregate` is the aggregation field and `not` the filter combinator, `_meta` lists both as skipped as reserved names, and the server log has one warning for each

#### Scenario: Names compare with exact case
- **WHEN** `orders` has a field named `Not`
- **THEN** the `orders` object type has the field `Not`

#### Scenario: Leading double underscore
- **WHEN** `orders` defines the custom aggregation `__geo` with no parameter
- **THEN** `aggregate` of `orders` has no `__geo` field, and `_meta` lists it as skipped

#### Scenario: Colliding relationship skipped
- **WHEN** a dataset has a field named `customers` and a relationship named `customers`
- **THEN** the object type has the field `customers` from the field, the relationship field is absent, and `_meta` lists it as skipped for the collision

#### Scenario: A type name that would start with a double underscore
- **WHEN** datasources `shop` and `_` each have a dataset `customers`
- **THEN** `{ __typename }` and `shop { customers { region } }` are answered, and `_meta` lists `_`'s `customers` as skipped with the reason `invalid name`, because its type name would start with `__`

#### Scenario: A datasource with nothing to show
- **WHEN** the datasource `a_b` has only the hidden dataset `secret`, and the datasource `a-b` has the dataset `orders`
- **THEN** the query root has the field `a_b` for the datasource `a-b`, `_meta` lists `a-b` as adjusted to `a_b`, and no `_meta` entry names `secret`

#### Scenario: Relationships that cannot be addressed
- **WHEN** dataset `x` has an unnamed relationship to `y` through `y_id`, and `y` has an unnamed relationship to `x` through `x_id`
- **THEN** neither object type has a relationship field for the other, and `_meta` lists both with a reason that advises naming them

#### Scenario: A datasource named _meta
- **WHEN** the datasource `_meta` has the dataset `orders`
- **THEN** the query root field `_meta` is the schema's `_meta`, and it lists the datasource `_meta` as skipped with the reason `reserved name`

#### Scenario: A skipped name is logged once
- **WHEN** `orders` has a field named `not`, the schema is built, and a later save of `customers` makes the server build it again
- **THEN** the server log has one warning for the field `not`, from the first build

#### Scenario: A relationship to a dataset with an adjusted name
- **WHEN** datasource `shop` has the datasets `orders` and `order-items`, and `order-items` has an unnamed relationship to `orders`
- **THEN** the type of `order-items` (`shop_order_items`) has the field `orders`, the type of `orders` has the reverse field `order_items`, `orders { order_items { aggregate { count } } }` returns what `POST /query` returns for the path `order-items`, and `_meta` lists no relationship as skipped

#### Scenario: A named relationship with an invalid name
- **WHEN** `orders` has a relationship named `line-items` to `order-items`
- **THEN** the type of `orders` has no field for it, and `_meta` lists the relationship `line-items` as skipped with the reason `invalid name`

#### Scenario: A stored dataset with a reserved variable
- **WHEN** a dataset stored before the save refusal existed has the query variable `__slayer_w0` with a default
- **THEN** the schema has no root field for it, `_meta` lists it as skipped with the reason `reserved name`, and `POST /query` on it runs as before

## ADDED Requirements

### Requirement: A save warns about names GraphQL cannot expose
In a process that serves GraphQL, saving a dataset SHALL succeed and SHALL return one warning for each name that the GraphQL API skips in that dataset, and for each name in another dataset that the save causes the GraphQL API to skip, by the rules of "Names GraphQL cannot expose are skipped and announced" and "Type names do not depend on order", decided by the same function the schema build uses, over every dataset that the app's storage shows: a field, saved metric, relationship (by its canonical token, reverse hops included) or custom aggregation whose name is not a valid GraphQL name or starts with `__`; a field, saved metric or relationship named exactly `aggregate`, `and`, `or`, `not`, `null`, `true` or `false`; a name that collides with an earlier one in the same type; a relationship the engine cannot address; a relationship whose target is its own dataset; a saved metric whose query needs a variable the caller must supply, which leaves its whole dataset out; a custom aggregation named `count` in any case; and a dataset that is skipped because its name or its type names collide. Skips caused by datasource names or custom granularities SHALL NOT be warned at a dataset save; the server log and `_meta` list them. A hidden dataset SHALL get no warning for its own members. Each warning SHALL name the dataset, the member when there is one, its kind and the reason, and SHALL say that only the GraphQL API leaves it out. The warning SHALL be returned on the save responses of REST and of the MCP server mounted in the same app, through the save-warning providers of `models/save-validation`. A save in a process that does not serve GraphQL, such as standalone `slayer mcp`, the CLI, or an engine an application builds itself, SHALL return no such warning; an application SHALL be able to register the same warning on an engine of its own. The warning for a saved metric that needs a variable SHALL name every such metric of the dataset. A save SHALL decide the rules that read one dataset's members only for the saved dataset and for the datasets with a relationship to or from it; for every other dataset it SHALL use what it decided while that dataset was last unchanged. The name SHALL keep working on every other surface.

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
- **THEN** the save succeeds with one warning naming the metric `above` with the reason `needs a variable`, saying that GraphQL cannot pass the variable and leaves the whole dataset out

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
- **WHEN** a dataset with the saved metrics `above` and `below`, each using a query variable with no default, is saved over REST
- **THEN** the warning with the reason `needs a variable` names `above` and `below`, in model order

#### Scenario: An unrelated dataset is not decided again
- **WHEN** datasource `shop` holds `orders`, `customers` (related to `orders`) and `products` (related to neither), all saved before, and `orders` is saved again
- **THEN** the save reads the members of `orders` and `customers` to decide their names, and does not read the members of `products`

### Requirement: A schema build does not block requests
While a schema is built, the server SHALL answer other requests. The stored datasources and datasets SHALL be read first; naming, typing each saved metric and aggregation, building the types and GraphQL's own schema validation SHALL then run without holding the server's event loop. A schema built this way SHALL equal the schema the same models give when built in one piece.

#### Scenario: A slow build does not stall the server
- **WHEN** typing one dataset is made to take 300 milliseconds of processor time, and the schema is built while a second task wakes every 10 milliseconds on the server's event loop
- **THEN** no two wake-ups of that task are more than 100 milliseconds apart

#### Scenario: The same schema
- **WHEN** the shop models are built into a schema
- **THEN** the printed schema equals the one the same models gave before this requirement

#### Scenario: Typing runs off the event loop
- **WHEN** a schema is built
- **THEN** every request to the engine for a returned type is made on a thread other than the event loop's

### Requirement: A rebuild repeats only what changed
The type of the value each saved metric and aggregation returns SHALL be kept per dataset, for as long as the dataset, the datasets connected to it by relationships, and its datasource's database type are unchanged; a rebuild SHALL ask the engine again only for a dataset for which one of them changed. A build that finds the stored datasets, the datasources' database types and custom granularities, the datasource priority and the documents that fail to load all equal to those of the schema it serves SHALL keep that schema and its cached introspection answers, and SHALL record the new storage fingerprint for it, so a write that changes no model, such as a saved memory or an embedding, builds no schema. The saved metrics that need a time dimension SHALL be typed apart from the others, with the dataset's default time dimension at a granularity, so that they do not make the engine type the dataset's other members one by one. Such a metric of a dataset with no default time dimension SHALL be typed `Value`, and the server SHALL log that once while the dataset and the datasets connected to it are unchanged, not at every build.

#### Scenario: An unrelated save
- **WHEN** the schema of `orders` and `customers` is built, and an unrelated dataset `products` is then saved and the schema rebuilt
- **THEN** the rebuild asks the engine for returned types of `products` only

#### Scenario: A saved memory
- **WHEN** the schema is built, a memory is saved, and a request arrives
- **THEN** no returned type is asked for, the served schema is the same object as before, and a cached introspection answer is still served from the cache

#### Scenario: A metric that needs a time dimension
- **WHEN** `orders`, which has a default time dimension, gains the saved metric `running` (`cumsum(revenue)`) and the schema is built
- **THEN** the engine is asked once for the other members of `orders` and once for `running`, and `running` has the type of the value its query returns

#### Scenario: A time metric with no time dimension
- **WHEN** a dataset with no default time dimension has the saved metric `running`, and the schema is built twice with no model change between
- **THEN** `running` is `Value`, and the server log has one line about it

### Requirement: The introspection answer cache is bounded in bytes
The cached introspection answers of one schema SHALL take at most the configured number of bytes, counted as the encoded answers, as well as at most 32 answers. The server SHALL drop the least recently used answer first, and SHALL NOT cache an answer larger than the maximum. The default SHALL be 67,108,864 bytes, set by `SLAYER_GRAPHQL_INTROSPECTION_CACHE_BYTES`, a positive integer no larger than 2,147,483,647; an invalid value SHALL fail the server at startup with a message naming the variable. A cached answer SHALL be sent as it was first encoded.

#### Scenario: Answers past the byte maximum
- **WHEN** the maximum is set to twice the size of one answer plus one byte, and three introspection documents that differ only in whitespace are sent in turn
- **THEN** the cache holds the second and third answers, and the first is computed again when it is next asked for

#### Scenario: An answer larger than the maximum
- **WHEN** the maximum is smaller than one introspection answer
- **THEN** the answer is sent and not cached

#### Scenario: A setting that is not a positive integer
- **WHEN** the server starts with `SLAYER_GRAPHQL_INTROSPECTION_CACHE_BYTES=-1`
- **THEN** startup fails with a message naming `SLAYER_GRAPHQL_INTROSPECTION_CACHE_BYTES`

### Requirement: A schema that fails validation loses only the datasets at fault
When a built schema fails GraphQL's own schema validation, the server SHALL find, for each validation error, the dataset whose type the error names, SHALL build the schema once more without those datasets, and SHALL list each of them in `_meta` with the reason `failed to build` and log it. When an error names no dataset's type, or the second schema fails validation too, the build SHALL fail as "The schema follows the stored models" says for a failed build.

#### Scenario: One dataset's type fails validation
- **WHEN** the types built for `orders` make GraphQL's schema validation fail, and the types of `customers` do not
- **THEN** the served schema has `customers` and no `orders`, and `_meta` lists `orders` as skipped with the reason `failed to build`

#### Scenario: An error that names no dataset
- **WHEN** GraphQL's schema validation fails with an error that names no dataset's type
- **THEN** the build fails, and the last schema built keeps serving
