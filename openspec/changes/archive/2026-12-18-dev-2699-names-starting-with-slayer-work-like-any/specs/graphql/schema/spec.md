## MODIFIED Requirements

### Requirement: One object type and one aggregate type per dataset
The GraphQL schema SHALL be generated from the stored models. The query root SHALL have one field per datasource that has at least one exposed dataset, named by the datasource's GraphQL name (see "Names GraphQL cannot expose are skipped and announced"); each datasource field SHALL resolve to a namespace type with one root field per exposed dataset of that datasource, named by the dataset's GraphQL name. An exposed dataset is a non-hidden dataset that this capability does not skip. Each dataset SHALL have an object type and an aggregate type. The object type SHALL have one field per non-hidden field of that dataset (a dimension), one field per saved metric of that dataset, the field `aggregate`, and one field per addressable relationship to a non-hidden dataset, named by the relationship's canonical token. A relationship SHALL be addressable when the engine names it from that dataset by a canonical token, reverse hops included; a path through a hidden dataset SHALL NOT be offered. A relationship whose target is its own dataset SHALL NOT be offered, because selecting it from its own root visits the dataset twice, which `graphql/requests` "Paths that revisit a dataset are refused" refuses, and `_meta` SHALL list it as skipped with the reason `not a simple path`. The aggregate type SHALL have the same saved-metric fields, `aggregate` and relationship fields, and no dimension fields. The schema SHALL generate no other metric fields. A dataset root field SHALL return a nullable list of the dataset's object type. A dataset whose query, or one of whose saved metrics, uses a query variable SHALL be exposed, and a client SHALL pass the variable's value as "A root field takes the dataset's query variables" says. A dataset SHALL be skipped and listed in `_meta` with the reason `needs a variable` only when a query variable that its SQL or one of its filters uses has no default and a name that starts with `__`, because GraphQL cannot name that variable and no query on the dataset is right without its value. A saved metric that uses such a variable SHALL be skipped as a member: it SHALL be absent from every type of its dataset, `where` and `orderBy` included, and `_meta` SHALL list it with the kind `metric` and the reason `needs a variable`, while its dataset stays exposed, because only a query that reads that metric needs the value. A field whose own SQL or filter, or the definition of a field it reads, uses such a variable SHALL be skipped the same way, with the kind `field`, and SHALL get no save warning, as a dataset skip for `needs a variable` caused by its SQL or a filter gets none. A variable that starts with `__slayer_` SHALL be read as any other variable that starts with `__`. A saved metric that needs a time dimension (a cumulative or `time_shift` metric) SHALL be offered, and its description SHALL end with a note that it needs a selected time granularity, placed as "The schema carries the model's descriptions" says. A root field that selects such a metric without a time granularity SHALL fail with `BAD_QUERY`, as `POST /query` refuses the same query. The names of member fields (dimensions, saved metrics, relationships and aggregation functions) SHALL be the models' names, unchanged.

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

### Requirement: Names GraphQL cannot expose are skipped and announced
A datasource or dataset name that is not a valid GraphQL name SHALL be adjusted: each character outside `[A-Za-z0-9_]` becomes `_`, and a leading digit gets a `_` prefix; a name that then starts with `__` SHALL be skipped. When an adjusted name equals a name that needs no adjusting in the same type, the unadjusted one SHALL keep it and the adjusted one SHALL be skipped; when two adjusted names collide, both SHALL be skipped, so the result does not depend on storage order. A field, saved metric, relationship or custom aggregation SHALL be skipped, never renamed, when its name is not a valid GraphQL name or starts with `__`; a field, saved metric or relationship SHALL also be skipped when its name is exactly `aggregate`, `and`, `or`, `not`, `null`, `true` or `false`, or collides with an earlier name in the same type, where dimensions come first, then saved metrics, then relationships. Names SHALL be compared with exact case. A skipped member SHALL be absent from every type of its dataset, `where` and `orderBy` included. One failing name SHALL never fail the schema. Every generated type name SHALL be checked by the same rule; a dataset whose type name would not be a valid GraphQL name, or would start with `__`, SHALL be skipped and listed in `_meta` with the reason `invalid name`, and a built schema SHALL NOT be used unless it passes GraphQL's own schema validation. Only datasources with at least one exposed dataset, and only exposed datasets, SHALL take part in the name comparison, and `_meta` SHALL list an adjusted name only when that name is in the schema. A relationship that the engine cannot address by a canonical token, such as two unnamed relationships between the same two datasets, SHALL be listed in `_meta` with the reason and the advice to name it. A datasource whose GraphQL name is `_meta` SHALL be skipped and listed in `_meta` as a reserved name. The query root SHALL have a field `_meta` that lists every adjusted name with its original and every skipped name with its actual cause, in the shape and with the reasons that "`_meta` has a fixed shape" gives. The canonical token of a relationship SHALL be the name the rule checks, with one exception: a token that is the name of the dataset on the relationship's far side, which is the token of a relationship with no name of its own, SHALL be replaced by that dataset's GraphQL name. The relationship field SHALL take that name, in the output types and in `where` and `orderBy`, and a query through it SHALL read the relationship by its token. A relationship whose own name is not a valid GraphQL name SHALL stay skipped. A query variable whose name starts with `__slayer_` SHALL NOT by itself skip its dataset. A schema build SHALL log each skipped name that the previous build did not skip, once, at warning level, with its datasource, the dataset when there is one, and the reason. The rule SHALL be the same one that decides the save warning ("A save warns about names GraphQL cannot expose").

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
- **WHEN** a dataset is saved with the query variable `__slayer_w0` with a default, and with the same variable and no default
- **THEN** the save succeeds both times; with the default the schema has a root field for it and `_meta` does not list it; without the default `_meta` lists it as skipped with the reason `needs a variable`, never `reserved name`; and `POST /query` on it runs as on any dataset

### Requirement: A member's type is planned with a stand-in for each query variable
The type of each saved metric and of each function field under `aggregate` SHALL be planned with a stand-in for each query variable that the SQL, a filter, a field (each dialect's expression included) or a saved metric of the typed dataset, or of a dataset connected to it by relationships either way, uses outside a `{? ?}` block and gives no default of its own. A variable that starts with `__slayer_` SHALL get one as any other variable does. The stand-in SHALL be the typed dataset's default for the variable when it has one, and `0` otherwise. A stand-in SHALL be used only to plan the type and SHALL NOT reach a query that a request runs. The stand-ins SHALL come from those datasets alone, so the types that "A rebuild repeats only what changed" keeps for a dataset stay valid for as long as that requirement says. A member whose returned type depends on a variable's value SHALL have the type planned with its stand-in, and a member whose query does not plan even with the stand-ins SHALL be `Value`, as "Field types follow the model's data types" says.

Scenario data: the data of "A root field takes the dataset's query variables", with the saved metric `revenue = sum(amount)` on `orders`.

#### Scenario: Saved metrics that read a variable with no default
- **WHEN** the schema is built
- **THEN** `revenue` is `Float`, `big_orders` is `Long`, `status_revenue` is `Float` and `band_orders` is `Long`, and the build logs no line that a member of `orders` has no returned type

#### Scenario: A variable of the dataset's filter
- **WHEN** `orders` also has the filter `status <> '{excluded}'` with no default, and the schema is built
- **THEN** each saved metric and each function field under `aggregate` of `orders` has the type it has without that filter, and the build logs no line that a member of `orders` has no returned type

#### Scenario: A variable that only a connected dataset uses
- **WHEN** `customers` has the filter `region = '{region}'` with no default, `orders` has the saved metric `regions = count_distinct(customers.region)`, and the schema is built
- **THEN** `regions` is `Long`, and each function field under `aggregate` of `customers` has the type it has without that filter

#### Scenario: The typed dataset's default is the stand-in
- **WHEN** `customers` has the `region` filter, `orders` has the saved metric `regions` and gives `region` the default `EU`, and the schema is built
- **THEN** the type of `regions` is planned with `region` set to `EU`

#### Scenario: A connected dataset's own default gets no stand-in
- **WHEN** `customers` has the `region` filter and gives `region` the default `EU`, no other dataset uses `region`, `orders` has the saved metric `regions`, and the schema is built
- **THEN** the type of `regions` is planned with no value for `region`, and `regions` is `Long`

#### Scenario: A variable only inside a block gets no stand-in
- **WHEN** `orders` also has the filter `{? status = '{chosen}' ?}` and no other use of `chosen`, and the schema is built
- **THEN** the types of the members of `orders` are planned with no value for `chosen`

#### Scenario: A reserved variable gets no stand-in
- **WHEN** `customers` has the filter `region = '{__slayer_region}'` with no default, and the schema is built
- **THEN** the types of the members of `orders` are planned with the stand-in `0` for `__slayer_region`

#### Scenario: Stand-ins never reach a request
- **WHEN** a client selects `orders { status_revenue }` with no `variables`
- **THEN** the root field is `null` with a `BAD_QUERY` error naming `wanted`, as `POST /query` refuses the same body

#### Scenario: Every Tier-1 database
- **WHEN** the datasource of "A variable of the dataset's filter" and of "A variable that only a connected dataset uses" is each Tier-1 database type in turn
- **THEN** the members have the types those scenarios give, and the build logs no line that a member of `orders` or `customers` has no returned type
