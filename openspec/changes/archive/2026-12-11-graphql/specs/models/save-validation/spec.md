## ADDED Requirements

### Requirement: Names the GraphQL API cannot expose warn at save time
Saving a dataset SHALL succeed and SHALL return one warning for each name that the GraphQL API skips in that dataset, and for each name in another dataset that the save causes the GraphQL API to skip, by the rules in `graphql/schema` ("Names GraphQL cannot expose are skipped and announced" and "Type names do not depend on order"), decided by the same function the schema build uses, over every dataset that the app's storage shows: a field, saved metric, relationship (by its canonical token, reverse hops included) or custom aggregation whose name is not a valid GraphQL name or starts with `__`; a field, saved metric or relationship named exactly `aggregate`, `and`, `or`, `not`, `null`, `true` or `false`; a name that collides with an earlier one in the same type; a relationship the engine cannot address; a relationship whose target is its own dataset; a saved metric whose query needs a variable the caller must supply, which leaves its whole dataset out; a custom aggregation named `count` in any case; and a dataset that is skipped because its name or its type names collide. Skips caused by datasource names or custom granularities SHALL NOT be warned at a dataset save; the server log and `_meta` list them. A hidden dataset SHALL get no warning for its own members. Each warning SHALL name the dataset, the member when there is one, its kind and the reason, and SHALL say that only the GraphQL API leaves it out. The warning SHALL be returned on the save responses of the Python API, REST and MCP. The name SHALL keep working on every other surface.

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

### Requirement: Dataset query variables do not use the reserved prefix
Saving a dataset whose query variables, declared in `query_variables` or referenced in its SQL as `{name}`, include a name that starts with `__slayer_` SHALL fail with a message naming the variable, as a saved name with that prefix does. The check SHALL run in the save path only. A stored dataset with such a variable SHALL still load.

#### Scenario: A reserved variable name
- **WHEN** a dataset with the SQL `SELECT * FROM orders WHERE status <> '{__slayer_w0}'` and the query variable `__slayer_w0` is saved
- **THEN** the save fails with a message naming `__slayer_w0`, and the same dataset with the variable `x` saves

#### Scenario: A stored dataset with a reserved variable still loads
- **WHEN** the storage already holds a dataset with the query variable `__slayer_w0`
- **THEN** the dataset loads, and the storage lists it with its other datasets

### Requirement: A custom aggregation named like a built-in warns
Saving a dataset with a custom aggregation whose name equals a built-in aggregation's name compared without case, but not exactly, SHALL succeed and SHALL return a warning naming the dataset, the aggregation and the built-in, saying that every surface runs the built-in under that name. An aggregation with exactly a built-in's name SHALL get no such warning. An aggregation named `count` in another case SHALL get this warning and the GraphQL name warning for the reserved name `count`.

#### Scenario: Another case
- **WHEN** a dataset with the aggregation `Sum` and the expression `MAX({value})` is saved
- **THEN** the save succeeds with one warning naming `Sum` and the built-in `sum`

#### Scenario: Count in another case
- **WHEN** a dataset with the aggregation `Count` and the expression `MAX({value})` is saved
- **THEN** the save succeeds with one warning naming `Count` and the built-in `count`, and one warning that the GraphQL API leaves `Count` out as a reserved name

#### Scenario: The exact name
- **WHEN** a dataset that defines `weighted_avg` with its `weight` set is saved
- **THEN** the save carries no such warning
