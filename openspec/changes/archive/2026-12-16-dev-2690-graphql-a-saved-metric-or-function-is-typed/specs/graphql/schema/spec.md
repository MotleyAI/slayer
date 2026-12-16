## ADDED Requirements

### Requirement: A member's type is planned with a stand-in for each query variable
The type of each saved metric and of each function field under `aggregate` SHALL be planned with a stand-in for each query variable that the SQL, a filter, a field (each dialect's expression included) or a saved metric of the typed dataset, or of a dataset connected to it by relationships either way, uses outside a `{? ?}` block and gives no default of its own. A variable that starts with `__slayer_` SHALL get none. The stand-in SHALL be the typed dataset's default for the variable when it has one, and `0` otherwise. A stand-in SHALL be used only to plan the type and SHALL NOT reach a query that a request runs. The stand-ins SHALL come from those datasets alone, so the types that "A rebuild repeats only what changed" keeps for a dataset stay valid for as long as that requirement says. A member whose returned type depends on a variable's value SHALL have the type planned with its stand-in, and a member whose query does not plan even with the stand-ins SHALL be `Value`, as "Field types follow the model's data types" says.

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
- **THEN** the types of the members of `orders` are planned with no value for `__slayer_region`

#### Scenario: Stand-ins never reach a request
- **WHEN** a client selects `orders { status_revenue }` with no `variables`
- **THEN** the root field is `null` with a `BAD_QUERY` error naming `wanted`, as `POST /query` refuses the same body

#### Scenario: Every Tier-1 database
- **WHEN** the datasource of "A variable of the dataset's filter" and of "A variable that only a connected dataset uses" is each Tier-1 database type in turn
- **THEN** the members have the types those scenarios give, and the build logs no line that a member of `orders` or `customers` has no returned type
