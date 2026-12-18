# models/time-role Specification

## Purpose
A field's time role: Ossie's `dimension.is_time` flag, which says whether a field is a time dimension independently of its datatype, how SLayer derives it, where it shows, and what it does and does not allow.

## Requirements

### Requirement: A field's time role is its explicit flag, else Ossie's default for its datatype
A field SHALL carry Ossie's `dimension` (`is_time`: true, false or unset) as given. Its time role SHALL be its explicit `is_time` when set, else true when its datatype is `Date`, `Time`, `DateTime` or `DateTimeTz`, else false. Every surface and check that asks whether a field is a time dimension SHALL read this one derivation. A dataset given with the 1.x metadata key `meta.osi_is_time` on a field and no `dimension` SHALL read it as that field's `dimension.is_time`.

#### Scenario: The default follows the datatype
- **WHEN** a dataset declares `order_date` (`Date`), `opened_at` (`Time`), `customer_id` (`Integer`) and `note` (no datatype), none with a `dimension`
- **THEN** `order_date` and `opened_at` have the time role, and `customer_id` and `note` do not

#### Scenario: The explicit flag wins
- **WHEN** a dataset declares `created_at` (`DateTime`) with `dimension: {is_time: false}` and `year` (`Integer`) with `dimension: {is_time: true}`
- **THEN** `created_at` does not have the time role and `year` has it

#### Scenario: A stashed 1.x flag is read
- **WHEN** a dataset is created with field `created_at` (`Date`) carrying `meta: {osi_is_time: false}` and no `dimension`
- **THEN** `created_at` reads back with `dimension.is_time` false and without the time role

### Requirement: The role classifies a field and never changes its datatype
The time role SHALL NOT change what a field's datatype allows. A field of a calendar type marked `is_time: false` SHALL still be bucketed by a query time dimension and by `date_trunc`. A field of any other type marked `is_time: true` SHALL be refused as a query time dimension with the existing typed time-dimension error, whose message SHALL say the field has the time role but no calendar type and name the remedy of defining a `Date` field over it. A `Time` field has the time role by default and SHALL NOT be an axis or a query time dimension, as before.

#### Scenario: An opted-out date is still bucketed
- **WHEN** `orders.created_at` is a `Date` field marked `is_time: false` and a query has the time dimension `orders.created_at` at month with `count(orders.*)`, and another has the dimension `date_trunc('month', orders.created_at)`, on SQLite and on DuckDB
- **THEN** both return one row per month of `created_at`

#### Scenario: An integer year with the role is refused as a time dimension
- **WHEN** `balances.year` is an `Integer` field marked `is_time: true` and a query has the time dimension `balances.year` at year, on SQLite and on DuckDB
- **THEN** the query fails before any SQL runs with the typed time-dimension error naming `year`, saying it has the time role but no calendar type and naming the remedy; a query with the plain dimension `balances.year` succeeds

### Requirement: Every listing shows a role that differs from the datatype's default
`inspect` of a field, and of a dataset's fields, in markdown and in JSON, and the field's search text SHALL state the field's time role whenever it differs from Ossie's default for its datatype, and SHALL add nothing when it equals the default. The GraphQL surface SHALL offer a field as a time dimension only when it has the time role and a calendar type. The Ossie export SHALL write `dimension` as the field carries it, and for a field with no stored entity only where the role differs from Ossie's default (`importers/osi-export` › Field datatypes and time role).

#### Scenario: Inspect states a non-default role
- **WHEN** `orders` holds `created_at` (`Date`, `is_time: false`), `year` (`Integer`, `is_time: true`) and `order_date` (`Date`, no `dimension`), and `orders` and each field are inspected with `compact=false` in markdown and in JSON
- **THEN** `created_at` is shown as not a time dimension, `year` as a time dimension, and `order_date` carries no role statement

#### Scenario: GraphQL leaves an opted-out date out of the time dimensions
- **WHEN** the GraphQL schema is built over `orders` with `order_date` (`Date`) and `created_at` (`Date`, `is_time: false`)
- **THEN** `order_date` is offered as a time dimension and `created_at` only as a plain dimension

### Requirement: The role follows a field through query stages
A stage's or a query-backed dataset's column that is exactly one source field, under its own name or another, bucketed by a time dimension or not, SHALL keep that field's `dimension`. Any other column (an aggregate, a cast, a computed expression) SHALL carry no `dimension`, so its role is Ossie's default for its type.

#### Scenario: An opted-out date stays opted out one stage later
- **WHEN** `orders.created_at` is a `Date` field marked `is_time: false`, a stage `s` selects `orders.created_at` and `sum(orders.amount)` named `revenue`, and the main stage groups by the spine month with `sum(s.revenue)`, on SQLite and on DuckDB
- **THEN** `s` has no axis and the measure resolves as an unattributable dimension per `to_many_handling`; with `created_at` renamed `c` in the stage, and with it bucketed at month there, the result is the same

#### Scenario: A computed column takes its type's default
- **WHEN** a stage selects `min(orders.created_at)` named `first_seen` and `orders.customer_id`, and the main stage groups by the spine month with `count(s.customer_id)`, on SQLite and on DuckDB
- **THEN** the stage's axis is `first_seen`

### Requirement: The dataset tools set and clear a field's dimension
A field entry given to `create_dataset`, `edit_dataset`, the REST dataset endpoints, the CLI dataset commands and the Python client SHALL accept `dimension` as `{"is_time": true | false}`; in an edit, `dimension: null` SHALL clear it and an absent key SHALL leave it unchanged. A save SHALL write it to the field's Ossie `dimension` in a document, and a cleared one SHALL remove the key. An edit that leaves a declared `default_time_dimension` naming a field without the role SHALL be refused per `queries/time-spine` › A dataset's axis joins the spine to-one, leaving the dataset unchanged.

#### Scenario: Setting and clearing the flag
- **WHEN** `edit_dataset` is called on document dataset `orders` with `fields=[{"name": "created_at", "dimension": {"is_time": false}}]`, and later with `fields=[{"name": "created_at", "dimension": null}]`
- **THEN** after the first call the document holds `dimension: {is_time: false}` on `created_at` and the field has no time role; after the second the document holds no `dimension` on it and the field has the time role

#### Scenario: Opting out the declared default is refused
- **WHEN** `orders` declares `default_time_dimension: order_date` and `edit_dataset` is called with `fields=[{"name": "order_date", "dimension": {"is_time": false}}]`
- **THEN** the call fails with the typed error naming `orders`, `order_date` and both settings, and `orders` is unchanged
