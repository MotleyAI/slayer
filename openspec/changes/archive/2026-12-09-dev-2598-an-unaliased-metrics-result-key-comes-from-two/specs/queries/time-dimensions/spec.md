## MODIFIED Requirements

### Requirement: Time dimension names

A time dimension SHALL accept an optional `name`. An unnamed column time dimension SHALL keep its existing result key. An unnamed expression time dimension SHALL be named by the one naming rule that names an unnamed computed dimension (`queries/measure-naming` › One namer derives every name, at every depth), its own granularity never entering the name, and its result key SHALL be that name prefixed by its references' common anchor (`queries/references`), extended with the granularity exactly when another projected time dimension shares its bound source. A named time dimension's result key SHALL be its bare name, never extended with the granularity. Names SHALL be unique across a query's dimensions and time dimensions; a collision between given names SHALL fail at construction naming it, and one involving a derived name at binding, naming it. A time dimension MAY be referred to by its name from `main_time_dimension` and from `partition_by=`, exactly as a computed dimension is by its name.

#### Scenario: Unnamed expression time dimension's key
- **WHEN** a query on `orders` buckets `coalesce(shipped_at, created_at)` at `month`
- **THEN** its result key is `orders.coalesce_shipped_at_created_at`

#### Scenario: Named time dimension
- **WHEN** the same time dimension carries `"name": "effective_at"`
- **THEN** its result key is `effective_at`, and `main_time_dimension` `"effective_at"` selects it as the axis of a `cumsum` measure in a query that also buckets `created_at`

#### Scenario: Named column time dimension
- **WHEN** a time dimension on `created_at` at `month` carries `"name": "m"`
- **THEN** its result key is `m` and its values equal the unnamed form's

#### Scenario: Partition by a time dimension's name
- **WHEN** a query buckets `coalesce(shipped_at, created_at)` at `month` named `effective_at`, groups by `region`, and selects `sum(amount, partition_by=effective_at)`
- **THEN** each row carries its month's total across regions, by executed values

#### Scenario: Name collision rejected
- **WHEN** a query declares a computed dimension and a time dimension both named `m`
- **THEN** construction fails with an error naming `m`

#### Scenario: Derived-name collision rejected at binding
- **WHEN** a query declares an unnamed computed dimension `coalesce(orders.shipped_at, orders.created_at)` and an unnamed time dimension bucketing `coalesce(orders.shipped_at, orders.created_at)` at `month`, and another declares two distinct unnamed computed dimensions whose derived names coincide
- **THEN** binding fails with an error naming the shared name and suggesting an `alias`
