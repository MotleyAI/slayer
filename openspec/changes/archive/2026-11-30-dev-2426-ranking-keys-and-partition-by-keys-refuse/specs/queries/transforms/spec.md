## RENAMED Requirements

- FROM: `### Requirement: Rank-family partition keys are operand-grain members`
- TO: `### Requirement: Rank-family partition keys are determined by the operand grain`

## MODIFIED Requirements

### Requirement: Rank-family partition keys are determined by the operand grain
A rank-family transform (`rank`, `dense_rank`, `percent_rank`, `ntile`) partitions its
operand's cells, so every key in its own `partition_by=` SHALL be determined by the
transform's operand grain (`queries/semantics` Axiom 5), in every position. A determined
key that is not a member SHALL partition the operand's cells by its value at each cell,
with the values of the spelling that adds the key to the inner aggregates' grain
(`queries/partitioned-aggregates` › Determined partition keys execute as their by-name
spelling), and SHALL never change the operand's cells. The operand grain is the union over the
transform's input: an aggregate contributes its explicit `partition_by=` keys, else the
query grain (its dimensions and time buckets), plus the query's active time bucket when
it is windowed, a `first` / `last` contributing its own grain (`queries/semantics` › A ranked aggregation's grain drops its ranking key);
a nested transform contributes its own operand grain; a composite contributes the union of its operands,
with a projected row-level leaf contributing itself; an input with no aggregate (only
row-level leaves or literals) is the query grain, since it is evaluated once per
query-grain cell. A key the operand grain does not determine SHALL fail at plan time
with an error naming the transform, the key, the operand grain and the remedy (add the
key to the inner aggregate's `partition_by=`, or partition by a member). A key the query
grain does not determine keeps the existing "not a query dimension" error, and an
ungrained inner aggregate in dimension position keeps the existing grain-self-containment
error; both take precedence over the operand-grain error.

#### Scenario: Non-member query dimension as a measure
- **WHEN** a query over `[city, region, product]` selects `rank(sum(amount, partition_by=[city, region]), partition_by=product, direction='desc')`
- **THEN** planning fails with an error naming `rank`, `product`, the operand grain `city, region` and the `partition_by=` remedy — it never executes by widening the grain

#### Scenario: Non-member query dimension in a filter
- **WHEN** the same query filters `rank(sum(amount, partition_by=[city, region]), partition_by=product, direction='desc') <= 2`
- **THEN** planning fails with the same error

#### Scenario: Non-member key in dimension position, plain column
- **WHEN** a query over `[region]` declares the dimension `rank(sum(amount, partition_by=[city, product]), partition_by=region, direction='desc')`
- **THEN** planning fails with the same error naming `region` and the grain `city, product`, never with an internal producer-slot error

#### Scenario: Non-member key in dimension position, computed-dimension name
- **WHEN** a query declares `ureg` = `upper(region)` and the dimension `rank(sum(amount, partition_by=[city, region]), partition_by=ureg, direction='desc')`
- **THEN** it executes: the operand grain `city, region` determines `upper(region)`, so each (city, region) cell is ranked within its upper-cased region, with the ranks of the same dimension written `partition_by=region`, by executed values

#### Scenario: Member key executes
- **WHEN** a query over `[city, region, product]` selects `rank(sum(amount, partition_by=[city, region]), partition_by=region, direction='desc')`
- **THEN** each row carries its (city, region) total's rank within the region: East Zeta 1, Delta 2, Epsilon 2; North Beta 1, Alpha 2; South Gamma 1, Alpha 2; Gap the NULL city 1, Kappa 2; Void Xi NULL (its total is NULL)

#### Scenario: Ungrained inner keeps the query-dimension rule
- **WHEN** a query over the banded dimension alone selects `rank(sum(amount), partition_by=region, direction='desc')`
- **THEN** planning fails with the existing "partition_by column 'region' is not a query dimension" error listing the available dimensions; over `[region, band]` the same measure executes because the ungrained inner is grained at the query grain and `region` is a member

#### Scenario: Windowed inner admits the active bucket
- **WHEN** a monthly query selects `rank(sum(amount, window='1y', partition_by=customers.regions.name), partition_by=ordered_at, direction='desc')`
- **THEN** the partition key passes the operand-grain rule as the query's month bucket, a member contributed by the windowed inner

#### Scenario: Nested ranked aggregation drops its axis
- **WHEN** a monthly query selects `rank(last(sum(amount, partition_by=[customers.regions.name, ordered_at])), partition_by=ordered_at, direction='desc')`
- **THEN** planning fails with the operand-grain error naming `ordered_at` and the grain `customers.regions.name` — the `last` drops its ranking key, the month bucket; with `partition_by=customers.regions.name` the key passes the rule

#### Scenario: Aggregate-free input takes the query grain
- **WHEN** a query over `[city, region, product]` selects `rank(city, partition_by=region, direction='desc')`
- **THEN** it executes, ranking each row's city value descending within its region: East Zeta 1, Epsilon 2, Delta 3; North Beta 1, Alpha 2; South Gamma 1, Alpha 2; Gap Kappa 1, the NULL city NULL; Void Xi 1

#### Scenario: Residue error precedes the membership rule
- **WHEN** a query over `[region]` declares the dimension `rank(sum(amount), partition_by=region, direction='desc')`
- **THEN** planning fails with the existing grain-self-containment error ("must declare partition_by= explicitly"), not the operand-grain error


#### Scenario: A determined key over the query grain
- **WHEN** on the DEV-2119 `orders` fixture a query over `[orders.region, orders.city]` selects `rank(sum(orders.amount), partition_by=lower(orders.city), direction='desc')`
- **THEN** it returns Berlin 2, Paris 2, berlin 1, NYC 1 and paris 1, equal to declaring `lower(orders.city)` as a dimension and naming it, with no column for the key

#### Scenario: A determined key over an explicit operand grain
- **WHEN** the same query selects `rank(sum(orders.amount, partition_by=[orders.region, orders.city]), partition_by=lower(orders.city), direction='desc')`
- **THEN** it returns the same ranks

#### Scenario: A key only the union of the inner grains determines
- **WHEN** the same query selects `rank(sum(orders.amount, partition_by=orders.region) + sum(orders.amount, partition_by=orders.city), partition_by=concat(orders.region, '-', lower(orders.city)), direction='desc')`
- **THEN** the operand cells carry Berlin 100, berlin 130, Paris 90, NYC 220 and paris 170, and it returns berlin 1, Berlin 2, and 1 for Paris, NYC and paris
