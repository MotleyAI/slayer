# importers/cube-import Specification

## Purpose
Cube-specific translation rules: how Cube reference forms, calculated measures, joins, FILTER_PARAMS bodies and views import so that each reads with Cube's meaning.

Scenarios use the `orders` table of `importers/meaning-preservation`: rows `(1, 'paid', 'open', 10, ['a', 'b'])`, `(2, 'paid', 'paid', 20, ['b'])`, `(3, 'open', 'x', 5, NULL)` for `(id, status, state, amount, tags)`.

## Requirements

### Requirement: Cube reference forms

In every Cube SQL surface of a cube (dimension `sql`, CASE `when` predicates, measure `sql` and `filters`, segments, join `ON`), `{CUBE}.x`, `{<own cube>}.x` and a bare `x` SHALL denote the physical column `x` of the cube's source; `{other}.x` SHALL denote the physical column `x` of the joined cube `other`'s source, read through a physical reader of `other` (importers/meaning-preservation › One hidden reader per physical column), and a construct naming a cube that is not joined SHALL be dropped with a report naming that cube; `{member}`, `{CUBE.member}` and `{<own cube>.member}` SHALL denote that member of the cube, under the name it was imported as; `{other.member}` SHALL denote the member of the joined cube `other`. The cube's own `sql` body SHALL be imported as written, its unquoted identifiers read with the datasource's identifier folding (importers/meaning-preservation).

#### Scenario: Same-cube dotted reference
- **WHEN** cube `orders` declares measure `paid_sum` (`sum`, `sql: {CUBE}.amount`, filter `{CUBE}.status = 'paid'`) and calculated measures `a: {orders.paid_sum}` and `b: {CUBE.paid_sum}`
- **THEN** `a` and `b` import and both return 30, as `paid_sum` does

#### Scenario: Member reference under its imported name
- **WHEN** a cube's measure `rate` is `sum` over `{CUBE}.rate` and a calculated measure is `{rate} * 2`
- **THEN** the calculated measure returns twice the sum of `rate`

#### Scenario: Another cube's physical column
- **WHEN** cube `orders` joins `customers` on `{CUBE}.customer_id = {customers}.id` and declares dimension `cust_name` with `sql: {customers}.name`
- **THEN** grouping by `cust_name` returns `Ann` for 2 orders and `Bo` for 1

#### Scenario: Another cube's physical column, masked
- **WHEN**, in addition, cube `customers` declares dimension `name` with `sql: {CUBE}.region`
- **THEN** `cust_name` imports, reading a hidden field of `customers` over the physical `name`, and grouping by `cust_name` returns `Ann` for 2 orders and `Bo` for 1

### Requirement: Calculated measures with raw SQL aggregates

A Cube calculated measure (`type: number`, `string`, `time` or `boolean` with `sql`) whose SQL contains aggregate calls SHALL import as a SLayer measure computing the same value: each outermost `SUM`, `AVG`, `MIN`, `MAX`, `COUNT`, `COUNT(*)`, `COUNT(DISTINCT …)` or percentile aggregate (with an optional `FILTER (WHERE …)`) SHALL aggregate its operand over the cube's rows; an operand that is not a bare column SHALL be evaluated as Cube's SQL, verbatim apart from the identifier folding of "Imported SQL reads with the source's identifier folding" (`importers/meaning-preservation`), in the database's dialect, its physical references reading the physical columns whatever members the cube declares; arithmetic over aggregates and over other measures SHALL be kept. A calculated measure using a construct outside that set, or a non-bare operand that reads another cube, SHALL be dropped with a report naming the measure and the construct. Division by zero SHALL yield NULL.

#### Scenario: CASE inside an aggregate, with a colliding dimension
- **WHEN** cube `orders` declares dimension `status` with `sql: {CUBE}.state` and calculated measure `paid_cnt: SUM(CASE WHEN {CUBE}.status = 'paid' THEN 1 END)`
- **THEN** `paid_cnt` imports and returns 2

#### Scenario: A column the cube does not declare
- **WHEN** cube `orders` declares no member over `status` and calculated measure `paid_amount: SUM(CASE WHEN {CUBE}.status = 'paid' THEN {CUBE}.amount END)`
- **THEN** `paid_amount` imports and returns 30

#### Scenario: Plain aggregate unchanged
- **WHEN** a calculated measure is `SUM({CUBE}.amount)`
- **THEN** it returns 35 and its formula is the sum of the `amount` column

#### Scenario: FILTER clause
- **WHEN** a calculated measure is `SUM({CUBE}.amount) FILTER (WHERE {CUBE}.status = 'paid') / COUNT(*)`
- **THEN** it returns 10

#### Scenario: Ratio of aggregates with a zero divisor
- **WHEN** a calculated measure is `SUM({CUBE}.amount) / SUM(CASE WHEN {CUBE}.status = 'void' THEN 1 ELSE 0 END)`
- **THEN** it returns NULL

#### Scenario: Window function
- **WHEN** a calculated measure is `SUM({CUBE}.amount) OVER ()`
- **THEN** it is dropped and the report names it

#### Scenario: Mixed-case operand on Postgres
- **WHEN** on Postgres a calculated measure is `SUM(CASE WHEN {CUBE}.Status = 'paid' THEN {CUBE}.Amount END)`
- **THEN** its operand reads the physical columns `status` and `amount`, and `'paid'` is kept as written

### Requirement: Cube join keys read physical columns

A Cube join whose `ON` is an equality, or a conjunction of equalities, between columns of the two cubes SHALL import with join keys that read exactly the physical columns the `ON` names on each side, whichever members the cubes declare: each side SHALL be keyed on a physical reader of its column, added hidden when no unfiltered member reads the column bare (importers/meaning-preservation › One hidden reader per physical column). Any other `ON` SHALL drop the join with a report.

#### Scenario: Key masked by a renamed dimension
- **WHEN** cube `orders` declares dimension `customer_id` with `sql: {CUBE}.legacy_ref` and joins `customers` on `{CUBE}.customer_id = {customers}.id`
- **THEN** the join imports keyed on a hidden field of `orders` reading the physical `customer_id`, and counting orders by `customers.name` returns `Ann` 2 and `Bo` 1

### Requirement: FILTER_PARAMS bodies read physical columns

The column references inside a FILTER_PARAMS pushdown body SHALL follow the same physical-reference rule as the surface holding it, and the imported optional and required pushdown blocks SHALL behave as before.

#### Scenario: Pushdown body over a masked column
- **WHEN** a sql-mode cube's `sql` has `{FILTER_PARAMS.orders.status.filter('status')}`, and the cube declares dimension `status` with `sql: UPPER({CUBE}.status)`
- **THEN** the self-named `status` dimension imports, grouping by it returns `PAID` for 2 rows and `OPEN` for 1, querying with the pushdown variable set to `paid` keeps ids 1 and 2, and omitting the variable keeps all three rows

### Requirement: The datasource is used whenever it resolves

`slayer import-cube` SHALL resolve its `--datasource` and use it for column typing whenever it is configured and reachable; an import whose datasource is not configured, cannot be resolved or cannot be reached SHALL still complete, unless it is refused because its identifier case cannot be determined (importers/meaning-preservation).

#### Scenario: Import against a reachable datasource
- **WHEN** `import-cube` runs against a reachable DuckDB datasource whose `orders.tags` is a text list, and a dimension reads `{CUBE}.tags`
- **THEN** that dimension's column is a list of text

### Requirement: A view imports as a composite dataset

A Cube view whose `cubes` entries all start at one root cube SHALL import as a `base` composite dataset
(`models/composite-datasets`) over the datasets its cubes imported as: the root as the base, and one member for each
cube on each `join_path`, at any depth, joined by the keys, type and cardinality of the relationship that cube join
imported as. A cube reached twice, under two join aliases or two `cubes` entries with an `alias`, SHALL be two
members. `includes` (a list, or `"*"`) and `excludes` SHALL select what each member exposes. Each included member
SHALL have a name on the view as Cube gives it: its own name, prefixed by the cube's name or `alias` under
`prefix: true`, or the per-member `alias`; a per-member `title`, `description`, `format` or `meta` SHALL override the
cube's on the view alone. A dimension of a cube reached over a to-many join SHALL stay on its member, read through the
view as `<view>.<member>.<dimension>`, and SHALL be reported, since a composite field reads its members to-one. A view
with `public: false` SHALL import hidden. A view naming a cube that did not import, or a join that was dropped, SHALL
be dropped with a report naming it.

#### Scenario: A view over one cube
- **WHEN** a view includes `orders.paid_sum` (`sum` over `{CUBE}.amount`, filter `{CUBE}.status = 'paid'`) and
  `orders.status`
- **THEN** it imports as a composite with base `orders`, and `paid_sum` on the view returns 30

#### Scenario: A join path two cubes deep
- **WHEN** `orders` joins `customers`, `customers` joins `regions`, and a view lists `orders`, `orders.customers` and
  `orders.customers.regions`, including `regions.name` as `region`
- **THEN** it imports with members `customers` and `regions`, and counting orders by `region` on the view returns the
  counts the same query returns over the three datasets

#### Scenario: Prefix and alias
- **WHEN** a view lists `orders.customers` with `prefix: true`, `alias: buyer` and `includes: [name]`
- **THEN** the view has the field `buyer_name`

#### Scenario: A dimension across a to-many join
- **WHEN** `orders` joins `line_items` one-to-many and a view lists `orders` and `orders.line_items` including `sku`
- **THEN** the view has no field `sku`, `ov.line_items.sku` reads it, and the report names `sku`

#### Scenario: A hidden view
- **WHEN** a view declares `public: false`
- **THEN** it imports as a hidden composite

#### Scenario: A member cube that did not import
- **WHEN** a view lists `orders.ghost` and no cube `ghost` exists
- **THEN** the view is dropped and the report names `ghost`

### Requirement: View members are references

A member a view includes SHALL read the cube's imported field or metric itself, never a copy: every included measure
SHALL be available on the view, calculated measures and measures built on other measures included, and a later edit
of the imported field or metric SHALL change what the view returns.

#### Scenario: A calculated measure
- **WHEN** cube `orders` declares `paid_share` as `{paid_sum} / {total}` over its measures `paid_sum` and `total`
  (`sum` of `amount`), and a view includes only `paid_share`
- **THEN** the view imports with `paid_share`, which returns 30 / 35

#### Scenario: An edit of the cube's metric
- **WHEN** the imported `orders.paid_sum` is edited to filter on `status = 'open'`
- **THEN** `paid_sum` on the view returns 5 without the view being imported or saved again

### Requirement: A multi-fact view imports as a shared composite

A view whose `cubes` entries start at several root cubes and declares no shared dimension SHALL import as a `shared`
composite dataset: each root cube that another root cube joins SHALL become a shared relationship to its dataset,
bound by each other root cube through its join path to it; every other root cube SHALL be a member. A member with no
join path to such a cube SHALL leave that shared relationship unbound.

#### Scenario: Two facts over common dimension cubes
- **WHEN** cubes `orders` and `returns` each join `customers` and `dates`, and a view lists `orders`, `returns`,
  `customers` and `dates` at root level
- **THEN** it imports with members `orders` and `returns` and shared relationships to `customers` and `dates`, and a
  query for an `orders` measure and a `returns` measure by `customers.name` on the view returns each customer once
  with each measure counted over its own cube's rows

#### Scenario: A fact with no path to a dimension cube
- **WHEN** a third root cube `ad_spend` joins `dates` and not `customers`
- **THEN** the view imports with `ad_spend` leaving the `customers` shared relationship unbound, and its measure by
  `customers.name` is in the row whose name is NULL

### Requirement: Shared view dimensions import as shared relationships

A view dimension with `shared: true` SHALL import as a shared value of a `shared` composite, bound for each `cubes`
entry by that entry's `dimension_remap`: to the cube's own dimension, or through a join path to another cube's
dimension. A shared dimension every entry remaps to a time dimension SHALL be the composite's time shared
relationship, each member bound to the field that time dimension imported as; a time remap that reaches a date cube
through a join SHALL bind the field the join is keyed on. Two `cubes` entries for one cube under two `alias`es SHALL
be two members.

#### Scenario: Facts with dimensions of their own
- **WHEN** a view declares shared dimensions `date` and `branch`, and lists `income` remapping `date` to
  `income.received_at` and `branch` to `income.branch`, and `expenses` remapping them to `expenses.spent_at` and
  `expenses.branch`
- **THEN** it imports as a `shared` composite with the time shared relationship `date` and the shared value `branch`,
  and grouping both cubes' `amount` sums by `branch` and month of `date` returns one row per branch and month either
  cube has

#### Scenario: One fact in two roles
- **WHEN** a view lists `tickets` as `opened` remapping `date` to `tickets.opened_on.date` and as `resolved` remapping
  it to `tickets.resolved_on.date`, `opened_on` and `resolved_on` being join aliases to `dates` keyed on the day of
  `opened_at` and of `resolved_at`
- **THEN** it imports with members `opened` and `resolved`, and counting each by `date` places a ticket opened on one
  day and resolved on another in two different rows

### Requirement: View measures, dimensions and default filters import

A view's own `measures` and non-shared `dimensions` SHALL import as the composite's metrics and fields, their
references to the view's members read by the names the view gives them. A view's `default_filters` SHALL import as
the composite's `filters`.

#### Scenario: A measure across facts
- **WHEN** a multi-fact view declares `refund_rate` as
  `{CUBE.returns_total_refund} / NULLIF({CUBE.orders_total_amount}, 0)`
- **THEN** the composite has the metric `refund_rate`, which by customer returns each customer's refunds over their
  order total

#### Scenario: A default filter
- **WHEN** a view declares the default filter `status` equals `paid`
- **THEN** counting the view's rows returns 2

### Requirement: View constructs that do not import are reported

Each of these SHALL be reported under a category of its own, naming the view and the member, and SHALL NOT be
converted: a `default_filters` entry with `unless`, or whose operator has no Mode B form (the rest of the view
imports without that filter); a view `access_policy`; a view measure with `multi_stage`; a time remap that is neither
a cube's own time dimension nor the key of a join to a date cube (the view is dropped). `folders` SHALL be kept in
the composite's `meta` and reported, as before.

#### Scenario: A default filter with unless
- **WHEN** a view's default filter carries `unless`
- **THEN** the view imports without that filter and the report names the view and the filter

#### Scenario: An access policy
- **WHEN** a view declares `access_policy`
- **THEN** the view imports and the report names the policy as not converted

#### Scenario: A multi-stage view measure
- **WHEN** a view measure declares `multi_stage: true`
- **THEN** the view imports without that measure and the report names it
