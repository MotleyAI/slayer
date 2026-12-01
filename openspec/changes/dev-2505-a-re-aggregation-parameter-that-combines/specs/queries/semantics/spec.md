## MODIFIED Requirements

### Requirement: Aggregation parameters are typed by the home dataset's grain
Every parameter of an aggregation — a keyword or positional parameter (`weight=`,
`other=`, a custom aggregation's declared parameters) and a parameter supplied by the
aggregation definition's default — SHALL be typed against the dataset the aggregation
runs over: with `D` that dataset and `G` its grain, a parameter `P` is legal iff `G`
determines `P` — `P` is a grain member, an aggregate each of whose `partition_by=`
members `G` determines (a cell value of the same dataset), or a column reached from a
grain member over provably to-one join hops (per Axiom 1, Determination), determination
being closed under row-level combination. A parameter naming a
derived column is determined iff `G` determines every dependency of that column's
definition, recursively — a derived parameter whose definition crosses a hop `G` does
not pin is not determined, however its own path is reached. A legal parameter is evaluated once per
cell of `D` and the aggregation reads that value; the origin of `D`'s rows — a model's
rows deduplicated per entity, or another aggregate's cells — MUST NOT affect the rule.
A parameter `G` does not determine SHALL fail at plan time with a typed error naming
the parameter, the grain, and the remedy (aggregate the parameter to that grain, or add
its determining keys to the operand's `partition_by=`) — never invalid SQL or a silently
arbitrary value. The rule applies identically in every `to_many_handling` mode and in
every consumer position.
A parameter combining attached values — aggregates or grained transforms — with each other, with literals or with
row-level fields SHALL be judged and evaluated constituent-wise, whatever the aggregation's source: each attached
constituent exactly as it would be alone as that parameter (a transform at its result grain, over its own domain),
each row-level field outside them exactly as a field parameter, a constituent's interior never inspected. The same
rule SHALL govern a `first` / `last` ranking key and an outer `partition_by=` key of an aggregation over attached
values. Its operand dataset SHALL carry every attached constituent of every such input once, so the result never
depends on whether a constituent also appears in the source.

#### Scenario: Parameter determined by the entity key under association
- **WHEN** a query rooted at `orders` with `to_many_handling: "associate"` selects
  `weighted_avg(customers.spend, weight=customers.spend)` by the orders-level dimension
  `status`
- **THEN** each status cell equals the spend-weighted average over the distinct customers
  associated with it, by hand-computed executed values on SQLite and DuckDB — each
  customer weighted once, never the join-multiplied figure — with unchanged result grain

#### Scenario: Definition-default parameter follows the same rule
- **WHEN** a model declares a custom aggregation whose parameter defaults to a column of
  the aggregate's root (e.g. `wsum` with `weight` defaulting to `spend`) and an
  associate-mode query selects `wsum(customers.spend)` by an unattributable dimension
- **THEN** it executes with the default applied once per distinct entity, by executed
  values, identical to spelling the parameter explicitly

#### Scenario: Parameter determined over a to-one chain from the entity key
- **WHEN** an associate-mode aggregate's parameter is a column reached from the
  aggregate's root over a provably to-one join (e.g. `weight=customers.regions.pop`)
- **THEN** the query executes with the parameter read once per associated entity, by
  executed values

#### Scenario: Parameter as a cell of the operand dataset
- **WHEN** a query over `[region]` selects
  `weighted_avg(sum(amount, partition_by=[city, region]), weight=count(id, partition_by=[city, region]))`
- **THEN** each region row carries its city totals averaged with each city's row count as
  the weight, by hand-computed executed values on SQLite and DuckDB, equal to the manual
  two-stage encoding of the same computation

#### Scenario: Parameter determined over a to-one chain from the operand grain key
- **WHEN** the operand grain is an entity key (e.g. `sum(amount, partition_by=customer_id)`
  rooted at `corders`) and the parameter is a column reached from it over a provably
  to-one join (`weight=customers.region_id`)
- **THEN** the query executes with the parameter read once per cell, by executed values

#### Scenario: Parameter not determined by the grain fails closed
- **WHEN** the outer aggregation's parameter is a population-row column against a coarser
  cell grain (`weighted_avg(sum(amount, partition_by=[city, region]), weight=id)`), a
  definition default naming such a column, or an aggregate grained outside the operand
  grain (`weight=sum(amount, partition_by=product)` over a `[city, region]` operand)
- **THEN** the query fails at plan time with a typed error naming the parameter, the
  grain, and the remedy, containing no issue reference

#### Scenario: Derived re-aggregation parameter over an unpinned fanning hop fails closed
- **WHEN** a query rooted at `orders` selects
  `weighted_avg(sum(amount, partition_by=customers.regions.id), weight=customers.regions.bad_pop)`,
  where `regions.bad_pop` is defined as `pop + region_events.value` over the one-to-many
  `regions → region_events` hop the operand grain does not pin
- **THEN** the query fails at plan time with the typed parameter error naming `weight`,
  the grain, and the `partition_by=` remedy — never the multiplying join

#### Scenario: Derived re-aggregation parameter with local-only dependencies executes
- **WHEN** the same query's weight is `customers.regions.derived_pop`, a derived column
  defined as `pop * 2` on `regions`, and the operand grain pins `regions` by its entity key
- **THEN** the query executes with each region cell weighted by twice its population, by
  hand-computed executed values on SQLite and DuckDB

#### Scenario: Derived parameter over grain members is determined
- **WHEN** a query over `[region]` selects
  `weighted_avg(sum(amount, partition_by=[city, region]), weight=city_len)`, with
  `city_len` a derived column defined as `LENGTH(city)`
- **THEN** it executes with each city cell weighted by its name length, by hand-computed
  executed values on SQLite and DuckDB; the same query with `weight=prod_flag` (a derived
  column reading `product`) fails with the typed parameter error

#### Scenario: NULL parameter values follow SQL aggregate semantics
- **WHEN** a legal parameter is NULL for some cells (e.g. a to-one lookup with no match)
- **THEN** those cells contribute exactly as the underlying SQL aggregate treats NULL
  inputs (a NULL weight contributes nothing to `weighted_avg`), by executed values on
  SQLite and DuckDB

#### Scenario: Attached parameter grained by an expression over home-determined columns
- **WHEN** a cross-model aggregate rooted at `corders` and homed on `customers` carries an
  attached parameter whose `partition_by=` names a computed dimension `rid10` defined as
  `customers.region_id * 10`
- **THEN** the query executes, by executed values on SQLite and DuckDB, with values
  identical to the same query with `partition_by=[customers.region_id]` — never a
  parameter-grain error


#### Scenario: A parameter combining two aggregates on a re-aggregation
- **WHEN** a query with no dimensions over `orders` (city totals A 35, B 70 in North, C 50, D 60 in South) selects
  `weighted_avg(sum(amount, partition_by=[region, city]), weight=sum(amount, partition_by=region) * sum(amount, partition_by=[region, city]))`
- **THEN** the result is 1314125 / 23125 (56.827) on SQLite and DuckDB, and the same query over `[region]` returns
  North 6125 / 105 and South 6100 / 110

#### Scenario: A parameter combining a transform with a literal or an aggregate
- **WHEN** the weight of that aggregation is `rank(sum(amount, partition_by=region), direction='desc') + 0`, or that
  rank times `sum(amount, partition_by=[region, city])`
- **THEN** the results are 320 / 6 (53.333) — equal to the weight written as the rank alone — and 18350 / 320
  (57.344), the rank read over its own domain's cells

#### Scenario: A parameter combining an attached value with a row-level field
- **WHEN** the weight is an aggregate times a field of varying value that the operand grain determines (a scalar
  function of a grain member)
- **THEN** the query returns the hand-computed value, the field read once per cell; and with a field the grain does
  not determine (`sum(amount, partition_by=region) * id`) it fails with the parameter-determination error

#### Scenario: A combination the operand grain does not determine fails closed
- **WHEN** a query selects
  `weighted_avg(sum(amount, partition_by=region), weight=sum(amount, partition_by=[region, city]) + 0)`
- **THEN** it fails at plan time with the same typed error as the weight written without `+ 0`

#### Scenario: Every parameterised aggregation and shape
- **WHEN** a combined parameter is given to `corr`, `covar_samp`, `covar_pop` (`other`) and to a model-defined
  formula aggregation over attached values; to a re-aggregation with a `window=`; over a month bucket with a
  time-ordered transform in the parameter (`cumsum(sum(amount, partition_by=[region, month])) + 0`); and to a
  re-aggregation whose operand is homed on a joined dataset, including one compiled at its reduced home
- **THEN** each returns its hand-computed value on SQLite and DuckDB, and every `P + 0` form equals the same query
  with the parameter `P`

#### Scenario: A constituent shared between the source and a parameter, or repeated
- **WHEN** one aggregate appears in the source and inside a combined parameter, or twice inside one parameter
- **THEN** the operand dataset carries it once and the result equals the hand-computed value

#### Scenario: Nested re-aggregations in and around a combined parameter
- **WHEN** a combined parameter holds a re-aggregation
  (`weight=sum(sum(amount, partition_by=[region, city]), partition_by=region) * 2`), or a re-aggregation with a
  combined parameter is itself a constituent of another re-aggregation
- **THEN** each returns its hand-computed value

#### Scenario: A combined ranking key and a combined outer key
- **WHEN** a `first` / `last` over an aggregate ranks its cells by a key combining a transform, an aggregate and a
  row-level field, or an aggregation over attached values is partitioned by a key combining a transform with a
  row-level field
- **THEN** each returns its hand-computed value

#### Scenario: A transform's interior is never judged nor carried
- **WHEN** a parameter, ranking key or outer key of an aggregation over attached values holds a transform whose
  interior names a row-level field the operand grain does not determine, while the transform's result grain is
  determined
- **THEN** the query succeeds with the hand-computed value and that field is not a column of the operand dataset

#### Scenario: A parameter homed on another dataset at a reduced home
- **WHEN** a root-less query by `customers.region` and `tickets.priority` selects
  `weighted_avg(sum(orders.amount), weight=sum(returns.amount))`
- **THEN** every priority carries the value the same metric returns by `customers.region` alone (EAST 350, WEST
  NULL: it has no returns), computed at the dataset joining the homes of the source and the parameter

#### Scenario: The same combined parameters on a row-level source keep their values
- **WHEN** a query with no dimensions selects
  `weighted_avg(amount, weight=sum(amount, partition_by=region) * sum(amount, partition_by=[region, city]))`
- **THEN** the result is unchanged (32.248)

### Requirement: Ungrained aggregate parameters type at the query grain
An aggregate-valued parameter with no declared `partition_by=` SHALL be typed at
the query's dimensions — exactly as an ungrained aggregation source constituent
is — before the parameter determination rule is applied: it is legal iff the
aggregation's operating grain determines the query's dimensions, and it is then
evaluated once per query-grain cell and attached into the aggregation's input
relation (a row-level source) or carried as a constituent of the operand dataset
(a re-aggregation), broadcast onto that dataset's cells. The rule SHALL apply
identically in every kernel and in every `to_many_handling` mode; rejecting the
ungrained form on construction grounds is a closure violation.
An ungrained aggregate inside a parameter that combines it with other operands SHALL be typed and evaluated exactly
as it is alone as that parameter.

#### Scenario: Ungrained parameter on a row-level source
- **WHEN** a locally-rooted query over `[region]` selects the model-defined
  `wsum(amount, weight=sum(amount))` (`SUM({value} * {weight})`)
- **THEN** each region row equals the region's row sum times the region total —
  the query-grain value row-attached as the weight — by executed values

#### Scenario: Ungrained parameter under association
- **WHEN** an associate-mode query rooted at `orders` over `[status]` selects
  `wsum(customers.spend, weight=sum(amount))`
- **THEN** each status cell equals the sum of its distinct associated customers'
  spend times that status cell's order total, by executed values

#### Scenario: Ungrained parameter on a re-aggregation
- **WHEN** a query over `[region]` selects
  `wsum(sum(amount, partition_by=[city, region]), weight=count(id))`
- **THEN** the parameter is typed at `[region]`, carried as a constituent of the
  `[city, region]` operand dataset and broadcast onto its cells, and the
  executed value equals the manual encoding with
  `count(id, partition_by=region)` — never the not-determined rejection


#### Scenario: Ungrained aggregate inside a combined parameter on a re-aggregation
- **WHEN** a query with no dimensions over `orders` (total 215; city totals 35, 70, 50, 60) selects
  `weighted_avg(sum(amount, partition_by=[region, city]), weight=sum(amount) + 0)` or the same with
  `weight=sum(amount) * sum(amount, partition_by=[region, city])`
- **THEN** the results are 53.75 — equal to `weight=sum(amount)` — and 12225 / 215 (56.860)

#### Scenario: One ungrained aggregate in the source and in a combined parameter
- **WHEN** an aggregation over attached values names the same ungrained aggregate in its source and inside a combined
  parameter
- **THEN** it returns the hand-computed value, the aggregate typed once at the query grain
