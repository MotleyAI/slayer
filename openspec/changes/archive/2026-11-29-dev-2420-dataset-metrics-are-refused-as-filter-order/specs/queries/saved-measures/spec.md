## REMOVED Requirements

### Requirement: Position eligibility and resolution order
**Reason**: The two-position rule refused a well-typed term (semantics Axiom 9) and broke position parity (Axiom 13, Law 4). "Position parity and resolution order" replaces it and keeps its resolution order.
**Migration**: None needed. Every query the old requirement accepted behaves as before; a query it refused now behaves as the same query with the measure's formula written out.

## ADDED Requirements

### Requirement: Position parity and resolution order
A reference that resolves to a saved measure — `d.m`, `AGG(d.m)`, a cross-model `path.m`, or the bare name converted per "Bare-name resolution on the host model" — SHALL be legal in every position of a query expression and of a stored measure formula, and SHALL denote there the value it has as a measure entry: its formula bound in its declaring model's frame and composed onto the reference's path ("Saved measures compose across frames"). Wherever the formula written out in that position is legal, the reference MUST be accepted, typed and evaluated identically to it, returning the same rows and values; wherever the formula written out is refused, the reference MUST be refused with the same typed error. No error SHALL state that a saved measure may be referenced only in some positions. The positions include: measure entries and formulas, transform inputs and arguments, computed-dimension expressions, plain dimension entries, time-dimension fields, filters, ORDER BY keys, aggregation sources (alone or inside an expression), aggregation positional and keyword arguments, `partition_by` members, `FILTER (WHERE …)` conditions, root-less queries and downstream-stage queries. Stored fields, dataset filters and row-level-security predicates keep their own reference rules.

A filter reading a saved measure SHALL be typed by the measure's formula: measure-typed when the formula aggregates, field-typed when it is row-level. An aggregation whose source is a saved-measure reference SHALL read the same model the aggregation of the written-out formula reads. A plain dimension entry naming a saved measure SHALL be the computed dimension of its formula. A saved measure whose formula is row-level SHALL be a legal `partition_by` member and time-dimension field.

Resolution order per name SHALL be: declared-alias map, then column, then saved measure; a selected measure's declared name therefore remains referenceable in filters and ORDER BY, and a declared alias that collides with a real column resolves to the alias. Recursion, depth and cycle limits ("Recursion, depth, and cycles") SHALL apply in every position, per reference path: a measure referenced twice in one expression is not a cycle. Raw-row queries (`distinct_dimension_values=false`) SHALL reject every reference that resolves to a saved measure whose formula aggregates, in filters and ORDER BY, as they reject the written-out formula.

#### Scenario: A saved measure in a filter equals its formula
- **WHEN** `orders` holds region `North` with city `A` (amounts 45) and city `B` (amounts 20, 20, 20) and region `South` with city `C` (amounts 25, 25) and city `D` (amount 60), `rev` is saved on `orders` as `sum(amount)`, and a query with dimensions `orders.region`, `orders.city` and the measure `count(orders.*)` filters on `orders.rev > 50`
- **THEN** the rows are `North, B` and `South, D`, the same as with the filter `sum(orders.amount) > 50`, and `rev` is not a result column

#### Scenario: A saved measure as an order key equals its formula
- **WHEN** the same query, unfiltered, orders by `orders.rev` descending and another orders by `sum(orders.amount)` descending, each with `orders.city` ascending as the second key
- **THEN** both return the same rows in the same order with the same columns

#### Scenario: A saved measure as an aggregation source equals its formula
- **WHEN** on the same data `rc_total` is saved as `sum(amount, partition_by=[region, city])` and a query by `orders.region` selects `avg(orders.rc_total)`
- **THEN** the values are `North → 52.5` and `South → 55.0`, the same as `avg(sum(orders.amount, partition_by=[orders.region, orders.city]))`

#### Scenario: A saved measure as an aggregation argument equals its formula
- **WHEN** on the same data `city_total` is saved as `sum(amount, partition_by=city)` and a query by `orders.region` selects `weighted_avg(orders.amount, weight=orders.city_total)`
- **THEN** the values are `North → 25.0` and `South → 38.125`, the same as with the written-out aggregate as the weight

#### Scenario: A saved measure inside an expression in an aggregation source
- **WHEN** a query selects `sum(CASE WHEN orders.city_total > 50 THEN orders.amount ELSE 0 END)` and another writes the formula out in place of `orders.city_total`
- **THEN** both return the same values

#### Scenario: An aggregating saved measure over another aggregation
- **WHEN** a query references `sum(customers.aov)` with `aov` saved on `customers` as `sum(spend) / count(*)`, and another references `sum(sum(customers.spend) / count(customers.*))`
- **THEN** both give the same outcome: the same values, or the same typed error

#### Scenario: A partition key follows the formula's type
- **WHEN** `grp` is saved on `orders` as `status` and `rev` as `sum(amount)`, and queries use `partition_by=orders.grp` and `partition_by=orders.rev`
- **THEN** the first equals `partition_by=orders.status`, and the second fails with the same partition-key error as `partition_by=sum(orders.amount)`

#### Scenario: A plain dimension entry naming a saved measure
- **WHEN** `by_status` is saved on `orders` as `sum(amount, partition_by=status)` and a query lists the dimensions `orders.status` and `orders.by_status`
- **THEN** the rows and values equal those of the dimension `sum(orders.amount, partition_by=orders.status)`, under the result key `orders.by_status`; and a plain dimension entry `orders.rev` fails with the same computed-dimension error as `sum(orders.amount)`

#### Scenario: A time-dimension field naming a saved measure
- **WHEN** `placed` is saved on `orders` as `created_at`, and one query buckets the time dimension `orders.placed` by month while another names `orders.rev` as a time-dimension field
- **THEN** the first equals bucketing `orders.created_at` by month, and the second fails with the same time-dimension error as `sum(orders.amount)`

#### Scenario: A saved measure in a FILTER clause is refused as its formula is
- **WHEN** a query selects `sum(orders.amount) FILTER (WHERE orders.rev > 100)`
- **THEN** it fails with the same aggregation-filter error as `FILTER (WHERE sum(orders.amount) > 100)`

#### Scenario: A cross-model saved measure in every position
- **WHEN** an `orders`-rooted query uses `customers.aov` as a filter, an order key, an aggregation argument and inside an aggregation source, and an otherwise-identical query writes `sum(customers.spend) / count(customers.*)` in its place
- **THEN** each pair returns the same rows and values

#### Scenario: A measure crossing a relationship as an aggregation source reads the same model
- **WHEN** `pop_total` is saved on `customers` as `sum(regions.pop)` and an `orders`-rooted query selects `max(customers.pop_total)` while another selects `max(sum(customers.regions.pop))`
- **THEN** both give the same outcome: the same values, or the same typed error

#### Scenario: A composing measure in a filter
- **WHEN** `customers.latest_total` is saved as `sum(last_order.amount)` and an `orders`-rooted query with dimension `customer.name` filters on `customer.latest_total > 10` in associate mode, on the data of "A measure through a pointer back to the host composes"
- **THEN** the only row is `ann`, the row whose `customer.latest_total` as a measure entry exceeds 10

#### Scenario: A root-less query whose only measure reference is in a filter
- **WHEN** a query with no population and the dimension `orders.status` filters on `orders.revenue > 100`, `revenue` saved on `orders` as `sum(amount)`
- **THEN** it returns the same rows as with the filter `sum(orders.amount) > 100`

#### Scenario: A downstream stage reads a saved measure
- **WHEN** the second stage of a query list filters on `orders.rev > 0` and another list writes `sum(orders.amount) > 0` there
- **THEN** both return the same rows

#### Scenario: A stored measure aggregates another
- **WHEN** `avg_city` is saved on `orders` as `avg(rc_total)` and a query by `orders.region` selects `orders.avg_city`
- **THEN** the save succeeds and the values are `North → 52.5` and `South → 55.0`

#### Scenario: Cycles are found through any position
- **WHEN** `a` is saved as `sum(b)` and `b` as `avg(a)`, and a query references `orders.a` as a measure entry, in a filter, or as an aggregation argument
- **THEN** each fails with the cycle error naming the chain

#### Scenario: A measure referenced twice is not a cycle
- **WHEN** a query filters on `orders.rev + orders.rev > 100`, or references a measure defined as `x + y` where `x` and `y` both reference `rev`
- **THEN** the query executes with the same values as the written-out formula

#### Scenario: Variables inside a saved measure bind in every position
- **WHEN** a saved measure's formula reads a variable and the measure is referenced in a filter, an order key and an aggregation argument, with the variable supplied and with it missing
- **THEN** each gives the same rows, or the same typed error, as the written-out formula

#### Scenario: Selected dotted measure is addressable by name
- WHEN a query selects `customers.aov` and filters or orders by that name
- THEN the filter/order resolves to the selected slot, exactly as a selected local measure's name does

#### Scenario: An order key named like an aggregation reads the saved measure
- **WHEN** `count` is saved on `orders` as `sum(amount)` and a query selecting `count(*)` orders by `orders.count`
- **THEN** the rows are ordered by `sum(orders.amount)`, never by the row count

#### Scenario: Raw-row queries refuse every spelling
- **WHEN** a query with `distinct_dimension_values=false` filters or orders by `customers.aov`, `AGG(customers.aov)`, or a model-scoped metric's bare name
- **THEN** each fails with the raw-row error for a metric reference, as the written-out formula does; and a dimension aliased with a saved measure's name is read as the dimension

## MODIFIED Requirements

### Requirement: Bare-name resolution on the host model
A query SHALL reference a saved metric as `<dataset>.<metric>` (`queries/references`). A bare identifier in any query expression that matches a saved metric of the query's named population SHALL convert to `<population>.<metric>` with a deprecation warning (`queries/references` › Pre-2.0 root-relative spellings convert when a population is named), and SHALL then expand exactly as the qualified reference. Inside a saved metric's own expression a bare identifier SHALL keep naming a field or saved metric of the declaring dataset, recursively. Either expansion MUST be semantically identical to writing the saved expression inline.

#### Scenario: Bare reference equals inline formula
- WHEN a query with `population: "orders"` selects the metric `orders.aov`, and `aov` is saved as `sum(revenue) / count(*)` on `orders`
- THEN the generated SQL and executed values are identical to selecting `sum(orders.revenue) / count(orders.*)`, and the bare `aov` converts to `orders.aov` with the same result plus a deprecation warning

#### Scenario: Existing bare-name behavior is preserved
- WHEN the pre-existing saved-metric suites (root position, transforms, arithmetic, chained metrics, naming, type inheritance) run with every reference qualified by its dataset
- THEN every suite passes with values unchanged, and inside saved expressions bare names keep reading the declaring dataset

#### Scenario: A bare name converts in a filter and an order key
- **WHEN** a query with `population: "orders"` filters on `rev > 50` and orders by `rev`, `rev` saved on `orders` as `sum(amount)`
- **THEN** each converts to `orders.rev` with a deprecation warning and gives the same rows as the qualified reference
