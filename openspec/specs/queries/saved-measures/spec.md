# queries/saved-measures Specification

## Purpose
Defines how saved measures (`DatasetMetric`) are referenced from queries: bare-name resolution on the host model, dotted references to another model's saved measures with typed re-anchoring into the host's coordinate system, the positions where such references are legal, naming and metadata of the resulting columns, recursion and cycle limits, and the error contract for every illegal form.

## Requirements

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

### Requirement: Dotted cross-model resolution
A dotted reference whose join path resolves through the host's join graph and whose terminal segment matches a saved measure on the terminal model (`customers.aov` from an `orders`-rooted query) SHALL resolve by binding the target measure's formula in the target's frame and re-anchoring every reference into the host's coordinate system. Whenever the hand-written host-prefixed formula is itself legal, the result MUST be bound-tree-identical to it, so generated SQL, executed values, broadcast and association metadata, `to_many_handling` behavior, and warnings are all identical to that hand-written form. When the host-prefixed spelling revisits a model, the dotted reference composes (see "Saved measures compose across frames") and the hand-written spelling, taken as written (`queries/references` › A written route is taken as written), gives the same values.

#### Scenario: Dotted measure equals hand-expanded formula
- WHEN an `orders`-rooted query selects `customers.aov` (saved on `customers` as `sum(spend) / count(*)`) and an otherwise-identical query selects `sum(customers.spend) / count(customers.*)`
- THEN both produce identical SQL and identical executed values on SQLite and DuckDB

#### Scenario: Broadcast and strict semantics are inherited
- WHEN a dotted saved-measure reference expands to aggregates that broadcast over an unattributable dimension under `to_many_handling: "broadcast"`
- THEN the response carries the same broadcast warnings as the hand-expanded form, and with `to_many_handling: "error"` the query fails with the same error

#### Scenario: Composite, partitioned, and transform forms re-anchor
- WHEN the target's saved formula contains arithmetic, a `partition_by=` over target-local dimensions (including `[]`), or a transform such as `cumsum`, and the host query references it dotted
- THEN SQL and executed values match the hand-expanded equivalent, with transform time ordering taken from the host query's active time dimension

#### Scenario: Dotted measure inside transforms and arithmetic at the host
- WHEN a host measure formula wraps the dotted reference (`cumsum(customers.aov)`) or mixes it with local terms (`rev_total / customers.aov`)
- THEN the query executes with values matching the hand-expanded equivalent

#### Scenario: Dotted measure as a computed-dimension source
- WHEN a computed-dimension expression references a dotted saved measure in a form legal for aggregation-derived dimensions
- THEN the dimension behaves exactly as with the hand-expanded formula

#### Scenario: A composing measure equals its hand-written spelling
- WHEN `customers.latest_total` is saved as `sum(last_order.amount)` and an `orders`-rooted query selects `customer.latest_total`, while another selects `sum(customer.last_order.amount)`
- THEN both execute with the same values

### Requirement: Re-anchoring covers every reference kind
Re-anchoring SHALL apply to every reference kind in the saved formula: plain columns, star sources (`count(*)`), references crossing the target's own joins (nested paths), `partition_by` members, aggregation args/kwargs, and transform inputs. A measure-level column filter (`DatasetField.filter`) SHALL keep its owner-anchored meaning — it is interpreted relative to the model owning the filtered column, identically to the hand-expanded form. A self-qualified reference inside the saved formula (`customers.spend` written on `customers`) MUST NOT double-prefix.

#### Scenario: Nested-join references re-anchor
- WHEN a `customers` saved measure references `sum(regions.pop)` and an `orders`-rooted query references it dotted
- THEN it behaves exactly as `sum(customers.regions.pop)` written at the host, by SQL and executed values

#### Scenario: Column filters keep owner-anchored semantics
- WHEN the target's saved formula aggregates a column carrying a `filter` — one referencing owner-local columns and one crossing the owner's own join
- THEN SQL and executed values match the hand-expanded equivalent in both cases

### Requirement: Recursion, depth, and cycles
Expansion SHALL be recursive: the target measure may reference other saved measures on its model, and a host measure formula may contain dotted references. Expansion depth SHALL be bounded (configurable, default 32), and exceeding it SHALL raise a recursion-limit error naming the chain. A cyclic reference — same-model or cross-model — SHALL raise a cycle error naming the full chain of (model, measure) steps.

#### Scenario: Nested saved measure on the target
- WHEN `customers.aov_big` is saved as `aov * 2` and referenced dotted from an `orders`-rooted query
- THEN values match the fully hand-expanded formula

#### Scenario: Cross-model cycle errors with the chain
- WHEN a saved measure on model A references a dotted measure on model B whose expansion leads back to the measure on A
- THEN the query fails with a cycle error naming the (model, measure) chain

### Requirement: Naming and metadata of dotted references
An unaliased saved-metric reference SHALL surface under the key `<anchor>.<route>.<metric>`, its route canonically spelled and every name in its declared spelling, whatever case it is written in (`customers.aov` for `CUSTOMERS.AOV`), never prefixed by the population. An alias SHALL win and key as itself. The saved metric's declared `datatype` SHALL be inherited with the same precedence as before (query-level type, then saved type, then inference); its `label` and `description` SHALL be inherited with the same precedence (the query entry's, then the saved metric's, then `queries/column-metadata` inheritance). Format derives from the bound result exactly as for the hand-expanded form.

#### Scenario: Implicit name is the dotted path
- WHEN a query with `population: "orders"` selects `customers.aov` without an alias
- THEN the result column key is `customers.aov`, and an alias `x` makes it `x`

#### Scenario: Implicit name takes the declared spelling
- **WHEN** a query with `population: "orders"` selects `orders.CUSTOMERS.AOV` without an alias, and a stage on `orders` selects it too
- **THEN** the result column key is `orders.customers.aov`, and the stage names its column `customers__aov`

#### Scenario: Saved type is inherited
- WHEN the target saved metric declares an explicit `datatype`
- THEN the reference's result column carries that type unless the query entry overrides it

#### Scenario: Saved label and description are inherited
- **WHEN** a query with `population: "orders"` selects `customers.aov`, saved with the label "AOV" and the description "Average order value", once bare and once as `{"metric": "customers.aov", "alias": "x", "label": "Mean order"}`
- **THEN** `customers.aov` is labelled "AOV", `x` is labelled "Mean order", and both carry the description "Average order value"

### Requirement: Saved measures on query-backed models fail closed
A query-backed model (non-empty `source_queries`) SHALL reject directly-declared `metrics` at validation time with an error naming the remedy (declare the measure in the backing query's final stage, or supply it via a `DatasetExtension`). Measures supplied by a `DatasetExtension` over a query-backed base SHALL keep working, bare and dotted alike. This is BREAKING for stored models carrying such measures; they were silently dropped before and never took effect.

#### Scenario: Direct measures on a query-backed model are rejected
- WHEN a model with non-empty `source_queries` declares a `metrics` list
- THEN model validation fails with an error naming the model and the remedy

#### Scenario: Extension-supplied measures over a query-backed base work
- WHEN a `DatasetExtension` over a query-backed base adds a saved measure and a query references it
- THEN the reference resolves and executes correctly

### Requirement: Unresolvable dotted names name both namespaces
A dotted reference whose terminal segment matches neither a column nor a saved measure on the terminal model SHALL fail with an error that names the terminal model, lists or suggests close matches from both its columns and its saved measures, compared ignoring letter case, and never suggests an aggregation suffix for a name that is not a column.

#### Scenario: Neither column nor measure
- WHEN a query references `customers.typo` and `typo` matches nothing on `customers`
- THEN the error names `customers`, mentions both namespaces, and offers close-match suggestions where available

#### Scenario: A close match of another case
- **WHEN** a query references `customers.REGON` and `customers` has the field `region`
- **THEN** the error suggests `region`

### Requirement: Saved measures compose across frames
A dotted saved measure's formula SHALL be bound in its declaring model's frame and then composed onto the
host's path. A reference in that formula that reaches a model already on the host-to-target chain SHALL
denote a separate occurrence of that model — never a revisit — and SHALL be evaluated, homed and attributed
exactly like any other cross-model aggregate. A formula that revisits a model within its own frame SHALL
still be refused with the circular error.

#### Scenario: A measure crossing back to the host is attributed per host cell
- **WHEN** `orders` joins `customers` by the many-to-one edge `customer`, `customers.order_total` is saved as
  `sum(customer.amount)` (the reverse traversal reaching the customer's orders), the data holds orders `11`
  (amount `10`) and `12` (amount `20`) of customer `ann` and order `21` (amount `5`) of customer `bob`, and an
  `orders`-rooted query selects the dimension `customer.name` and the measure `customer.order_total`
- **THEN** the rows are `ann → 30` and `bob → 5`, with no broadcast warning

#### Scenario: An unattributable host dimension broadcasts or associates
- **WHEN** the same measure is selected with the dimension `id` instead
- **THEN** under `to_many_handling: "broadcast"` every row carries `35` with the broadcast warning, and omitting
  the mode or in associate mode the rows are `11 → 30`, `12 → 30` and `21 → 5`

#### Scenario: A measure through a pointer back to the host composes
- **WHEN** `customers` also joins `orders` by the many-to-one edge `last_order` (ann's latest order is `12`,
  bob's is `21`), `customers.latest_total` is saved as `sum(last_order.amount)`, and the query selects the
  dimension `customer.name` in associate mode
- **THEN** the rows are `ann → 20` and `bob → 5`

#### Scenario: A formula revisiting within its own frame is refused
- **WHEN** `customers.bad` is saved as `count(last_order.customer.id)` and any query references it
- **THEN** the query fails with the circular error naming the hop `customer` and the revisited `customers`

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

#### Scenario: A saved measure inside an aggregation source beside another model's aggregate in a root-less query
- **WHEN** on Appendix B.1 data a query with no population and the dimension `customers.region` selects `max(orders.total_revenue + count(distinct customers.customer_id))`, `max(AGG(orders.total_revenue) + count(distinct customers.customer_id))` or `max(revenue_per_customer)`, and another query writes the formula out in place of the reference
- **THEN** each pair returns the same rows, values and `row_sources`, including `NORTH`, a region whose customers have no orders, with NULL

#### Scenario: A saved measure inside an aggregation source beside another model's aggregate on the spine
- **WHEN** `orders.rev` is saved as `sum(amount)`, and a spine query with no population, the dimension `customers.region` and the spine month over February to March 2025 selects `sum(coalesce(orders.rev, 0) + coalesce(sum(returns.amount), 0))`, while another writes `sum(orders.amount)` in place of `orders.rev`
- **THEN** both return the same rows and values, region `S` included, and both report `row_sources` `orders` and `returns`
