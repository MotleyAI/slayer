## MODIFIED Requirements

### Requirement: Structurally identical producers render once
When several consumed aggregates resolve to the same producer — same source and root, same effective grain (a grain the aggregate takes by default is the same as its bare spelling, at the top level or as an operand; a written grain keeps its own), same normalized aggregate set including per-measure filters and ranking/window kernel context, the same inherited row-filter context, and recursively identical nested producers (a producer whose sub-plan embeds other producers matches only one whose embedded producers are identical by this same rule) — the query SHALL compute that producer once and attach it at every consuming position: across both attach phases (dimension and measure roles) and across nesting scopes, including a producer consumed both at the top level and inside another producer's sub-plan. Producers that differ in any part of that specification — a different inherited filter, a different frame-bound rewrite of the rows the producer reads, a different window duration, measure-level filter, ranking column, or a differing nested sub-plan producer — MUST stay separate; a moved frame that restricts none of a producer's rows leaves it the same producer. Sharing a producer MUST NOT change, duplicate, or drop any response warning: each warning surfaces once per semantic event regardless of how many scopes consume the producer.

#### Scenario: Same aggregate in both roles shares one producer
- WHEN the same partitioned aggregate appears inside a computed dimension and as a selected measure
- THEN the emitted SQL contains a single producer relation for it, with both roles' values correct

#### Scenario: Different producer inputs stay separate
- WHEN two aggregations differ in window duration, in a measure-level filter, or in an explicit ranking column
- THEN they render as separate producers and each value is correct

#### Scenario: A producer shared between a nested sub-plan and the top level renders once
- WHEN a query groups by a dimension banding `sum(amount, partition_by=city)` and selects `sum(amount, window='1y')`, so the city-total producer is needed by both the base's computed dimension and the windowed producer's sub-plan
- THEN the emitted SQL contains exactly one city-total producer relation, referenced from both scopes, with executed values unchanged

#### Scenario: Differing inherited filter context prevents merging
- WHEN two structurally identical aggregates are consumed in scopes that inherit different row-filter conjuncts into their producers
- THEN each scope keeps its own producer relation and each consumer's executed values are correct

#### Scenario: Consumers at different depths keep their own attach coordinates
- WHEN one shared producer is consumed at two nesting depths whose attach join keys differ in coordinates
- THEN each consumer joins the shared relation on its own keys and both executed values are correct

#### Scenario: A shared producer's warning surfaces once
- WHEN a producer that triggers a broadcast warning or a `semi_join_pushed` entry is consumed from two scopes
- THEN the response carries that warning or entry exactly once per semantic event

#### Scenario: An aggregate and the same aggregate as a transform operand share one producer
- WHEN a query over `customers` by `customers.region` and the month of `orders.order_date` selects `count(customers.id)` and `first(count(customers.id))`
- THEN the query plans one producer for `count(customers.id)`, the emitted SQL holds one relation with its body, and both values are unchanged

#### Scenario: A grain written equal to the default grain keeps its own producer
- WHEN a query selects a cross-dataset aggregate both bare and with `partition_by=` naming exactly the query's dimensions
- THEN the written spelling keeps its own producer, the emitted SQL holds no two relations with one definition, and both values are unchanged

#### Scenario: A ranked or windowed aggregate keeps its own grain
- WHEN a query selects a `first`/`last`, a `rank`-family or a windowed aggregate both bare and as an operand
- THEN each executed value is unchanged and the emitted SQL holds one relation per distinct producer body

#### Scenario: An axis-free producer under time_shift is the in-frame producer
- WHEN a spine query by month filters on `orders.amount > 2 * avg(orders.amount, partition_by=orders.customer_id)` and selects a `time_shift` whose moved frame restricts none of that average's rows
- THEN the query plans one producer for the average, the emitted SQL holds one relation with its body, and every value is unchanged

#### Scenario: A producer whose rows the moved frame restricts stays separate
- WHEN a `time_shift`'s moved frame restricts the rows a producer reads — through its domain, a filter, a window or the spine buckets it groups by
- THEN the shifted and in-frame producers stay separate and each value is correct
