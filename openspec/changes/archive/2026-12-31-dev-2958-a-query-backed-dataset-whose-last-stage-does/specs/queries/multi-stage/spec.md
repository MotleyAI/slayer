## MODIFIED Requirements

### Requirement: Inherited edges re-derive their cardinality from the stage grain
An inherited edge's arity SHALL be judged per direction. The target side SHALL keep the
source edge's arity in that direction (its declared cardinality, or structural proof on the
target). The stage side SHALL be "one" exactly when the stage is provably unique on the
inherited key columns — they cover one of the stage's keys: a single-column grain equal to
the key, a composite grain the key columns fully cover, or a key a raw-row stage derives
(`models/join-cardinality` › Stage outputs carry their provable uniqueness) — and "many"
otherwise. When the
source edge declares a cardinality, the inherited edge SHALL declare the composition of
the two sides; otherwise it SHALL declare none and structural proofs decide.

#### Scenario: Grouping by the key makes the edge one-to-one
- **WHEN** a stage grouped by `orders.customer_id` inherits the many-to-one `orders` → `customers` edge
- **THEN** the inherited edge is one-to-one: a `customers`-rooted query reading the stage's metric through it gets exact per-customer values with no broadcast warning

#### Scenario: A grain wider than the key keeps the stage side many
- **WHEN** a stage grouped by `customer_id` and `status` inherits that edge
- **THEN** the stage side is many: a metric of the stage read from `customers` follows the to-many rules

#### Scenario: A raw-row stage keeps the stage side many
- **WHEN** a raw-row stage (`distinct_dimension_values: false`) over `orders` projects `customer_id`, no key of `orders`
- **THEN** the inherited edge's stage side is many

#### Scenario: A raw-row stage showing a key makes the edge one-to-one
- **WHEN** `profiles` has primary key `[customer_id]` and a many-to-one edge to `customers` on it, and a raw-row stage over `profiles` projects `customer_id` and `bio`
- **THEN** the inherited edge is one-to-one: a `customers`-rooted query reading the stage's `bio` through it gets each customer's value with no broadcast warning

#### Scenario: Any key of the stage is read
- **WHEN** a raw-row stage over `people` (primary key `[id]`, unique key `[email]` declared `not_null`) projects both, and `people` has an edge to `accounts` on `email`
- **THEN** the inherited edge's stage side is one

### Requirement: A stage is read as the dataset its schema defines
A stage read by a later stage SHALL bind as the dataset its schema defines — its output
columns, its grain, its inherited edges and, for a saved query-backed model, its declared
relationships — through the same scope as any stored dataset. The grain SHALL be a key of
that dataset: a single-column grain is a key, a composite grain a key set. A raw-row stage's
derived keys (`models/join-cardinality` › Stage outputs carry their provable uniqueness)
SHALL be keys of that dataset too. Every reading of
a stage — binding, Ossie steps, to-one proofs and population inference, a stored
query-backed model's final stage included — SHALL see the same keys and the same inherited
edges, so the same edge has the same steps however it is declared. Reading a stage that
inherits no edge SHALL behave as before, except that a dotted reference that no edge or
route resolves SHALL fail with the error a stored dataset gives — its suggestion naming
the stage's flat column when the reference's tokens joined with `__` name one — and
short-form routing SHALL apply from the stage. List-element references (`L.value`, `L.*`), stale flat spellings, the
root qualifier and time-dimension re-bucketing SHALL behave as they did against the
stage's flat schema.

#### Scenario: An edge-less stage reads as before
- **WHEN** a later stage reads a stage that inherits no edge by flat names, list elements, a stale flat spelling and a re-bucketed time dimension
- **THEN** results and result keys equal those before this change

#### Scenario: A dotted spelling of a flattened stage column
- **WHEN** a later stage reads stage `s`, which projects `customers.region` but not a key of `customers`, and selects `customers.region`
- **THEN** it fails with a typed error whose suggestion names `customers__region` first

#### Scenario: An inherited edge repeated in an extension changes nothing
- **WHEN** stage `s` groups `orders` by `customer_id` only, and a query without `population` reads `s.customer_id` and `customers.region` as raw rows, once relying on the edge `s` inherits to `customers` and once also declaring that edge in an extension on `s` with no cardinality
- **THEN** both are refused with the same population-inference tie error naming `s` and `customers`: the edge is one-to-one, so each determines the other

#### Scenario: An extension edge without cardinality on a stage's grain steps both ways
- **WHEN** a query's extension declares a relationship with no cardinality from stage `s`, grouped by `customer_id` only, to `customers` on `customer_id` → `id`
- **THEN** the relationship steps from `s` to `customers` and from `customers` to `s`, since its keys are a key of each side

#### Scenario: A raw-row stage's derived key is read by every reader
- **WHEN** a raw-row stage shows `customers.id` and `customers.tier`
- **THEN** the dataset it is read as — by binding and by population inference alike, and as a stored query-backed model's final stage — has `id` as a unique key and no primary key

#### Scenario: A grain with a time dimension is a key set
- **WHEN** a stage groups `orders` by `customer_id` and the month of `created_at`
- **THEN** the dataset it is read as — by binding and by population inference alike — has the two columns together as a key set, and neither column alone as a key

#### Scenario: A stored query-backed model's inherited edges are read by inference
- **WHEN** a stored query-backed model `pc` groups `orders` by `customer_id`, and a query without `population` reads `pc.customer_id` and `customers.region` as raw rows
- **THEN** inference reads `pc` with its inherited one-to-one edge to `customers`, as the same query with `population: "pc"` binds it, and refuses the query with the tie error naming `pc` and `customers` rather than reporting no join path
