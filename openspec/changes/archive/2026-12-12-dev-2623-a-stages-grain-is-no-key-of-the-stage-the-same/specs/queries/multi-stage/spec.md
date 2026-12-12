## MODIFIED Requirements

### Requirement: A stage is read as the dataset its schema defines
A stage read by a later stage SHALL bind as the dataset its schema defines — its output
columns, its grain, its inherited edges and, for a saved query-backed model, its declared
relationships — through the same scope as any stored dataset. The grain SHALL be a key of
that dataset: a single-column grain is a key, a composite grain a key set. Every reading of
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

#### Scenario: A grain with a time dimension is a key set
- **WHEN** a stage groups `orders` by `customer_id` and the month of `created_at`
- **THEN** the dataset it is read as — by binding and by population inference alike — has the two columns together as a key set, and neither column alone as a key

#### Scenario: A stored query-backed model's inherited edges are read by inference
- **WHEN** a stored query-backed model `pc` groups `orders` by `customer_id`, and a query without `population` reads `pc.customer_id` and `customers.region` as raw rows
- **THEN** inference reads `pc` with its inherited one-to-one edge to `customers`, as the same query with `population: "pc"` binds it, and refuses the query with the tie error naming `pc` and `customers` rather than reporting no join path
