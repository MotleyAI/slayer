## MODIFIED Requirements

### Requirement: An aggregation binds from its own anchor
An aggregation's source SHALL be bound from its **source anchor**, never through the query's
population (semantics Axiom 2.6): the dataset its source's references are anchored at when they
share one anchor; when they are anchored apart, the closest dataset determining every leaf's
anchor over provably to-one hops — a candidate is closest when every candidate it determines
determines it back. Several closest candidates — one-to-one twins, which determine each other,
included — SHALL fail with the typed ambiguity error of `queries/references`, naming one
explicit single-anchor spelling per candidate, ordered by canonical dataset name, each in its
declared case; no candidate SHALL fail with the input-safety error naming the leaf and the hop.
The aggregation's parameters, definition defaults, `FILTER (WHERE …)` and ranking key SHALL be
bound from the same anchor, and its home resolved from there per › Home dataset of a row-level
aggregation source. Its producer SHALL be rooted at its home, read its grain dimensions and the
filter conjuncts restricting it from that home (`queries/references`), associate per home row
inside the home's own join tree — a keyless home's rows told apart by a per-query row number and a
list child's by its parent and element — and meet the result only on grain values, NULL-safely,
never on a key of the population. A saved metric's definition SHALL be bound from the dataset that
declares it, as a reference anchored there. No value or refusal of an aggregation SHALL depend on
the population's routes, on which dataset hosts an inferred stage, on sibling measures, or on the
order in which the query writes its entries. The time spine SHALL stay a spine query's row source,
producers only attaching to its grain.

#### Scenario: A named population with two routes to the anchor
- **WHEN** `orders → customers → regions`, `regions → managers` and `orders → managers` are
  many-to-one, and a query with `population: "regions"` groups by `regions.name` and measures
  `orders.total_revenue`, and again with the same aggregate as a filter, an order key, a computed
  dimension with `partition_by=[regions.name]`, and an attached parameter
- **THEN** each answers North 150 and South 300 in its position, the source binding from `orders`

#### Scenario: A metric written through another anchor binds from that anchor
- **WHEN** over the seed of `queries/population` › Rows of an inferred query are the row supply, a
  query without a population groups by `customers.region` and measures `sum(customers.orders.amount)`,
  then beside `returns.total_returns`, then with no dimension
- **THEN** it answers EAST 350 and WEST 300; beside the returns it adds NORTH with NULL and 10; with
  no dimension it answers one row, 650 — the home `orders` reached along the source's written path

#### Scenario: A saved metric bound through a host with two routes to its home
- **WHEN** `store_sales` and `store_returns` each relate many-to-one to `item` and to `date_dim`, and
  a query without a population groups by `item.brand` and `date_dim.year` and measures
  `store_sales.total_sales` and `store_returns.total_returns`
- **THEN** it answers Acme 2023 125/10, Acme 2024 200/NULL and Beta 2024 90/5, each saved metric
  bound from the dataset declaring it

#### Scenario: Leaves anchored apart meet at the smallest determining dataset
- **WHEN** `order_lines → orders → customers` and `order_lines → products` are many-to-one, and
  `sum(customers.discount * products.price)` is measured with `population: "customers"`, with
  `population: "products"` and without a population
- **THEN** it is homed on `order_lines`, the closest dataset determining both leaves, each line
  counted once, with the same value per cell in all three queries

#### Scenario: Tied minimal datasets are refused
- **WHEN** `orders` and `tickets` each relate many-to-one to `customers` and to `managers`, and a query
  with `population: "orders"` measures `sum(customers.discount * managers.bonus)`
- **THEN** it fails with the ambiguity error naming `orders.customers.discount * orders.managers.bonus`
  and `tickets.customers.discount * tickets.managers.bonus`, and the first spelling executes

#### Scenario: Unconnected anchors are refused
- **WHEN** an aggregation's source reads `orders.amount * tickets.weight` and no join path connects
  `orders` and `tickets`
- **THEN** it fails with the input-safety error, never as a product of the two datasets

#### Scenario: Ranked and filtered aggregations bind from their anchor
- **WHEN** with the two-route schema above, a query with `population: "regions"` groups by
  `regions.name` and measures `last(orders.amount, orders.ordered_at)` and
  `sum(orders.amount) FILTER (WHERE orders.amount > 60)`
- **THEN** both bind from `orders`, the ordering key and the filter read from the home, with the
  values of the same aggregations without a population

#### Scenario: A spine query keeps its spine rows
- **WHEN** with the two-route schema, a query with `population: "regions"` groups by a monthly
  `time_spine.timestamp` bounded over a range with an empty month and by `regions.name`, and measures
  `orders.total_revenue`
- **THEN** every month appears for every region, the empty month carrying NULL, the source binding
  from `orders`

#### Scenario: The order of metrics never changes a value
- **WHEN** an inferred query measures `orders.total_revenue`, `returns.total_returns` and a
  re-aggregation, in each order
- **THEN** every order returns the same rows and values

#### Scenario: A source whose closest candidates neither determine each other is refused under every population
- **WHEN** `a → x`, `a → y`, `b → p → x` and `b → q → y` are many-to-one, and
  `count_distinct(x.v || '-' || y.w)` is measured without a population, with `population: "a"` and
  with `population: "b"`
- **THEN** each fails with the ambiguity error naming the spellings from `a` and from `b`, though `a`
  reaches the leaves in fewer hops, and the spelling from `a` executes

#### Scenario: One-to-one twins as source candidates are refused as ambiguous
- **WHEN** `u → v` is one-to-one and `sum(u.a * v.b)` is measured
- **THEN** it fails with the ambiguity error naming the spellings from `u` and from `v`, not the
  input-safety error

#### Scenario: An unproven hop never makes a source candidate
- **WHEN** `orders` joins `customers` by a relationship with no declared cardinality and no covering
  unique key, `orders → products` is many-to-one, and `sum(customers.discount * products.price)` is
  measured
- **THEN** `orders` is not a candidate and the source fails with the input-safety error, though the
  same relationship lets `orders` determine `customers` for the dimension anchor
