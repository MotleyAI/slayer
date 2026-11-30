## ADDED Requirements

### Requirement: A metric homed in one group of a product anchor broadcasts across the other groups

In a query omitting `population` whose dimension anchor is a product (Dimension-determined default) and whose
`to_many_handling` is not `error`, an aggregate
whose home reaches by a join path only the dimensions of one group, and the time spine through its own axis, SHALL
have its cells on those dimensions, and they SHALL extend to every cell of the dimension anchor agreeing with them
there (Rows of an inferred query are the row supply). A metric whose aggregates are all homed in one group SHALL
return the rows of the same query without the other groups' dimensions, each paired with every cell of the other
groups' anchors and carrying its value there. Under `error` the query SHALL fail as `queries/unrelated-datasets` ›
Product-anchor metrics resolve the other groups' dimensions per mode requires.
A re-aggregation with a `window=` of its own or a written `partition_by=` on it or on an aggregate in its operand,
and one whose operand reads more than one group, SHALL instead fail with `UnrelatedDatasetError` in every order of
the dimension groups (until DEV-2540).
The rows and values SHALL NOT depend
on the order in which the query
lists its dimension groups. A field filter reading one group SHALL restrict the homes of another group only as
`queries/unrelated-datasets` › Filters across a product hop are one-sided associations requires. A query naming
`population` SHALL keep refusing a dimension of a dataset no join path reaches from it
(`queries/unrelated-datasets` › Other row-level reads across a product hop fail closed).

The scenarios run on SQLite and DuckDB over the seed of Rows of an inferred query are the row supply, where
`tickets(ticket_id PK, priority)` holds T1 high, T2 low, T3 low. The **promos variant** adds
`promos(promo_id PK, channel)` P1 web, P2 store, with no join path to any other dataset. No query below names
`population` unless stated.

#### Scenario: A count homed in the first group broadcasts across the second

- **WHEN** a query groups by `customers.region` and `tickets.priority` and measures `customers.customer_count`
- **THEN** the rows are EAST 2, NORTH 1 and WEST 1, each once for `high` and once for `low`; the population is
  `customers × tickets` and the row sources are `customers` and `tickets`

#### Scenario: A metric reaching the first group through a join supplies only its own regions

- **WHEN** the query measures `sum(orders.amount)` instead
- **THEN** the rows are EAST 350 and WEST 300, each for `high` and for `low`, and there is no NORTH row

#### Scenario: The order of the dimension groups does not matter

- **WHEN** each of the two queries above lists `tickets.priority` before `customers.region`
- **THEN** it returns the same rows and values

#### Scenario: A product anchor on the spine keeps each home's buckets

- **WHEN** the queries above, and one measuring `customers.customer_count / orders.total_revenue`, add the time
  dimension `time_spine.timestamp` at month with `date_range: ["2025-01-01", "2025-02-28"]`
- **THEN** each returns the rows of the same query without `tickets.priority`, each paired with `high` and with
  `low` and carrying its value there: for `customers.customer_count` (EAST, January) 2, (EAST, February) 1,
  (WEST, January) 0 and (WEST, February) 1; for `sum(orders.amount)` (EAST, January) 150, (EAST, February) 200,
  (WEST, January) NULL and (WEST, February) 300

#### Scenario: Filters on either group

- **WHEN** the `customers.customer_count` query filters `tickets.priority = 'high'`, and separately
  `customers.segment = 'retail'`, and separately `tickets.priority = 'urgent'`
- **THEN** the first returns EAST 2, NORTH 1 and WEST 1, each for `high` only; the second EAST 1, NORTH 1 and
  WEST 1, each for `high` and for `low`; the third returns no rows

#### Scenario: Metrics of both groups, alone and combined

- **WHEN** the query measures `customers.customer_count` and `tickets.ticket_count`, and another measures
  `customers.customer_count / tickets.ticket_count`
- **THEN** the first returns each region's customer count beside each priority's ticket count (`high` 1, `low` 2)
  in all six rows; the second returns EAST `high` 2 and `low` 1, NORTH `high` 1 and `low` 0.5, WEST `high` 1 and
  `low` 0.5

#### Scenario: Three unconnected groups

- **WHEN** over the promos variant a query groups by `customers.region`, `tickets.priority` and `promos.channel` and
  measures `customers.customer_count`
- **THEN** the twelve rows pair every region with every priority and every channel, each carrying the region's count

#### Scenario: A named population still refuses the other group's dimension

- **WHEN** the first query names `population: customers`
- **THEN** it fails with the typed error naming `tickets`, `tickets.priority`, `customers` and the aggregate remedy
