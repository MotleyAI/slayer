## ADDED Requirements

### Requirement: A measure-level window's PARTITION BY may be relative

A window with an aggregate-valued operand SHALL accept `PARTITION BY plus(k, …)` or `PARTITION BY except(k, …)` as its whole partition list, partitioning by its context grain (`queries/partitioned-aggregates` › A relative partition_by is the context grain with keys added or removed) with the keys added or removed; the resolved keys SHALL obey every rule an absolute partition list obeys. A row-level window — in a dataset field, a field's `filter`, a dataset filter or a query — SHALL refuse a relative partition list with a typed error. A relative form inside a longer partition list SHALL be refused with a typed error.

#### Scenario: A running total per everything but the month
- **WHEN** on the spine seed a query by `customers.region` with the time dimension `orders.order_date` at month selects `SUM(SUM(orders.amount)) OVER (PARTITION BY except(orders.order_date) ORDER BY date_trunc('month', orders.order_date) ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)`
- **THEN** N reads 100 in January and 170 in February, and S 50 in January

#### Scenario: The same saved window adapts to a coarser query
- **WHEN** the dataset `orders` saves that window as a metric and a query by month only reads it
- **THEN** January reads 150 and February 220

#### Scenario: A row-level window refuses a relative partition
- **WHEN** a query lists the dimension `ROW_NUMBER() OVER (PARTITION BY except(orders.id) ORDER BY orders.order_date)`, and a dataset saves a field with that expression
- **THEN** both fail with the typed error naming the relative partition
