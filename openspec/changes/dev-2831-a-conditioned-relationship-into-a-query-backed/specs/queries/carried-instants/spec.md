## ADDED Requirements

### Requirement: An interval hop into a query-backed dataset carries its instant

An interval hop whose target is a query-backed dataset SHALL carry its instant as an interval hop into a table-backed
dataset does: a later relationship on the path whose condition uses `as_of()` SHALL read it, and the reference SHALL
return the rows it returns when the hop's target is a table-backed dataset holding the same rows.

#### Scenario: as_of() after a hop into a query-backed dataset

- **WHEN** `ph_qb` is backed by a query over `plan_history` showing `customer_id`, `plan_id`, `valid_from` and
  `valid_to`, declares the range key on `customer_id` and a relationship `plan_in_effect` to `plans` on `plan_id` with
  condition `as_of() >= plan_in_effect.valid_from and (plan_in_effect.valid_to is null or as_of() <
  plan_in_effect.valid_to)`, `orders.plan_at_sale` joins `ph_qb` with the interval condition on `order_date`, and a
  query groups `sum(orders.amount)` by `orders.plan_at_sale.plan_in_effect.name`
- **THEN** it returns Basic 140, Basic+ 50, Pro 500 and 60 under no plan, as the same path through `plan_history` does

#### Scenario: A filter through the carried instant

- **WHEN** the same query instead filters `orders.plan_at_sale.plan_in_effect.name = 'Pro'` with no dimension
- **THEN** it returns 500

#### Scenario: However the query-backed dataset is stored

- **WHEN** `ph_qb` is stored with its output columns, or without them
- **THEN** both scenarios above return the same rows
