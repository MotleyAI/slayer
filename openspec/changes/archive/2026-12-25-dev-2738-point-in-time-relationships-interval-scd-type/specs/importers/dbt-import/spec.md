## ADDED Requirements

### Requirement: dbt validity windows import as range keys and interval relationships

A semantic model with a `natural` entity and two time dimensions carrying `validity_params` (`is_start`, `is_end`)
SHALL import with a range key: `key` the natural entity's field, `start` and `end` the two dimensions, the end
exclusive, not contiguous. Each `foreign` entity of another semantic model that names the natural entity SHALL import
as a relationship to it on the entity's key with the condition that the referring model's aggregation time dimension
is at or after the start and, where the end is not NULL, before it. A referring model with no aggregation time
dimension, or whose measures use different ones, SHALL import without that relationship, with a report naming the
model, the entity and the reason. A model with `validity_params` and no natural entity SHALL import its dimensions and
no range key, with a report.

#### Scenario: A validity window and a referring model

- **WHEN** `tier_history` has natural entity `customer` (`expr: customer_id`) and dimensions `valid_from`
  (`is_start`) and `valid_to` (`is_end`), and `orders` has foreign entity `customer` and
  `defaults.agg_time_dimension: order_date`
- **THEN** `tier_history` imports with the range key `{key: [customer_id], start: valid_from, end: valid_to}`,
  `orders` imports with a many-to-one relationship to it whose condition tests `order_date` against that range, and
  grouping `orders`' revenue by the tier counts each order under the tier valid at its order date, an order after the
  last version's start with a NULL end included

#### Scenario: No aggregation time dimension

- **WHEN** `orders` declares no `agg_time_dimension` on its defaults or its measures
- **THEN** `orders` imports with no relationship to `tier_history`, and the report names `orders`, `customer` and the
  missing aggregation time dimension

#### Scenario: Measures with different aggregation time dimensions

- **WHEN** `orders` has measures aggregating on `order_date` and on `shipped_date`
- **THEN** `orders` imports with no relationship to `tier_history`, and the report names both dimensions

#### Scenario: Validity dimensions without a natural entity

- **WHEN** a semantic model has both validity dimensions and no natural entity
- **THEN** it imports with both dimensions and no range key, and the report says the window was not imported
