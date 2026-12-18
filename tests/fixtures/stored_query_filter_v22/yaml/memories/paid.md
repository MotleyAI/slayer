---
created_at: '2026-12-15T10:36:55.455462Z'
entities:
- orders
query:
  dimensions:
  - orders.status
  distinct_dimension_values: true
  filter:
  - orders.status = 'paid'
  metrics:
  - sum(orders.amount)
  population: orders
  population_inferred: false
  version: 22
  whole_periods_only: false
version: 17
---
Paid orders by status.