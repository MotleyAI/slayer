---
created_at: '2026-12-16T10:58:38.757449Z'
entities:
- agg.orders
query:
  dimensions:
  - orders.status
  distinct_dimension_values: true
  metrics:
  - alias: m
    metric: metric(orders.amount)
  population: orders
  population_inferred: false
  version: 21
  whole_periods_only: false
version: 16
---
Doubled revenue by status.