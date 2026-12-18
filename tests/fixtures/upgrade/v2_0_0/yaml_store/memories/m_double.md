---
created_at: '2026-12-16T10:58:24.813285Z'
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
  version: 19
  whole_periods_only: false
version: 14
---
Doubled revenue by status.