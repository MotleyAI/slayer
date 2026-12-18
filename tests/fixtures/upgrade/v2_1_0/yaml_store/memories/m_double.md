---
created_at: '2026-12-16T11:15:21.205427Z'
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
  version: 20
  whole_periods_only: false
version: 15
---
Doubled revenue by status.