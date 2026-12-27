---
created_at: '2026-12-27T12:31:44.652199Z'
entities:
- query.emp
- query.emp.job
- query.emp.sal
query:
  dimensions:
  - emp.job
  distinct_dimension_values: true
  metrics:
  - alias: total
    metric: SUM(emp.sal)
  population: emp
  population_inferred: false
  version: 26
  whole_periods_only: false
version: 20
---
Example: payroll