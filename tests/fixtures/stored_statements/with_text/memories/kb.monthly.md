---
created_at: '2026-12-27T13:04:29.263480Z'
entities:
- query.emp
- query.emp.hiredate
- query.emp.sal
query:
  distinct_dimension_values: true
  metrics:
  - alias: total
    metric: SUM(emp.sal)
  population: emp
  population_inferred: false
  time_dimensions:
  - alias: m
    field: emp.hiredate
    granularity: month
  version: 26
  whole_periods_only: false
query_statement: SELECT date_trunc('month', emp.hiredate) AS m, SUM(emp.sal) AS total
  FROM emp GROUP BY 1
version: 20
---
Example: monthly