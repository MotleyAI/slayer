---
created_at: '2026-12-27T13:04:26.128404Z'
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
query_statement: '-- payroll by job

  SELECT  emp.job, SUM(emp.sal) AS total

  FROM emp

  GROUP BY 1'
version: 20
---
Example: payroll