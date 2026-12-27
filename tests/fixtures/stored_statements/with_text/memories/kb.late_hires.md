---
created_at: '2026-12-27T13:04:29.683962Z'
entities:
- query.emp
- query.emp.job
- query.emp.sal
- query.emp.hiredate
query:
  dimensions:
  - emp.job
  distinct_dimension_values: true
  filters:
  - emp.hiredate > DATE '1981-06-01'
  metrics:
  - alias: total
    metric: SUM(emp.sal)
  population: emp
  population_inferred: false
  version: 26
  whole_periods_only: false
query_statement: SELECT emp.job, SUM(emp.sal) AS total FROM emp WHERE emp.hiredate
  > DATE '1981-06-01' GROUP BY 1
version: 20
---
Example: late_hires