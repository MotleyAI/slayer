---
created_at: '2026-12-27T13:04:30.163948Z'
entities:
- query.emp
- query.emp.job
- query.emp.sal
query:
  dimensions:
  - emp.job
  distinct_dimension_values: true
  extensions:
  - dataset: emp
    metrics:
    - expression: max(sal)
      name: top_sal
  metrics:
  - alias: t
    metric: AGG(emp.top_sal)
  population: emp
  population_inferred: false
  version: 26
  whole_periods_only: false
query_statement: 'WITH EXTEND emp (METRIC top_sal AS max(sal))

  SELECT emp.job, AGG(emp.top_sal) AS t FROM emp GROUP BY 1'
version: 20
---
Example: top_sal