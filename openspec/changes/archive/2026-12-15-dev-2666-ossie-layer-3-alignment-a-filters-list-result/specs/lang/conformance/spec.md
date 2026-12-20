## MODIFIED Requirements

### Requirement: The default conformance reads WHERE and HAVING as one filter
Under `slayer`, a `WHERE` or `HAVING` predicate that reads a measure, an `AGG` call or an aggregate SHALL be
accepted in either clause and SHALL filter as a native query's `filters` holding that predicate does
(`queries/semantics`): a predicate over row values restricts rows before aggregation, one over aggregated
values restricts groups after it, and one typed as neither fails with the native typing error.

#### Scenario: A measure in WHERE
- **WHEN** `SELECT job, AGG(sum_sal) AS sum_sal FROM scott_model.emp WHERE emp_count > 2 GROUP BY job ORDER BY sum_sal DESC` runs under `slayer`
- **THEN** it returns `(MANAGER, 8275.00)`, `(SALESMAN, 5600.00)`, `(CLERK, 4150.00)`

#### Scenario: An aggregate in WHERE
- **WHEN** `SELECT job FROM scott_model.emp WHERE AGG(emp_count) > 2 AND deptno = 30 GROUP BY job ORDER BY job` runs under `slayer`
- **THEN** rows are restricted to department 30 first and groups to those with more than two employees after: it returns `SALESMAN`
