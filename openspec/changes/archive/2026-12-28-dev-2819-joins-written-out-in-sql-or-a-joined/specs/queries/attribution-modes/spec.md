## ADDED Requirements

### Requirement: Error mode refuses an aggregation over rows a join may have repeated
Under `to_many_handling: "error"`, a query or statement that would carry a `repeated_rows` warning
(`queries/joined-relations` › An aggregation over rows a join may have repeated is warned) SHALL fail with a typed
error holding what the warning holds: the aggregation, its place, the alias and the join, and the fix, in the language
the query was written in. An aggregation the warning skips SHALL run.

#### Scenario: A naked sum over a join
- **WHEN** `SELECT SUM(m.sal) AS naive FROM scott_model.emp e JOIN scott_model.emp m ON e.mgr = m.empno WITH (to_many_handling = 'error')` runs under `slayer`
- **THEN** it fails with the typed error naming `SUM(m.sal)`, the select item `naive`, the join to `e`, and the fix `AGG(SUM(m.sal))`

#### Scenario: The fix runs
- **WHEN** `SELECT m.job, AGG(SUM(m.sal)) AS s, MAX(m.sal) AS top FROM scott_model.emp e JOIN scott_model.emp m ON e.mgr = m.empno GROUP BY m.job ORDER BY m.job WITH (to_many_handling = 'error')` runs under `slayer`
- **THEN** it returns `(ANALYST, 6000.00, 3000.00)`, `(MANAGER, 8275.00, 2975.00)`, `(PRESIDENT, 5000.00, 5000.00)`

#### Scenario: A query object over a joined stage
- **WHEN** a raw-row stage lists `m.sal` (as `m_sal`) of the `inner` self-join `emp e` to `emp m` on `e.mgr = m.empno`, and the next query object selects `sum(s.m_sal)` under `to_many_handling: "error"`
- **THEN** it fails with the typed error naming `sum(s.m_sal)`, alias `m` and the join
