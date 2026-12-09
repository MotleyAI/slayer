## ADDED Requirements

### Requirement: The default conformance reads an ordinary aggregate over a measure as the native query does
Under `slayer`, an ordinary aggregate whose argument is a measure column of a relation — `SUM(sum_sal)`,
`MAX(avg_sal)` — SHALL be accepted in every clause that accepts an aggregate, and SHALL mean what the native metric
`<aggregate>(<dataset>.<metric>)` means (`queries/semantics`). One the native query refuses SHALL fail with the native
error. Under `ossie-l2` it SHALL be refused with the typed error naming the aggregate and its clause, with the hint to
write `AGG(<measure>)`, before any database is read. `AGG` of a field, and an aggregate whose argument holds an
aggregate or an `AGG` call, stay refused as `lang/measures` and `lang/statements` require.

#### Scenario: A sum over a measure
- **WHEN** `SELECT deptno, SUM(sum_sal) AS s FROM scott_model.emp GROUP BY deptno ORDER BY deptno` runs under `slayer`
- **THEN** it returns what the native query with population `emp`, dimension `emp.deptno` and metric `sum(emp.sum_sal)` returns: `(10, 8750.00)`, `(20, 10875.00)`, `(30, 9400.00)`

#### Scenario: Refused under ossie-l2
- **WHEN** the same statement runs under `ossie-l2`
- **THEN** it fails with the typed error naming `SUM(sum_sal)`, with the hint `AGG(sum_sal)`

### Requirement: A bound positional placeholder is a literal under every conformance
A positional placeholder (`lang/statements`) bound to a value SHALL be accepted under `slayer` and under `ossie-l2`
wherever a literal of the value's type is. A `{name}` placeholder stays a `slayer` reading.

#### Scenario: A positional value under ossie-l2
- **WHEN** `SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp WHERE deptno = $1 GROUP BY deptno` runs under `ossie-l2` with the value `10`
- **THEN** it returns `(10, 8750.00)`
