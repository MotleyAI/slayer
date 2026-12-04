## ADDED Requirements

### Requirement: A query-backed dataset declares metrics over its rows
A query-backed dataset SHALL accept `metrics`. Each SHALL be a measure over the dataset's rows — the rows its final
stage returns — and SHALL return, wherever the dataset is consumed, the value the same metric declared by an
extension of the dataset in the consuming query returns. Saving a query-backed dataset whose metric reads a name its
final stage does not output, or is otherwise invalid over those rows, SHALL be refused with a typed error naming the
metric, as any dataset metric is checked at save time.

#### Scenario: A view's metric
- **WHEN** `clerks` is saved with the raw-row stage `emp.empno`, `emp.deptno`, `emp.sal` filtered by `emp.job = 'CLERK'` and the metric `clerk_sal` as `SUM(sal)`, and a query groups `clerks` by `clerks.deptno` measuring `clerks.clerk_sal`
- **THEN** it returns `(10, 1300.00)`, `(20, 1900.00)`, `(30, 950.00)`, as the same metric declared by a query extension does

#### Scenario: A view over a limited final stage
- **WHEN** a query-backed dataset's final stage returns the five highest-paid clerks and salesmen and declares `n` as `COUNT(*)`
- **THEN** a query measuring `n` returns `5`

#### Scenario: A metric reading what the stage does not output
- **WHEN** `clerks` is saved with the metric `SUM(comm)` and its final stage does not output `comm`
- **THEN** the save fails with the typed error naming the metric and `comm`
