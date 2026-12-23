## ADDED Requirements

### Requirement: A refusal of a statement names its place and its fix in SQL
When the native query a statement converts to is refused by the engine's checks, the error SHALL keep the error type
and summary line the native query's refusal has, and SHALL name where it fails and how to fix it in SQL terms. Its
place SHALL be the statement's own part, as written: a select item by its alias, else by its text; a condition of
`WHERE` or `HAVING` by its text; an `ORDER BY` item by its text — in the outer query, a CTE, a subquery or a set
operation's input alike. A refusal with no single such part SHALL name no place, and SHALL never name a name the
engine minted. Its fix SHALL be spelled as the statement spells it: a grouping key as `GROUP BY`, a time bucket as a
`date_trunc('<unit>', <date>)` item, the time axis as the `main_time_dimension` statement setting, the population as
the `FROM` dataset, an ungrouped read as a statement without `GROUP BY`, an earlier stage as a CTE or subquery, and a
value as a `{name}` variable or a positional placeholder. Its place and its fix SHALL name no part of a query object a
statement does not spell (`dimensions`, `time_dimensions`, `metrics`, `filters`, `population`, `order`,
`distinct_dimension_values`, `source_queries`). This SHALL hold under every conformance, for a statement run,
dry-run, explained or described (its result columns or its placeholders typed), through every SQL door. A native
query's refusal SHALL keep its text unchanged, byte for byte.

#### Scenario: A transform with no time axis
- **WHEN** `SELECT deptno, cumsum(sum_sal) FROM scott_model.emp GROUP BY deptno` runs
- **THEN** it fails with `TimeAxisError` and the native query's summary line, placed at `cumsum(sum_sal)`; its fix names a `date_trunc(…)` item in `GROUP BY` and the `main_time_dimension` setting, and neither its place nor its fix names `time_dimensions` or `dimensions`

#### Scenario: A partition key not in GROUP BY
- **WHEN** `SELECT deptno, sum(sal, partition_by=job) AS x FROM scott_model.emp GROUP BY deptno` runs
- **THEN** it fails with `PartitionKeyError`, placed at `x`; its fix says to add `job` to `GROUP BY` or partition by `deptno`, and neither its place nor its fix names `dimensions` or `time_dimensions`

#### Scenario: A row-level reference beside a measure
- **WHEN** `SELECT deptno, AGG(sum_sal) + sal FROM scott_model.emp GROUP BY deptno` runs
- **THEN** it fails with `PositionTypingError`, placed at `AGG(sum_sal) + sal` and never at `emp.sum_sal_sal`; its fix says to add `sal` to `GROUP BY` or aggregate it, and neither its place nor its fix names `dimensions`

#### Scenario: A refusal inside a CTE
- **WHEN** `WITH t AS (SELECT deptno, cumsum(sum_sal) AS c FROM scott_model.emp GROUP BY deptno) SELECT * FROM t` runs
- **THEN** it fails with `TimeAxisError` placed at `c`, with the same SQL fix as the outer-query case

#### Scenario: Every door and every path
- **WHEN** the transform statement above runs through MCP, REST, the CLI, the Python client, the Postgres wire and Flight SQL, and is dry-run and described
- **THEN** each refusal carries the same place and the same SQL fix

#### Scenario: A native query's refusal is unchanged
- **WHEN** `{"population": "emp", "dimensions": ["emp.deptno"], "metrics": ["cumsum(emp.sum_sal)"]}` runs
- **THEN** it fails with `TimeAxisError` whose text is exactly today's, naming `time_dimensions` and `main_time_dimension`
