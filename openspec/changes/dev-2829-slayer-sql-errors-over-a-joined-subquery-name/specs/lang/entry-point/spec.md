## MODIFIED Requirements

### Requirement: A refusal of a statement names its place and its fix in SQL
When the native query a statement converts to is refused by the engine's checks, the error SHALL keep the error type
and summary line the native query's refusal has, and SHALL name where it fails and how to fix it in SQL terms. Its
summary, its reason and its fix SHALL name each column of a subquery, a CTE or a set operation in `FROM` as the
statement wrote it (`e.job`), in every operand shape of `lang/relations` › A relation's columns are its fields and its
measures, and SHALL show no name generated for a stage column. A column given a generated name there SHALL be shown
by its written name wherever a message names a field; only a summary that quotes an expression reading a column whose
quoted name contains a dot may still show the generated one. Its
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

#### Scenario: A partition key of a joined subquery
- **WHEN** `SELECT d.dname, sum(e.sal, partition_by=e.job) AS x FROM scott_model.dept d JOIN (SELECT deptno, job, sal FROM scott_model.emp) e ON e.deptno = d.deptno GROUP BY 1` runs
- **THEN** it fails with `PartitionKeyError` whose summary names `e.job`, placed at `x`; its fix says to add `e.job` to `GROUP BY` or partition by `d.dname`

#### Scenario: Every message family over every operand shape
- **WHEN** a statement reads a column of each operand shape (a joined subquery with `ON`, `USING` or `NATURAL`; a joined CTE written `SELECT *`; one selecting a measure; a subquery of a subquery; a set operation as a subquery or a CTE, joined or alone; one of two or three operands) as a partition key outside `GROUP BY`, as a row-level value beside an aggregate, as the argument of an aggregation its type does not allow, and as the operand of `date_trunc` when it is no date
- **THEN** it fails with `PartitionKeyError`, `PositionTypingError`, `AggregationNotAllowedError` and `DateOperandTypeError` in turn, each naming the column as the statement wrote it in its summary, its reason and its fix, and none showing a column name of a stage that the statement did not write

#### Scenario: A renamed column
- **WHEN** `SELECT d.dname, sum(e.s, partition_by=e.j) AS x FROM scott_model.dept d JOIN (SELECT deptno, job AS j, sal AS s FROM scott_model.emp) e ON e.deptno = d.deptno GROUP BY 1` runs
- **THEN** its `PartitionKeyError` names `e.j`

#### Scenario: A column with a generated name
- **WHEN** `SELECT d.dname, sum(e.sal, partition_by=e."a.b") AS x FROM scott_model.dept d JOIN (SELECT deptno, sal, job AS "a.b" FROM scott_model.emp) e ON e.deptno = d.deptno GROUP BY 1` runs, and the same operand, as a CTE, is read alone in `FROM`
- **THEN** each `PartitionKeyError` names the column by its written name `a.b`, as a dataset field of that name is shown, in its summary and its fix, and shows no generated name

### Requirement: A statement's warnings name a statement part
Every warning of a statement that carries a place — a normalization, broadcast, associated, unrelated-dataset,
degenerate re-aggregation, pushed semi-join, whole-periods, absent-value or repeated-rows warning — SHALL name it as a
part of the statement: the select item as written when exactly one select item carries the warned metric or
expression, else the CTE by its name or the subquery by its alias when the warned query is one, else the statement. Its
metric SHALL be named as the statement names it. Neither its place nor its sentence SHALL name a stage by its index, a
query object's key or a name SLayer minted. A native query's warnings SHALL be exactly today's.
A warning's join condition and its aggregation SHALL read as the statement wrote them, each column of a subquery, a CTE
or a set operation in `FROM` by its written name.

#### Scenario: An associated warning
- **WHEN** `SELECT tags.value AS tag, COUNT(*) AS n FROM customers GROUP BY 1` runs
- **THEN** its associated warning names `n` and a part of the statement, and neither `stages[` nor a minted name

#### Scenario: A warning inside a CTE
- **WHEN** `WITH t AS (SELECT tags.value AS tag, COUNT(*) AS n FROM customers GROUP BY 1) SELECT tag, n FROM t` runs
- **THEN** its associated warning names the CTE `t`

#### Scenario: Two select items of one metric
- **WHEN** a statement returns the warned metric under two select items
- **THEN** the warning names the statement, not one of the items

#### Scenario: A warning with no metric
- **WHEN** `SELECT name FROM customers WHERE tags.value = 'b'` runs
- **THEN** its pushed semi-join warning names the condition as written and no `stages[`

#### Scenario: Every located kind
- **WHEN** each warning kind that carries a place is restated for a statement
- **THEN** its place is a statement part or the statement

#### Scenario: A native query's warning is unchanged
- **WHEN** the native query those statements convert to runs
- **THEN** its warnings name `stages[0]`, as before this change

#### Scenario: A repeated-rows warning over a joined subquery
- **WHEN** `SELECT e.job, sum(d.deptno) AS x FROM (SELECT deptno, job, sal FROM scott_model.emp) e JOIN scott_model.dept d ON e.deptno = d.deptno GROUP BY 1` runs, and the same statement with the operand's `job` written `job AS "a.b"`
- **THEN** each repeated-rows warning's condition reads `ON e.deptno = d.deptno` and shows no generated name
