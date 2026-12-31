## ADDED Requirements

### Requirement: A set operation converts to a set query over the stages it names
Under every conformance, a set operation SHALL convert to a native set query (`queries/set-operations`) as follows,
none of which SHALL change its rows, its result names or its errors.

- An operand that reads one CTE of the statement and nothing else, returns exactly that CTE's columns, in order and
  under their names, and has no `DISTINCT`, `WHERE`, `GROUP BY`, `HAVING`, `QUALIFY`, `ORDER BY`, `LIMIT` or `OFFSET`,
  SHALL be that CTE's stage, named by the CTE: the set query names it as its input, and no stage is added for the
  operand. A column the CTE's query carries without returning it SHALL be no column of the operand. Any other
  operand, one reading a dataset included, SHALL convert to a stage of its own.
- A chain of one operator, each with the same `ALL`, written without parentheses, SHALL convert to one set query
  whose inputs are all its operands in order. A parenthesised operand, another operator and a differing `ALL` SHALL
  each start a set query of their own.
- A CTE whose body is a set operation SHALL convert to a set query stage named by the CTE.
- A set operation that is the statement SHALL accept the trailing setting `name`, which names the final set query.
  Any other setting, and `EXTEND`, on a set operation SHALL fail with an `UnsupportedSlayerSqlError`.
- Inside a correlated subquery, every operand SHALL convert to a stage of its own, and a chain SHALL convert pair by
  pair.

#### Scenario: Operands that are CTEs
- **WHEN** `WITH a AS (SELECT DISTINCT deptno FROM scott_model.emp WHERE job = 'CLERK'), b AS (SELECT DISTINCT deptno FROM scott_model.emp WHERE job = 'ANALYST') SELECT * FROM a UNION SELECT * FROM b ORDER BY deptno` is converted
- **THEN** the query list is the stages `a` and `b` and a final set query with `inputs` `["a", "b"]` ordered by `deptno`, and it returns `10`, `20`, `30` under `deptno`

#### Scenario: Operands that are not a whole CTE
- **WHEN** the same statement is converted with its operands written `SELECT deptno FROM scott_model.dept`, `SELECT DISTINCT * FROM a`, `SELECT * FROM a WHERE deptno > 10`, `SELECT deptno AS d FROM a` and `(SELECT * FROM a LIMIT 1)` in turn
- **THEN** each such operand converts to a stage of its own, which the set query names as its input

#### Scenario: A chain of one operator
- **WHEN** `… SELECT * FROM a EXCEPT SELECT * FROM c EXCEPT SELECT * FROM b`, the same with the second operator `EXCEPT ALL`, and `(SELECT * FROM a EXCEPT SELECT * FROM c) EXCEPT SELECT * FROM b` are converted
- **THEN** the first converts to one set query with `inputs` `["a", "c", "b"]`, and each of the others to two set queries, the second reading the first

#### Scenario: INTERSECT inside a UNION
- **WHEN** `… SELECT * FROM a UNION SELECT * FROM b INTERSECT SELECT * FROM c` is converted
- **THEN** the query list is the stages `a`, `b` and `c`, a set query stage `sql_stage_<n>` with `operation` `intersect` and `inputs` `["b", "c"]`, and a final set query with `operation` `union` and `inputs` `["a", "sql_stage_<n>"]`

#### Scenario: A CTE that is a set operation
- **WHEN** `WITH a AS (…), b AS (…), u AS (SELECT * FROM a UNION ALL SELECT * FROM b) SELECT count(*) AS n FROM u` is converted
- **THEN** the query list holds a set query named `u` with `inputs` `["a", "b"]`, read by the final query as its population, and it returns `4`

#### Scenario: The name setting
- **WHEN** `… SELECT * FROM a UNION SELECT * FROM b WITH (name = 'u')` and the same with `WITH (time_zone = 'UTC')` are converted
- **THEN** the first converts to a final set query named `u`, and the second fails with an `UnsupportedSlayerSqlError` naming `WITH`

#### Scenario: Inputs with other names and carried columns
- **WHEN** `WITH a AS (SELECT deptno AS d FROM scott_model.emp), b AS (SELECT deptno AS e, sum_sal FROM scott_model.emp) SELECT * FROM a UNION SELECT e FROM b ORDER BY d` and `WITH m AS (SELECT deptno, sum_sal FROM scott_model.emp) SELECT * FROM m UNION SELECT * FROM m` are converted
- **THEN** the first converts to a final set query whose inputs are `a` and a stage `sql_stage_<n>` returning the one column `e` of `b`, and returns one column `d`; the second fails with the typed error of › A set operation over an unevaluated measure is refused, naming `sum_sal`

#### Scenario: Types and counts through CTE operands
- **WHEN** the scenarios of › A set operation's columns are positional and typed once run with each operand written as a CTE read by `SELECT * FROM <cte>`, for `UNION`, `INTERSECT` and `EXCEPT`
- **THEN** each returns the same rows, or fails with the same typed error, as with its operands written in place

#### Scenario: A set operation in a correlated subquery
- **WHEN** a statement whose correlated subquery is a set operation over CTE operands is converted before and after this requirement
- **THEN** its query list, its rows or its refusal are the same
