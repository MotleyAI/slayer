## MODIFIED Requirements

### Requirement: A set operation's columns are positional and typed once
The inputs of a set operation SHALL have the same number of columns, matched by position; the result's columns SHALL
take the names of the first input's. Each result column's type SHALL be the common type of its inputs' columns under
SLayer's one typing, every input converted to it before the operation, a column that is NULL in every row of an
input taking the other inputs' type. Inputs whose column counts differ, or whose types have no common type, SHALL
fail with a typed error naming the operator and the column position, before any database is read.
A set operation read as a relation in `FROM`, as a subquery or a CTE, joined or alone, SHALL be read by those names:
its stage names each column as `lang/relations` › A relation's columns are its fields and its measures gives.

#### Scenario: Integer and decimal unify
- **WHEN** `SELECT deptno AS x FROM scott_model.dept WHERE deptno = 10 UNION ALL SELECT 1.5 FROM scott_model.dept WHERE deptno = 10` runs
- **THEN** it returns `10` and `1.5` in one numeric column `x`

#### Scenario: Incompatible inputs
- **WHEN** `SELECT deptno FROM scott_model.dept UNION SELECT dname FROM scott_model.dept` and `SELECT deptno, dname FROM scott_model.dept UNION SELECT deptno FROM scott_model.dept` run
- **THEN** each fails with the typed error naming `UNION` and column 1, then the column count

#### Scenario: A set operation's stage keeps the first input's names
- **WHEN** `SELECT u.deptno, u.job, sum(u.sal) AS x FROM (SELECT deptno, job, sal FROM scott_model.emp UNION ALL SELECT deptno, job, sal FROM scott_model.emp) u GROUP BY 1, 2` is converted, and the same operand is joined to `scott_model.dept d`, and written as a CTE
- **THEN** the stage read as `u` has the columns `deptno`, `job` and `sal`, and each statement returns the rows it returned before this change

#### Scenario: Inputs with different names
- **WHEN** the operand is `(SELECT deptno AS k, job AS j FROM scott_model.emp UNION ALL SELECT deptno, dname FROM scott_model.dept) u`
- **THEN** its stage has the columns `k` and `j`
