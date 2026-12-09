# lang/discovery Specification

## Purpose
What SLayer SQL tells a caller about a relation and about a statement without running a query: the `DESCRIBE`
statement, and a statement's typed output columns.

## Requirements

### Requirement: DESCRIBE lists a relation's columns and relationships
`DESCRIBE <relation>` SHALL return the rows `(column_name, data_type, comment)` of the relation `<relation>` names as
`FROM` resolves it (`lang/relations`): one row per field in dataset order, with `data_type` the field's Ossie datatype
name in upper case; then one row per measure, with `data_type` that name followed by ` MEASURE`; then one row per
relationship whose source is the relation, with `column_name` the relationship's name and `data_type`
`<CARDINALITY> RELATIONSHIP TO <model>.<dataset> ON <source column> = <target column>[ AND …]`, the cardinality
`MANY_TO_ONE` when none is stored. `comment` SHALL be the description, NULL when there is none. It SHALL read no
database, SHALL be accepted under every conformance and through every surface that runs a SLayer SQL statement, and
SHALL show only what the caller's storage view holds. A model-scoped metric SHALL NOT be listed. `DESCRIBE` of a name
that is no relation SHALL fail with the typed relation error; of a CTE or subquery, with the typed syntax error.

#### Scenario: A relation with measures and a relationship
- **WHEN** `DESCRIBE scott_model.emp` runs under `slayer` and under `ossie-l2`
- **THEN** each returns `empno` … `deptno` with their types (`deptno INTEGER`, `hiredate DATE`), then `sum_sal DECIMAL MEASURE`, `avg_sal`, `emp_count INTEGER MEASURE`, `comm_count`, `sum_comm`, `avg_comm`, then `emp_to_dept` with `MANY_TO_ONE RELATIONSHIP TO scott_model.dept ON deptno = deptno` and `emp_to_manager`

#### Scenario: A bare name and an unknown one
- **WHEN** `DESCRIBE emp` and `DESCRIBE scott_model.nope` run
- **THEN** the first returns the same rows as `DESCRIBE scott_model.emp`, and the second fails with the typed relation error

#### Scenario: No database is read
- **WHEN** `DESCRIBE scott_model.emp` runs with every database call made to fail
- **THEN** it returns its rows

#### Scenario: Over the wire
- **WHEN** a Postgres-wire client and a Flight SQL client each run `DESCRIBE scott_model.emp`
- **THEN** each returns the same rows as `execute_slayer_sql` does

### Requirement: A statement's output columns are typed without a database
The engine SHALL offer `describe_slayer_sql(text, *, data_source=None, conformance="slayer")` and a synchronous twin,
returning the statement's output columns in order, each with its result name (`lang/result-names`), its datatype, and
whether it is a measure column returned unevaluated or evaluated from one. It SHALL read no database and run no part
of the statement, the scalar-subquery checks of `lang/subqueries` included, and SHALL fail with the error
`execute_slayer_sql` would raise before reading a database. A column's datatype SHALL be the one the same query's
output has as a stage of a native query (`queries/multi-stage`), so the values `execute_slayer_sql` returns have that
type. Every statement form SHALL be typed: joins, set operations (the common type of each column), grouping sets,
windows, subqueries, staged CTEs, expressions and casts. A statement holding unbound positional placeholders SHALL be
described, each placeholder typed as `facade/parameters` requires.

#### Scenario: Columns of a grouped statement
- **WHEN** `describe_slayer_sql("SELECT deptno, AGG(sum_sal) AS s, COUNT(*) FROM scott_model.emp GROUP BY deptno")` runs
- **THEN** it returns `deptno` (Integer, no measure), `s` (Decimal, a measure) and `COUNT(*)` (Integer, no measure)

#### Scenario: A set operation
- **WHEN** `SELECT deptno FROM scott_model.emp UNION ALL SELECT sal FROM scott_model.emp` is described
- **THEN** its one column has the common type of an Integer and a Decimal

#### Scenario: A refused statement
- **WHEN** `SELECT AGG(sal) FROM scott_model.emp` is described
- **THEN** it fails with the typed error `execute_slayer_sql` raises for it

#### Scenario: Types hold when run
- **WHEN** each statement of upstream's `compliance/query` result cases is described and then run on SQLite and DuckDB
- **THEN** every returned value has its column's described type, or is NULL
