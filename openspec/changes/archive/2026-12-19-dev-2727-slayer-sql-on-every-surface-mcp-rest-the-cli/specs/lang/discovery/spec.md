## MODIFIED Requirements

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
- **WHEN** `DESCRIBE scott_model.emp` runs under `slayer` and under `ossie`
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
