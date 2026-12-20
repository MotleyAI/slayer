## MODIFIED Requirements

### Requirement: Backends without native lists reject list constructs

On SQLite, MySQL, MariaDB, SQL Server, Redshift and Oracle, every list construct — a list function over a list, an array literal, element access, a list child and `collect` — SHALL fail at plan time with a typed error naming the construct and the database. Spark and Databricks have native lists and SHALL run every list construct.

#### Scenario: List function on SQLite
- **WHEN** a model on a SQLite datasource declares a list column and a query filters `contains(skills, 'go')`
- **THEN** the query fails at plan time naming `contains` and SQLite

#### Scenario: collect on MySQL
- **WHEN** a query on a MySQL datasource has the measure `collect(team)`
- **THEN** it fails at plan time naming `collect` and MySQL

#### Scenario: Element access on Databricks
- **WHEN** a model on a Databricks datasource declares a list column `skills` and a query has the dimension `skills.value`
- **THEN** the query renders Databricks SQL that reads the list's elements, and no plan-time refusal is raised

#### Scenario: A Spark array column ingests as a list
- **WHEN** a Spark table with an `ARRAY<STRING>` column `skills` and an `ARRAY<INT>` column `scores` is ingested
- **THEN** the fields are `ARRAY` with element types `STRING` and `INTEGER`

#### Scenario: An element filter in a correlated position on Spark
- **WHEN** on Spark 3.5 and on Spark 4 a query counts contractors with the filter `skills.value = 'go'`, and another filters a joined dataset's list the same way
- **THEN** each returns the count the same query returns on DuckDB, and neither fails
