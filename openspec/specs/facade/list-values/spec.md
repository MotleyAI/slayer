# facade/list-values Specification

## Purpose
Defines how list-typed columns and list results appear in the BI wire facades (Postgres wire, Arrow Flight, and the JDBC-style catalog), so BI tools keep seeing every model.

## Requirements

### Requirement: Facade catalogs keep models with list columns

A model with list columns SHALL stay in every wire catalog, with each list column typed as the protocol's text type
and selectable through a plain projection. `COUNT(<list column>)` and `COUNT(DISTINCT <list column>)` SHALL be
selectable where the column's `allowed_aggregations` permit them, the second counting distinct element sets; any other
aggregate over a list column SHALL be refused with an error naming the list type.

#### Scenario: Catalog listing
- **WHEN** a BI client lists the tables and columns of a datasource whose `contractors` model has a list column `skills`
- **THEN** `contractors` is listed, and `skills` is typed as text

#### Scenario: No custom aggregation over a list
- **WHEN** `contractors` has a parameterless custom aggregation `my_agg` and a list column `skills`, and a BI client runs `SELECT my_agg(skills) FROM contractors` and `SELECT MAX(skills) FROM contractors`
- **THEN** each fails with an error naming the list type, while `my_agg` over a scalar column runs

#### Scenario: Distinct count of lists as a metric
- **WHEN** a BI client runs `SELECT COUNT(DISTINCT skills) FROM contractors`
- **THEN** the query returns the number of distinct `skills` element sets

### Requirement: List values travel as JSON text

Every list value a facade returns — a list column or a `collect` result — SHALL be its JSON array text as `results/value-encoding` defines it (strings quoted and escaped, booleans as `true` / `false`, dates and timestamps as ISO strings); a NULL list SHALL be SQL NULL. The same value SHALL be produced over the Postgres wire, Arrow Flight and the JDBC catalog path.

#### Scenario: A collected list over the Postgres wire
- **WHEN** a Postgres-wire client runs a query returning `collect(city)` per team
- **THEN** team B's value is the text `["Oslo","Rome"]` (whitespace aside), never a Python list representation

#### Scenario: Escaping
- **WHEN** a returned list holds the string `a "b" \c`
- **THEN** its JSON text escapes the quotes and the backslash

#### Scenario: Flight parity
- **WHEN** the same query runs over Arrow Flight
- **THEN** the value is the same JSON text in a UTF-8 column

#### Scenario: A list column over the Postgres wire
- **WHEN** a Postgres-wire client runs `SELECT id, skills FROM contractors`
- **THEN** each row carries that contractor's `skills` as JSON array text, and a NULL list as SQL NULL

### Requirement: A BI preview of a model with list columns returns its rows

A statement over a wire protocol projecting a list column next to a measure or aggregate SHALL group by the list's
element set and return one row per combination of the projected fields, each list as its element set's JSON array text
and a NULL list as SQL NULL; it SHALL NOT fail for grouping on a list.

#### Scenario: Preview with a saved measure
- **WHEN** `contractors` has the dataset metric `n` defined as `count(*)`, and a BI client runs `SELECT id, skills, n FROM contractors` over contractors whose `id` is unique, Ann's `skills` being `['go', 'sql', 'go']`
- **THEN** one row per contractor is returned with `n` 1, Ann's `skills` being the text `["go","sql"]` (whitespace aside)
