## MODIFIED Requirements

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

### Requirement: A BI preview of a model with list columns returns its rows

A statement over a wire protocol projecting a list column next to a measure or aggregate SHALL group by the list's
element set and return one row per combination of the projected fields, each list as its element set's JSON array text
and a NULL list as SQL NULL; it SHALL NOT fail for grouping on a list.

#### Scenario: Preview with a saved measure
- **WHEN** `contractors` has the dataset metric `n` defined as `count(*)`, and a BI client runs `SELECT id, skills, n FROM contractors` over contractors whose `id` is unique, Ann's `skills` being `['go', 'sql', 'go']`
- **THEN** one row per contractor is returned with `n` 1, Ann's `skills` being the text `["go","sql"]` (whitespace aside)
