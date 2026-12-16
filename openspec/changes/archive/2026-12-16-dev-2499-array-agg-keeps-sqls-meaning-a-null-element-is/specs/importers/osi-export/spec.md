## ADDED Requirements

### Requirement: ARRAY_AGG exports as an ANSI_SQL entry

A field or metric whose expression holds `ARRAY_AGG` SHALL export with no portable `sql`, since `OSSIE_SQL_2026` does not define it, and with one `nonportable_dialects` entry tagged `ANSI_SQL` holding its expression as standard SQL. That standard-SQL text SHALL be written as for portable `sql` in every other respect. It SHALL never be a datasource-dialect entry, whose database may give `ARRAY_AGG` another meaning (Snowflake's drops NULL inputs). An expression that holds `ARRAY_AGG` and also needs a datasource-dialect entry SHALL be SLayer-only and reported as such. `collect` SHALL keep exporting only through the `SLAYER` extension.

#### Scenario: Dataset and model-scoped metrics
- **WHEN** a Snowflake datasource's model has the measures `statuses: ARRAY_AGG(DISTINCT status ORDER BY status)` and `per_region: ARRAY_AGG(status) FILTER (WHERE amount > 10)`
- **THEN** neither exported metric has `sql`, each has exactly one `ANSI_SQL` entry holding that text in standard SQL, and none has a `SNOWFLAKE` entry

#### Scenario: Round trip keeps SQL's meaning
- **WHEN** a DuckDB model with the measure `statuses: ARRAY_AGG(DISTINCT status)` is exported and imported again into the same datasource
- **THEN** `statuses` returns a list holding `'open'`, `'paid'` and one NULL over the statuses `paid`, `paid`, NULL and `open`, as before the export

#### Scenario: collect stays extension-only
- **WHEN** a model with the measure `c: collect(status)` is exported without extensions
- **THEN** `c` is left out and reported as SLayer-only, as before this change
