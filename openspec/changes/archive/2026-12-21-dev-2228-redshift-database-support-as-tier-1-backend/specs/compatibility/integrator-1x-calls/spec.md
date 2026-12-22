## MODIFIED Requirements

### Requirement: Dry-run rendering through a 1.x read-only backend

A storage backend written against the 1.8.4 hook names, refusing every write and holding validated v15 models, SHALL let `SlayerQueryEngine(storage, policy=None, clock=…)` render the integrator's queries with `execute_sync(query, dry_run=True)`. The queries cover saved measures by name, root-dataset grouping, filters, order, distinct values, and `tags.value` with `to_many_handling="associate"`. Rendering SHALL work on DuckDB, BigQuery, Snowflake, Postgres and Redshift. `response.sql` SHALL carry the statement, and `response.columns` the result columns named `model.column`, which BigQuery's `emit_alias` spells `model___column`. Executed on DuckDB and Postgres, each statement SHALL return the expected rows. The list-element query SHALL render on Redshift too.

#### Scenario: The query set renders on every supported dialect
- **WHEN** the integrator's query set is rendered as a dry run for each of the five dialects
- **THEN** every query renders, the Redshift list-element query included, and every result column is named as in 1.8.4

#### Scenario: Rendered statements return the expected rows
- **WHEN** the DuckDB and Postgres statements are executed against the fixture data
- **THEN** each returns the expected rows
