## REMOVED Requirements

### Requirement: The gate runs on pull requests, nightly and weekly
**Reason**: The shared BigQuery queue is dropped; drift checks no longer read other runs' datasets.
**Migration**: The same clauses continue under "The gate runs on pull requests, on a nightly schedule and on a weekly schedule".

## ADDED Requirements

### Requirement: The gate runs on pull requests, on a nightly schedule and on a weekly schedule
Pull requests SHALL run the gate's in-process suites on the vendored snapshot: the Layer 1 construct table, the wide-table cases, the query cases, the generated Layer 2 queries, Appendix A and the mixed-case column on SQLite and DuckDB, the corpus and wide-table cases compiled in every Tier-1 dialect, the completeness check and the compliance-page check. A nightly workflow SHALL run the gate's database suites (the Layer 1 construct table, the wide-table cases, the query cases, the generated Layer 2 queries, Appendix A and the mixed-case column) on every server Tier-1 database on the vendored snapshot. A weekly workflow SHALL fetch apache/ossie `main` and run every suite on every Tier-1 database with the fetched copy as corpus root. Each scheduled workflow SHALL fail unless every database's run passes; a run that skips a database, including for missing credentials, SHALL fail the workflow. The compliance-page check, which pins the vendored revision, SHALL NOT run against the fetched copy.

#### Scenario: A skipped database fails the weekly run
- **WHEN** the weekly run's Snowflake job skips for lack of credentials
- **THEN** the workflow fails

#### Scenario: A pull request runs no server database
- **WHEN** a pull request's CI runs the gate
- **THEN** it runs on SQLite and DuckDB and compiles in every Tier-1 dialect, and starts no database server

#### Scenario: The weekly run reads upstream's query cases
- **WHEN** the weekly run fetches apache/ossie `main`
- **THEN** the query cases, their declaration check, the generated queries and Appendix A run on every Tier-1 database with the fetched copy as corpus root
