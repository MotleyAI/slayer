## MODIFIED Requirements

### Requirement: The gate runs every claimed suite on every Tier-1 database
The gate SHALL consist of these suites, read from the corpus root:
- the Layer 1 construct table (every REQUIRED and RECOMMENDED construct of `core-spec/expression_language.md`), executed on every Tier-1 database;
- every wide-table case script `compliance/wide_table/<case>.ost`, executed on every Tier-1 database on the data and model its script loads, under `conformance="ossie-l3"` and, for a row case, under the default conformance; a case upstream marks `skip` SHALL run like any other, and a script the gate cannot read SHALL fail the gate rather than be skipped;
- every query case of every Layer 2 case script `compliance/query/<case>.ost`, executed through SLayer SQL on every Tier-1 database on the scott data and model its script loads, under `conformance="slayer"` and under `conformance="ossie-l2"`, its result compared with the case's expected table by upstream's rules; upstream's reference expansion SHALL NOT be executed, and a script the gate cannot read SHALL fail the gate rather than be skipped;
- the generated Layer 2 queries and the worked examples of Layer 2's Appendix A, executed on every Tier-1 database under both conformances;
- a mixed-case source column read through a relationship as a dimension, a filter and a metric input, executed on every Tier-1 database;
- every corpus document's metrics, compiled in every Tier-1 dialect;
- the expression fixtures `compliance/expressions/valid.txt` and `invalid.txt`, the portability ladder m0–m8, and the corpus load and round trip, once each.

The Tier-1 databases SHALL be SQLite, DuckDB, Postgres, MySQL, ClickHouse, SQL Server, Trino, Snowflake, BigQuery and MotherDuck; a dialect shared by two of them (DuckDB's, by DuckDB and MotherDuck) SHALL count once wherever the gate compiles in every Tier-1 dialect. Every executed suite SHALL seed each database from one canonical form of its fixture: upstream's wide-table fixture SQL, upstream's scott fixture SQL, the Appendix A fixture and the Layer 1 seed SHALL load into every Tier-1 database with the same rows, and a database that cannot be seeded SHALL fail the gate rather than skip. EXPERIMENTAL constructs SHALL NOT be part of the gate.

#### Scenario: A wide-table case runs on a server database
- **WHEN** the gate runs on MySQL
- **THEN** case `a08_model_metric_components` runs on the `retail` data and `retail_model` seeded into MySQL and returns its expected rows

#### Scenario: A query case runs on a server database
- **WHEN** the gate runs on Postgres
- **THEN** case `a10_cte_passes_measures_through` runs on the scott data and `scott_model` seeded into Postgres, under each conformance, and returns `(10, 1300.00, 1)`, `(20, 1900.00, 2)`, `(30, 6550.00, 5)` in order

#### Scenario: A case upstream skips still runs
- **WHEN** a case script holds `skip(...)` before its `executeLower`, as `a21_single_path_on_ambiguous_model` does
- **THEN** the gate runs the case and compares its result with the script's expected output

#### Scenario: An unreadable case script fails the gate
- **WHEN** a wide-table or query case script holds a command, table or error line the gate does not recognise
- **THEN** the gate fails naming the script and line

#### Scenario: Every database seeds every fixture
- **WHEN** the `retail`, `stores`, `scott`, Appendix A and Layer 1 fixtures are seeded into each Tier-1 database
- **THEN** each table reads back with the same rows on every database

#### Scenario: The corpus compiles in every dialect
- **WHEN** every corpus document's metrics are compiled with a dry run on a datasource of each Tier-1 type
- **THEN** each metric yields SQL, or the typed error the corpus requirement names for it, identically in every dialect

#### Scenario: A query case runs on MotherDuck
- **WHEN** the gate runs on MotherDuck
- **THEN** case `a10_cte_passes_measures_through` runs on the scott data and `scott_model` seeded into a MotherDuck database of its own, under each conformance, and returns `(10, 1300.00, 1)`, `(20, 1900.00, 2)`, `(30, 6550.00, 5)` in order

### Requirement: The compliance page states what the gate proves
The compliance page SHALL claim full Ossie Layer 3 under `conformance="ossie-l3"` on every Tier-1 database, stating that expressions inside a query are subject to the listed Layer 1 gaps. For Layer 1 it SHALL report, per database, the counts of pass, refused and gap cells, and list every refused and gap construct. It SHALL claim full Layer 1 if and only if no REQUIRED cell is a gap or a refusal. For Layer 2 it SHALL report, per database, the counts of pass, refused and gap query-case cells; list every planned or refused query case, Appendix A example and generated join family; and list each open claim condition (exact results for aggregates over exact numerics) as planned. It SHALL state that measures are discoverable through standard metadata on the SQL API and Flight SQL (`facade/discovery`, `lang/discovery`), and SHALL NOT list measure discovery as an open claim condition. It SHALL claim Layer 2 under `conformance="ossie-l2"` on a database if and only if every Layer 2 cell on that database passes and no claim condition is open, and SHALL otherwise state that Layer 2 is not claimed. The page SHALL name the corpus revision it was measured against. A check SHALL assert that the page's lists, counts and claims equal the gate's declarations.

#### Scenario: The full Layer 1 claim follows the gaps
- **WHEN** the last REQUIRED gap is declared pass
- **THEN** the page check fails until the page claims full Layer 1

#### Scenario: The Layer 3 claim names every database
- **WHEN** the page check reads the Layer 3 row
- **THEN** it claims conformance on all ten Tier-1 databases, MotherDuck included

#### Scenario: Layer 2 is not claimed while a case is planned
- **WHEN** a query case is declared gap on any database, or a claim condition is open
- **THEN** the page states that Layer 2 is not claimed and lists the case or condition as planned

#### Scenario: The Layer 2 counts follow the declarations
- **WHEN** a query case's declaration on a database changes from gap to pass
- **THEN** the page check fails until that database's Layer 2 counts and the planned list agree with the declarations

#### Scenario: Measure discovery is no longer open
- **WHEN** the page check reads the open claim conditions
- **THEN** exact numerics is the only one, the page still states that Layer 2 is not claimed, and it describes measure discovery as delivered

#### Scenario: The page has a MotherDuck column
- **WHEN** the page check reads the Layer 1 and Layer 2 counts
- **THEN** MotherDuck has its own counts, equal to its declarations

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

#### Scenario: MotherDuck runs on the schedules only
- **WHEN** the nightly run starts without the MotherDuck token
- **THEN** the MotherDuck job fails, and no pull request's CI ever runs the gate on MotherDuck
