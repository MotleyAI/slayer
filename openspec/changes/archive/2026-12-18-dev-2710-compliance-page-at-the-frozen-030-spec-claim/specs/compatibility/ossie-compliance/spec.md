## MODIFIED Requirements

### Requirement: The gate runs every claimed suite on every Tier-1 database
The gate SHALL consist of these suites, read from the corpus root:
- the Layer 1 construct table (every REQUIRED and RECOMMENDED construct of `core-spec/expression_language.md`), executed on every Tier-1 database;
- every wide-table case script `compliance/wide_table/<case>.ost`, executed on every Tier-1 database on the data and model its script loads, under `conformance="ossie-l3"` through the result binding its script reads (`executeLower`: `result_binding="sql"`; `executeJson`: `result_binding="json"`) and, for a row case, under the default conformance; a case upstream marks `skip` SHALL run like any other, and a script the gate cannot read SHALL fail the gate rather than be skipped;
- every query case of every Layer 2 case script `compliance/query/<case>.ost`, executed through SLayer SQL on every Tier-1 database on the scott data and model its script loads, under `conformance="slayer"` and under `conformance="ossie-l2"`, its result compared with the case's expected table by upstream's rules; upstream's reference expansion SHALL NOT be executed, and a script the gate cannot read SHALL fail the gate rather than be skipped;
- the generated Layer 2 queries and the worked examples of Layer 2's Appendix A, executed on every Tier-1 database under both conformances;
- the exact-aggregates case: `SUM`, `MIN` and `MAX` of a `Decimal` field of a plain Ossie document, whose field names no database type, and `AGG` of a measure summing that field, over values no double tells apart, executed through SLayer SQL on every Tier-1 database under `conformance="slayer"` and under `conformance="ossie-l2"`; each result SHALL be a decimal equal to the exact value, and a floating-point result SHALL fail the case even when its value compares equal;
- a mixed-case source column read through a relationship as a dimension, a filter and a metric input, executed on every Tier-1 database;
- every corpus document's metrics, compiled in every Tier-1 dialect;
- the expression fixtures `compliance/expressions/valid.txt` and `invalid.txt`, the portability ladder m0–m8, and the corpus load and round trip, once each.

A case script's data and model SHALL be the ones the script itself names: `connect("<name>")` reads the fixture SQL `<name>/<name>.sql` beside the scripts, and each `modelFile(…)` the model document it names. The gate SHALL keep no list of fixtures of its own: every fixture a script of the corpus root connects to SHALL be seeded and every model a script names SHALL be stored, and a fixture or model a script names that is missing or cannot be loaded SHALL fail the gate naming the script.

The Tier-1 databases SHALL be SQLite, DuckDB, Postgres, MySQL, ClickHouse, SQL Server, Trino, Snowflake and BigQuery. Every executed suite SHALL seed each database from one canonical form of its fixture: upstream's fixture SQL of every fixture a case script connects to, the Appendix A fixture, the exact-aggregates fixture and the Layer 1 seed SHALL load into every Tier-1 database with the same rows, and a database that cannot be seeded SHALL fail the gate rather than skip. The exact-aggregates fixture SHALL keep every digit of its values on every database; on SQLite, which has no decimal type, its column SHALL hold them as decimal text. EXPERIMENTAL constructs SHALL NOT be part of the gate.

#### Scenario: A wide-table case runs on a server database
- **WHEN** the gate runs on MySQL
- **THEN** case `a08_model_metric_components` runs on the `retail` data and `retail_model` seeded into MySQL and returns its expected rows

#### Scenario: A wide-table case runs through its script's binding
- **WHEN** the gate runs case `a25_duplicate_output_names` (an `executeLower` script) and case `a27_json_same_metric_name` (an `executeJson` script) under `conformance="ossie-l3"`
- **THEN** the first runs with `result_binding="sql"` and the second with `result_binding="json"`

#### Scenario: A query case runs on a server database
- **WHEN** the gate runs on Postgres
- **THEN** case `a10_cte_passes_measures_through` runs on the scott data and `scott_model` seeded into Postgres, under each conformance, and returns `(10, 1300.00, 1)`, `(20, 1900.00, 2)`, `(30, 6550.00, 5)` in order

#### Scenario: A case upstream skips still runs
- **WHEN** a case script holds `skip(...)` before its `executeLower`, as `a21_single_path_on_ambiguous_model` does
- **THEN** the gate runs the case and compares its result with the script's expected output

#### Scenario: An unreadable case script fails the gate
- **WHEN** a wide-table or query case script holds a command, table or error line the gate does not recognise
- **THEN** the gate fails naming the script and line

#### Scenario: A new upstream fixture runs with no change to the gate
- **WHEN** the corpus root holds `compliance/wide_table/history/history.sql`, `history/history_model.ossie.yaml` and cases `a29`–`a31` that `connect("history")` and load `history_model`
- **THEN** the gate seeds `history` into every Tier-1 database, stores `history_model`, and runs the three cases, with no declaration of the fixture anywhere in the gate

#### Scenario: A script naming a missing fixture fails the gate
- **WHEN** a case script connects to a fixture whose SQL file is absent from the corpus root
- **THEN** the gate fails naming the script and the fixture, rather than skipping the case

#### Scenario: Every database seeds every fixture
- **WHEN** every fixture a wide-table or query case script connects to, the Appendix A fixture, the exact-aggregates fixture and the Layer 1 seed are seeded into each Tier-1 database
- **THEN** each table reads back with the same rows on every database

#### Scenario: The corpus compiles in every dialect
- **WHEN** every corpus document's metrics are compiled with a dry run on a datasource of each Tier-1 type
- **THEN** each metric yields SQL, or the typed error the corpus requirement names for it, identically in every dialect

#### Scenario: Exact aggregates keep every digit
- **WHEN** a `Decimal` field `amount` holds `12345678901234.5678`, `12345678901234.5679` and `12345678901234.5681`, measure `total` is `SUM(amount)`, and a SLayer SQL query selects `SUM(amount)`, `MIN(amount)`, `MAX(amount)` and `AGG(total)` on any Tier-1 database under each conformance
- **THEN** it returns the decimals `37037036703703.7038`, `12345678901234.5678`, `12345678901234.5681` and `37037036703703.7038`

#### Scenario: A float fails the exact-aggregates case
- **WHEN** an exact-aggregates result cell is a floating-point number
- **THEN** the case fails, whatever the number's value

#### Scenario: SQLite keeps the fixture's digits
- **WHEN** the exact-aggregates fixture is seeded into SQLite and read back
- **THEN** its values are the decimals `12345678901234.5678`, `12345678901234.5679` and `12345678901234.5681`

### Requirement: Every cell has one declared state
Each (Layer 1 row, database), (wide-table case, database), (query case, database), (Appendix A example, database) and (exact-aggregates case, database) cell, and each (generated query, database) cell, SHALL be declared in exactly one state: **pass** (Ossie's value, or Ossie's rows or error code); **refused** (a typed SLayer error, asserted by class and listed on the compliance page); or **gap** (a strict expected failure naming the issue that will add the construct, asserted by error class). A query case, Appendix A or exact-aggregates cell SHALL be pass only when it returns its expected rows under both `conformance="slayer"` and `conformance="ossie-l2"`. A refused state SHALL be allowed for a RECOMMENDED row, and for a REQUIRED row, a query case, an Appendix A example, the exact-aggregates case or a generated query only where the database has no translation for a construct it uses. A wide-table row case's run under the default conformance SHALL be refused only where its query gives two entries one alias, which a native result keyed by name cannot hold; its run under `conformance="ossie-l3"` SHALL NOT be refused. A value other than Ossie's SHALL fail the gate in every state. The declared cells SHALL equal the discovered cells: a discovered row, case, example or generated-query family with no declaration, and a declaration naming no discovered row, case, example or generated-query family, SHALL each fail the gate. A REQUIRED construct whose cells are not all pass SHALL NOT be declared pass on one database and refused on another unless that database has no translation.

#### Scenario: A gap flips when its construct lands
- **WHEN** a construct declared gap starts returning Ossie's value on a database
- **THEN** its strict expected failure fails the gate until the declaration says pass

#### Scenario: A wrong value is never a refusal
- **WHEN** a cell declared refused returns a value instead of raising its typed error
- **THEN** the gate fails

#### Scenario: A stale declaration fails
- **WHEN** a declaration names a wide-table case or a query case that the corpus no longer holds
- **THEN** the gate fails naming the declaration

#### Scenario: A new upstream query case fails the gate
- **WHEN** the corpus root holds a query script whose case no declaration names, as a re-vendored corpus may
- **THEN** the gate fails naming the case

#### Scenario: A joined case passes on every database
- **WHEN** case `b01_many_to_one_no_fan_out` runs on any Tier-1 database
- **THEN** it returns its expected rows under each conformance

#### Scenario: One alias for two entries is refused only natively
- **WHEN** case `a26_duplicate_names_across_branches` runs on any Tier-1 database
- **THEN** its default-conformance run raises `DuplicateMetricNameError` as declared refused, and its `conformance="ossie-l3"` run returns its expected rows

#### Scenario: The exact-aggregates case is declared pass everywhere
- **WHEN** the declarations are read
- **THEN** the exact-aggregates case has one declared state on each Tier-1 database, and each is pass

### Requirement: The compliance page states what the gate proves
The compliance page SHALL claim Ossie Layer 3 under `conformance="ossie-l3"` on a database if and only if every wide-table cell on that database passes, stating that expressions inside a query are subject to the listed Layer 1 gaps, and SHALL otherwise state that Layer 3 is not claimed there and list every planned wide-table case. For Layer 1 it SHALL report, per database, the counts of pass, refused and gap cells, and list every refused and gap construct. It SHALL claim full Layer 1 if and only if no REQUIRED cell is a gap or a refusal. For Layer 2 it SHALL report, per database, the counts of pass, refused and gap query-case cells, and list every planned or refused query case, Appendix A example, generated join family and exact-aggregates case; the exact-aggregates cell SHALL NOT enter the query-case counts. It SHALL state that measures are discoverable through standard metadata on the SQL API and Flight SQL (`facade/discovery`, `lang/discovery`), and SHALL NOT list measure discovery as planned. It SHALL claim Layer 2 under `conformance="ossie-l2"` on a database if and only if every Layer 2 cell on that database passes, stating that expressions inside a query are subject to the listed Layer 1 gaps, and SHALL otherwise state that Layer 2 is not claimed. No condition other than a declared cell SHALL withhold the Layer 2 claim. The page SHALL name the Ossie release the corpus was measured against by the release tag and the commit the provenance names, and, while the provenance names no tag, the commit alone. A check SHALL assert that the page's lists, counts, claims, tag and commit equal the gate's declarations and the provenance.

#### Scenario: The full Layer 1 claim follows the gaps
- **WHEN** the last REQUIRED gap is declared pass
- **THEN** the page check fails until the page claims full Layer 1

#### Scenario: The Layer 3 claim names every database
- **WHEN** the page check reads the Layer 3 row
- **THEN** it names exactly the Tier-1 databases on which every wide-table cell passes, all nine when no wide-table cell is a gap

#### Scenario: Layer 3 is not claimed while a case is planned
- **WHEN** a wide-table case is declared gap on a database
- **THEN** the page states that Layer 3 is not claimed on that database and lists the case as planned

#### Scenario: Layer 2 is not claimed while a case is planned
- **WHEN** a query case is declared gap on any database
- **THEN** the page states that Layer 2 is not claimed and lists the case as planned

#### Scenario: The Layer 2 counts follow the declarations
- **WHEN** a query case's declaration on a database changes from gap to pass
- **THEN** the page check fails until that database's Layer 2 counts and the planned list agree with the declarations

#### Scenario: Measure discovery is no longer open
- **WHEN** the page check reads the Layer 2 section
- **THEN** the section lists no measure-discovery row as planned and describes measure discovery as delivered

#### Scenario: The page names the pinned release
- **WHEN** the provenance names an RC1 tag of 0.3.0 and its commit
- **THEN** the page check fails unless the page names that tag and that commit, and fails again when the provenance moves to the 0.3.0 release tag until the page names the release tag and its commit

#### Scenario: The Layer 2 claim names every database
- **WHEN** the page check reads the Layer 2 row
- **THEN** it names exactly the Tier-1 databases on which every Layer 2 cell passes, all nine when no Layer 2 cell is a gap, and the Layer 2 section states that expressions inside a query are subject to the listed Layer 1 gaps

#### Scenario: An exact-aggregates gap withdraws the Layer 2 claim
- **WHEN** the exact-aggregates case is declared gap on a database
- **THEN** the page check fails until the Layer 2 row no longer names that database and the Layer 2 section lists `exact-aggregates` as planned, and the per-database query-case counts are unchanged

### Requirement: The gate runs on pull requests and on a nightly schedule
Pull requests SHALL run the gate's in-process suites on the vendored snapshot: the Layer 1 construct table, the wide-table cases, the query cases, the generated Layer 2 queries, Appendix A, the exact-aggregates case and the mixed-case column on SQLite and DuckDB, the corpus and wide-table cases compiled in every Tier-1 dialect, the completeness check and the compliance-page check. A nightly workflow SHALL run, on the vendored snapshot, the gate's in-process suites on SQLite and DuckDB and in every Tier-1 dialect's compile check, and the gate's database suites (the Layer 1 construct table, the wide-table cases, the query cases, the generated Layer 2 queries, Appendix A, the exact-aggregates case and the mixed-case column) on every server Tier-1 database. No run SHALL fetch apache/ossie: the gate reads the vendored snapshot, which changes only by re-vendoring. The nightly workflow SHALL fail unless every database's run passes, SQLite and DuckDB included; a run that skips a database, including for missing credentials, SHALL fail the workflow.

#### Scenario: A skipped database fails the nightly run
- **WHEN** the nightly run's Snowflake job skips for lack of credentials
- **THEN** the workflow fails

#### Scenario: A pull request runs no server database
- **WHEN** a pull request's CI runs the gate
- **THEN** it runs on SQLite and DuckDB and compiles in every Tier-1 dialect, and starts no database server

#### Scenario: A DuckDB failure fails the nightly run
- **WHEN** a Layer 1, query or wide-table cell fails on DuckDB in the nightly run while every server database passes
- **THEN** the nightly workflow fails

#### Scenario: No run reads upstream
- **WHEN** the compliance workflow runs, on its schedule or by hand
- **THEN** every job reads the vendored snapshot and none fetches apache/ossie

#### Scenario: The exact-aggregates case runs on every server database
- **WHEN** the compliance workflow runs, on its schedule or by hand
- **THEN** each server database's job runs the exact-aggregates case under both conformances
