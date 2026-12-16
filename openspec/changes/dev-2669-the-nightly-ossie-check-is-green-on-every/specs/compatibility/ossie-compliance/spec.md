## MODIFIED Requirements

### Requirement: The gate runs every claimed suite on every Tier-1 database
The gate SHALL consist of these suites, read from the corpus root:
- the Layer 1 construct table (every REQUIRED and RECOMMENDED construct of `core-spec/expression_language.md`), executed on every Tier-1 database;
- every wide-table case script `compliance/wide_table/<case>.ost`, executed on every Tier-1 database on the data and model its script loads, under `conformance="ossie-l3"` through the result binding its script reads (`executeLower`: `result_binding="sql"`; `executeJson`: `result_binding="json"`) and, for a row case, under the default conformance; a case upstream marks `skip` SHALL run like any other, and a script the gate cannot read SHALL fail the gate rather than be skipped;
- every query case of every Layer 2 case script `compliance/query/<case>.ost`, executed through SLayer SQL on every Tier-1 database on the scott data and model its script loads, under `conformance="slayer"` and under `conformance="ossie-l2"`, its result compared with the case's expected table by upstream's rules; upstream's reference expansion SHALL NOT be executed, and a script the gate cannot read SHALL fail the gate rather than be skipped;
- the generated Layer 2 queries and the worked examples of Layer 2's Appendix A, executed on every Tier-1 database under both conformances;
- a mixed-case source column read through a relationship as a dimension, a filter and a metric input, executed on every Tier-1 database;
- every corpus document's metrics, compiled in every Tier-1 dialect;
- the expression fixtures `compliance/expressions/valid.txt` and `invalid.txt`, the portability ladder m0–m8, and the corpus load and round trip, once each.

A case script's data and model SHALL be the ones the script itself names: `connect("<name>")` reads the fixture SQL `<name>/<name>.sql` beside the scripts, and each `modelFile(…)` the model document it names. The gate SHALL keep no list of fixtures of its own: every fixture a script of the corpus root connects to SHALL be seeded and every model a script names SHALL be stored, and a fixture or model a script names that is missing or cannot be loaded SHALL fail the gate naming the script.

The Tier-1 databases SHALL be SQLite, DuckDB, Postgres, MySQL, ClickHouse, SQL Server, Trino, Snowflake and BigQuery. Every executed suite SHALL seed each database from one canonical form of its fixture: upstream's fixture SQL of every fixture a case script connects to, the Appendix A fixture and the Layer 1 seed SHALL load into every Tier-1 database with the same rows, and a database that cannot be seeded SHALL fail the gate rather than skip. EXPERIMENTAL constructs SHALL NOT be part of the gate.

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
- **WHEN** every fixture a wide-table or query case script connects to, the Appendix A fixture and the Layer 1 seed are seeded into each Tier-1 database
- **THEN** each table reads back with the same rows on every database

#### Scenario: The corpus compiles in every dialect
- **WHEN** every corpus document's metrics are compiled with a dry run on a datasource of each Tier-1 type
- **THEN** each metric yields SQL, or the typed error the corpus requirement names for it, identically in every dialect

### Requirement: One corpus root
Every test that reads a file of the corpus SHALL read it from `$SLAYER_OSSIE_CORPUS` when it is set and from the vendored snapshot otherwise, including the spec text the Layer 1 completeness check reads, the expression fixtures, upstream's validator and every collection of documents, cases and rungs; only re-vendoring and the drift check's own tests read the vendored snapshot directly. Every test module that reads the corpus SHALL be selected by the scheduled runs' corpus selection without being listed by hand, and a check SHALL fail when a module reads a corpus file other than through the corpus root.

#### Scenario: An alternate corpus is read by every suite
- **WHEN** `$SLAYER_OSSIE_CORPUS` names a copy of the corpus holding an added construct, wide-table case, document and `invalid.txt` line
- **THEN** the completeness check, the wide-table suite, the corpus suites and the expression-fixture check each collect the added item

#### Scenario: A new corpus-reading test is selected
- **WHEN** a test module is added that reads the corpus through the corpus root, directly or through a shared helper
- **THEN** the scheduled runs' corpus selection collects it with no change to any workflow or list

#### Scenario: A vendored path bypassing the root fails
- **WHEN** a test module reads a file under the vendored snapshot by its path rather than through the corpus root
- **THEN** the check fails naming the module

### Requirement: The compliance page states what the gate proves
The compliance page SHALL claim Ossie Layer 3 under `conformance="ossie-l3"` on a database if and only if every wide-table cell on that database passes, stating that expressions inside a query are subject to the listed Layer 1 gaps, and SHALL otherwise state that Layer 3 is not claimed there and list every planned wide-table case. For Layer 1 it SHALL report, per database, the counts of pass, refused and gap cells, and list every refused and gap construct. It SHALL claim full Layer 1 if and only if no REQUIRED cell is a gap or a refusal. For Layer 2 it SHALL report, per database, the counts of pass, refused and gap query-case cells; list every planned or refused query case, Appendix A example and generated join family; and list each open claim condition (exact results for aggregates over exact numerics) as planned. It SHALL state that measures are discoverable through standard metadata on the SQL API and Flight SQL (`facade/discovery`, `lang/discovery`), and SHALL NOT list measure discovery as an open claim condition. It SHALL claim Layer 2 under `conformance="ossie-l2"` on a database if and only if every Layer 2 cell on that database passes and no claim condition is open, and SHALL otherwise state that Layer 2 is not claimed. The page SHALL name the Ossie release the corpus was measured against by the release tag and the commit the provenance names, and, while the provenance names no tag, the commit alone. A check SHALL assert that the page's lists, counts, claims, tag and commit equal the gate's declarations and the provenance.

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
- **WHEN** a query case is declared gap on any database, or a claim condition is open
- **THEN** the page states that Layer 2 is not claimed and lists the case or condition as planned

#### Scenario: The Layer 2 counts follow the declarations
- **WHEN** a query case's declaration on a database changes from gap to pass
- **THEN** the page check fails until that database's Layer 2 counts and the planned list agree with the declarations

#### Scenario: Measure discovery is no longer open
- **WHEN** the page check reads the open claim conditions
- **THEN** exact numerics is the only one, the page still states that Layer 2 is not claimed, and it describes measure discovery as delivered

#### Scenario: The page names the pinned release
- **WHEN** the provenance names an RC1 tag of 0.3.0 and its commit
- **THEN** the page check fails unless the page names that tag and that commit, and fails again when the provenance moves to the 0.3.0 release tag until the page names the release tag and its commit

### Requirement: The gate runs on pull requests, on a nightly schedule and on a weekly schedule
Pull requests SHALL run the gate's in-process suites on the vendored snapshot: the Layer 1 construct table, the wide-table cases, the query cases, the generated Layer 2 queries, Appendix A and the mixed-case column on SQLite and DuckDB, the corpus and wide-table cases compiled in every Tier-1 dialect, the completeness check and the compliance-page check. A nightly workflow SHALL run, on the vendored snapshot, every corpus-reading suite on SQLite and DuckDB and in every Tier-1 dialect's compile check, and the gate's database suites (the Layer 1 construct table, the wide-table cases, the query cases, the generated Layer 2 queries, Appendix A and the mixed-case column) on every server Tier-1 database. A weekly workflow SHALL fetch the newest upstream release tag of apache/ossie and run every suite on every Tier-1 database with the fetched copy as corpus root; a run started by hand SHALL be able to fetch the vendored snapshot, the newest release tag or apache/ossie `main` instead. The newest release tag SHALL be the tag of the highest version among the tags whose name is a version `X.Y.Z`, with any prefix and an optional `-incubating` and `-rcN` suffix, a release ranking above its release candidates; the fetched copy SHALL be the commit that tag names. Each scheduled workflow SHALL fail unless every database's run passes, SQLite and DuckDB included; a run that skips a database, including for missing credentials, SHALL fail the workflow. The compliance-page check, which pins the vendored revision, SHALL NOT run against the fetched copy.

#### Scenario: A skipped database fails the weekly run
- **WHEN** the weekly run's Snowflake job skips for lack of credentials
- **THEN** the workflow fails

#### Scenario: A pull request runs no server database
- **WHEN** a pull request's CI runs the gate
- **THEN** it runs on SQLite and DuckDB and compiles in every Tier-1 dialect, and starts no database server

#### Scenario: A DuckDB failure fails the nightly run
- **WHEN** a Layer 1, query or wide-table cell fails on DuckDB in the nightly run while every server database passes
- **THEN** the nightly workflow fails

#### Scenario: The weekly run reads upstream's query cases
- **WHEN** upstream holds the tags `osi-0.1.1-rc1`, a 0.3.0 RC1 tag and a 0.3.0 release tag
- **THEN** the weekly run fetches the commit of the 0.3.0 release tag, and the query cases, their declaration check, the generated queries and Appendix A run on every Tier-1 database with it as corpus root

#### Scenario: A run by hand reads upstream main
- **WHEN** the workflow is started by hand naming upstream `main`
- **THEN** every suite runs on every Tier-1 database with upstream `main` as corpus root

#### Scenario: No release tag fails the fetch
- **WHEN** upstream holds no tag whose name is a version
- **THEN** the weekly run fails as a fetch failure

### Requirement: The corpus is vendored at one upstream commit
The corpus provenance SHALL name exactly one apache/ossie commit, and, when that commit is the one an upstream release tag names, that tag; every vendored file SHALL be that commit's blob at its path. Re-vendoring SHALL refresh every managed path at once; no re-vendor of a part of the corpus SHALL exist. The schema copies the package ships SHALL equal the corpus's copies, except a copy held at an earlier revision while the issue that aligns SLayer with it is open; that copy's identity check SHALL be a strict expected failure naming the issue.

#### Scenario: One commit
- **WHEN** the provenance is read
- **THEN** it names one commit and no other revision, and every listed file's blob sha matches its vendored bytes

#### Scenario: A release tag is recorded
- **WHEN** the corpus is re-vendored at the commit a 0.3.0 release-candidate tag names
- **THEN** the provenance names that tag and that commit, and a re-vendor at a commit no tag names records no tag

#### Scenario: A held packaged schema
- **WHEN** the packaged `ontology.json` is held at its pre-freeze bytes while the Layer 4 alignment is open
- **THEN** its identity check with the corpus copy is a strict expected failure naming that issue, which fails the run once the two copies agree

### Requirement: The corpus drift check compares the managed set
The drift check SHALL compare the corpus provenance with the managed set at an upstream revision, the newest upstream release tag unless one is named: every upstream file under a managed path that the corpus lacks, every vendored file upstream no longer has, every vendored file whose upstream content differs and every listed file missing from the corpus SHALL each be reported by path, and any of them SHALL fail the check as drift. A newest release tag other than the tag the provenance names SHALL be reported and SHALL fail the check as drift. A difference in the schema's formatting alone SHALL NOT be drift. The check SHALL fail as a fetch failure, distinct from drift, only when an upstream request fails, returns an incomplete listing, or finds no release tag.

#### Scenario: A file upstream removed
- **WHEN** a vendored file is absent from upstream's tree at the compared revision
- **THEN** the check reports the file as removed upstream and fails as drift, not as a fetch failure

#### Scenario: A file upstream added
- **WHEN** upstream holds a file under a managed path that the corpus lacks
- **THEN** the check reports the file as added upstream and fails as drift

#### Scenario: A changed file
- **WHEN** a vendored file's upstream content differs
- **THEN** the check prints the file's diff and fails as drift

#### Scenario: A reformatted schema
- **WHEN** upstream's schema differs from the vendored one only in key order or whitespace
- **THEN** the check reports no drift

#### Scenario: A named revision
- **WHEN** the check runs against the commit the provenance names
- **THEN** it compares with that commit's tree and content and reports no drift

#### Scenario: A newer release tag
- **WHEN** the provenance names the 0.3.0 RC1 tag and upstream has since tagged the 0.3.0 release
- **THEN** the check reports the release tag as newer than the pinned one and fails as drift

#### Scenario: The pinned release tag
- **WHEN** the provenance names the newest upstream release tag and the corpus equals that tag's managed set
- **THEN** the check reports no drift, whatever upstream `main` holds

#### Scenario: A vendored file missing locally
- **WHEN** a file the provenance lists is missing from the corpus
- **THEN** the check reports it by path and fails as drift

#### Scenario: An upstream request fails
- **WHEN** the tree request fails, or returns a truncated listing
- **THEN** the check fails as a fetch failure

## ADDED Requirements

### Requirement: The pinned release has no wide-table or query-case gap
At the release the provenance names, every wide-table case and every query case of the corpus SHALL be declared pass on every Tier-1 database under every conformance it runs under, except a wide-table row case's run under the default conformance that the gate's rules declare refused; no wide-table or query-case cell SHALL be declared gap.

#### Scenario: A field selected bare and aliased on SQL Server
- **WHEN** case `a09_aliases` runs on SQL Server under the default conformance and under `conformance="ossie-l3"`
- **THEN** it returns its expected rows under each, and its declaration is pass on every Tier-1 database

#### Scenario: A new gap at the pin fails
- **WHEN** a wide-table or query case is declared gap on any Tier-1 database
- **THEN** the declaration check fails naming the case and the database
