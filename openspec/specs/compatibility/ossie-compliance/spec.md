# compatibility/ossie-compliance Specification

## Purpose
The Ossie compliance gate: which upstream compliance suites SLayer claims, on which databases they run, how every result
cell is declared and judged, how the vendored corpus tracks upstream releases, and what the compliance page may claim from it.

## Requirements

### Requirement: The gate runs every claimed suite on every Tier-1 database
The gate SHALL consist of these suites, read from the corpus root:
- the Layer 1 construct table (every REQUIRED and RECOMMENDED construct of `core-spec/expression_language.md`), executed on every Tier-1 database;
- every wide-table case script `compliance/wide_table/<case>.ost`, executed on every Tier-1 database on the data and model its script loads, under `conformance="ossie"` through the result binding its script reads (`executeLower`: `result_binding="sql"`; `executeJson`: `result_binding="json"`) and, for a row case, under the default conformance; a case upstream marks `skip` SHALL run like any other, and a script the gate cannot read SHALL fail the gate rather than be skipped;
- every query case of every Layer 2 case script `compliance/query/<case>.ost`, executed through SLayer SQL on every Tier-1 database on the scott data and model its script loads, under `conformance="slayer"` and under `conformance="ossie"`, its result compared with the case's expected table by upstream's rules; upstream's reference expansion SHALL NOT be executed, and a script the gate cannot read SHALL fail the gate rather than be skipped;
- the generated Layer 2 queries and the worked examples of Layer 2's Appendix A, executed on every Tier-1 database under both conformances;
- the exact-aggregates case: `SUM`, `MIN` and `MAX` of a `Decimal` field of a plain Ossie document, whose field names no database type, and `AGG` of a measure summing that field, over values no double tells apart, executed through SLayer SQL on every Tier-1 database under `conformance="slayer"` and under `conformance="ossie"`; each result SHALL be a decimal equal to the exact value, and a floating-point result SHALL fail the case even when its value compares equal;
- a mixed-case source column read through a relationship as a dimension, a filter and a metric input, executed on every Tier-1 database;
- every corpus document's metrics, compiled in every Tier-1 dialect;
- the expression fixtures `compliance/expressions/valid.txt` and `invalid.txt`, the portability ladder m0–m8, and the corpus load and round trip, once each.

A case script's data and model SHALL be the ones the script itself names: `connect("<name>")` reads the fixture SQL `<name>/<name>.sql` beside the scripts, and each `modelFile(…)` the model document it names. The gate SHALL keep no list of fixtures of its own: every fixture a script of the corpus root connects to SHALL be seeded and every model a script names SHALL be stored, and a fixture or model a script names that is missing or cannot be loaded SHALL fail the gate naming the script.

The Tier-1 databases SHALL be SQLite, DuckDB, Postgres, MySQL, MariaDB, ClickHouse, SQL Server, Trino, Presto, Snowflake, BigQuery, MotherDuck, Oracle, Spark and Redshift; every requirement that names the Tier-1 databases or dialects SHALL mean this set, and a dialect shared by two of them (DuckDB's, by DuckDB and MotherDuck) SHALL count once wherever the gate compiles in every Tier-1 dialect. Oracle SHALL run every executed suite on each of its releases 18c, 21c and 23ai against one declared state per cell, and a release whose result differs from that state SHALL fail the gate. Every executed suite SHALL seed each database from one canonical form of its fixture: upstream's fixture SQL of every fixture a case script connects to, the Appendix A fixture, the exact-aggregates fixture and the Layer 1 seed SHALL load into every Tier-1 database with the same rows, and a database that cannot be seeded SHALL fail the gate rather than skip. The exact-aggregates fixture SHALL keep every digit of its values on every database; on SQLite, which has no decimal type, its column SHALL hold them as decimal text. EXPERIMENTAL constructs SHALL NOT be part of the gate.

#### Scenario: A wide-table case runs on a server database
- **WHEN** the gate runs on MySQL
- **THEN** case `a08_model_metric_components` runs on the `retail` data and `retail_model` seeded into MySQL and returns its expected rows

#### Scenario: A wide-table case runs through its script's binding
- **WHEN** the gate runs case `a25_duplicate_output_names` (an `executeLower` script) and case `a27_json_same_metric_name` (an `executeJson` script) under `conformance="ossie"`
- **THEN** the first runs with `result_binding="sql"` and the second with `result_binding="json"`

#### Scenario: A query case runs on a server database
- **WHEN** the gate runs on Postgres
- **THEN** case `a10_cte_passes_measures_through` runs on the scott data and `scott_model` seeded into Postgres, under each conformance, and returns `(10, 1300.00, 1)`, `(20, 1900.00, 2)`, `(30, 6550.00, 5)` in order

#### Scenario: The gate runs on Presto
- **WHEN** the gate runs on Presto, on a `prestodb/presto` server's `memory` catalog
- **THEN** every fixture seeds, and every cell passes or holds its declared state: the microsecond `TIME '10:30:00.123456'` row is refused at plan time with a typed error, and every other Layer 1 row, wide-table case, query case, generated query, Appendix A example and the exact-aggregates case passes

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

#### Scenario: A query case runs on MotherDuck
- **WHEN** the gate runs on MotherDuck
- **THEN** case `a10_cte_passes_measures_through` runs on the scott data and `scott_model` seeded into a MotherDuck database of its own, under each conformance, and returns `(10, 1300.00, 1)`, `(20, 1900.00, 2)`, `(30, 6550.00, 5)` in order

#### Scenario: DuckDB's dialect compiles once
- **WHEN** the gate compiles every corpus document's metrics in every Tier-1 dialect
- **THEN** it compiles each in DuckDB's dialect once, not once for DuckDB and again for MotherDuck

#### Scenario: The gate runs on Spark
- **WHEN** the gate runs on Spark, on the Thrift server of Spark 3.5 and of the newest Spark 4
- **THEN** on each version every fixture seeds, and every Layer 1 row, wide-table case, query case, generated query, Appendix A example and the exact-aggregates case passes

#### Scenario: Oracle runs on every release
- **WHEN** the gate runs on Oracle
- **THEN** every executed suite runs on Oracle 18c, 21c and 23ai against Oracle's one declared state per cell, and a release whose result differs from that state, or that cannot be started or seeded, fails the gate

### Requirement: Every cell has one declared state
Each (Layer 1 row, database), (wide-table case, database), (query case, database), (Appendix A example, database) and (exact-aggregates case, database) cell, and each (generated query, database) cell, SHALL be declared in exactly one state: **pass** (Ossie's value, or Ossie's rows or error code); **refused** (a typed SLayer error, asserted by class and listed on the compliance page); or **gap** (a strict expected failure naming the issue that will add the construct, asserted by error class). A query case, Appendix A or exact-aggregates cell SHALL be pass only when it returns its expected rows under both `conformance="slayer"` and `conformance="ossie"`. A refused state SHALL be allowed for a RECOMMENDED row, and for a REQUIRED row, a query case, an Appendix A example, the exact-aggregates case or a generated query only where the database has no translation for a construct it uses. A wide-table row case's run under the default conformance SHALL be refused only where its query gives two entries one alias, which a native result keyed by name cannot hold; its run under `conformance="ossie"` SHALL NOT be refused. A value other than Ossie's SHALL fail the gate in every state. The declared cells SHALL equal the discovered cells: a discovered row, case, example or generated-query family with no declaration, and a declaration naming no discovered row, case, example or generated-query family, SHALL each fail the gate. A REQUIRED construct whose cells are not all pass SHALL NOT be declared pass on one database and refused on another unless that database has no translation.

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
- **THEN** its default-conformance run raises `DuplicateMetricNameError` as declared refused, and its `conformance="ossie"` run returns its expected rows

#### Scenario: The exact-aggregates case is declared pass everywhere
- **WHEN** the declarations are read
- **THEN** the exact-aggregates case has one declared state on each Tier-1 database, and each is pass

### Requirement: The Layer 1 table covers the spec in both directions
Every construct the spec as read lists under a heading marked REQUIRED or RECOMMENDED, at any heading depth — every table row, every listed syntax form, every supported date part, cast target and frame clause — SHALL have a row, and every row SHALL name a construct the spec lists. Each row's argument counts SHALL match the spec's syntax. A line inside a REQUIRED or RECOMMENDED section that the check cannot classify SHALL fail the check rather than be skipped. Sections marked EXPERIMENTAL SHALL have no rows.

#### Scenario: A new upstream construct fails the check
- **WHEN** the spec as read gains a row in a REQUIRED table that no Layer 1 row names
- **THEN** the completeness check fails naming the construct

#### Scenario: A RECOMMENDED construct has a row
- **WHEN** the completeness check reads section "Trigonometric (RECOMMENDED)"
- **THEN** `SIN`, `COS`, `TAN`, `ASIN`, `ACOS`, `ATAN`, `ATAN2`, `RADIANS`, `DEGREES` and `PI` each have a row

#### Scenario: An unrecognised line fails closed
- **WHEN** a REQUIRED section of the spec as read holds a line that is neither a table row, a syntax listing, a list item nor known prose
- **THEN** the completeness check fails naming the line

### Requirement: Results compare by logical type
A cell's value SHALL be compared to Ossie's by its logical type: an exact number exactly, with no float conversion; a boolean as a boolean, never equal to 1 or 0; a date, timestamp or time of day at the precision the row states; NULL only to NULL; a floating-point value within a stated tolerance only where the construct is approximate. On Oracle, which has no empty string, an expected empty text value SHALL compare equal to NULL, and to nothing else. A wide-table result SHALL compare its rows as a multiset, its header as the expected header, and its row order only where Ossie defines one.

#### Scenario: A boolean is not an integer
- **WHEN** a row whose Ossie value is `TRUE` returns `1` on a database
- **THEN** the cell's value is normalised from that database's boolean representation, and a `1` from an integer-typed result fails

#### Scenario: A decimal keeps its digits
- **WHEN** a row's Ossie value is `12.35` and the database returns `12.350000000000001`
- **THEN** the cell fails

#### Scenario: An empty string on Oracle
- **WHEN** a cell's Ossie value is the empty text `''`, and the cell returns NULL on Oracle and on Postgres
- **THEN** the Oracle cell passes and the Postgres cell fails

### Requirement: Current date and time rows read the database's clock
A row reading `CURRENT_DATE`, `CURRENT_TIMESTAMP` or `CURRENT_TIME` SHALL hold its value to lie within the instants captured immediately before and after the query, widened by one day to cover the database session's time zone, on every Tier-1 database.

#### Scenario: CURRENT_DATE is today
- **WHEN** the `CURRENT_DATE` row runs on Trino
- **THEN** its value is a date within one day of the dates captured around the query

### Requirement: One corpus root
Every test that reads a file of the corpus SHALL read it from `$SLAYER_OSSIE_CORPUS` when it is set and from the vendored snapshot otherwise, including the spec text the Layer 1 completeness check reads, the expression fixtures, upstream's validator and every collection of documents, cases and rungs; only re-vendoring and the drift check's own tests read the vendored snapshot directly. A check SHALL fail when a module reads a corpus file other than through the corpus root.

#### Scenario: An alternate corpus is read by every suite
- **WHEN** `$SLAYER_OSSIE_CORPUS` names a copy of the corpus holding an added construct, wide-table case, document and `invalid.txt` line
- **THEN** the completeness check, the wide-table suite, the corpus suites and the expression-fixture check each collect the added item

#### Scenario: A vendored path bypassing the root fails
- **WHEN** a test module reads a file under the vendored snapshot by its path rather than through the corpus root
- **THEN** the check fails naming the module

### Requirement: The compliance page states what the gate proves
The compliance page SHALL claim Ossie Layer 3 under `conformance="ossie"` on a database if and only if every wide-table cell on that database passes, stating that expressions inside a query are subject to the listed Layer 1 gaps, and SHALL otherwise state that Layer 3 is not claimed there and list every planned wide-table case. For Layer 1 it SHALL report, per database, the counts of pass, refused and gap cells, and list every refused and gap construct. It SHALL claim full Layer 1 if and only if no REQUIRED cell is a gap or a refusal. For Layer 2 it SHALL report, per database, the counts of pass, refused and gap query-case cells, and list every planned or refused query case, Appendix A example, generated join family and exact-aggregates case; the exact-aggregates cell SHALL NOT enter the query-case counts. It SHALL state that measures are discoverable through standard metadata on the SQL API and Flight SQL (`facade/discovery`, `lang/discovery`), and SHALL NOT list measure discovery as planned. It SHALL claim Layer 2 under `conformance="ossie"` on a database if and only if every Layer 2 cell on that database passes, stating that expressions inside a query are subject to the listed Layer 1 gaps, and SHALL otherwise state that Layer 2 is not claimed. No condition other than a declared cell SHALL withhold the Layer 2 claim. It SHALL name the Oracle releases the gate runs, and state that Oracle reads an empty text value as NULL and that the gate compares the two as equal there. The page SHALL name the Ossie release the corpus was measured against by the release tag and the commit the provenance names, and, while the provenance names no tag, the commit alone. A check SHALL assert that the page's lists, counts, claims, tag and commit equal the gate's declarations and the provenance.

#### Scenario: The full Layer 1 claim follows the gaps
- **WHEN** the last REQUIRED gap is declared pass
- **THEN** the page check fails until the page claims full Layer 1

#### Scenario: The Layer 3 claim names every database
- **WHEN** the page check reads the Layer 3 row
- **THEN** it names exactly the Tier-1 databases on which every wide-table cell passes, all fifteen, MotherDuck, Oracle, Spark and Redshift included, when no wide-table cell is a gap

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
- **THEN** it names exactly the Tier-1 databases on which every Layer 2 cell passes, all fifteen, MotherDuck, Oracle, Spark and Redshift included, when no Layer 2 cell is a gap, and the Layer 2 section states that expressions inside a query are subject to the listed Layer 1 gaps

#### Scenario: An exact-aggregates gap withdraws the Layer 2 claim
- **WHEN** the exact-aggregates case is declared gap on a database
- **THEN** the page check fails until the Layer 2 row no longer names that database and the Layer 2 section lists `exact-aggregates` as planned, and the per-database query-case counts are unchanged

#### Scenario: The page has a MotherDuck column
- **WHEN** the page check reads the Layer 1 and Layer 2 counts
- **THEN** MotherDuck has its own counts, equal to its declarations

#### Scenario: The page has a Spark column
- **WHEN** the page check reads the Layer 1 and Layer 2 count tables
- **THEN** Spark has its own counts, equal to its declarations

#### Scenario: The page names Oracle's releases
- **WHEN** the page check reads the page
- **THEN** it names Oracle 18c, 21c and 23ai as the releases the gate runs, and states Oracle's empty-text rule

### Requirement: Generated queries match the reference strategy
The gate SHALL generate a fixed, deterministic set of Layer 2 queries over the scott model, of two kinds:
- single-relation queries: grouping by no field, one field or two fields, NULL-bearing fields included; no filter, a row filter, or a filter that keeps no row; one or two measures; and a filtered CTE read by an aggregated query;
- joined queries: inner, left, right, full and cross joins, a self-join, a range join and a one-to-many join, with measures, grouping fields and filters taken from either side.

Each generated query's result SHALL equal the result of Layer 2's reference evaluation strategy for that query, executed on DuckDB over the source tables, where:
- each measure is reduced to one row per (relation occurrence, primary-key tuple) of its own relation occurrence, every key column grouped as itself, so the two sides of a self-join keep separate identities;
- a row that derives from no source row of the measure, such as an outer join's padding, is excluded by its relation occurrence's presence and never by the nullness of a key column;
- each group is correlated on every grouping expression with null-safe equality;
- a query with no grouping returns exactly one row, holding each aggregate's empty-input value when no source row survives.

Results SHALL be compared by upstream's rules: exact numerics by value with no tolerance; a column that is an average, or an expression over an average or a division, after rounding to 2 decimal places, halves away from zero; rows as a multiset. For every set of generated queries that share relations, filters and grouping and differ only in their measures (none, one or two), the grouping tuples each query returns SHALL equal the grouping domain computed by a field-only grouped query over the source tables. Each generated query SHALL run under both conformances.

#### Scenario: An empty grand total returns one row
- **WHEN** a generated query evaluates `AGG(emp_count)` and `AGG(sum_sal)` over `scott_model.emp` with no grouping and a filter that keeps no row
- **THEN** it returns exactly one row holding `0` and NULL, as the reference does

#### Scenario: A composite key keeps rows that differ in one key column
- **WHEN** a generated query evaluates a measure of `bonus`, whose primary key is `ename`, `job`, `sal` and `comm`
- **THEN** JONES's two bonuses, equal but for `comm`, count as two rows in the reference and in SLayer's result

#### Scenario: A fan-out join counts each source row once
- **WHEN** a generated query joins `emp` to `pet` on `empno` and evaluates `AGG(sum_sal)` per department
- **THEN** its reference counts each employee's salary once per department, and SLayer's result equals it

#### Scenario: The sides of a self-join keep their own rows
- **WHEN** a generated query joins `emp e` to `emp m` on `e.mgr = m.empno` and evaluates a measure of each side
- **THEN** each measure's reference aggregates its own side's distinct employees

#### Scenario: Closure across measures
- **WHEN** the generated queries grouping `scott_model.emp` by `mgr` under one filter select no measure, one measure and two measures
- **THEN** each returns the same `mgr` values, NULL included, equal to the field-only grouped query's values

### Requirement: Appendix A returns its rows
Each worked example A.1–A.7 of Layer 2's Appendix A SHALL run on every Tier-1 database under both conformances, over a fixture of `orders`, `order_items`, `sales`, `tickets` and `regions` whose data includes an order with several items, a region with sales and no tickets, and an order with no state. Each example SHALL return the exact rows its test states, and those rows SHALL equal the reference evaluation strategy's rows for the example on DuckDB. Where an example's rows are asserted in order, its query SHALL order them totally. A.7's view SHALL run as a CTE defining `sales_per_ticket` as a measure, read once on its own and once joined to a further relation. None SHALL be declared an expected failure.

#### Scenario: A.1 returns its rows
- **WHEN** A.1 runs on any Tier-1 database under each conformance
- **THEN** it returns one row per category holding the sum of that category's quantities

#### Scenario: The stated rows are the reference's rows
- **WHEN** the reference strategy for each example A.1–A.7 runs on DuckDB over the fixture
- **THEN** it returns exactly the rows the example's test states

#### Scenario: A.6's left join keeps a region without tickets
- **WHEN** A.6's left-join query runs
- **THEN** the region with sales and no tickets is returned with a ticket count of `0`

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
The drift check SHALL compare the corpus provenance with the managed set at an upstream revision, the newest upstream release tag unless one is named. The newest release tag SHALL be the tag of the highest version among the tags whose name is a version `X.Y.Z`, with any prefix and an optional `-incubating` and `-rcN` suffix, a release ranking above its release candidates; the compared revision SHALL be the commit that tag names. Every upstream file under a managed path that the corpus lacks, every vendored file upstream no longer has, every vendored file whose upstream content differs and every listed file missing from the corpus SHALL each be reported by path, and any of them SHALL fail the check as drift. A newest release tag other than the tag the provenance names SHALL be reported and SHALL fail the check as drift. A difference in the schema's formatting alone SHALL NOT be drift. The check SHALL fail as a fetch failure, distinct from drift, only when an upstream request fails, returns an incomplete listing, or finds no release tag.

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

#### Scenario: No release tag fails the fetch
- **WHEN** upstream holds no tag whose name is a version
- **THEN** the check fails as a fetch failure

### Requirement: A re-vendor surfaces each new failure as a gap
Every check of the vendored corpus that a re-vendor newly fails, and that SLayer does not meet yet, SHALL be a strict expected failure naming the issue that will make it pass, asserted by error class; such a check that passes SHALL fail the run. No check SHALL fail while the gate's suites are collected. A check that pins the corpus's contents (counts, manifests, declarations) SHALL be updated to the new contents where SLayer's behaviour is the specified one, never marked an expected failure.

#### Scenario: A new failure names its issue
- **WHEN** a corpus document that uses a structured table source fails to load after the re-vendor
- **THEN** each check it fails is a strict expected failure naming the Layer 1 documents issue

#### Scenario: A gap that starts passing
- **WHEN** a check declared an expected failure passes
- **THEN** the run fails until the expected failure is removed

#### Scenario: Collection succeeds
- **WHEN** the gate's suites are collected over the re-vendored corpus
- **THEN** no collection error occurs

### Requirement: Layer 1 rows pin the re-vendored expression semantics
The Layer 1 construct table SHALL hold rows whose expected values tell Ossie's meaning apart from the engines' common alternatives, each declared pass on every Tier-1 database:
- `GREATEST` and `LEAST` with a NULL argument, in the first and in a middle position, with two and with three arguments, yielding NULL;
- `ROUND` of an exact floating-point tie, at zero and at two digits, positive and negative, including a tie produced by true division of an exact value;
- `DAYOFWEEK` of a Sunday yielding `7`, through each spelling the table has for it;
- `DATEDIFF` on the spec's examples: `month` and `year` from `2015-12-31` to `2016-01-01` yielding `1`, `month` within one month yielding `0`, `day` between `TIMESTAMP_NTZ '2026-01-01 23:59:59'` and `TIMESTAMP_NTZ '2026-01-02 00:00:01'` yielding `1`, a reversed range yielding `-1`, and `week` across a `DATE_TRUNC('week', …)` boundary yielding `1`.

No gap SHALL name the issue that brings these constructs to the frozen spec.

#### Scenario: A NULL argument row passes everywhere
- **WHEN** the Layer 1 table runs on each Tier-1 database
- **THEN** its `GREATEST` and `LEAST` rows with a NULL argument yield NULL on every one

#### Scenario: A floating-point tie row passes everywhere
- **WHEN** the Layer 1 table runs on MySQL and on ClickHouse
- **THEN** its `ROUND` rows of exact floating-point ties yield the value away from zero

#### Scenario: The re-vendored query cases pass
- **WHEN** query cases `greatest_least_null` and `numeric_semantics` run on each Tier-1 database under both conformances
- **THEN** every query of each returns its expected table, and no declaration marks one a gap

### Requirement: The gate runs on pull requests and on a nightly schedule
Pull requests SHALL run the gate's in-process suites on the vendored snapshot: the Layer 1 construct table, the wide-table cases, the query cases, the generated Layer 2 queries, Appendix A, the exact-aggregates case and the mixed-case column on SQLite and DuckDB, the corpus and wide-table cases compiled in every Tier-1 dialect, the completeness check and the compliance-page check. A nightly workflow SHALL run, on the vendored snapshot, the gate's in-process suites on SQLite and DuckDB and in every Tier-1 dialect's compile check, and the gate's database suites (the Layer 1 construct table, the wide-table cases, the query cases, the generated Layer 2 queries, Appendix A, the exact-aggregates case and the mixed-case column) on every server Tier-1 database, MotherDuck included. No run SHALL fetch apache/ossie: the gate reads the vendored snapshot, which changes only by re-vendoring. The nightly workflow SHALL fail unless every database's run passes, SQLite and DuckDB included; a run that skips a database, including for missing credentials, SHALL fail the workflow. The nightly workflow SHALL run the gate on Spark once on Spark 3.5 and once on the newest Spark 4, and a version whose server cannot start SHALL fail the workflow. No pull request SHALL run the gate on MotherDuck.

#### Scenario: A skipped database fails the nightly run
- **WHEN** the nightly run's Snowflake job, or its Redshift job, skips for lack of credentials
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

#### Scenario: MotherDuck runs on the schedule only
- **WHEN** the nightly run starts without the MotherDuck token
- **THEN** the MotherDuck job fails, and no pull request's CI ever runs the gate on MotherDuck

#### Scenario: Spark runs on both versions
- **WHEN** the compliance workflow runs, on its schedule or by hand
- **THEN** one job runs the gate on Spark 3.5 and another on the newest Spark 4, and the workflow fails unless both pass

#### Scenario: A Spark version that cannot start fails the run
- **WHEN** a Spark job finds no Docker, no driver or no Thrift server
- **THEN** the job fails rather than skips

### Requirement: The pinned release has no wide-table or query-case gap
At the release the provenance names, every wide-table case and every query case of the corpus SHALL be declared pass on every Tier-1 database under every conformance it runs under, except a wide-table row case's run under the default conformance that the gate's rules declare refused; no wide-table or query-case cell SHALL be declared gap.

#### Scenario: A field selected bare and aliased on SQL Server
- **WHEN** case `a09_aliases` runs on SQL Server under the default conformance and under `conformance="ossie"`
- **THEN** it returns its expected rows under each, and its declaration is pass on every Tier-1 database

#### Scenario: A new gap at the pin fails
- **WHEN** a wide-table or query case is declared gap on any Tier-1 database
- **THEN** the declaration check fails naming the case and the database

### Requirement: The gate's Tier-1 databases are the datasource types marked Tier-1
Each datasource type SHALL carry whether it is Tier-1, in one place. The databases the gate runs on SHALL be exactly
the datasource types marked Tier-1, each counted once (MotherDuck apart from DuckDB), and a check in the unit suite
SHALL fail when the two differ.

#### Scenario: A type promoted to Tier-1 without the gate
- **WHEN** a datasource type is marked Tier-1 while the gate does not run on it
- **THEN** the unit suite fails naming that type

#### Scenario: A gate database not marked Tier-1
- **WHEN** the gate runs on a database whose datasource type is not marked Tier-1
- **THEN** the unit suite fails naming that type
