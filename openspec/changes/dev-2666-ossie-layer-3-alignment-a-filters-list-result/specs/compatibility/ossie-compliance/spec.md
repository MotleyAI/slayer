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

The Tier-1 databases SHALL be SQLite, DuckDB, Postgres, MySQL, ClickHouse, SQL Server, Trino, Snowflake and BigQuery. Every executed suite SHALL seed each database from one canonical form of its fixture: upstream's wide-table fixture SQL, upstream's scott fixture SQL, the Appendix A fixture and the Layer 1 seed SHALL load into every Tier-1 database with the same rows, and a database that cannot be seeded SHALL fail the gate rather than skip. EXPERIMENTAL constructs SHALL NOT be part of the gate.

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

#### Scenario: Every database seeds every fixture
- **WHEN** the `retail`, `stores`, `scott`, Appendix A and Layer 1 fixtures are seeded into each Tier-1 database
- **THEN** each table reads back with the same rows on every database

#### Scenario: The corpus compiles in every dialect
- **WHEN** every corpus document's metrics are compiled with a dry run on a datasource of each Tier-1 type
- **THEN** each metric yields SQL, or the typed error the corpus requirement names for it, identically in every dialect

### Requirement: Every cell has one declared state
Each (Layer 1 row, database), (wide-table case, database), (query case, database) and (Appendix A example, database) cell, and each (generated query, database) cell, SHALL be declared in exactly one state: **pass** (Ossie's value, or Ossie's rows or error code); **refused** (a typed SLayer error, asserted by class and listed on the compliance page); or **gap** (a strict expected failure naming the issue that will add the construct, asserted by error class). A query case or Appendix A cell SHALL be pass only when the example returns its expected rows under both `conformance="slayer"` and `conformance="ossie-l2"`. A refused state SHALL be allowed for a RECOMMENDED row, and for a REQUIRED row, a query case, an Appendix A example or a generated query only where the database has no translation for a construct it uses. A wide-table row case's run under the default conformance SHALL be refused only where its query gives two entries one alias, which a native result keyed by name cannot hold; its run under `conformance="ossie-l3"` SHALL NOT be refused. A value other than Ossie's SHALL fail the gate in every state. The declared cells SHALL equal the discovered cells: a discovered row, case, example or generated-query family with no declaration, and a declaration naming no discovered row, case, example or generated-query family, SHALL each fail the gate. A REQUIRED construct whose cells are not all pass SHALL NOT be declared pass on one database and refused on another unless that database has no translation.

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
- **WHEN** the corpus root holds a query script whose case no declaration names, as upstream `main` may in the weekly run
- **THEN** the gate fails naming the case

#### Scenario: A joined case waits for joined relations on every database
- **WHEN** case `b01_many_to_one_no_fan_out` runs on any Tier-1 database
- **THEN** it is a strict expected failure naming the issue that adds joined relations, and the gate fails if it passes

#### Scenario: One alias for two entries is refused only natively
- **WHEN** case `a26_duplicate_names_across_branches` runs on any Tier-1 database
- **THEN** its default-conformance run raises `DuplicateMetricNameError` as declared refused, and its `conformance="ossie-l3"` run returns its expected rows
