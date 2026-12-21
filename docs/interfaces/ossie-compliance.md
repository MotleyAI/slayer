# Ossie compliance

This page states how far SLayer 2.0 complies with [Ossie](https://github.com/apache/ossie), layer by layer. Every
claim is measured against Ossie 0.3.0, the frozen specification vendored in SLayer's test suite: apache/ossie commit
`225f0d1b666db3e32137b899aff8777097f5d960` (15 December 2026, no release tag yet). Each claim names the tests that back
it.
The Tier-1 databases are SQLite, DuckDB, PostgreSQL, MySQL, MariaDB, ClickHouse, SQL Server, Trino, Presto,
Snowflake, BigQuery, MotherDuck and Oracle. The compliance gate runs on SQLite and DuckDB on every pull request
(`tests/test_ossie_gate.py`), and on all thirteen nightly on the vendored corpus
(`tests/integration/test_integration_ossie_gate.py` for the server databases). The corpus moves only when SLayer
re-vendors at a new Ossie release. ClickHouse is measured on server 25.12, MariaDB on 11.8,
and Oracle on each of 18c, 21c and 23ai against one declared result per case.
Oracle holds no empty text: there an expected `''` compares equal to NULL.

| Layer | Claim | Certified on |
|---|---|---|
| 1. Expression language | sound: every expression SLayer accepts has Ossie's meaning; some constructs are refused or planned | SQLite, DuckDB, PostgreSQL, MySQL, MariaDB, ClickHouse, SQL Server, Trino, Presto, Snowflake, BigQuery, MotherDuck, Oracle |
| 2. SQL queries | full, under `conformance="ossie"` | SQLite, DuckDB, PostgreSQL, MySQL, MariaDB, ClickHouse, SQL Server, Trino, Presto, Snowflake, BigQuery, MotherDuck, Oracle |
| 3. Wide-table queries | full, under `conformance="ossie"` | SQLite, DuckDB, PostgreSQL, MySQL, MariaDB, ClickHouse, SQL Server, Trino, Presto, Snowflake, BigQuery, MotherDuck, Oracle |
| 4. Ontologies and mappings | not claimed: Ossie defines no Layer 4 compliance suite | — |
| Semantic-model format | the vendored corpus loads, round-trips and grades portable, except the two `DateTimeTz` behaviours listed below | DuckDB |

Rows marked `planned` below are constructs SLayer does not support yet. Each is a test asserting Ossie's result,
expected to fail today; the test starts passing, and the row leaves this page, when SLayer supports it. Rows marked
`refused` are constructs SLayer rejects with a typed error and does not plan to add on the databases named.

## Layer 1: expression language

SLayer's expressions are a superset of `OSSIE_SQL_2026`. Where SLayer accepts an Ossie construct, it evaluates it
with Ossie's meaning on every Tier-1 database. The gate holds one case for every REQUIRED and RECOMMENDED construct of
`expression_language.md` (`tests/_dev2446_required_manifest.py`), checks that the specification lists no construct the
gate misses (`tests/test_dev2446_required_constructs.py`), and runs each case on every database. Every library function
also has executed cases with one meaning (`tests/test_dev2120_library_matrix.py`).

SLayer does not claim full Layer 1 compliance: it refuses or plans the constructs below. Per database, the gate's
cases are:

| Database | Pass | Refused | Gap |
|---|---|---|---|
| SQLite | 229 | 0 | 0 |
| DuckDB | 229 | 0 | 0 |
| PostgreSQL | 229 | 0 | 0 |
| MySQL | 228 | 1 | 0 |
| MariaDB | 228 | 1 | 0 |
| ClickHouse | 229 | 0 | 0 |
| SQL Server | 225 | 4 | 0 |
| Trino | 229 | 0 | 0 |
| Presto | 228 | 1 | 0 |
| Snowflake | 229 | 0 | 0 |
| BigQuery | 229 | 0 | 0 |
| MotherDuck | 229 | 0 | 0 |
| Oracle | 229 | 0 | 0 |

| Construct | Example | Status |
|---|---|---|
| `REGEXP_COUNT` | `REGEXP_COUNT(orders.status, 'n')` (RECOMMENDED), on MySQL, on MariaDB and on SQL Server before 2025 | refused |
| `REGEXP_LIKE` | `REGEXP_LIKE(orders.status, '^pe')`, on SQL Server before 2025 | refused |
| `REGEXP_EXTRACT` | `REGEXP_EXTRACT(orders.status, 'e.d')`, on SQL Server before 2025 | refused |
| `REGEXP_REPLACE` | `REGEXP_REPLACE(orders.status, 'n', 'N')`, on SQL Server before 2025 | refused |
| `TIME '10:30:00'` | `TIME '10:30:00.123456'`, on Presto, whose time of day holds milliseconds | refused |

Ossie's window functions run in every position (see
[SQL window functions](../concepts/expressions.md#sql-window-functions-over)); `COUNT(DISTINCT …)`, `MEDIAN` and
`PERCENTILE_CONT` under `OVER` run only where the database windows them (see
[Database support](../database-support.md#window-functions)). `EXTRACT(DAYOFWEEK FROM x)` is ISO (Monday 1,
Sunday 7), as Ossie fixes it and as `date_part('day_of_week', x)` is; Ossie does not fix `MILLISECOND`'s meaning, so
SLayer rules it: `EXTRACT(MILLISECOND FROM x)` is the millisecond component (0 to 999, truncated).
Both are parts only: `DAYOFWEEK(x)` and `MILLISECOND(x)` are refused, as those function names mean other numberings
on several databases.

## Layer 2: SQL queries

[SLayer SQL](slayer-sql.md) is SLayer's Layer 2 front end. The gate runs, on every Tier-1 database, under both
`conformance="slayer"` and `conformance="ossie"`:

- every query case of upstream's `compliance/query` (62 cases over the scott model), verbatim, each result compared
  with the case's expected table by upstream's rules (`tests/test_ossie_gate.py`,
  `tests/integration/test_integration_ossie_gate.py`);
- generated queries over the scott model, one relation and joined, each compared with Layer 2's reference evaluation
  strategy run on DuckDB, and each grouping checked against the field-only grouping domain
  (`tests/test_ossie_l2_differential.py`);
- the worked examples of Layer 2's Appendix A, with exact rows (`tests/test_ossie_l2_appendix.py`);
- the exact-aggregates case: `SUM`, `MIN` and `MAX` of a `Decimal` field and `AGG` of a measure summing it, over
  values no double can tell apart, each result a decimal with every digit (`tests/test_ossie_gate.py`,
  `tests/integration/test_integration_ossie_gate.py`).

Layer 2 is claimed under `conformance="ossie"` on every Tier-1 database. Expressions inside a query are subject to the listed Layer 1 gaps.
`AVG` over a `Decimal` returns a `Float`; Ossie does not fix its type. Measures are discoverable through standard metadata on the
[SQL API](pg-facade.md#discovery) and [Flight SQL](flight-sql.md#discovery), which read SLayer SQL: `DESCRIBE`,
`information_schema.columns` and Flight field metadata mark each measure column. Per database, upstream's query cases
are:

| Database | Pass | Refused | Gap |
|---|---|---|---|
| SQLite | 62 | 0 | 0 |
| DuckDB | 62 | 0 | 0 |
| PostgreSQL | 62 | 0 | 0 |
| MySQL | 62 | 0 | 0 |
| MariaDB | 62 | 0 | 0 |
| ClickHouse | 62 | 0 | 0 |
| SQL Server | 62 | 0 | 0 |
| Trino | 62 | 0 | 0 |
| Presto | 62 | 0 | 0 |
| Snowflake | 62 | 0 | 0 |
| BigQuery | 62 | 0 | 0 |
| MotherDuck | 62 | 0 | 0 |
| Oracle | 62 | 0 | 0 |

## Layer 3: wide-table queries

Under `conformance="ossie"`, SLayer answers Ossie's wide-table queries with Ossie's rows, result bindings and error
codes: see [Ossie Layer 3](ossie-layer-3.md). Every case script of upstream's `compliance/wide_table` runs verbatim
under the strict binding on its data and model, seeded into each database, each answer and each error code compared
with the script's expected result: a JSON case's columns by name, expression and SQL name, a SQL case's header and
positional rows. Expressions inside a query are subject to the listed Layer 1 gaps.

Under the default binding (`conformance="slayer"`), SLayer's own query language is a superset: every Ossie query
answers with Ossie's rows (each row case of upstream's corpus runs under the default too), and SLayer also answers
queries Ossie refuses, with warnings. By default result columns keep SLayer's dotted names, keyed by name, so a query
giving two entries one alias is refused there with `DuplicateMetricNameError`; the strict binding answers it:

| Case | Behaviour | Status |
|---|---|---|
| `a26_duplicate_names_across_branches` | under the default binding, two entries of one alias are refused | refused |

A model-scoped metric is referenced by its bare name.

## Layer 4: ontologies and mappings

SLayer supports Ossie Layer 4 ontologies and mappings: it imports, checks, stores and exports them, shows their concepts to agents, checks the semantic model and its data against them, and answers queries written in their concepts and relationships. Ossie defines no Layer 4 compliance suite, so SLayer claims no Layer 4 compliance. `requires` and `derived_by` rules are read in the Ontology Working Group's formula language, which is not yet part of the Ossie specification; SLayer evaluates a stated subset and reports every rule it does not evaluate, with the reason.

## Semantic-model format

SLayer stores Ossie semantic-model documents natively. What passes, against the vendored revision:

- every document of the vendored corpus passes upstream's validator, stores and loads, binds and compiles every
  metric, and exports back to the same document (`tests/test_dev2243_corpus.py`); a dataset-scoped metric whose only
  form is a non-portable entry reading another dataset loads with a warning and is not evaluable;
- a model is stored flat or split (Ossie's multi-file models), imports and exports in either layout, and round-trips
  between them with no change in any Ossie-defined key;
- upstream's portability grader grades `slayer ossie-roundtrip <in> <out>` portable on every rung of its ladder
  (`tests/test_dev2243_portability_grader.py`).

SLayer intends to accept any valid Ossie document; beyond the corpus that is not proven. The behaviours below are
known not to follow Ossie yet:

| Case | Behaviour | Status |
|---|---|---|
| `format-datetimetz-truncation` | truncating a `DateTimeTz` field drops its time zone | planned |
| `format-datetimetz-offset-literal` | a timestamp literal with a UTC offset cannot be compared with a `DateTimeTz` field | planned |

Ossie does not say whether a name's value is an identifier or a plain string; SLayer reads it as a plain string, so quote marks in a stored name are part of the name.
