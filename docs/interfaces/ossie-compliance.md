# Ossie compliance

This page reports how much of [Ossie](https://github.com/apache/ossie), the open standard for semantic models, SLayer
passes. It covers each of Ossie's four layers and its semantic-model format, on each Tier-1 database.
Read it before you bring Ossie models or Ossie tools to SLayer.

In short: SLayer passes all of Layer 3 on nine databases, and its expressions keep Ossie's meaning. Ossie's test
models load and export unchanged. Layer 2 is not claimed yet, and Ossie has no test suite for Layer 4.

| Layer | Claim | Certified on |
|---|---|---|
| 1. Expression language | sound: every expression SLayer accepts has Ossie's meaning; some constructs are refused or planned | SQLite, DuckDB, PostgreSQL, MySQL, ClickHouse, SQL Server, Trino, Snowflake, BigQuery |
| 2. SQL queries | not claimed | — |
| 3. Wide-table queries | full, under `conformance="ossie-l3"` | SQLite, DuckDB, PostgreSQL, MySQL, ClickHouse, SQL Server, Trino, Snowflake, BigQuery |
| 4. Ontologies and mappings | not claimed: Ossie defines no Layer 4 compliance suite | — |
| Semantic-model format | the vendored corpus loads, round-trips and grades portable, except the documents listed below | DuckDB |

## How it is measured

Every claim is measured against Ossie 0.3.0, as vendored in SLayer's test suite: apache/ossie commit
`225f0d1b666db3e32137b899aff8777097f5d960`. That commit is from 15 December 2026 and has no release tag yet. The
tests change only when SLayer vendors a new Ossie release.

- **Databases.** The nine Tier-1 databases above. ClickHouse is measured on server 25.12.
- **When.** SQLite and DuckDB on every pull request (`tests/test_ossie_gate.py`). All nine every night
  (`tests/integration/test_integration_ossie_gate.py`).
- **Counts.** Per database, how many cases pass, are refused, or are gaps. A gap is a `planned` case.

The tables below list every case that does not pass:

| Status | Meaning |
|---|---|
| `planned` | SLayer does not support it yet. Its test expects Ossie's result and fails today. The row goes when it passes. |
| `refused` | SLayer rejects it with an error, and does not plan to add it on the databases named. |

## Layer 1: expression language

SLayer's expressions are a superset of Ossie's (`OSSIE_SQL_2026`). Every expression SLayer accepts has Ossie's meaning
on every Tier-1 database. A few constructs are refused on some databases, so full Layer 1 is not claimed.

The tests have one case per REQUIRED and RECOMMENDED construct of Ossie's `expression_language.md`
(`tests/_dev2446_required_manifest.py`). A second test checks that the list misses none
(`tests/test_dev2446_required_constructs.py`). Library functions have their own cases
(`tests/test_dev2120_library_matrix.py`).

| Database | Pass | Refused | Gap |
|---|---|---|---|
| SQLite | 229 | 0 | 0 |
| DuckDB | 229 | 0 | 0 |
| PostgreSQL | 229 | 0 | 0 |
| MySQL | 228 | 1 | 0 |
| ClickHouse | 229 | 0 | 0 |
| SQL Server | 225 | 4 | 0 |
| Trino | 229 | 0 | 0 |
| Snowflake | 229 | 0 | 0 |
| BigQuery | 229 | 0 | 0 |

| Construct | Example | Status |
|---|---|---|
| `REGEXP_COUNT` | `REGEXP_COUNT(orders.status, 'n')` (RECOMMENDED), on MySQL and on SQL Server before 2025 | refused |
| `REGEXP_LIKE` | `REGEXP_LIKE(orders.status, '^pe')`, on SQL Server before 2025 | refused |
| `REGEXP_EXTRACT` | `REGEXP_EXTRACT(orders.status, 'e.d')`, on SQL Server before 2025 | refused |
| `REGEXP_REPLACE` | `REGEXP_REPLACE(orders.status, 'n', 'N')`, on SQL Server before 2025 | refused |

Notes:

- **Window functions** run in every position. See [SQL window functions](../concepts/expressions.md#sql-window-functions-over).
  `COUNT(DISTINCT …)`, `MEDIAN` and `PERCENTILE_CONT` with `OVER` run only where the
  [database can window them](../database-support.md#window-functions).
- **`EXTRACT(DAYOFWEEK FROM x)`** counts Monday as 1 and Sunday as 7, as Ossie says.
- **`EXTRACT(MILLISECOND FROM x)`** returns the millisecond part, 0 to 999. Ossie leaves this open, so SLayer chose.
- **`DAYOFWEEK(x)` and `MILLISECOND(x)` are refused.** These function names count differently on different databases.

## Layer 2: SQL queries

Layer 2 is Ossie's SQL query. [SLayer SQL](slayer-sql.md) is SLayer's Layer 2 front end. Layer 2 is not claimed:
one case below is still planned.

On every Tier-1 database, under both `conformance="slayer"` and `conformance="ossie-l2"`, the tests run:

- Every query case of Ossie's `compliance/query` suite, 62 cases over the scott model, each result compared with
  Ossie's expected table (`tests/test_ossie_gate.py`, `tests/integration/test_integration_ossie_gate.py`).
- Generated queries over the scott model, compared with Ossie's reference evaluation on DuckDB
  (`tests/test_ossie_l2_differential.py`).
- The worked examples of Layer 2's Appendix A, with exact rows (`tests/test_ossie_l2_appendix.py`).

Measures are discoverable through standard metadata on the [SQL API](pg-facade.md#discovery) and
[Flight SQL](flight-sql.md#discovery). `DESCRIBE`, `information_schema.columns` and Flight field metadata mark each
measure column.

| Database | Pass | Refused | Gap |
|---|---|---|---|
| SQLite | 62 | 0 | 0 |
| DuckDB | 62 | 0 | 0 |
| PostgreSQL | 62 | 0 | 0 |
| MySQL | 62 | 0 | 0 |
| ClickHouse | 62 | 0 | 0 |
| SQL Server | 62 | 0 | 0 |
| Trino | 62 | 0 | 0 |
| Snowflake | 62 | 0 | 0 |
| BigQuery | 62 | 0 | 0 |

| Case | Behaviour | Status |
|---|---|---|
| `l2-exact-numerics` | an aggregate over an exact numeric returns a float | planned |

## Layer 3: wide-table queries

Layer 3 is Ossie's wide-table query: dimensions, metrics and one filter. In strict mode, `conformance="ossie-l3"`,
SLayer answers it with Ossie's rows, column names and error codes. See [Ossie Layer 3](ossie-layer-3.md).

Every case of Ossie's `compliance/wide_table` suite runs as written in strict mode, on each database. Each answer and
each error code must match Ossie's expected result. Expressions inside a query are subject to the listed Layer 1 gaps.

The default mode, `conformance="slayer"`, answers every Ossie query with Ossie's rows too. It also answers queries Ossie
refuses, with warnings. One case differs, because default results are keyed by column name:

| Case | Behaviour | Status |
|---|---|---|
| `a26_duplicate_names_across_branches` | under the default binding, two entries of one alias are refused | refused |

## Layer 4: ontologies and mappings

SLayer supports Ossie [ontologies](../concepts/ontologies.md) and mappings. It imports, checks, stores and exports
them, and answers queries written in their concepts. Ossie defines no Layer 4 test suite, so SLayer claims no Layer 4
compliance.

`requires` and `derived_by` rules use the Ontology Working Group's formula language, which is not yet part of Ossie.
SLayer evaluates part of it, and reports each rule it skips, with the reason.

## Semantic-model format

SLayer stores Ossie [semantic models](../concepts/semantic-models.md) as they are. Against the vendored release:

- **Every test document loads and exports unchanged.** Each passes Ossie's validator, loads, compiles every metric and
  exports back to the same text (`tests/test_dev2243_corpus.py`).
- **Flat and split layouts both work.** A model converts between one file and Ossie's multi-file layout with no change.
- **Ossie's portability grader passes.** `slayer ossie-roundtrip <in> <out>` grades portable on every level
  (`tests/test_dev2243_portability_grader.py`).

One exception: a dataset metric whose only form is a non-portable entry reading another dataset loads with a warning,
and cannot be queried. SLayer aims to accept any valid Ossie document, but only the test documents are proven. These
cases do not follow Ossie yet:

| Case | Behaviour | Status |
|---|---|---|
| `format-relationship-ai-context` | a relationship's `ai_context` is not shown when inspecting the dataset | planned |
| `format-is-time-role` | a field's `dimension.is_time` does not set whether it is a time dimension | planned |
| `format-is-time-axis` | a temporal field marked `is_time: false` is still taken as a time axis | planned |
| `format-metric-dialect` | a metric's dialect-specific expression is not used on that dialect | planned |
| `format-field-name-dot` | a field name containing a dot cannot be referenced | planned |
| `format-dataset-name-dot` | a dataset name containing a dot cannot be referenced | planned |
| `format-metric-name-punctuation` | a metric name containing a space or punctuation cannot be referenced | planned |
| `format-quoted-names-distinct` | names differing only by quoting (`"unit price"`, `unit_price`) collide | planned |
| `format-delimited-dataset-name` | a delimited dataset name (`"Order Lines"`) cannot be referenced | planned |
| `format-quoted-column-expression` | a field expression naming a quoted column (`"Order Amount"`) is refused | planned |
| `format-decimal-exact` | `Decimal` aggregates are not exact | planned |
| `format-datetimetz-truncation` | truncating a `DateTimeTz` field drops its time zone | planned |
| `format-datetimetz-offset-literal` | a timestamp literal with a UTC offset cannot be compared with a `DateTimeTz` field | planned |

## See also

- [Ossie Layer 3](ossie-layer-3.md): how to run queries in strict mode.
- [Engine compliance](engine-compliance.md): which databases can evaluate Ossie measure-relation sources.
- [Database support](../database-support.md): what each database supports.
