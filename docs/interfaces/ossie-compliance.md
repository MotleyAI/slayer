# Ossie compliance

[Ossie](https://github.com/apache/ossie) is the open standard for semantic models. This page says what carries over
when you move Ossie models and Ossie tools into or out of SLayer. Each claim is a score on Ossie's own test suites,
per layer and per Tier-1 database.

In short: an Ossie expression computes the same value in SLayer, and an Ossie wide-table query returns Ossie's rows,
on nine databases. Ossie's test models load into SLayer and export back unchanged. Layer 2 is not claimed yet, and
Ossie has no test suite for Layer 4.

| Layer | Claim | Certified on |
|---|---|---|
| 1. Expression language | sound: every expression SLayer accepts has Ossie's meaning; some constructs are refused or planned | SQLite, DuckDB, PostgreSQL, MySQL, ClickHouse, SQL Server, Trino, Snowflake, BigQuery |
| 2. SQL queries | not claimed | — |
| 3. Wide-table queries | full, under `conformance="ossie-l3"` | SQLite, DuckDB, PostgreSQL, MySQL, ClickHouse, SQL Server, Trino, Snowflake, BigQuery |
| 4. Ontologies and mappings | not claimed: Ossie defines no Layer 4 compliance suite | — |
| Semantic-model format | Ossie's test models load, export back unchanged and grade portable, except the cases listed below | DuckDB |

## How it is measured

Every claim is against Ossie 0.3.0, at apache/ossie commit `225f0d1b666db3e32137b899aff8777097f5d960`. That commit is
from 15 December 2026 and has no release tag yet. The claims move to a newer Ossie only when SLayer adopts its release.

- **Databases.** The nine Tier-1 databases above. ClickHouse is measured on server 25.12.
- **How often.** We run Ossie's suites on all nine databases every night, so the scores stay current.
- **Counts.** Per database, how many cases pass, are refused, or are gaps. A gap is a `planned` case.

The tables below list every case that does not pass:

| Status | Meaning |
|---|---|
| `planned` | SLayer does not match Ossie here yet, and plans to. The row leaves this page once it does. |
| `refused` | SLayer rejects it with an error, and does not plan to add it on the databases named. |

## Layer 1: expression language

An Ossie expression (`OSSIE_SQL_2026`) that SLayer accepts computes the same value, on every Tier-1 database. A few
constructs are refused on some databases, so full Layer 1 is not claimed. SLayer also adds expressions of its own,
and those do not carry over to other Ossie tools.

The suite has one case for each REQUIRED and RECOMMENDED construct in Ossie's `expression_language.md`, and one for
each library function. We check that it misses none.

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
- **`EXTRACT(MILLISECOND FROM x)`** returns the millisecond part, 0 to 999. Ossie leaves this open, so other Ossie tools may differ.
- **`DAYOFWEEK(x)` and `MILLISECOND(x)` are refused.** These function names count differently on different databases.
  Use `EXTRACT` instead.

## Layer 2: SQL queries

Layer 2 is Ossie's SQL query. You send it to SLayer as [SLayer SQL](slayer-sql.md), through the SQL API or Flight
SQL. Layer 2 is not claimed yet, because one case below is still planned.

On every Tier-1 database, under both `conformance="slayer"` and `conformance="ossie-l2"`, we run:

- Every query case of Ossie's `compliance/query` suite: 62 cases over the scott model. Each result must match Ossie's
  expected table.
- Generated queries over the scott model, compared with Ossie's reference evaluation on DuckDB.
- The worked examples of Layer 2's Appendix A, with exact rows.

A SQL tool finds the measures through standard metadata on the [SQL API](pg-facade.md#discovery) and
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
each error code must match Ossie's expected result. An expression inside a query can still hit the Layer 1 refusals above.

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

SLayer stores Ossie [semantic models](../concepts/semantic-models.md) as they are. Against Ossie's own test models:

- **Every test model loads and exports unchanged.** Each passes Ossie's validator, loads, gets SQL for every metric,
  and exports back to the same text.
- **Flat and split layouts both work.** A model converts between one file and Ossie's multi-file layout with no change.
- **Ossie's portability grader passes.** It grades every model portable on every level. To check your own model, run
  `slayer ossie-roundtrip <in> <out>` and compare the output with the input.

One exception: a dataset metric whose only form is a non-portable entry reading another dataset loads with a warning,
and cannot be queried. SLayer aims to load any valid Ossie model, but only Ossie's test models are checked. These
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
