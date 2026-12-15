# Ossie compliance

This page states how far SLayer 2.0 complies with [Ossie](https://github.com/apache/ossie), layer by layer. Every
claim is measured against the Ossie specification vendored in SLayer's test suite, apache/ossie revision `772bcd4b`
(14 December 2026), and names the tests that back it. The Tier-1 databases are SQLite, DuckDB, PostgreSQL, MySQL,
ClickHouse, SQL Server, Trino, Snowflake and BigQuery. The compliance gate runs on SQLite and DuckDB on every pull
request (`tests/test_ossie_gate.py`), on the others nightly (`tests/integration/test_integration_ossie_gate.py`), and on
all nine weekly against upstream's `main`. ClickHouse is measured on server 25.12.

| Layer | Claim | Certified on |
|---|---|---|
| 1. Expression language | sound: every expression SLayer accepts has Ossie's meaning; some constructs are refused or planned | SQLite, DuckDB, PostgreSQL, MySQL, ClickHouse, SQL Server, Trino, Snowflake, BigQuery |
| 2. SQL queries | not claimed | — |
| 3. Wide-table queries | not claimed | — |
| 4. Ontologies and mappings | not claimed: Ossie defines no Layer 4 compliance suite | — |
| Semantic-model format | the vendored corpus loads, round-trips and grades portable, except the documents listed below | DuckDB |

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
| SQLite | 209 | 0 | 0 |
| DuckDB | 209 | 0 | 0 |
| PostgreSQL | 209 | 0 | 0 |
| MySQL | 208 | 1 | 0 |
| ClickHouse | 209 | 0 | 0 |
| SQL Server | 205 | 4 | 0 |
| Trino | 209 | 0 | 0 |
| Snowflake | 209 | 0 | 0 |
| BigQuery | 209 | 0 | 0 |

| Construct | Example | Status |
|---|---|---|
| `REGEXP_COUNT` | `REGEXP_COUNT(orders.status, 'n')` (RECOMMENDED), on MySQL and on SQL Server before 2025 | refused |
| `REGEXP_LIKE` | `REGEXP_LIKE(orders.status, '^pe')`, on SQL Server before 2025 | refused |
| `REGEXP_EXTRACT` | `REGEXP_EXTRACT(orders.status, 'e.d')`, on SQL Server before 2025 | refused |
| `REGEXP_REPLACE` | `REGEXP_REPLACE(orders.status, 'n', 'N')`, on SQL Server before 2025 | refused |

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
`conformance="slayer"` and `conformance="ossie-l2"`:

- every query case of upstream's `compliance/query` (62 cases over the scott model), verbatim, each result compared
  with the case's expected table by upstream's rules (`tests/test_ossie_gate.py`,
  `tests/integration/test_integration_ossie_gate.py`);
- generated queries over the scott model, one relation and joined, each compared with Layer 2's reference evaluation
  strategy run on DuckDB, and each grouping checked against the field-only grouping domain
  (`tests/test_ossie_l2_differential.py`);
- the worked examples of Layer 2's Appendix A, with exact rows (`tests/test_ossie_l2_appendix.py`).

Layer 2 is not claimed: the cases and the condition below are planned. Measures are discoverable through standard metadata on the
[SQL API](pg-facade.md#discovery) and [Flight SQL](flight-sql.md#discovery), which read SLayer SQL: `DESCRIBE`,
`information_schema.columns` and Flight field metadata mark each measure column. Per database, upstream's query cases
are:

| Database | Pass | Refused | Gap |
|---|---|---|---|
| SQLite | 59 | 0 | 3 |
| DuckDB | 59 | 0 | 3 |
| PostgreSQL | 59 | 0 | 3 |
| MySQL | 58 | 0 | 4 |
| ClickHouse | 59 | 0 | 3 |
| SQL Server | 59 | 0 | 3 |
| Trino | 59 | 0 | 3 |
| Snowflake | 59 | 0 | 3 |
| BigQuery | 59 | 0 | 3 |

| Case | Behaviour | Status |
|---|---|---|
| `greatest_least_null` | `GREATEST` and `LEAST` ignore a NULL argument | planned |
| `greatest_least_null.2` | `GREATEST` and `LEAST` ignore a NULL argument | planned |
| `greatest_least_null.3` | `GREATEST` and `LEAST` ignore a NULL argument | planned |
| `l2-exact-numerics` | an aggregate over an exact numeric returns a float | planned |
| `numeric_semantics` | on MySQL, `ROUND` does not round a tie away from zero | planned |

## Layer 3: wide-table queries

Under `conformance="ossie-l3"`, SLayer answers Ossie's wide-table queries with Ossie's rows, output names and error
codes: see [Ossie Layer 3](ossie-layer-3.md). Every case script of upstream's `compliance/wide_table` runs verbatim
under the strict binding on its data and model, seeded into each database, each answer and each error code compared
with the script's expected result. Expressions inside a query are subject to the listed Layer 1 gaps.

Layer 3 is not claimed: the vendored revision's `filters` list, result bindings and error order are planned, and the
cases below fail on every Tier-1 database unless the row names one.

| Case | Behaviour | Status |
|---|---|---|
| `a04_filter_on_dimension` | a `filters` list with one entry is refused | planned |
| `a09_aliases` | on SQL Server, a field selected bare and aliased is ordered twice and refused | planned |
| `a10_filter_without_dimension` | a `filters` list with one entry is refused | planned |
| `a11_filter_on_home_dataset` | a `filters` list with one entry is refused | planned |
| `a12_anchor_from_dimensions` | a `filters` list with one entry is refused | planned |
| `a13_filter_false_with_dimension` | a `filters` list with one entry is refused | planned |
| `a14_filter_false_without_dimension` | a `filters` list with one entry is refused | planned |
| `a15_unconnected_filter_false` | a `filters` list with one entry is refused | planned |
| `a20_filter_on_sale_year` | a `filters` list with one entry is refused | planned |
| `a23_duplicate_output_names` | two columns of the same output name raise `E_NAME_COLLISION` | planned |
| `a24_duplicate_names_across_branches` | two columns of the same output name raise `E_NAME_COLLISION` | planned |
| `a24_empty_filters` | an empty `filters` list is refused | planned |
| `a25_duplicate_output_names` | two columns of the same output name raise `E_NAME_COLLISION` | planned |
| `a26_duplicate_names_across_branches` | two columns of the same output name raise `E_NAME_COLLISION` | planned |
| `a27_json_same_metric_name` | two columns of the same output name raise `E_NAME_COLLISION` | planned |
| `a28_json_aliases` | the JSON result binding's column names are not returned | planned |
| `e03_empty_aggregation_query` | a `filters` list raises `E_INVALID_QUERY` before its own error | planned |
| `e07_aggregate_in_filter` | a `filters` list raises `E_INVALID_QUERY` before its own error | planned |
| `e08_window_in_filter` | a `filters` list raises `E_INVALID_QUERY` before its own error | planned |
| `e09_cross_dataset_filter` | a `filters` list raises `E_INVALID_QUERY` before its own error | planned |
| `e18_filter_path_from_metric` | a `filters` list raises `E_INVALID_QUERY` before its own error | planned |
| `e19_filter_path_from_anchor` | a `filters` list raises `E_INVALID_QUERY` before its own error | planned |
| `e21_order_name_before_filter` | a `filters` list raises `E_INVALID_QUERY` before its own error | planned |
| `e25_ambiguous_path_filter` | a `filters` list raises `E_INVALID_QUERY` before its own error | planned |
| `e27_deferred_multiple_filters` | two filters raise `E_INVALID_QUERY`, not `E_DEFERRED_MULTIPLE_FILTERS` | planned |
| `e28_order_multiple_filters_before_name` | two filters raise `E_INVALID_QUERY`, not `E_DEFERRED_MULTIPLE_FILTERS` | planned |
| `e31_json_errors_of_section_8_first` | a `filters` list raises `E_INVALID_QUERY` before its own error | planned |

Under the default binding (`conformance="slayer"`), SLayer's own query language is a superset: every Ossie query
answers with Ossie's rows (each row case of upstream's corpus runs under the default too), and SLayer also answers
queries Ossie refuses, with warnings. Result columns carry Ossie's output names only under the strict binding; by
default they keep SLayer's dotted names. A model-scoped metric is referenced by its bare name.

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
