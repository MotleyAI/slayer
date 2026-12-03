# Ossie compliance

This page states how far SLayer 2.0 complies with [Ossie](https://github.com/apache/ossie), layer by layer. Every
claim is measured against the Ossie specification vendored in SLayer's test suite, apache/ossie revision `c2980498`
(26 November 2026), and names the tests that back it. The Tier-1 databases are SQLite, DuckDB, PostgreSQL, MySQL,
ClickHouse, SQL Server, Trino, Snowflake and BigQuery. The compliance gate runs on SQLite and DuckDB on every pull
request (`tests/test_ossie_gate.py`), on the others nightly (`tests/integration/test_integration_ossie_gate.py`), and on
all nine weekly against upstream's `main`. ClickHouse is measured on server 25.12.

| Layer | Claim | Certified on |
|---|---|---|
| 1. Expression language | sound: every expression SLayer accepts has Ossie's meaning; some constructs are refused or planned | SQLite, DuckDB, PostgreSQL, MySQL, ClickHouse, SQL Server, Trino, Snowflake, BigQuery |
| 2. SQL queries | not claimed | — |
| 3. Wide-table queries | conformant under `conformance="ossie-l3"` | SQLite, DuckDB, PostgreSQL, MySQL, ClickHouse, SQL Server, Trino, Snowflake, BigQuery |
| Semantic-model format | the vendored corpus loads, round-trips and grades portable | DuckDB |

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
| SQLite | 206 | 0 | 0 |
| DuckDB | 206 | 0 | 0 |
| PostgreSQL | 206 | 0 | 0 |
| MySQL | 205 | 1 | 0 |
| ClickHouse | 206 | 0 | 0 |
| SQL Server | 202 | 4 | 0 |
| Trino | 206 | 0 | 0 |
| Snowflake | 206 | 0 | 0 |
| BigQuery | 206 | 0 | 0 |

| Construct | Example | Status |
|---|---|---|
| `REGEXP_COUNT` | `REGEXP_COUNT(orders.status, 'n')` (RECOMMENDED), on MySQL and on SQL Server before 2025 | refused |
| `REGEXP_LIKE` | `REGEXP_LIKE(orders.status, '^pe')`, on SQL Server before 2025 | refused |
| `REGEXP_EXTRACT` | `REGEXP_EXTRACT(orders.status, 'e.d')`, on SQL Server before 2025 | refused |
| `REGEXP_REPLACE` | `REGEXP_REPLACE(orders.status, 'n', 'N')`, on SQL Server before 2025 | refused |

Ossie's window functions run in every position (see
[SQL window functions](../concepts/expressions.md#sql-window-functions-over)); `COUNT(DISTINCT …)`, `MEDIAN` and
`PERCENTILE_CONT` under `OVER` run only where the database windows them (see
[Database support](../database-support.md#window-functions)). Ossie does not fix `DAYOFWEEK`'s numbering or
`MILLISECOND`'s meaning, so SLayer rules them: `EXTRACT(DAYOFWEEK FROM x)` is ISO (Monday 1, Sunday 7), as
`date_part('day_of_week', x)` is, and `EXTRACT(MILLISECOND FROM x)` is the millisecond component (0 to 999, truncated).
Both are parts only: `DAYOFWEEK(x)` and `MILLISECOND(x)` are refused, as those function names mean other numberings
on several databases.

## Layer 2: SQL queries

[SLayer SQL](slayer-sql.md) is SLayer's Layer 2 front end. The gate runs, on every Tier-1 database, under both
`conformance="slayer"` and `conformance="ossie-l2"`:

- every query case of upstream's `compliance/query` (43 cases over the scott model), verbatim, each result compared
  with the case's expected table by upstream's rules (`tests/test_ossie_gate.py`,
  `tests/integration/test_integration_ossie_gate.py`);
- generated queries over the scott model, one relation and joined, each compared with Layer 2's reference evaluation
  strategy run on DuckDB, and each grouping checked against the field-only grouping domain
  (`tests/test_ossie_l2_differential.py`);
- the worked examples of Layer 2's Appendix A, with exact rows (`tests/test_ossie_l2_appendix.py`).

Layer 2 is not claimed: the cases, examples and conditions below are planned. Its other SQL interfaces
([SQL API](pg-facade.md), [Flight SQL](flight-sql.md)) are SLayer's own. Per database, upstream's query cases are:

| Database | Pass | Refused | Gap |
|---|---|---|---|
| SQLite | 11 | 0 | 32 |
| DuckDB | 11 | 0 | 32 |
| PostgreSQL | 11 | 0 | 32 |
| MySQL | 11 | 0 | 32 |
| ClickHouse | 11 | 0 | 32 |
| SQL Server | 11 | 0 | 32 |
| Trino | 11 | 0 | 32 |
| Snowflake | 11 | 0 | 32 |
| BigQuery | 11 | 0 | 32 |

| Case | Behaviour | Status |
|---|---|---|
| `a09_rollup_not_average_of_averages` | `ROLLUP` evaluates a measure again for each grouping set | planned |
| `a11_agg_in_where_subquery` | `AGG()` in a scalar subquery in `WHERE` | planned |
| `a12_aggregate_over_agg_values` | an ordinary aggregate over `AGG()` values | planned |
| `a14_agg_in_correlated_subquery` | `AGG()` in a correlated scalar subquery in `WHERE` | planned |
| `b01_many_to_one_no_fan_out` | a many-to-one join repeats no row of the measure | planned |
| `b02_filter_on_joined_relation` | a filter on the joined relation restricts the measure | planned |
| `b03_top_n_join_as_filter` | a join to a top-N subquery acts as a filter | planned |
| `b04_one_side_counted_once` | a measure of the "one" side counts each of its rows once | planned |
| `b05_manager_counted_once` | in a self-join, each manager is counted once | planned |
| `b05_manager_counted_once.2` | the owners' salary, by species of pet | planned |
| `b06_range_join_fan_out` | fan-out through a range join | planned |
| `b07_three_way_join_fan_out` | fan-out in a three-way join | planned |
| `b08_many_to_many_chasm_trap` | a many-to-many join repeats rows on both sides | planned |
| `b08_many_to_many_chasm_trap.2` | employees and their manager's pets | planned |
| `b08_many_to_many_chasm_trap.3` | bonus and pet both join to emp | planned |
| `b09_inner_join_matched_rows` | an inner join keeps each side's matched rows | planned |
| `b09_inner_join_matched_rows.2` | an inner join, second case | planned |
| `b10_left_join_null_padding` | a NULL-padded row adds nothing to a measure | planned |
| `b10_left_join_null_padding.2` | a left join, second case | planned |
| `b11_right_join_keeps_non_managers` | a right join keeps the employees that manage nobody | planned |
| `b11_right_join_keeps_non_managers.2` | a right join, second case | planned |
| `b12_full_join_each_row_once` | a full join counts each side's rows once | planned |
| `b12_full_join_each_row_once.2` | a full join, second case | planned |
| `b13_cross_join_no_inflation` | a cross join counts each side's rows once | planned |
| `b13_cross_join_no_inflation.2` | a cross join, second case | planned |
| `b14_ratio_across_relations` | a ratio of measures from two relations | planned |
| `b15_left_join_changes_ratio` | a left join keeps an empty department, and the ratio changes | planned |
| `b16_on_filter_keeps_left_rows` | a filter in a left join's `ON` keeps every left row | planned |
| `b17_left_join_empty_group` | a grouped left join with an empty input set | planned |
| `b18_filter_restricts_one_side_measure` | `WHERE` restricts a "one"-side measure the join fans out | planned |
| `b19_nonunique_filter_no_fan_out` | a join to a non-distinct filter relation does not inflate a measure | planned |
| `b20_having_on_one_side_measure` | `HAVING` on a "one"-side measure the join fans out | planned |
| `A.2` | Appendix A: a join to a top-N subquery | planned |
| `A.3` | Appendix A: an average over per-state measure values | planned |
| `A.4` | Appendix A: measures of both sides of a fan-out join | planned |
| `A.5` | Appendix A: a one-to-many join counts each order once | planned |
| `A.6.inner` | Appendix A: measures of two relations, inner join | planned |
| `A.6.left` | Appendix A: measures of two relations, left join | planned |
| `A.7` | Appendix A: a view defining a measure over joins | planned |
| `A.7.joined` | Appendix A: that view joined to a further relation | planned |
| `generated-inner` | generated inner joins | planned |
| `generated-left` | generated left joins | planned |
| `generated-right` | generated right joins | planned |
| `generated-full` | generated full joins | planned |
| `generated-cross` | generated cross joins | planned |
| `generated-self` | generated self-joins | planned |
| `generated-range` | generated range joins | planned |
| `generated-fan-out` | generated one-to-many joins | planned |
| `l2-measure-discovery` | measures are not discoverable through standard metadata | planned |
| `l2-exact-numerics` | an aggregate over an exact numeric returns a float | planned |

## Layer 3: wide-table queries

Under `conformance="ossie-l3"`, SLayer answers Ossie's wide-table queries with Ossie's rows, output names and error
codes on every Tier-1 database: see [Ossie Layer 3](ossie-layer-3.md). Every case script of upstream's
`compliance/wide_table` runs verbatim under the strict binding on its data and model, seeded into each database, each
answer and each error code compared with the script's expected result. SLayer knows of no deviation.
Expressions inside a query are subject to the listed Layer 1 gaps.

Under the default binding (`conformance="slayer"`), SLayer's own query language is a superset: every Ossie query
answers with Ossie's rows (each row case of upstream's corpus runs under the default too), and SLayer also answers
queries Ossie refuses, with warnings. Result columns carry Ossie's output names only under the strict binding; by
default they keep SLayer's dotted names. A model-scoped metric is referenced by its bare name.

## Semantic-model format

SLayer stores Ossie semantic-model documents natively. What passes, against the vendored revision:

- every document of the vendored corpus passes upstream's validator, stores and loads, binds and compiles every
  metric, and exports back to the same document (`tests/test_dev2243_corpus.py`);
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
