## MODIFIED Requirements

### Requirement: Every query case runs, and passes or is an expected failure
Every `executeExpand` case of every vendored script SHALL be read by the one reader of upstream's case
scripts, a script holding several cases yielding each; a script or case the reader cannot read SHALL fail
the run, never be skipped. A case whose expected output is an error SHALL pass when the statement fails with a typed
SLayer error, whatever its text (upstream's README). Each case SHALL run through `execute_slayer_sql` on SQLite and on
DuckDB, over the scott data and the scott model its script loads, under `slayer` and under `ossie-l2`. Cases
`a01`–`a15` SHALL return their expected result under both conformances. Every other case SHALL be a strict expected
failure naming the change that will make it pass — joined relations for every `b` case — so that a case passing
early fails the run. Appendix A.3 of the Layer 2 specification SHALL be a strict expected failure naming joined
relations only. Upstream's expansions SHALL NOT be executed.

#### Scenario: A case this change covers
- **WHEN** case `a10_cte_passes_measures_through` runs on DuckDB and on SQLite, under each conformance
- **THEN** each run returns `(10, 1300.00, 1)`, `(20, 1900.00, 2)`, `(30, 6550.00, 5)` in order

#### Scenario: The relational-completeness cases
- **WHEN** cases `a09_rollup_not_average_of_averages`, `a11_agg_in_where_subquery`, `a12_aggregate_over_agg_values` and `a14_agg_in_correlated_subquery` run on DuckDB and on SQLite, under each conformance
- **THEN** each returns its expected table, and none is declared an expected failure

#### Scenario: A case waiting for a later change
- **WHEN** case `b01_many_to_one_no_fan_out` runs
- **THEN** it is an expected failure naming joined relations, and the run fails if it passes

#### Scenario: An error case
- **WHEN** a script's case expects `error: cannot evaluate AGG(sum_sal)` for `SELECT AGG(sum_sal) AS sum_sal FROM scott_model`
- **THEN** the reader yields it as an error case, and it passes because the statement fails with a typed error naming `scott_model`

#### Scenario: A script with several cases
- **WHEN** `b08_many_to_many_chasm_trap.ost` is read
- **THEN** the reader yields each of its cases, each with its own query and expected table

#### Scenario: An unreadable script
- **WHEN** a query script holds a command the reader does not recognise
- **THEN** the run fails naming the script and line
