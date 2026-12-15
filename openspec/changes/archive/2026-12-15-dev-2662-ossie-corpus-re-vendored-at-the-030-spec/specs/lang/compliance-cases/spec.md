## MODIFIED Requirements

### Requirement: Upstream's query cases are vendored
The corpus SHALL hold every `compliance/query/<case>.ost` script and `compliance/query/README.md` of the
upstream commit they were vendored from, byte-identical and recorded in the corpus provenance, beside the scott data
and model already vendored. The corpus drift check SHALL cover them as it covers every vendored file, and SHALL fail
when upstream holds a script the corpus lacks.

#### Scenario: The scripts are present and recorded
- **WHEN** the corpus is listed
- **THEN** it holds the 40 scripts `a01`–`a15`, `b01`–`b20`, `e01`, `join_without_measures`, `dayofweek_iso`, `greatest_least_null` and `numeric_semantics` and the README, each with its upstream blob in the provenance

### Requirement: Every query case runs, and passes or is an expected failure
Every `executeExpand` case of every vendored script SHALL be read by the one reader of upstream's case
scripts, a script holding several cases yielding each, a script defining its model inline included; a script or
case the reader cannot read SHALL fail the run, never be skipped. Each case SHALL run through `execute_slayer_sql` on
SQLite and on DuckDB, over the scott data and the model its script loads, under `slayer` and under `ossie-l2`. A case
whose expected output is an error SHALL pass when the statement fails with a typed error, the error's text not
compared. Every case SHALL return its expected result under both conformances, except that under `slayer` the case
`SELECT emp.sum_sal FROM scott_model.emp LEFT JOIN scott_model.dept ON emp.deptno = dept.deptno`, an error of
upstream's expander, SHALL return the `slayer` reading of a top-level measure (`lang/conformance`). A case SLayer
does not answer yet SHALL be declared a gap on the databases where it fails, naming the issue that will make it pass
(`compatibility/ossie-compliance`). Upstream's expansions SHALL NOT be executed.

#### Scenario: A join case
- **WHEN** case `b05_manager_counted_once` runs on DuckDB and on SQLite, under each conformance
- **THEN** each run returns `(ANALYST, 2, 1, 2975.00)`, `(CLERK, 4, 4, 11300.00)`, `(MANAGER, 3, 1, 5000.00)`, `(SALESMAN, 4, 1, 2850.00)` in order

#### Scenario: A case this change covers
- **WHEN** case `a10_cte_passes_measures_through` runs on DuckDB and on SQLite, under each conformance
- **THEN** each run returns `(10, 1300.00, 1)`, `(20, 1900.00, 2)`, `(30, 6550.00, 5)` in order

#### Scenario: An error case
- **WHEN** case `e01_semantic_model_not_a_relation` runs under each conformance
- **THEN** it passes: the statement fails with the typed error naming `scott_model`

#### Scenario: An expander limit SLayer answers
- **WHEN** `SELECT emp.sum_sal FROM scott_model.emp LEFT JOIN scott_model.dept ON emp.deptno = dept.deptno` runs
- **THEN** under `ossie-l2` it fails with the typed error naming the unevaluated measure, and under `slayer` it returns the one row `29025.00`

#### Scenario: A case waiting for a later change
- **WHEN** a query case SLayer does not answer yet is declared
- **THEN** it is a gap naming its issue on each database where it fails, and the run fails if it passes there

#### Scenario: The relational-completeness cases
- **WHEN** cases `a09_rollup_not_average_of_averages`, `a11_agg_in_where_subquery`, `a12_aggregate_over_agg_values` and `a14_agg_in_correlated_subquery` run on DuckDB and on SQLite, under each conformance
- **THEN** each returns its expected table, and none is declared an expected failure

#### Scenario: A script with several cases
- **WHEN** `b08_many_to_many_chasm_trap.ost` is read
- **THEN** the reader yields each of its cases, each with its own query and expected table

#### Scenario: An unreadable script
- **WHEN** a query script holds a command the reader does not recognise
- **THEN** the run fails naming the script and line
