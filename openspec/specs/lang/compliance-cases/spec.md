# lang/compliance-cases Specification

## Purpose
Upstream's Ossie Layer 2 query compliance cases as SLayer vendors and runs them: which cases SLayer SQL must
pass now, which wait for a later change, and how a result is compared with a case's expected table.

## Requirements

### Requirement: Upstream's query cases are vendored
The corpus SHALL hold every `compliance/query/<case>.ost` script and `compliance/query/README.md` of the
pinned upstream commit, byte-identical and recorded in the corpus provenance, beside the scott data and
model already vendored. The corpus drift check SHALL cover them as it covers every vendored file.

#### Scenario: The scripts are present and recorded
- **WHEN** the corpus is listed
- **THEN** it holds the 35 scripts `a01`–`a15` and `b01`–`b20` and the README, each with its upstream blob in the provenance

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

### Requirement: Results compare by upstream's rules
A case's result SHALL match its expected table by the rules of upstream's README: the column counts equal
and columns matched by position, names compared without regard to letter case; rows equal as multisets,
and in order where the query has `ORDER BY`; a NULL matching only an empty cell; an exact numeric equal in
value to the expected one with no tolerance, whatever its type or scale; an approximate numeric equal after
rounding to 2 decimal places, halves away from zero.

#### Scenario: Scale and type do not matter, value does
- **WHEN** a case expects `29025.00` and the result holds the float `29025.0`, and another result holds `29025.01`
- **THEN** the first matches and the second fails the case

#### Scenario: An approximate column
- **WHEN** a case expects `2073.21` in a column of an approximate type and the result holds `2073.2142857…`
- **THEN** the cell matches

#### Scenario: Row order
- **WHEN** a case's query has `ORDER BY` and the result holds the expected rows in another order
- **THEN** the case fails

### Requirement: Appendix A.1 returns its rows
The Layer 2 specification's worked example A.1, `SELECT category, AGG(total_quantity) FROM orders GROUP BY
category`, SHALL return, over a relation `orders` whose measure `total_quantity` is `SUM(quantity)`, one row
per category holding the sum of that category's quantities.

#### Scenario: A.1 on a small relation
- **WHEN** `orders` holds `(1, toys, 2)`, `(2, toys, 3)`, `(3, books, 5)` as `(id, category, quantity)` and the example runs under each conformance
- **THEN** it returns `(books, 5)` and `(toys, 5)`
