# lang/compliance-cases Specification

## Purpose
Upstream's Ossie Layer 2 query compliance cases as SLayer vendors and runs them: which cases SLayer SQL must
pass now, which wait for a later change, and how a result is compared with a case's expected table.

## Requirements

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

### Requirement: Appendix A.2 to A.7 return their rows
The Layer 2 specification's worked examples A.2, A.3, A.4, A.5, A.6 (its inner and its left join) and A.7 (alone and
joined to a further relation), each written with `METRIC` where it defines a measure, SHALL return their exact rows
over the appendix relations `orders`, `order_items`, `sales`, `tickets` and `regions`, under each conformance, on
every Tier-1 database. None SHALL be declared an expected failure.

#### Scenario: A.2, a top-N filter through a self-join
- **WHEN** A.2 runs over the appendix data under each conformance
- **THEN** it returns each category's total quantity over the orders of the two states with the largest revenue, as the reference rows give

#### Scenario: A.3, two derived tables joined on IS NOT DISTINCT FROM
- **WHEN** A.3 runs over the appendix data, whose orders include a NULL `state_id`
- **THEN** it returns each category's average of its states' revenues, the NULL state matched to its own revenue, as the reference rows give

#### Scenario: A.6, the join type is the tool's choice
- **WHEN** A.6's inner and left joins run
- **THEN** the left join keeps the region with sales and no tickets, its ticket count `0`, the inner join omits it, and every region in both results has the same values in both

#### Scenario: A.7, a derived measure over a bridge, joined further
- **WHEN** A.7 and A.7 joined to `orders` run
- **THEN** each region's `sales_per_ticket` equals its total sales over its ticket count, the same in both, and the joined query's `total_quantity` counts each order once
