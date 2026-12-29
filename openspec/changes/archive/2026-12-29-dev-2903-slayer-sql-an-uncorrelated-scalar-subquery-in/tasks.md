## 1. Tests (written first, failing)

- [x] 1.1 Check the delta specs' expected values against the Scott fixture before asserting them. They were computed
  by hand, not run: department salary sums 8750 / 10875 / 9400, total 29025, total without clerks 24875, KING's
  salary 5000, average salary 2073.2142857. Two native spellings were not run either:
  `rank(emp.sum_sal, partition_by=s.v, direction='desc')` and `sum(emp.sal, partition_by=emp.deptno)`. If a value
  or a spelling is wrong, STOP and ask for the exact spec edit; do not change a scenario. Verified when each value is
  reproduced by a query or by arithmetic on the fixture rows.
- [x] 1.2 `tests/test_unrelated_singletons.py`: one test per new scenario of `queries/unrelated-datasets` › A
  singleton is read row-level across a product hop, on SQLite and DuckDB, asserting rows and the absence of
  `unrelated_dataset`, `broadcast` and `associated` warnings where the scenario says so. Verified by the tests failing
  today with `PositionTypingError` (or, for the filter-beside-a-sibling scenario, with the wrong `dept_total`).
- [x] 1.3 The two new `queries/positions` scenarios, in the file that holds "Declared measures type at query grain"
  tests (find it by the existing scenario names). Verified by the legal one failing today and the refusal naming
  `emp.sal` and not `s.v`.
- [x] 1.4 `tests/test_slayer_sql_subqueries.py`: the new `lang/subqueries` scenarios under both conformances on both
  backends. Verified by each failing today with `PositionTypingError`.
- [x] 1.5 Same file, guards for the removed lowering path: a bare subquery item beside `COUNT(*)` with
  `WHERE deptno = 99 GROUP BY deptno` (no row); the same item under `SELECT DISTINCT` with a grouping key that is not
  selected; and in a `GROUP BY GROUPING SETS` statement. Verified by passing before and after the implementation.
- [x] 1.6 Same file: `(SELECT sal FROM scott_model.emp)` in an aggregated select list, in `HAVING` and in `ORDER BY`
  fails with the typed cardinality error (`CARDINALITY_ERROR` in `tests/_slayer_sql_fixtures.py`). Verified by the
  tests passing (they already pass today in all three positions).
- [x] 1.7 Regression pins that must stay green throughout: every existing test of both files, including "having",
  "having correlated to a group key", `test_a_grouped_stage_is_no_singleton`, and every `CORRELATED` case; plus a new
  test that the DEV-2905 statement (a subquery correlated on a grouping key in an aggregated select list) is still
  refused under both conformances. Verified by running both files.

## 2. Engine

- [x] 2.1 One predicate for "every grain determines this reference": each leaf of its dependency closure is a
  literal or a column of a dataset marked singleton by construction. Verified by the typing tests of 1.2 and 1.3
  reaching planning, and by `test_a_grouped_stage_is_no_singleton` and the grouped-stage partition-key test still
  refusing.
- [x] 2.2 Use it in the one typing of off-grain references (measures, order keys, filter conjuncts — both readers in
  `slayer/engine/elaborate_env.py` and `slayer/engine/compile/stages.py`) and in the grain witness
  (`slayer/engine/cardinality/relationship_safety.py`). Verified by no second copy of the predicate (`grep`) and the
  partition-key tests passing.
- [x] 2.3 Plan and render the value once per result cell, after aggregation, over the keyless singleton hop: never a
  grouping key, never an aggregate of the singleton, SQL built as AST. Verified by every test of 1.2 passing,
  the empty-population, empty-singleton and no-warning ones in particular.
- [x] 2.4 A conjunct mixing aggregates with a singleton's column types as a measure filter. Verified by the
  coarser-sibling scenario and the parity scenario.

## 3. SLayer SQL lowering

- [x] 3.1 Remove `row_constants` and its branch of `projected` in `slayer/lang/lower.py`; a constant item lowers as
  an ordinary metric; `projected` stays for `DISTINCT` over hidden keys. Verified by 1.4, 1.5 and 1.6 passing and no
  `row_constants` left (`grep`).

## 4. Architecture

- [x] 4.1 Apply the Axiom 5 edit of design.md decision 2 verbatim to `architecture/semantics.arc42.md` (approved
  wording; ask again only if it has to change). Verified by `poetry run la-arch-check` passing.

## 5. Gates

- [ ] ~~5.1 The local test scope (`la-affected-tests --base main` plus the two test files) passes.~~ Covered by the full tier on PR #874 (this PR merged into DEV-2775 before its own full-tier run).
- [x] 5.2 `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` against the baseline, and
  `poetry run la-arch-check` pass.
- [x] 5.3 `openspec validate dev-2903-slayer-sql-an-uncorrelated-scalar-subquery-in --strict` passes.
