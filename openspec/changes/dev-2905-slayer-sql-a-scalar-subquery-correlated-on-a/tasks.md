## 1. Tests (written first, failing)

- [ ] 1.1 Check the delta specs' expected values and native spellings against the Scott fixture before asserting
  them. They were computed by hand, not run: department salary sums 8750 / 10875 / 9400, department name lengths
  10 / 8 / 5, `875` / `1359.375` / `1880`, their sum `4114.375`, the clerks' `130` / `237.5` / `190`, average salaries
  `2916.67` / `2175` / `1566.67`, the five `(deptno, job)` cells kept by `emp.sum_sal > length(emp.emp_to_dept.dname)
  * 250`, KING's `1250`. Spellings not run: `emp.emp_to_dept.dname` as the to-one hop, `rank` / `lag` / a measure
  window over an expression, a yearly bucket read under a monthly time dimension, `sum(emp.sal,
  partition_by=emp.deptno)`, and an inferred query over `[dept.deptno]` and a product with `salgrade`. If a value or a
  spelling is wrong, STOP and ask for the exact spec edit; do not change a scenario. Verified when each value is
  reproduced by a query or by arithmetic on the fixture rows.
- [ ] 1.2 New `tests/test_grain_determined_reads.py`: one test per new `queries/positions` scenario (from "A field
  its row's primary key pins" on), on SQLite and DuckDB; the dirty-data one over its own small in-process dataset with
  an unenforced primary key. Verified by each legal scenario failing today with `PositionTypingError` and each refusal
  scenario passing today.
- [ ] 1.3 `tests/test_slayer_sql_subqueries.py`: one test per new `lang/subqueries` scenario under both conformances
  on both backends, the refusal ones asserting the named `e.job` and the absence of `sql_rel_`, `sql_stage_` and
  `_<number>` names, and that no database is read. Verified by the share, order, `ossie` item, grand-total and
  `slayer`-naming scenarios failing today (the grand totals with the wrong rows the design's Context lists).
- [ ] 1.4 Align `test_a_subquery_correlated_on_a_grouping_key_stays_refused` in `tests/test_slayer_sql_subqueries.py`
  with the plan: DEV-2903 pinned the issue's statement as refused; it now returns `1.0` per department (the "share
  over a subquery correlated on the grouping key" scenario). Approved with the plan; no further ask. Verified by the
  test asserting the rows.
- [ ] 1.5 Regression pins that must stay green throughout: every existing test of `tests/test_slayer_sql_subqueries.py`
  (including "having correlated to a group key" and every `CORRELATED` and grouping-set case),
  `tests/test_unrelated_singletons.py`, `tests/test_dev2426_determined_partition_keys.py`,
  `tests/test_nullable_unique_key_determination.py`, and the "Declared measures type at query grain" scenarios
  already in the suite. Verified by running those files.

## 2. Engine

- [ ] 2.1 One typing of off-grain references: `row_refs_off_grain` asks the grain witness about the query grain, not
  the empty grain, for measures, order keys and filter conjuncts (both readers, `slayer/engine/elaborate_env.py` and
  `slayer/engine/compile/stages.py`); every user-facing refusal still raises in the checker (engine P9). Verified by
  the refusal scenarios of 1.2 naming the right field and the legal ones reaching planning.
- [ ] 2.2 The determined read (design decisions 4, 5, 11, 12): generalise `_with_singleton_reads` so each determined,
  non-dimension reference outside an aggregation in a combined position is read through one value-only producer over
  the population's rows — no query field filters, dataset filters kept — grouped by the pinning members' bound keys
  and the field, joined null-safely on those members after aggregation; a singleton column keeps its own-rows read.
  The `ORDER BY` MIN/MAX wrap stays only for undetermined values. SQL built as AST; one producer per body (engine P4).
  Verified by every legal test of 1.2 passing, the supply, filter, product, transform and bucket ones in particular.
- [ ] 2.3 Untrusted pins (design decision 6): one producer row per member tuple, the field read only where the tuple
  holds one value, NULL otherwise; a pin Axiom 4 trusts reads directly. Verified by the dirty-data test.
- [ ] 2.4 A conjunct mixing aggregates with a determined field types as a measure filter. Verified by the
  coarser-sibling and parity scenarios.

## 3. SLayer SQL lowering

- [ ] 3.1 A subquery's reads of the enclosing rows are registered as its correlation columns as written, for every
  subquery kind, so `grouping_keys` in `slayer/lang/lower.py` judges them (design decision 7). Verified by the `ossie`
  item, ordinal and qualified-spelling scenarios passing, and the `ossie` refusals naming `e.job`.
- [ ] 3.2 In a grouping-set branch that does not group an outer column, the column reads NULL inside the subquery;
  under `slayer` the item is not made a grouping key for it (design decision 9). Verified by the grand-total scenario
  under both conformances.
- [ ] 3.3 The conversion records each lowered relationship's written correlation columns, and `slayer/lang/remedies.py`
  respells an engine refusal naming a read over it to those not among the `GROUP BY` keys, all of them when every one
  is (design decision 8). Verified by the `slayer`-conformance refusal scenarios.

## 4. Architecture and docs

- [ ] 4.1 Apply the Axiom 5 tag of design.md decision 2 verbatim to `architecture/semantics.arc42.md` (approved
  wording; ask again only if it has to change). Verified by `poetry run la-arch-check` passing.
- [ ] 4.2 `docs/concepts/expressions.md`: after "Outside an aggregation, a metric can read a field only if that field
  is a dimension of the query.", say in one sentence, in the docs' voice (`docs/CLAUDE.md`), that it can also read a
  field the dimensions fix to one value, such as an employee's name when you group by the employee number. Verified by
  `poetry run pytest tests/test_docs_guards.py` passing.

## 5. Gates

- [ ] 5.1 The local test scope (`la-affected-tests --base main` plus the files of 1.5) passes.
- [ ] 5.2 `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` against the baseline, and
  `poetry run la-arch-check` pass.
- [ ] 5.3 `openspec validate dev-2905-slayer-sql-a-scalar-subquery-correlated-on-a --strict` passes.
