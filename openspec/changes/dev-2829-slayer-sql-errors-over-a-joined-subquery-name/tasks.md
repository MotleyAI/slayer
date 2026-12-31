## 1. Tests first (pr-tests)

- [x] 1.1 Find every existing test, golden or doc example that pins the generated SQL or the converted native queries of a statement with a subquery, CTE or set operation in `FROM` (`la-affected-tests`, and grep `tests/` for `sql_stage_`, `converted(` and `JOIN (SELECT`). Ask approval to align each, naming the file and the change. Verify: the list is approved before any of those files is edited.
- [x] 1.2 Extend `tests/test_law_refusals_name_fields_as_written.py` with SQL statements over the scott fixture: each operand shape of `lang/entry-point` › "Every message family over every operand shape" against `PartitionKeyError`, `PositionTypingError`, `AggregationNotAllowedError` and `DateOperandTypeError`. Each case asserts the written name in the summary, the reason and the fix, and that no stage column name the statement did not write appears; that set is read from the conversion's stages, never matched by spelling (system principle 16). Verify: every case fails on `main` for the stated reason.
- [x] 1.3 Tests for `lang/relations` › the stage-naming scenarios: the converted stages' column names for each operand shape, renamed and computed columns, a name over a dataset's own field, a quoted name with a space (subquery and CTE), the clashing pairs (`job` / `"JOB"`, `"a.b"` / `a__b`, `"a.b"` alone), columns named `_1`, `_2`, `_3`, and a field a carried measure reads (both statements). Verify: each fails on `main`, except the rows of statements that already run, which are in 1.6.
- [x] 1.4 Tests for `lang/set-operations` › the two new scenarios, and for `lang/entry-point` › "A renamed column", "A column with a generated name" (joined and alone) and "A repeated-rows warning over a joined subquery" (both statements). Verify: each fails on `main`.
- [x] 1.5 Tests for `lang/relations` › "A column the statement does not name": a refusal over a correlated subquery, a scalar subquery, an `IN` subquery, a `LIMIT` per key and a sort key outside the select list shows no stage column name the statement did not write. Verify: runs on `main`; if a case shows a generated name there, STOP and ask (it is a leak this plan does not cover).
- [x] 1.6 Invariant tests, passing before and after: each covered statement that runs returns the same rows and result column names; `to_slayer_sql` round-trips the converted queries of each naming category; a stored query whose stage columns are named `_N` prints and converts back. Verify: pass on `main`.

## 2. Probes before the rule is switched on

- [ ] 2.1 PROBE: name the columns of `_new_stage` and `materialized` as written on a scratch edit, and run every operand shape of 1.2 and 1.3 plus `USING` / `NATURAL` merged keys, `SELECT *` over the operand, a correlation into the operand and a time bucket column. Record on the tracker issue any shape whose rows change or that stops resolving; if one does and the clash test of design.md decision 13 does not cover it, STOP and ask. Revert the scratch edit. Verify: the outcome is a comment on DEV-2829.
- [ ] 2.2 PROBE: a written column named `_id` in a joined operand (`e._id` is a joined relation's row identity). If it clashes, STOP and ask whether it takes a generated name. Verify: the outcome is in the same comment.

## 3. One naming rule (`slayer/lang/lower.py`)

- [ ] 3.1 `_Joining._new_stage` names each column the statement names by that name, with the clash test `_SelectLowering.stage_names` uses, and a generated name (`_alias_from`, taken from the names not in use in that stage) only for a clash or a dotted name; the `held` columns join the same set and `carried()` keeps reading the right one (design.md decisions 8, 13, 14). Verify: 1.3 passes for the joined shapes.
- [ ] 3.2 `Lowering.materialized` names a set operation's columns by its first input's names under the same rule. Verify: 1.4's set-operation scenarios pass.
- [ ] 3.3 A CTE body's stage keeps a quoted name with a space (`settle_alias`). Verify: `lang/relations` › "A quoted name with a space" passes as a CTE and as a subquery.
- [ ] 3.4 Classify every caller of `Lowering.key()` in the PR description: names a statement column (now under the rule) or internal (stays minted). Verify: 1.5 passes; no caller is left unclassified.

## 4. The written name of a generated column

- [ ] 4.1 Audit the non-display readers of `FieldKey.written` (`slayer/engine/bind_inputs.py`, `slayer/engine/elaborate_env.py`) for what changes when a stage field that had no written name gains one. If either changes behaviour, STOP and ask. Verify: the finding is a comment on DEV-2829.
- [ ] 4.2 Carry a per-stage map, column to written name, from `Conversion` through `_engine_queries` (`slayer/engine/slayer_sql.py`), a runtime-only attribute of `SlayerQuery` (`slayer/core/query.py`) and `PreboundQuery` (`slayer/ir/prebound.py`) to `StageField` (`slayer/engine/compile/stages.py`) and `DatasetField` (`slayer/ir/source_bundle.py`); a joined relation's column reads it in `slayer/engine/joined.py`, and a stage read with no join shows it (design.md decision 9). Verify: `lang/entry-point` › "A column with a generated name" passes joined and alone; a stored query's JSON never holds the map.
- [ ] 4.3 Respell a warning's join condition and aggregation, and a remedy reference, on the tree for a generated column (`slayer/lang/remedies.py`, the mechanism `conversion.respelled` serves). Verify: `lang/entry-point` › "A repeated-rows warning over a joined subquery" passes for both statements; `tests/test_dev2172_one_mode_b_reader.py` passes.

## 5. Whole change

- [ ] 5.1 Run 1.2 to 1.6, the local test scope of `/la:pr`, `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` and the enforcement bundle (`poetry run la-arch-check`, LikeC4 validation, `trmv-typecheck`). Verify: all pass.
- [ ] 5.2 Docs: grep `docs/` and `slayer/help/content/` for a converted native query or generated SQL showing a subquery, CTE or set-operation stage, and update any that shows `_N` column names. Verify: the documented-example tests pass.
