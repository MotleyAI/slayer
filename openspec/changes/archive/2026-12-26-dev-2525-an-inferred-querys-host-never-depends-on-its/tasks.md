## 1. Baseline (before any production change)

- [x] 1.1 Merge `origin/main`; if `tests/test_conditioned_relationships.py` is now on the branch, note it for 2.7. Verify: `git merge-base --is-ancestor origin/main HEAD`.
- [x] 1.2 Capture today's results for the parity matrix (design decision 12) on SQLite and DuckDB: rows, values, warnings, column names, stage schema, `row_sources`, reported population, and the SQL. Write them into the parity test module as literals. Verify: the module passes on the unchanged engine.

## 2. Tests (all failing or pinned before implementation)

- [x] 2.1 Align `tests/test_dev2524_row_plan_host.py` exactly as design decision 3 lists. Verify: the bound-once assertions fail on the unchanged engine (two binds); the supply-rule test still passes.
- [x] 2.2 Host is metric-free: for a fixed dimension list the host is the same under each metric list (own home, joined home, two homes, a re-aggregation, a transform); with no dimensions it follows the named datasets only; a linkage whose reader is not alphabetically first among its datasets is hosted at its reader. Verify: fails today where the host moves.
- [x] 2.3 The delta spec's seven scenarios of *An inferred query does not depend on which dataset hosts it*, on SQLite and DuckDB. Verify: the parallel-relationship scenarios fail today with `UnresolvableDimensionRelationshipError`.
- [x] 2.4 Deferred routing error, one positive and one negative case per reference position (field filter, order key, query-window key, ranking key, fill values): the query runs when the anchor supplies no rows and is refused with today's ambiguity error when its rows are read. A computed dimension's reference anchors the query, so it is never ambiguous from the anchor: one test pins that. Verify: the positive cases that need the second bind today still pass; the rest fail or pass as recorded in the test's comments.
- [x] 2.5 The parity matrix from 1.2, each case also asserting one bind and that the statement was emitted from the home (the lowered path). Verify: values pass today; the one-bind assertion fails today.
- [x] 2.6 Law 6: for the single-home matrix, the lowered statement and the general supplied form return the same rows and values, added to `tests/test_law_lowering_soundness.py`. Verify: collected and failing only for want of the switch that forces the general form.
- [x] 2.7 If `tests/test_conditioned_relationships.py` is on the branch: probe the row supply's result for `test_a_measure_homed_across_one_of_two_bindings_infers_its_population`, drop its `xfail`, and set its expected values per design decision 17. If it is not: message the DEV-2738 session that the expected values are the anchored result, not the row supply, and leave this task open. Verify: the test fails today with the pinned error, or the message is sent.
- [x] 2.8 ~~If `tests/_composite_shop.py` is on the branch: drop the strict `xfail` markers DEV-2723 put on its seven no-population composite scenarios (listed in its comment on DEV-2525) and make each pass as written, on SQLite and DuckDB. If it is not: leave this task open; DEV-2723 drops them after it merges `origin/main`. Verify: the seven scenarios pass, or the file is absent.~~ Moved to DEV-2723: `tests/_composite_shop.py` is not on main, so DEV-2723 drops the seven xfails after it merges `origin/main`.

## 3. Binding

- [x] 3.1 At `binding._anchored_parts`, bind a reference the host reaches by more than one path as an anchored key carrying its routing error (design decision 6). Verify: 2.4's negative cases still raise today's error text; `tests/test_dev2277_routing.py` and `tests/test_dev2212_home_routing.py` pass.
- [x] 3.2 Raise the deferred error where the host's own rows are read: its cells are supplied, or an aggregation is homed on it. Verify: the delta scenario *The same filter is refused when the anchor's rows are read*.

## 4. One bind

- [x] 4.1 `plan._StagePlanner._attempt` binds once under the stage's host; remove `_row_plan`, `_Reroot`, `_Rows.reroot`, `_reroot`, `_spliced_reroot`, the "row plan moved with its host" check and `elaborate.typing_bind`. Verify: 2.1 and the one-bind assertions of 2.5 pass.
- [x] 4.2 `_splice` hosts a stored inferred stage at its pin with no re-root. Verify: the spliced-stored-stage parity case.

## 5. The lowering

- [x] 5.1 `compile/row_supply.py`: the row plan's host becomes the emission base (design decision 5); `_unit_plan` and `_supplied_host` choose a base. Verify: 2.2.
- [x] 5.2 `compile/stages.py`: emit the statement from the home for a one-branch own-cells supply, re-reading every bound key there by one recursive mapping over `ValueKey` (design decisions 2, 7); fall back to the general supplied form when a key cannot be re-read (decision 8). Verify: 2.5, 2.6.
- [x] 5.3 `RowSupply.anchor`, `_anchor_witness` and the `field_relation` block read the host directly. Verify: column names and stage schema in 2.5; `tests/test_law_stage_output_names.py`.
- [x] 5.4 Messages name a dimension as written (design decision 14). Verify: the delta scenario *A warning names the dimension as written*.
- [x] 5.5 `query_engine._row_sources`, `_dimensionless_components` and `memories/resolver.py` read the host and the emission base under their new meaning. Verify: `row_sources` and unrelated-dataset warnings in 2.5; the resolver's tests.

## 6. Renames and gates

- [x] 6.1 Rename `inference.provisional_host`, `StageAnchor.provisional` and `RowPlan.host` with the `trmv:rename-move` skill, step by step (design decision 15). Verify: its full gate.
- [x] 6.2 Run the golden SQL suites in the local test scope. Any diff for a single-home query: stop, show the user the diff with its equivalence and weight argument, and re-bless only on sign-off (design decision 13). Verify: no unapproved golden change in `git diff`.
- [x] 6.3 Run `poetry run ruff check slayer/ tests/`, `poetry run basedpyright`, `poetry run la-arch-check`. If `la-arch-check` asks for a model or arc42 edit, stop and present the exact edit (design decision 16). Verify: all three green.
- [x] 6.4 Remove the probe scripts' leftovers, if any were copied into the tree. Verify: `git status` lists only this change's files.
