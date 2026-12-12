## 1. Failing tests (pr-tests)

- [x] 1.1 Add joined-population cases to `CASES` in `tests/test_law_stage_output_names.py`, over the law's own
  `orders` ⋈ `customers` fixtures (`o.customer_id = c.id`): a reference per alias, a computed dimension, an unnamed
  metric, a time dimension, an aliased entry, a nested join (`relation`), a case-variant alias (`O.status` under
  declared `o`) and a quoted alias (`"o".status`). The law expands a query-backed dataset, so these also run the
  save-time wrapper. Verify each new case fails on main (static names keep `o__`/`c__`, or the expansion raises the
  "rendered output columns … do not match" `ValueError`).
- [x] 1.2 Create `tests/test_joined_stage_names.py` (unit; SQLite and DuckDB through `tests/_slayer_sql_fixtures`
  `scott_fixtures()`), one test per scenario of `specs/lang/query-results/spec.md` (the five CTE-over-a-join scenarios)
  and of `specs/queries/references/spec.md` (the five new joined-stage scenarios). Add a `converted(...)` check that
  the CTE statement lowers to a final query reading `x.dname` (no `d__`). Verify every test fails on main.
- [x] 1.3 Add a test that `build_flat_rename_wrapper` has no default for its population keyword (calling it without
  one raises `TypeError`), next to the existing wrapper tests (`tests/test_stage_wrapper_helper.py`). Verify it fails
  on main.

## 2. Static namer (pr-implement)

- [ ] 2.1 In `slayer/engine/extensions.py`, replace the single `root` the static namer drops (`_flat_name`,
  `_reference_field_name`, `_derived_field_name`, `_time_dimension_field_names`, `stage_entry_names`) with the
  population's relation names: `[population_name]` for a stored or stage population, `JoinedRelation.aliases()` for a
  joined one, none without a population; a key's first hop drops when it names one of them by the existing
  quote-aware `match_name` rule (design Decision 2). Verify 1.1's reference/computed/metric/time/case cases and 1.2's
  SQL scenarios pass.

## 3. Flat-rename wrapper (pr-implement)

- [ ] 3.1 In `slayer/sql/stage_wrapper.py`, make `build_flat_rename_wrapper` take the stage's population
  (`SlayerDataset | None`) as a required keyword and read its `joined_aliases`; remove `aliases=` (design Decision 3).
  Verify 1.3 passes.
- [ ] 3.2 Update the three call sites: `generator.py::_renamed_stage_entry` passes `bundle.population`; the window-aware
  split producer in `generator.py` passes `population=None` explicitly; `query_engine._expand_query_backed_dataset`
  passes the root stage's own population (confirm the authoritative field, e.g. `root_planned.stage_bundle`). Verify
  1.1's save-time cases and 1.2's two saved-dataset scenarios pass, and `poetry run basedpyright` reports no new error.

## 4. Docs and gates (pr-implement)

- [ ] 4.1 Add one sentence to `docs/concepts/queries.md` § Joined population: a stage over a joined population names
  each column by its key without the alias (`e.ename` → `ename`), and two aliases' same field need an `alias` there.
  Verify the doc-example tests still pass.
- [ ] 4.2 Run the local test scope (`la-affected-tests --base main` plus `tests/test_law_stage_output_names.py`,
  `tests/test_joined_stage_names.py`, the SLayer SQL suites `tests/test_slayer_sql_*.py`, `tests/test_dev2501_joined_relations.py`
  and the goldens under `tests/golden/`), `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` and
  `poetry run la-arch-check`; verify all green.
