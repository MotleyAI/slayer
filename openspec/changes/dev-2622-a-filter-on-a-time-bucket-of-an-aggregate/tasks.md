## 1. Tests (pr-tests)

- [ ] 1.1 Fixture: the issue's `customer ← orders ← lineitem` (DATE order dates, values of the spec scenario) seeded into SQLite and DuckDB through `seeded_exec_engine`; `lineitem.revenue = extended_price * (1 - discount)`. Verify: the dimension spelling returns 1992 → 330, 1993 → 80 on both (it passes today).
- [ ] 1.2 Scenario "A filter on the cohort year alone, measured on a child dataset": population `orders` → 330, equal to the dimension route's 1992 row; SQLite and DuckDB. Verify: fails today with the `date_trunc() source AttachedKey(…)` RuntimeError.
- [ ] 1.3 Scenario "The cohort filter under every population": populations `lineitem` and none → 330, each equal to the dimension route's 1992 row under the same population. (Passes today — a guard.)
- [ ] 1.4 Scenario "A date function of the cohort in a filter": `year(…) = 1992` → 330. Verify: fails today with `date_part() operand 1 has no DATE/TIMESTAMP type`.
- [ ] 1.5 Scenario "An attached value of any type read where the filter is pushed": attached boolean read as a number, attached DATE vs a timestamp literal, attached integer, attached decimal, attached NULL-only value — each a filter the query does not project, measure on a child dataset, hand-computed values equal to the dimension route sliced; SQLite and DuckDB. Gotcha: each case must actually push the filter into a producer that did not mint the value (assert the attached key is read by a nested producer plan, or the case does not test the class).
- [ ] 1.6 Parity (design D11): for every `AttachedKey` read anywhere in a planned statement — root and nested producer plans — `attached_types[key.attach]` exists and equals the planner's typing of that value's original; over the scenario queries and the existing cohort queries of `tests/test_dev2423_aggregate_time_buckets.py`, covering several consumers with different `on` mappings, nested producers, and row and combined attach phases.
- [ ] 1.7 Fail closed (design D7): a renderer typing read of an `AttachedKey` whose `attach` is absent from the statement table raises; a present entry with `value=None` returns `None` — through `ScopeFrame.field_type` / `field_element` and the generator's field types.
- [ ] 1.8 Existing tests that construct `ScopeFrame(placeholder_types=…)`, read `_placeholder_types()`, or build a renderer without a statement table: list them and ask the user to approve aligning each (mechanical — they pass the table instead). `tests/test_dev2375_attached_key.py` (`AttachedTyping`) is unaffected: the planner keeps it.

## 2. IR and planner

- [ ] 2.1 `slayer/ir/planned.py`: frozen Pydantic `AttachedType` (`value`, `element`, `native`) and `PlannedQuery.attached_types: Dict[str, AttachedType]` (default empty). Verify: `poetry run basedpyright` no new errors.
- [ ] 2.2 Resolve the statement's table from `AttachTable.typings` (each `AttachedTyping` → `AttachedType`): one function, the only producer of `AttachedType`.
- [ ] 2.3 `plan_stages` stamps the final table onto every planned stage after all stages compile; a standalone `compile_stage` stamps its own registry's table. Verify: 1.6 passes.

## 3. Renderer

- [ ] 3.1 One helper composing a base field-type / field-element function with the statement table, raising on an absent attach id (D7). Verify: 1.7 passes.
- [ ] 3.2 The generator takes the statement table from the planned stages (asserting they carry the same one; `generate_from_planned`: its plan's) and every renderer field-type construction uses the helper: `_scope_frame`, `_throwaway_frame`, the `_gen_field_types` entry of `_generate_from_planned_impl`. Delete the placeholder re-derivation, `_gen_placeholder_types`, `_placeholder_types()` / `_placeholder_elements()`, `ScopeFrame.placeholder_types` / `placeholder_elements`. Verify: no reference to them remains (LSP find-references), 1.2–1.5 pass.
- [ ] 3.3 Rendered-SQL changes from typing attached numeric / string values (D8): for each golden or SQL-shape test that changes, confirm executed values are unchanged before aligning it, and ask the user to approve each alignment. A value change is a bug to fix, never to re-bless.

## 4. Gates

- [ ] 4.1 Local test scope per `/la:pr` (la-affected-tests + the cohort, attached-value and positions suites) passes.
- [ ] 4.2 `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs baseline), `poetry run la-arch-check` green.
