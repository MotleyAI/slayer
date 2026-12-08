## 1. Tests (SQLite and DuckDB unless noted; each must fail on `main` before the fix)

Schema for 1.1–1.5 is the one in design.md › Context. Values are hand-computed in each test.

- [ ] 1.1 New `tests/test_stage_hop_reads.py`: the repro. `count_distinct(sx.mv || '-' || y.w)` is refused; each spelling the error names, read from the error and written in place of the source, executes with the hand-computed value. Verify it fails on `main` with "hop 'sx' does not resolve".
- [ ] 1.2 Same file: `a.sx.mv` as a metric argument, a dimension and a filter, each alone and beside `max(sx.mv)`: same values both ways, result key `a.sx.mv`; `max(a.SX.mv)` unquoted reads the stage.
- [ ] 1.3 Same file: stage named `y`. `max(a.y.w)` reads dataset `y` alone and beside `max(y.mv)`; `max(a.y.mv)` is refused both ways as an unknown field of dataset `y`. The reverse-walked variant: `count(x.a.id)` with a stage named `a`, alone and beside a metric anchored at the stage.
- [ ] 1.4 Same file: ordering. A stage hopping into a sibling supplied after it; a hop cycle (`c` over `a` measures `max(a.s.m)`, `s` has population `c`) refused naming both; a hop leaving a stage into another stage (`totals.keyed`, `keyed` inheriting its extension's relationship to `totals`); a two-step discovery where the second hop is visible only once the first stage's schema exists; every planned `stage_reads` entry is planned earlier (spy on `plan_stages` as `tests/test_dev2219_stage_ordering.py` does).
- [ ] 1.5 Same file: a stage as the tied candidate itself (the ambiguity names a spelling read from a stage; it executes); a stored query-backed dataset whose final stage reads a private stage only by a hop returns the runtime list's value.
- [ ] 1.6 `tests/test_dev2388_own_anchor.py`: beside `test_leaves_anchored_apart_meet_at_an_inheriting_stage`, the same query with `customers.pc.revenue` returns the same rows. The twin query is not refused on `main` (design decision 13), so this test asserts the executing hop only.
- [ ] 1.7 `tests/test_dev2219_stage_ordering.py`: align `test_a_route_hop_is_no_sibling_read` as design decision 7 says (reads `z_ev`; counterpart for a hop a relationship spells; `stage_sibling_reads` calls updated, assertions unchanged). Add the executed scenarios: `customers.z_ev.ne` ordered after `z_ev` and failing as an unresolved hop; a stage's inherited relationship named like a sibling that reads it executes.
- [ ] 1.8 Population-less stage: `max(a.sx.mv)` with no `population` raises `PopulationInferenceError` with reason `SIBLING_STAGE` naming `sx` (beside the existing sibling-anchor test).
- [ ] 1.9 Stored-query migration: a stored query with a relationship hop and a same-named sibling stage converts to a spelling that reads the same dataset (beside the existing `qualified_references` tests). Expected to pass once 2.3 lands; if it passes on `main`, keep it as a pin.

## 2. Implementation

- [ ] 2.1 `stage_sibling_reads` (`slayer/engine/stage_ordering.py`): add the hop rule as design.md › Approach describes; verify 1.7's unit assertions pass.
- [ ] 2.2 `plan_stages`, `_splice`, `_stage_bundle_unframed`, `_stage_reads` (`slayer/engine/plan.py`): settle the order during planning from the one reads function; `_splice` keys stages by name. Verify 1.1, 1.2, 1.4, 1.5 pass.
- [ ] 2.3 `matching_edges` (`slayer/core/relationship_walker.py`): the ranking of design decision 10. Verify 1.3 and 1.9 pass and `tests/test_dev1966_stage_scope.py` stays green.
- [ ] 2.4 `infer_rows` (`slayer/engine/population/inference.py`): refuse a hop into a sibling. Verify 1.8 passes.
- [ ] 2.5 An existing test that pins a stage capturing a dataset-named hop, or the old ordering, contradicts the plan: stop and ask for approval to align it, naming the file and the change (only 1.7 is approved so far).

## 3. Docs and gates

- [ ] 3.1 `docs/concepts/saved-and-multistage-queries.md` (ordering paragraph) and `docs/concepts/references.md` (hop spelling): one sentence each for the hop rule and its precedence; verify every docs example still runs under the docs example suite.
- [ ] 3.2 Run the local test scope (`la-affected-tests --base main` plus the files above), `poetry run ruff check slayer/ tests/`, `poetry run basedpyright`, `poetry run la-arch-check`; all green.
