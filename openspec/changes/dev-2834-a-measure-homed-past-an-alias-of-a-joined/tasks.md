## 1. Tests first (pr-tests)

- [x] 1.1 Find every existing test, golden SQL, doc-example or help-example that pins a figure, a refusal or generated SQL this change alters: `la-affected-tests --base main`, and grep `tests/` for a metric or aggregate read past an alias (`<alias>.<hop>.<name>` over `self_join(`, `joined(`, `JOIN scott_model`). A planning-time grep found none. Ask approval for each, naming file and change, before editing any. Verify: the list (possibly empty) is settled before any existing test is edited.
- [x] 1.2 Write `tests/test_measures_past_an_alias.py`: every scenario of `queries/joined-relations` › "A measure past an alias counts the rows its alias reaches" and the new scenario of "References into a joined relation", on SQLite and DuckDB through `scott_fixtures()`, exact rows; unit tests, never `integration`. The keyless scenario adds `dup` and `ids` (`tests/_dev2501_fixtures.py`, `extra_datasets()`); the policy scenario follows the existing policy test of `tests/test_dev2501_joined_relations.py`. Verify: each fails for the stated reason before implementation (figures in `design.md`, Context).
- [x] 1.3 In the same file, the three new scenarios of `queries/multi-stage` › "A raw-row stage carries its population's measures". Verify: as 1.2.
- [x] 1.4 Every test of 1.2 and 1.3 asserts its response carries no read-path notice (`ReadPathChangedWarning`). Verify: as 1.2.
- [x] 1.5 The spec writes the re-aggregation scenario in words; spell it in the query syntax `docs/concepts/` gives for a second-order aggregation over the cells of `e.job`. Verify: the test fails on the figure, not on syntax.

## 2. The rule

- [x] 2.1 PROBE FIRST, before any production code: express the "alias matched along its path" filter (`design.md`, decision 6) for each shape — a stored relationship past an alias, a stage operand's carried alias, a carried alias through further stages, a reverse hop, a keyless operand, a metric whose definition reads another dataset. If any shape cannot be expressed without a second mechanism, STOP and ask; do not narrow a scenario. Verify: the probe's outcome is recorded on the tracker issue.
- [x] 2.2 One reading of the way back: a saved metric reached through an alias reads the population back along its own written path, as a hand-written aggregate does (`slayer/engine/binding.py` `_resolve_saved_metric`, `slayer/engine/population/home_reading.py`). Verify: "Grouped by another alias's field", "A stage operand grouped by another alias's field", "Filters on another alias restrict jointly" and "A plain stage's relationship past its alias" pass; `tests/test_dev2618_source_anchor_reads.py` and `tests/test_dev2212_home_routing.py` still pass.
- [x] 2.3 The restriction: every aggregation homed past an alias carries the implicit filter, unwarned, in every mode and every position (`slayer/engine/compile/stages.py`, `slayer/engine/bind_inputs.py`). Verify: the remaining scenarios of the ADDED requirement pass, "Ungrouped under the error mode" and "As a filter and an order key" included.
- [x] 2.4 A relationship walked backwards past an alias (`slayer/engine/joined.py` `_alias_dataset`; `design.md`, decision 7). Verify: "A relationship walked backwards past an alias" passes; a refusal that remains names the path as written (`tests/test_law_refusals_name_fields_as_written.py`).

## 3. Through stages

- [x] 3.1 A raw-row stage carries a metric past an alias it carries, and a stage over it carries it in turn (`slayer/engine/plan.py` `_carry`, `slayer/engine/joined.py` `carried_fields` / `carried_aliases`). Verify: the three new `queries/multi-stage` scenarios pass; `tests/test_dev2501_carried_measures.py` still passes.

## 4. Normative text and docs

- [x] 4.1 Apply the Axiom 16 wording of `design.md` decision 1 and the tag of decision 2, verbatim, to `architecture/semantics.arc42.md`. Verify: `poetry run la-arch-check` passes.
- [x] 4.2 Docs: a section in `docs/upgrading/joined-populations.md` (which queries change, an example with both figures, nothing rewritten in the store) and the joined-population part of `docs/concepts/cross-dataset-queries.md` (a measure past an alias, the reverse hop). Verify: the documented-example tests pass and every page stays in `zensical.toml`'s nav.

## 5. Gates

- [ ] 5.1 Local test scope of the flow, `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors against the baseline), `poetry run la-arch-check`, `npx -y likec4@1.47.0 validate architecture`. Verify: all pass.
