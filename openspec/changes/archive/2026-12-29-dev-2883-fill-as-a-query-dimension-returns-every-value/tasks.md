## 1. Contributor merge (tests stage, FIRST — before any test of ours)

- [x] 1.1 Fetch and merge `origin/main` (`git merge -m "Merge branch 'origin/main' …"`), then merge contributor commit `f4e052030` (PR #866, `willowquant/feat/complete-dimension-grid-580`) with `git merge -m "Merge commit 'f4e052030' …"`; resolve conflicts keeping main's code; verify `git merge-base --is-ancestor f4e052030 HEAD`
- [x] 1.2 In ONE separate commit, remove every hunk of its implementation (`complete` / `fill_value` in `slayer/core/query.py`, `slayer/api/query_runner.py`, `slayer/engine/bind_inputs.py`, `slayer/engine/compile/stages.py`, `slayer/ir/planned.py`, `slayer/ir/prebound.py`, `slayer/lang/options.py`, `slayer/core/syntax.py`, `slayer/core/time_spine.py`, `slayer/sql/generator.py`, `docs/concepts/queries.md`) and restore `tests/test_law_query_input_refuses_unknown_keys.py` and `tests/test_slayer_sql_round_trip.py`; verify `git diff <pre-merge HEAD> -- slayer/ docs/` is empty
- [x] 1.3 `git mv tests/test_complete_dimension_grid_580.py tests/test_filled_dimensions.py` and rewrite it to the `queries/population` scenarios (keep its seed: `transitions`, `nullable_events`, channel `orders`, `customers`; add `calendar`); verify every scenario of `specs/queries/population/spec.md` has a test

## 2. Failing tests (tests stage)

- [x] 2.1 Probe today's named-population rows for `population: customers` × `customers.region`, `orders.channel` (scenario "With a named population": E with NULL channel) on SQLite/DuckDB before pinning its values; revert the probe
- [x] 2.2 `tests/test_filled_dimensions.py`: every `queries/population` › A filled dimension lists every value of its fill set as a row scenario, on SQLite, DuckDB (module engines) and Postgres (`pytest-postgresql`); verify they fail for the right reason (the dimension refusal / unknown spelling)
- [x] 2.3 Inner level: `fill(k)` own values and expression keys, narrowed refusal (`queries/partitioned-aggregates` scenarios) in `tests/test_filled_inner_levels.py`; align its existing dimension-refusal case (`TestFillFromValues`) with the plan
- [x] 2.4 Transforms: rank over filled dimensions, sibling independence (`queries/transforms` scenarios), in `tests/test_filled_dimensions.py`
- [x] 2.5 SLayer SQL: `GROUP BY … WITH FILL` scenarios (`lang/extensions` › WITH FILL fills a GROUP BY key) and the expression-key PER scenario, in `tests/test_slayer_sql_per.py` or a new `tests/test_slayer_sql_group_fill.py`; align the existing `PER (sal * 2 WITH FILL)` refusal case (now accepted)
- [x] 2.6 Tier 1: add the tier matrix, the spine scenario, a ROLLUP fill and an empty fill source to `tests/test_relative_and_filled_dialects.py` (emission on every `TIER1_DIALECTS`) and to `tests/integration/_dev2015_server.py::check_all` (live servers)
- [x] 2.7 Apply the approved `architecture/semantics.arc42.md` edit verbatim (design.md decision 14); verify `poetry run la-arch-check` passes
- [x] 2.8 Codex-review the tests against this change

## 3. Implementation (implement stage)

- [x] 3.1 Syntax: a `fill(k[, V])` dimension / time-dimension field parses to the fill key (not `AggCall`); `fill(k)` one-argument in `partition_by`; printer emits `fill(...)` and `GROUP BY … WITH FILL [FROM (…)]`; verify the round-trip scenario
- [x] 3.2 Binding: bind a filled dimension to one fill key (member + values, `V` defaulting to `k` over its home); accept any homed row-level `k`; refuse aggregate-valued / homeless `k`, same `k` filled + unfilled, raw rows, incomparable `V`; narrow `misplaced_fill_error` to query-grain partitions and transform/window partitions with the new remedy (JSON `slayer/core/errors.py`, SQL `slayer/lang/remedies.py`); verify the refusal scenarios
- [x] 3.3 Population: apply the fill `R ∪ F × π(R)` where each population kind builds its rows (inferred row supply, named population, spine, stage, saved/pinned), the unit tuple emitted explicitly; reuse `_fill_cells` and `_fill_crossed`; verify the population scenarios
- [x] 3.4 Transform domain: a transform producer whose grain holds a filled dimension fills its own rows (its host's cells crossed with the fill sets), `π` over the domain's own tuples; verify the transforms scenarios
- [x] 3.5 Reporting: `fill(…) × … × <R's population>` and `row_sources`; saved queries pin `R`'s population; verify the spine and saved scenarios
- [x] 3.6 SLayer SQL: `GROUP BY` key `WITH FILL [FROM (…)]` in the grammar, told apart from trailing `WITH (…)`; grouping-set expansion fills per set; `WITH FILL` without `FROM` on any homed expression key (PER and GROUP BY); typed refusals; `ossie` refusal; verify the `lang/extensions` scenarios
- [x] 3.7 Docs: `docs/concepts/queries.md` (a section on listing every value as a row), `docs/concepts/expressions.md` (replace "`fill` works only on an inner level"); help topics `slayer/help/content/03_aggregations.md`, `07_json_queries.md`, `08_sql_queries.md`; MCP texts (`slayer/mcp/texts.py` SQL clause; the JSON `dimensions` field description, within its budget test); verify `tests/test_docs_guards.py`, `tests/test_doc_examples*.py` and the MCP text budget tests
- [x] 3.8 Run the change's tests, the tests pinning fills, row supplies, `row_sources`, grouping sets, the printer and the docs (the full `la-affected-tests` set, 2166 files, is CI's), `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (baseline ratchet), `poetry run la-arch-check`, and the LikeC4 model validation; fix until green

## 4. Review fixes (review stage)

- [x] 4.1 SLayer SQL: `WITH FILL FROM <field>` (PER and GROUP BY) parses and lowers to `fill(k, V)`; the printer prints `fill(k, V)` for a field `V` as `k WITH FILL FROM V`; docs and help (`08_sql_queries.md`) name the form; verify the `lang/extensions` scenarios
