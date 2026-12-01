## 1. Tests (pr-tests)

- [x] 1.1 Create `tests/test_degenerate_reaggregation.py` on the three-dataset seed (import it from `tests/test_transform_operand_grain.py`), parametrised over SQLite and DuckDB, one section per scenario of `queries/semantics` › "A degenerate re-aggregation reads its operand's value in every cell"; verify every "now → after" row of design.md fails on the current code and every "as before" pin passes
- [x] 1.2 Parity matrix: each reading position as its own case (metric, arithmetic, measure filter, order key, row-mixed source, aggregation parameter, nested constituent, computed dimension, saved metric, later stage), the template over `max(CZ)` equal to the template over `CZ`; verify the cases reading North April fail on the current code
- [x] 1.3 Read the four unprobed values of design.md off the current code (bare-operand form) before pinning them; verify they match the delta, and stop with a proposed plan edit if one does not
- [x] 1.4 Population forms: no population alone, beside `sum(orders.amount)`, and filter-only / order-only occurrences, asserting rows and `row_sources`; `population: customers` and `population: items`; verify only the North April values fail
- [x] 1.5 Count family, custom `wsum`, ranked `last` (degenerate and grain-dropping), outer `FILTER` (rejecting every cell, accepting only South), field filter `orders.amount < 50`, one query reading the value in three positions; verify per design.md
- [x] 1.6 Reader shapes: dimensionless and keyless (non-empty and empty dataset, named and omitted population), the spine scenario on the seed of `tests/test_dev2218_spine_rows.py`, the product-anchor scenario on the seed of `tests/test_dev2390_product_anchor_homes.py`; each by parity with the bare operand
- [x] 1.7 Not degenerate: the associated shape (mode omitted and `"error"`), a windowed outer, a coarser outer; verify they pass on the current code
- [x] 1.8 Producer sharing, in the style of `tests/test_producer_cte_sharing.py`: one degenerate expression read by two metrics and in both phases renders one producer; verify it states the count it expects
- [x] 1.9 Remove the strict xfail on the `coalesce` row of `TRANSFORM_FREE` in `tests/test_transform_operand_grain.py`; verify that row now fails
- [x] 1.10 Codex review of the tests against the plan

## 2. Implementation (pr-implement)

- [x] 2.1 `architecture/semantics.arc42.md`, Axiom 2.4: apply decision 2 verbatim (clause and tag); verify `la-arch-check` passes
- [x] 2.2 `slayer/engine/compile/row_supply.py` and `_synthesize_reaggregation_producer`: a degenerate re-aggregation's carrier rows are its evaluation relation (decisions 9–10), supplied through the same `PlannedRowSupply` the operand supply uses; verify sections 1.1, 1.2 and 1.9 pass
- [x] 2.3 Each reader hands its rows: a named population's cells, an inferred stage's planned supply, an enclosing carrier's rows, a home's cells for a row-level read; verify 1.4–1.6 pass. A reader that cannot hand its rows is a question for the user, never a fallback to the operand supply
- [x] 2.4 Interning: the evaluation relation is part of the producer body; verify 1.8 passes and `tests/test_producer_cte_sharing.py` stays green
- [x] 2.5 Any existing test or golden pinning NULL or a 0 count in a cell the operand lacks: list each file and the change and ask before aligning it
- [x] 2.6 `docs/concepts/expressions.md`, re-aggregation section: the degenerate form reads its operand's value in every cell; verify the sentence is one sentence and the page builds
- [x] 2.7 Run the local test scope (`la-affected-tests --base main` plus the re-aggregation, row-supply, transform-domain, golden and law files), `ruff check slayer/ tests/`, `basedpyright` (no new errors vs baseline), `la-arch-check`; verify all green
