## 1. Tests (failing on `main` first)

- [x] 1.1 Add `tests/test_sibling_read_outside_dimensions.py` on the row-supply seed (`tests/_dev2212_fixtures.py`,
  SQLite and DuckDB) with one test per scenario of the new requirement "A sibling stage read outside the dimensions
  never anchors the rows", stages `isl` and `big` as the spec defines them; verify each fails on `main` with
  `sibling_stage` (or, for nothing else, is already green: the order-entry case)
- [x] 1.2 Add the refusal scenarios of "Inference fails closed": a dimension, a time dimension (a sibling over
  `orders` keeping `orders.ordered_at`) and a computed dimension's `partition_by` key on a sibling each raise
  `sibling_stage` naming the dimension and the sibling; verify the detail assertion fails on `main`
- [x] 1.3 Add the datasource scenario "A stage naming only siblings takes their datasource" on a store with several
  datasources (`tests/_dev1866_fixtures.py` has one); verify it fails on `main`
- [x] 1.4 Add the saved-list scenario: save each list as a query-backed dataset, run it by name, compare with the
  direct run; verify it fails on `main`
- [x] 1.5 Add the demo scenario "The demo's island" as one parametrized test over the five final stages, comparing
  counts with the same query naming `population: orders`; verify the filter and metric cases fail on `main`
- [x] 1.6 Align the two approved tests exactly as design.md Decisions 7 states; verify both fail on `main`

## 2. Implementation

- [x] 2.1 In `slayer/engine/population/inference.py`, detect a sibling anchor from the determination items and delete
  the reference sweep; the refusal's detail names the dimension as written and the sibling; verify 1.1's filter,
  metric and aggregate cases with dimensions and 1.2 pass
- [x] 2.2 Host a no-dimension stage per design.md Decisions 8 on the direct path (`_inferred_rows`) and the stored
  path (`_stored_stage_rows`); verify "No dimensions returns one row in any metric order" and 1.4 pass
- [x] 2.3 Scope a sibling reference by the datasets the sibling reads (design.md Decisions 9); verify 1.3 passes and
  `tests/test_dev1866_fail_closed.py` stays green
- [ ] 2.4 Run the local test scope (`la-affected-tests --base main` plus every file grepping `SIBLING_STAGE` or
  `sibling_stage_names`); verify all pass

## 3. Docs and gates

- [x] 3.1 Add one sentence to `docs/concepts/saved-and-multistage-queries.md` beside "Sibling stages can also
  reference each other": a stage without a `population` may read a sibling in filters, metrics and order keys, and a
  dimension on a sibling needs it as `population`; verify `tests/test_doc_examples.py` and `tests/test_docs_guards.py`
  pass
- [x] 3.2 Run `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors against the baseline),
  `poetry run la-arch-check` and `openspec validate dev-2612-a-query-without-a-population-is-refused-when-a --strict`;
  verify all are clean
