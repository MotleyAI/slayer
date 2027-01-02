## 1. Tests (pr-tests)

- [x] 1.1 `tests/test_dev2618_source_anchor_reads.py`: the issue's four datasets seeded on every backend of the
  file, with the unreached customer `c2` (a `subscriptions` row, a `core` plan 7, a `cancel` charge −7, no `statuses`
  row). Tests for the delta scenario "A shared prefix that fans backwards cancels": the three roots return the same
  rows, the `statuses`-rooted query carries no `associated` warning, and it executes under `to_many_handling: "error"`.
  Verify: they fail on the unfixed code (−100 for `core` where −67 is expected, and a refusal under `"error"`).
- [x] 1.2 Same file: "A filter through the cancelled prefix equals the grouped cell" — the `core` cell and the
  `core`-filtered row are both −67 / 67 rooted at `statuses` and at `subscriptions`. Verify: fails on the unfixed code.
- [x] 1.3 `tests/test_law_dice_slice.py`: the three-hop instance of filter-equals-slice over the same data, unreached
  row included, in the default mode and under `to_many_handling: "error"`. Verify: the `"error"` cases fail on the
  unfixed code (the slice is refused); the default-mode cases pass before and after.
- [x] 1.4 `tests/test_dev1853_pushdown.py::TestNamedEdgeTargetPathPushesDown::test_filter_sharing_the_named_edge_prefix_binds_to_the_chain`:
  expected `rp` 100.0 → 300.0, comment reworded (design decision 2, approved). Verify: fails on the unfixed code.
- [x] 1.5 `tests/test_measures_past_an_alias.py`: a home past an alias, a filter on that alias's field, an alias row
  the joined relation does not reach (design decision 8). Verify: it passes before and after the fix (a regression
  guard for Axiom 16); if an existing test in the file already asserts exactly this, name it here instead of adding one.

## 2. Implementation (pr-implement)

- [x] 2.1 `slayer/engine/population/home_reading.py`: `_back_then_forward` cancels the whole shared prefix; remove
  `_back_to_one` and the `provably_to_one` import; the docstring states the rule. Verify: tasks 1.1–1.4 pass.
- [x] 2.2 `docs/concepts/time.md`, "Leave out the current period": the range becomes
  `["last 6 months", "this month"]` and the sentence above says a range ending `this month` includes the current
  month (design decision 3). Verify: `tests/test_doc_examples_without_population.py` and `tests/test_docs_guards.py`
  pass.
- [x] 2.3 Run the issue's repro script (in the issue body): case B gives addon −40 / core −60 with no `associated`
  warning. Verify by its printed output.

## 3. Gates

- [x] 3.1 The local test scope (`la-affected-tests --base origin/main` plus the files above), `poetry run ruff check
  slayer/ tests/`, `poetry run basedpyright`, `poetry run la-arch-check`, `openspec validate
  dev-2983-a-metric-read-through-a-shared-prefix-with-a --strict`. Verify: all green.
