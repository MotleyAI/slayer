## 1. Tests (pr-tests)

- [x] 1.1 In `tests/test_transform_operand_grain.py`, add the three-dataset seed (spec seed paragraph) and a section per new scenario of "An ungrained inner aggregate types at the query grain", parametrised over SQLite and DuckDB; verify the `change` / `change_pct` / bare-twin cases and the `"broadcast"` nested case fail on the current code, and the regression rows pass
- [x] 1.2 Transform-free matrix (decision 5): pin today's values, warnings and errors per mode as literals; verify they pass on the current code except the grain-order and written-twin cases the spec changes
- [x] 1.3 FILTER boundary test (decision 3); verify it passes on the current code
- [x] 1.4 Codex review of the tests against the plan

## 2. Implementation (pr-implement)

- [x] 2.1 `default_nested_grains` (`slayer/core/keys.py`): visit every aggregation input as pinned; docstring states the rule of decision 2; comment on the `filter` visit (decision 3); verify the new tests pass
- [x] 2.2 Keep query-dimension order where the `degenerate_reaggregation` message renders a defaulted grain (decision 8); verify the transform-free scenario
- [x] 2.3 Re-bless golden `param/ungrained_reagg` for all 7 dialects via `ALLOWED_DELTAS` + `SLAYER_UPDATE_GOLDEN=1`, then remove the entry; verify the diff is alias names only and `tests/test_dev1859_golden_sql.py` passes
- [x] 2.4 Run the local test scope (`la-affected-tests --base main` plus the related transform / re-aggregation / golden / law / mode-axis files), `ruff check slayer/ tests/`, `basedpyright` (no new errors vs baseline), `la-arch-check`; verify all green
