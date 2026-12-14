## 1. Tests (pr-tests)

All in the new `tests/test_reagg_combined_inputs.py`, SQLite + DuckDB, reusing `city_engine` and the query constants
of `tests/test_transform_operand_grain.py` and `seed_engine` / `run` of `tests/_dev2212_fixtures.py`. Each test must
fail on the current code; a combined parameter hangs or recurses there, so give the file a per-test timeout (or run
each case in a way a hang fails fast) rather than waiting on it.

- [x] 1.1 The issue's three queries, no dimensions: `weight=REG * X` → 1314125 / 23125; `weight=RK + 0` → 320 / 6,
  equal to `weight=RK`; `weight=RK * X` → 18350 / 320. Over `[region]`: `weight=REG * X` → North 6125 / 105,
  South 6100 / 110
- [x] 1.2 Ungrained: `weight=sum(amount) + 0` → 53.75, equal to `weight=sum(amount)`; `weight=sum(amount) * X` →
  12225 / 215; the same ungrained aggregate in the source and in a combined parameter; the same one twice in one
  parameter (hand-computed)
- [x] 1.3 Aggregate × row field: seed cities whose names differ in length (own seed in this file), weight =
  an aggregate × `length(city)`, hand-computed and different from the value without the field;
  `weight=REG * id` → `ParameterGrainError`
- [x] 1.4 Not determined: `weighted_avg(REG, weight=X + 0)` → `ParameterGrainError`, the same error type as
  `weight=X`
- [x] 1.5 `corr`, `covar_samp`, `covar_pop` with `other=REG * X`, and a model-defined formula aggregation
  (`SUM({value} * {weight})`) with a combined `weight`, hand-computed
- [x] 1.6 Shapes, each `P + 0` equal to `P` (current single-form values in design.md's probe list are the
  oracle): windowed outer (`weight=REG + 0, window='2m'` over `[region]` + month); time-ordered transform
  (`weight=cumsum(sum(amount, partition_by=[region, month])) + 0`); cross-dataset on the 2212 seed
  (`weight=X_BARE + 0`, and `weight=X_BY_REGION * X_AT_RS` hand-computed)
- [x] 1.7 A re-aggregation that takes the reduced-home route (`_reduced_home` returns a path — assert it at plan
  level, e.g. by the producer's root dataset) with a combined parameter, hand-computed; in `associate` and `error`
  modes
- [x] 1.8 Nesting: `weight=sum(X, partition_by=region) * 2`; a re-aggregation with a combined parameter as a
  constituent of another re-aggregation, with one repeated constituent; hand-computed
- [x] 1.9 Ranking key and outer key: a `first` / `last` over an aggregate whose key combines a transform, an
  aggregate and a row field; an aggregation over attached values partitioned by a key combining a transform with a
  row field (spellings as in `tests/test_dev2436_ranked_aggregation.py` and
  `tests/test_reagg_outer_grain_attribution.py`); hand-computed
- [x] 1.10 Opacity (design.md decision 13), for a parameter, a ranking key and an outer key: the transform's
  interior names a row field the operand grain does not determine, its result grain is determined; the query
  succeeds with the hand-computed value and the carrier plan has no column for that field. If such a shape is
  refused for a reason unrelated to this change, STOP and ask — do not narrow or xfail it
- [x] 1.11 Regression: `weighted_avg(amount, weight=REG * X)` on a row-level source → 32.248 (passes today)
- [x] 1.12 Search the suite for a test pinning the old behaviour of any shape above (none found by
  `grep` for combined `weight=` / `other=` at plan time); if one turns up, ask before aligning it
- [x] 1.13 A parameter homed on another dataset at a reduced home: root-less, by `customers.region` and
  `tickets.priority`, `weighted_avg(sum(orders.amount), weight=sum(returns.amount))` → EAST 350, WEST NULL (it has
  no returns) on both priorities, as the same metric by `customers.region` alone; computed at `customers`, the
  dataset joining both homes (today: WEST 300, home `orders`)

## 2. Implementation (pr-implement)

- [x] 2.1 One reading of a re-aggregation input — its top-level attached constituents (opaque) and its row-level
  fields outside them (`source_row_leaves` semantics, never `outside_aggregates`) — used for each parameter, the
  ranking key and each attached outer key; the carrier's constituents derive from one walk of the root's inputs
  (`attached_inputs`), deduped by typed key; verify 1.1, 1.3, 1.5, 1.8, 1.9, 1.10 pass
- [x] 2.2 Parameter determination judged constituent-wise through the same reading (`_param_is_determined` and its
  callers, `check_parameter_determined` still raising in the checker); verify 1.3 and 1.4 pass
- [x] 2.3 Ungrained constituents (design.md decision 12): show by coverage over the local test scope whether any
  route reaches the `partition_keys is None` normalisation; remove it if none does, else apply it per constituent
  with the alias to the normalised key; record which in the PR description; verify 1.2 passes
- [x] 2.4 Apply the reading before the `_reduced_home` dispatch and consume it in
  `_synthesize_cross_dataset_producer` and `_association_arm`; `_reduced_home` chooses the home from every input's
  constituents, not the source's alone; verify 1.6, 1.7 and 1.13 pass
- [x] 2.5 `architecture/semantics.arc42.md`: add the approved tag line verbatim (design.md decision 3); verify
  `la-arch-check` passes
- [x] 2.6 `grep` `docs/` for a stated restriction on aggregation parameters (none expected); update it if found
- [x] 2.7 Run the local test scope (`la-affected-tests --base main`, plus the parameter, re-aggregation, transform
  and ranked-aggregation suites and any golden SQL they pin); verify all pass, or report each diff
- [x] 2.8 Run `ruff check slayer/ tests/`, `basedpyright` (no new errors against the baseline) and the enforcement
  bundle; verify all are clean
