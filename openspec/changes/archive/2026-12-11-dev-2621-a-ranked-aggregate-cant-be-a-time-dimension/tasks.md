## 1. Tests (pr-tests)

- [x] 1.1 Executed scenarios of `specs/aggregations/functional-form` › Default ranking key (the eight new ones) and
  `specs/queries/time-dimensions` › A ranked cohort is no default ranking key of itself, on SQLite and DuckDB, in a new
  `tests/test_dev2621_ranked_cohort.py`; each oracle is the same query with `min` / `max` in place of `first` / `last`
  (plus hand-computed values where the fixture is new). Verify: they fail today with `NotImplementedError`, except the
  over-cells `TimeAxisError` scenario and the earlier-candidate scenario, which pin current behaviour.
- [x] 1.2 The issue fixture (`customer` ← `orders` ← `lineitem`, declared FKs; `lineitem.ship_date` added for the
  target-rooted scenario) through `seeded_exec_engine(dialect=…)`; the "no candidate left" scenario needs a dataset
  with two temporal columns and no declared default. Verify: fixture builds on both dialects.
- [x] 1.3 Kernel invariant tests: constructing `RankedProducerKernel` / `TrailingWindowProducerKernel` with a ranking
  key holding an unsubstituted aggregate or transform fails; and over every scenario of 1.1, no final kernel in the
  plan holds one (walk the planned producers). Verify: the construction test fails today (no validator).
- [x] 1.4 Align `tests/test_law_guard_ratchet.py`: remove `r"^Ranked CTE cannot anchor"` from
  `ALLOWED_EXPRESSIVENESS` (approved). Verify: the ratchet test fails today (the raise is still a
  `NotImplementedError`).

## 2. Implementation (pr-implement)

- [x] 2.1 `slayer/engine/ranked_planner.py`: `resolve_ranking_time_key` drops default candidates containing the ranked
  aggregation (any depth, interned identity — design D5) before its tiers. Gotcha: compare in the producer's
  coordinates, before attached substitution; target-rooted callers pass re-rooted candidates and the re-rooted
  aggregation. Verify: 1.1 passes except what 2.2–2.3 cover.
- [x] 2.2 `slayer/ir/planned.py`: the two kernel types validate their ranking key (D6); `slayer/engine/compile/stages.py`
  `_decided_kernel` constructs the ranked kernel with the substituted key instead of `model_copy(update=…)`. Verify:
  1.3 passes.
- [x] 2.3 `slayer/sql/generator.py` `_ranked_scope_expr`: the terminal raise becomes an internal `RuntimeError`
  invariant (D7). Verify: 1.4 passes.
- [x] 2.4 Local test scope per the flow, `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new
  errors), `poetry run la-arch-check`. Verify: all green.
