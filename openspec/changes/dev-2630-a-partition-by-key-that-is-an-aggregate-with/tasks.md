## 1. Tests (pr-tests)

- [x] 1.1 In `tests/test_aggregate_valued_partition_keys.py`, remove DEV-2601's strict xfail on
  `TestWeightPartitionedByAnAggregate::test_key_aggregate_with_its_own_weight`; verify it fails on this branch's base
  with `ParameterGrainError`.
- [x] 1.2 Add one test per new scenario of `specs/queries/partitioned-aggregates/spec.md` (a key aggregate carrying its
  own attached parameter, every consumer position incl. the computed-dimension combinations, inside an expression key,
  at exactly the query grain, undetermined at `[orders.status]`) over `local` (SQLite + DuckDB); verify each fails
  before the fix (except the pure regression guards: the undetermined-key error, `K` alone, and the
  computed-dimension combinations, which pass on main and stay green). "No separate producer" for `K` alone: assert on
  the planned query (no attach answers `K`) and that its SQL equals main's.
- [x] 1.3 Pin `rank(sum(orders.amount, partition_by=K), direction='desc')` at `[orders.region]` (expected South 1,
  North 2) as `xfail(strict=True, raises=ValueError)` whose reason names DEV-2655; verify it xfails.
- [x] 1.4 Apply the approved alignments (design Decision 7) in `tests/test_dev1903_producer_flag.py` and
  `tests/test_transform_operand_grain.py`; the aligned tests fail on main only where they pin the new disposition
  (`test_redundant_partition_strip`), and the three importing files collect.

## 2. Implementation (pr-implement)

- [x] 2.1 Replace `_strip_redundant_partitions` with `_inline_at_query_grain` (design Decision 2): same eligibility,
  minus roots a row-phase disposition answers, returning the inline set; no key rewrite, no `rebuilt` / `homes.carried`
  for it.
- [x] 2.2 In `_route_top_level`, pass the nesting rule of design Decision 3 to `discover_roots` and `_plan_regroups`;
  verify the 1.2 tests pass on SQLite and DuckDB.
- [x] 2.3 Carry the inline-disposed roots' final keys on `_Regrouped`, mapped through the regroup's `rebuilt`, and make
  `_assert_total_routing` accept a grained aggregate only when it is in that set (design Decision 4); verify
  `tests/test_aggregate_valued_partition_keys.py::test_producer_leaving_an_off_grain_aggregate_inline_raises` and the
  `tests/test_dev1903_producer_flag.py` total-routing tests still pass.
- [ ] 2.4 Verify no golden SQL baseline changes (`tests/golden/*_sql_baseline.json` loaders) and every local-scope test
  passes (`la-affected-tests --base main` plus the strip-relevant suites).

## 3. Gates

- [x] 3.1 `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs the baseline) and
  `poetry run la-arch-check` pass.
