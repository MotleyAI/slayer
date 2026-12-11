## 1. Tests (pr-tests)

Executing tests over the in-process SQLite and DuckDB engines are unit tests (no `integration` marker). Fixtures:
`orders_engine` (`tests/_dev2420_fixtures.py`) for A / A1 / A0, `cg_engine` (`tests/_dev2015_fixtures.py`) for B / C4,
`engine_for` / `make_exec_engine` (`tests/_dev2101_fixtures.py`) for C / C1 / the cross-dataset key. One new test
module `tests/test_aggregate_valued_partition_keys.py` unless a scenario's natural home is an existing module.

- [x] 1.1 Weight keyed by an aggregate (spec › A weight partitioned by an aggregate): A over `[orders.region]` and A1
  over `[orders.status]`, SQLite and DuckDB, values to 1e-9; verify both fail on main with the bare `ValueError`
- [x] 1.2 Weight keyed by a transform (› A weight partitioned by a transform): the issue's query gives 10/20/30/40;
  add a variant whose transform-keyed weight differs between the rows of one cell (gotcha: on `cg_engine` every
  month holds one order, so the weight is constant per cell — choose a coarser query grain or a richer seed) with a
  hand-computed oracle written in the test; verify both fail on main
- [x] 1.3 Re-aggregation partitioned by its own operand (› A re-aggregation partitioned by its own operand): C on
  SQLite and DuckDB, equal to the by-name spelling (dimensions `[orders.region, k]`, `k` the key as a computed
  dimension, `partition_by=k`, minus `k`'s column), and in a measure-typed filter, as an order key and as a computed
  dimension's value; verify it fails on main
- [x] 1.4 Re-aggregation partitioned by a transform (› A re-aggregation partitioned by a transform): C4 gives
  20/20/30/40 on SQLite and DuckDB; verify it fails on main (probed: the bare `ValueError` on `0ed789bb5`)
- [x] 1.5 Aggregate outer key the operand grain does not determine (› An aggregate outer key the operand grain does
  not determine): C1 omitting the mode and under `"associate"` gives EU 20 / US 40 / NULL NULL, equal to the field-
  keyed twin `partition_by=orders.region`; under `"broadcast"` and `"error"` the typed partition-key error naming
  the key; verify the value test fails on main (it raises the bare `ValueError` there; with only fixes 1–3 of
  design.md it returns EU 30 / US NULL)
- [x] 1.6 Cross-dataset aggregate outer key (› A cross-dataset aggregate outer key): gold 30 / silver 70, equal to the
  `partition_by=orders.customers.tier` twin; the same key over an operand partitioned by `orders.city` associates
  (hand-computed oracle) and errors under `"error"`; verify the determined case fails on main
- [x] 1.7 A0 refusals in every position (› An aggregate key the query grain does not determine keeps its error in
  every position): measure, order key, transform input (`rank(..., direction='desc')`), and
  `max(sum(orders.amount, partition_by=orders.city), partition_by=sum(orders.amount, partition_by=orders.status))`;
  each the typed `PartitionKeyError` naming the key — these pass on main and guard the carry (design Decision 2)
- [x] 1.8 Result key (`queries/measure-naming` › Aggregate partition key inside an aggregate-valued parameter): A's
  result key is `orders.` followed by the fold of
  `amount_weighted_avg_weight_amount_sum_partition_by_amount_sum_partition_by_status`; verify it fails on main
- [x] 1.9 Producer routing invariant (design Decision 6): a compile-level test that a synthesized producer leaving an
  aggregate inline at a grain its own grain does not determine raises the internal routing error. Once fixed, no
  public query reaches that state, so drive the producer-route step directly with a hand-built prebound; verify it
  fails on main
- [x] 1.10 Codex-review the tests against the plan; fold findings

## 2. Implementation (pr-implement)

- [x] 2.1 Carry at emission (design Decision 2): route every non-inline producer root's undimensioned grain keys where
  a root is emitted in `discovery._Walker`, a row-attach root its producer does not nest emitted inline there; remove
  the admitted-combined `carried_keys` call (an in-place transform, never emitted, keeps its own); verify 1.1, 1.2 and
  1.7 pass
- [x] 2.2 One join-key rule (Decision 3): combined re-aggregation synthesis reads the row-phase producer answers for its
  join keys; verify 1.3 and 1.4 progress past routing
- [x] 2.3 One "agrees with every cell" rule (Decision 4) in `row_supply._Rule`; verify 1.3 and 1.4 pass
- [x] 2.4 Re-aggregation operand reads an aggregate-valued outer key at its own grain (Decision 5); verify 1.5 and 1.6
  pass
- [x] 2.5 Producer-level routing invariant (Decision 6); verify 1.9 passes and the local test scope (`la-affected-tests
  --base main` plus the partitioned-aggregate, re-aggregation, transform-parameter and golden suites) stays green — if
  the invariant fires on a legitimate shape, STOP and ask
- [x] 2.6 Docs: none expected (no user-facing syntax or requirement-text change); confirm `docs/concepts/` examples
  of `partition_by=` with aggregate keys still hold
- [x] 2.7 Enforcement bundle: `la-arch-check`, LikeC4 validation, `la-typecheck` baseline, `ruff check slayer/ tests/`;
  all green
