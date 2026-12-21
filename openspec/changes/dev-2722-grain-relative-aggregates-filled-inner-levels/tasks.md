## 1. Tests (pr-tests stage)

- [x] 1.1 `tests/test_relative_partitions.py`: every scenario of `queries/partitioned-aggregates` › A relative partition_by is the context grain…, `queries/window-functions` › A measure-level window's PARTITION BY may be relative, `queries/transforms` › A rank-family partition_by may be relative, on SQLite and DuckDB; plus the design decision 25 refusal matrix (saved metrics, `D.*` with plus/except, two time dimensions on one column, computed dimensions, custom aggregations, outer `FILTER` / `window=`, `first` / `last` skipping, invalid nestings); verify each fails before implementation
- [x] 1.2 `tests/test_filled_inner_levels.py`: every scenario of `queries/partitioned-aggregates` › An inner level may be a finer time bucket and › A filled inner level…, and `queries/time-spine` › A filled spine member; the empty value per family (`sum`/`avg`/custom NULL, `count`/`count_distinct` 0, `collect` `[]`); a fill under sibling measures (Law 3) and inside a stage; regressions that a finer bucket key stays refused in dimensions, filters, measures and ordinary producers; verify each fails before implementation
- [x] 1.3 `tests/test_inner_time_axis.py`: every scenario of `queries/transforms` › The time axis of an inner level and the added `queries/type-errors` scenario; verify each fails before implementation (the top-level-axis scenario passes today and must keep passing)
- [x] 1.4 Parser cases for `plus(…)` / `except(…)` / `fill(…)` in `partition_by=` and `PARTITION BY` in the existing grammar tests; verify they fail before implementation
- [x] 1.5 Tier-1 dialect emission test: one relative query and one fill query build SQL for every Tier-1 dialect and parse back with sqlglot; one fill query executes on Postgres via `pytest-postgresql` (unit tier)

## 2. Grammar and keys

- [x] 2.1 `core.syntax`: dedicated parse nodes for a relative partition value (`plus(…)` / `except(…)`, ≥1 key, whole value only) and for `fill(k, V)` inside a partition key list, in `partition_by=` and in a window's `PARTITION BY`; other positions keep today's reading; verify 1.4
- [x] 2.2 `core.keys`: a carrier for an unresolved relative grain on aggregate, rank-family and window keys, and a filled-member key kind (one key kind per meaning, `children()` / `map_children()` total); verify traversal tests and 1.4

## 3. Relative grains

- [x] 3.1 Binding keeps the relative node; one top-down grain-typing pass in `bind_inputs` after the query grain settles and before `default_nested_grains` / `settle_ranked_grains` resolves it against the context grain (design decisions 1, 3, 11, 18, 19, 24); verify 1.1
- [x] 3.2 Typed refusals: listed/nested/empty relative forms and row-level windows where they are bound (`slayer/engine/relative_grains.py`; `binding` may not import the checker), top-level dimension position and misplaced or incomparable fills in the checker (`elaborate_env`); verify 1.1
- [x] 3.3 Saved metrics: stored verbatim; save-time binding of every relative key against the dataset; verify 1.1's save-time scenario

## 4. Finer inner buckets and fills

- [x] 4.1 Lift the `TimeTruncKey` refusal in `check_partition_key_resolves` for re-aggregation operand keys only; verify 1.2's finer-bucket scenarios and regressions
- [x] 4.2 Planner: the operand dataset of a re-aggregation with filled members = fill sets × the other members' tuples, coarser buckets of a filled column derived; the outer's row supply = the unfilled operand's (row_supply / `_operand_rows` / carrier); verify 1.2
- [x] 4.3 `plan_spine` discovers filled spine members (finest granularity, lower-bound check, current-bucket upper bound, frame-bound spine filters without spine time dimensions, moved frames); verify the `queries/time-spine` scenarios of 1.2
- [x] 4.4 `fill(k, V)`: `V`'s distinct non-NULL values restricted only by field filters reading `V`'s dataset; typed equality in the query zone; bucketing to `k`'s granularity; incomparable types and misplaced `fill` refused (design decisions 14, 20, 22); verify 1.2
- [x] 4.5 SQL generation of the filled operand rows as sqlglot AST (system P4), reusing the spine crossing; verify 1.2 and 1.5

## 5. Inner time axis

- [x] 5.1 Resolve a time-ordered transform's axis per design decision 7 / approved Axiom 11.3; the `TimeAxisError` remedy names `main_time_dimension` for two time columns; verify 1.3

## 6. Harness, docs, hand-offs

- [x] 6.1 Apply the approved arc42 edits (design decision 10) verbatim to `architecture/semantics.arc42.md`; verify `la-arch-check` and `npx -y likec4@1.47.0 validate architecture`
- [x] 6.2 Docs: `docs/concepts/expressions.md` (partition_by, re-aggregation, rank family, `OVER`), `docs/concepts/time.md` (time spine: filled inner levels and their bounds), help topics `slayer/memories/help_content/03_aggregations.md` and `04_transforms.md`, the `partition_by` wording in `slayer/core/query.py` field descriptions; verify `tests/test_doc_examples.py`
- [x] 6.3 If any name, spelling or semantics of `plus` / `except` / `fill` changes from the plan, message the DEV-2721 session (`egor-dev-2721-slayer-sql-per-and-nested-75`), which lowers `PER` / `WITH FILL` / `PARTITION BY EXCLUDING` to these forms; verify by the sent message or "no change"
- [x] 6.4 Lint (`poetry run ruff check slayer/ tests/`), type check (`poetry run basedpyright`, no new errors vs the baseline) and the local test scope pass
