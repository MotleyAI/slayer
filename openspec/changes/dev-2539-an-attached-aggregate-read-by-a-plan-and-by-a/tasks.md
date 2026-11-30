## 1. Tests (pr-tests)

- [x] 1.1 Add `tests/test_producer_cte_sharing.py` (SQLite + DuckDB via `tests/_dev2212_fixtures.py`): the issue's query
  emits exactly one CTE whose body is the `orders.status`-grouped `SUM(amount)` producer (compare CTE bodies as parsed
  AST, never text) and returns `EAST 2`, `WEST 1`; verify it fails on the current code
- [x] 1.2 Same file: the dimension-alias shape (`band` over `sum(orders.amount, partition_by=customers.region)`,
  filter `orders.amount > avg(orders.amount, partition_by=band)`) emits exactly one CTE for the region-partitioned sum
  and returns its current rows; verify it fails on the current code
- [x] 1.3 Same file, plan level: in both queries the outer attach and the attach nested in the `avg` producer have
  equal `regroup_producer_identity` and `producer_root == "orders"`; verify it fails on the current code
- [x] 1.4 Same file: building a `RegroupAttachPlan` whose producer plan has no `render_source_dataset` raises a
  validation error; verify it fails on the current code
- [x] 1.5 Align the 61 `producer_root_dataset` references in the 20 test files listed in design.md decision 7, exactly
  as that decision states (approved), including the three hand-built producer plans it names; verify
  `grep -rn producer_root_dataset tests` prints nothing

## 2. Implementation (pr-implement)

- [x] 2.1 `slayer/ir/planned.py`: remove `producer_root_dataset`; add the `producer_root` property and the
  construction-time validator; make `regroup_producer_identity` the kernel and producer-plan fingerprints; root
  `plan_value_keys_by_root` at `producer_root`; verify 1.3 and 1.4 pass
- [x] 2.2 `slayer/engine/compile/stages.py`: drop the argument from the three attach constructions; verify
  `grep -rn producer_root_dataset slayer` prints nothing
- [x] 2.3 `slayer/sql/generator.py`: `_producer_render_bundle` becomes the one rule of design.md decision 6; verify
  1.1 and 1.2 pass
- [x] 2.4 `architecture/python.engine.arc42.md` P4: append the approved clause verbatim (design.md decision 8); verify
  `la-arch-check` passes
- [x] 2.5 Run the local test scope, including the golden-SQL, CTE-dependency, producer, multi-stage and
  `test_unrelated_datasets` suites; verify all pass with no golden diff, or report each diff
- [x] 2.6 Run `ruff check slayer/ tests/`, `basedpyright` (no new errors against the baseline) and the enforcement
  bundle; verify all are clean
