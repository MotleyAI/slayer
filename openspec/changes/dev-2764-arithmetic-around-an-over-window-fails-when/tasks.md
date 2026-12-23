## 1. Tests (written first; they fail until section 2 is done)

All in `tests/test_dev2764_window_composites.py` unless a task names another file. Executed cases run on SQLite and
DuckDB through `make_exec_engine`. Data: products `(a, jaffle, 10)`, `(b, beverage, 5)`; items `(1, a, 1)`,
`(2, a, 2)`, `(3, b, 3)`, `items.sku` → `products.sku`; on `items`: fields `unit_price = products.price`,
`rev = qty * products.price`; metrics `line_sales = sum(unit_price)`, `revenue = sum(rev)`, `qty_total = sum(qty)`.
Statements are SLayer SQL over `items` grouped by `products.type` unless stated.

- [ ] 1.1 Results, one test per row:

  | Select item / clause | Expected |
  | --- | --- |
  | `AGG(line_sales) / SUM(AGG(line_sales)) OVER ()` | beverage 0.2, jaffle 0.8 |
  | `SUM(unit_price) / SUM(SUM(unit_price)) OVER ()` | 0.2, 0.8 |
  | the share, grouped by the local `sku` | a 0.8, b 0.2 |
  | `100 * SUM(AGG(line_sales)) OVER ()` | 2500, 2500 |
  | `RANK() OVER (ORDER BY AGG(line_sales) DESC) + 0` | beverage 2, jaffle 1 |
  | `AGG(revenue) / SUM(AGG(revenue)) OVER ()` | 1/3, 2/3 |
  | `(AGG(line_sales) / SUM(AGG(line_sales)) OVER ()) * 100 + 1` | 21, 81 |
  | `AGG(qty_total) / SUM(AGG(line_sales)) OVER ()` | 0.12, 0.12 |
  | `AGG(line_sales) - LAG(AGG(line_sales), 1) OVER (ORDER BY products.type)` | NULL, 15 |
  | `AGG(line_sales)` and the share as two columns | 5 / 0.2, 20 / 0.8 |
  | `AGG(qty_total)`, `ORDER BY` the share expression `DESC` (not selected) | jaffle, beverage |
  | the share `AS share`, `ORDER BY share DESC` | jaffle, beverage |
  | the share `AS share`, `QUALIFY share > 0.5` | jaffle only |
  | `AGG(qty_total)`, `QUALIFY` the share expression `> 0.5` (not selected) | jaffle only |
  | no dimensions: `SUM(AGG(line_sales)) OVER ()` | 25 |
  | no dimensions: the share | 1.0 |
  | no dimensions: `AGG(line_sales)` and the window | 25, 25 |
  | regression: `AGG(qty_total) / SUM(AGG(qty_total)) OVER ()` | 0.5, 0.5 |

  Verify: every row but the last fails on `main`, with "rendered no column", `OrderSlotNotMaterialisedError` or a
  database error for the empty select list — except the two `QUALIFY` rows, which may already pass; keep them.
- [ ] 1.2 No dimensions with a gate: `SUM(AGG(line_sales)) OVER ()` with a row filter that matches rows
  (`WHERE qty > 1`), one that matches none (`WHERE qty > 100`), and a population gate (a named population or
  semi-join filter the fixtures already express). Each returns the same row count as the same statement with
  `AGG(line_sales)` in place of the window. Verify: fails on `main` with the empty select list.
- [x] 1.3 The rule, as unit tests on the registry's phase assignment (build keys by hand; no database): read after
  aggregation, `attached + 1` is AGGREGATE, a window over an attached value is POST, a composite of that window
  and an attached value is POST, a bare attached value is ROW; read per row, a composite over an attached value is
  ROW; read after aggregation, a window whose partition key is an attached value reached through a coordinate
  edge, with a row-level argument, stays ROW; a subtree equal to a dimension key keeps its own phase. Verify:
  fails until 2.1.
- [ ] 1.4 Plan shape: for the share, the window alone, the nested composite and the hidden order key, the
  join-crossing plan gives the composite and window slots the same `ValueSlot.phase` and `stage.kind` as the twin
  plan over `qty_total`. Verify: fails on `main` (ROW against POST).
- [ ] 1.5 Measure filters through the JSON door (`filters` on a metric-typed predicate): the window alone `> 20`,
  the share `> 0.5`, and `sum(items.unit_price) > 10`; each returns the rows the local twin over `qty` returns
  under the equivalent threshold, and its mask slot and dependencies carry the after-aggregation phase. Verify:
  record which fail on `main`.
- [ ] 1.6 Response attributes through the JSON door, each metric given a `label`: the share and the window alone
  are under `metrics`, not `dimensions`. Verify: fails on `main` for the window alone; the share fails earlier.
- [ ] 1.7 Other doors: the share as a JSON query (`{"metric": "sum(items.unit_price) / SUM(sum(items.unit_price))
  OVER ()"}`) and as a saved dataset metric queried by name return 0.2, 0.8. Verify: fails on `main`.
- [ ] 1.8 A window reading a row-attached and an aggregate-attached value together (decision 12), and a
  measure-level window over an attached aggregate keeping `row_level` false in the checker and its anchor
  unchanged across attaching (decision 13). Use shapes the fixtures of `tests/test_dev2457_measure_windows.py`
  already express. Verify: record the result on `main`; they must pass after section 2.
- [x] 1.9 Codex review of the tests against this plan.

## 2. Implementation

- [x] 2.1 The rule (design.md — The rule) as one function, and `ValueRegistry.intern` taking the read position in
  place of `phase`; `SlotTyping` gains the accessor for an attached value's original key if the function
  substitutes. Verify: 1.3 passes.
- [x] 2.2 `ProjectionPlanner.plan` and `intern_hidden` pass read positions: dimensions and time dimensions per
  row; metrics and order keys after aggregation; each hidden dependency by the edge it is reached through. Remove
  `_attached_composite_phase`. Verify: 1.1, 1.4, 1.6, 1.7 pass.
- [x] 2.3 `slayer/engine/compile/stages.py`: the order-wrap and mask `registry.intern` calls and the join-member
  `intern_hidden` call pass read positions (a METRIC-typed mask after aggregation, a FIELD-typed one and a join
  member per row). Verify: 1.2, 1.5, 1.8 pass; no caller passes a phase to `intern`.
- [x] 2.4 Audit the readers of `slot.phase` in `slayer/sql` (`generator.py`, `naming.py`) and of `ValueSlot.phase`
  in `slayer/engine` for one that relied on the old ROW phase of these slots; change none unless a test fails.
  Verify: the local test scope passes with no golden re-blessed.

## 3. Gates

- [ ] 3.1 The local test scope (`la-affected-tests --base main`, plus every `*golden_sql` suite and the suites
  listed in design.md's probe table).
- [x] 3.2 `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors against the baseline),
  `poetry run la-arch-check`, `npx -y likec4@1.47.0 validate architecture`.
- [x] 3.3 `openspec validate dev-2764-arithmetic-around-an-over-window-fails-when --strict`.
