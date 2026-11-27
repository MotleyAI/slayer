## Context

See proposal.md — Why. Traced on `main` at `38ee4f624`, DuckDB, for the issue's `sum(rank(sum(returns.amount), direction='asc') + 0 * count(orders.order_id))` by `customers.region`. The re-aggregation carrier (`_build_carrier_attach`) has a row supply `_keys` built from `orders` cells only, with the `returns` sum left-joined. `RANK()` runs inside the carrier over {EAST, WEST}. Three gates keep it there. Each must agree with the others by hand:

1. **Nesting rule.** `_producer_nesting_rule` keeps every transform that is a declared answer of a producer, at the producer grain, inline (`is_transform(root) and root not in answers`). It does so even when discovery's `routes()` gives the transform its own producer. DEV-2494 retired the blanket `answers` exemption from `TransformRouting`, but not this copy of it.
2. **Rows vs. host cells.** `_route_producer` builds `TransformRouting` with `rows_are_host_cells` defaulting to True. The carrier is compiled as if over its host's rows (here `returns`), and its row supply is attached afterwards (`carrier_plan.model_copy(update={"row_supply": ...})`). So `routes()` judges the rank to be over host cells. `_route_top_level` already derives the flag from the plan's own supply (`supply is None or not supply.branches`).
3. **Cell supply.** `_operand_supply` (`_full_grain_branches` and the anchor `restrict` loop) takes cells from `_constituent_home(c)`, which is None for a transform and for a re-aggregation. So such a constituent supplies no cells: NORTH, which only `returns` reaches, is missing. A coarser one never restricts the anchor's cells.

Probe (temporary, reverted). Fix 1 by nesting every routed transform, fix 2 by taking the flag from the carrier's supply, and fix 3 by recursing a transform into its operand's same-grain constituents for both branches and restrict. Results:
- every issue repro is right;
- 137 transform / re-aggregation / golden test files (6497 tests) are green, apart from: the six strict xfails, which pass; `tests/test_dev1903_producer_flag.py`, which forbids the probe's boolean flag; and `PARAM_SHAPES`, which pins the old NULL-cell values;
- there is no golden SQL change.

Setting `rows_are_host_cells=False` for every producer instead changed the golden `alt/last_over_change_cumsum` (same values). The carrier there has no supply, and its rows are its host's month cells.

Codex-prompted probes, on `main`:
- `lag` / `cumsum` and a `FILTER`ed rank beside a cross-dataset sibling, and a transform over a re-aggregation beside one, crash.
- `time_shift(..., -2)` beside one reads March NULL.
- A re-aggregation constituent and an aggregate-free transform beside one lose NORTH.

The probe fixes the crashes and `time_shift`. The last two need the generalized supplier rule (decision 3).

Principles that apply:
- semantics Axioms 2.3, 2.4 (a second-order operand's rows are its constituents' row supply), 6, 10, 11.5, 11.6 and 12.2; Laws 3 and 4;
- system P4 (SQL built as AST);
- the no-mode-flag harness `tests/test_dev1903_producer_flag.py`.

The spec delta stays under the cross-cutting `queries` spec group (`architecture/index.yaml`).

## Goals / Non-Goals

**Goals:**
- One rule for whether a plan's rows are its host's cells, for the query and every synthesized plan.
- Discovery is the only routing decision for a transform.
- One recursive definition of a constituent's cells, for every constituent kind, matching `queries/semantics` ("the tuples its row-filtered home rows reach, a measure-local `FILTER (WHERE …)` narrowing only its value") and `queries/transforms` ("a nested transform constituent's cells are its own result cells").
- No golden SQL change for shapes already right.

**Non-Goals:**
- Merging `_plan_domain` (a transform producer's rows, from its combined attaches) with `_operand_supply`. `_plan_domain` already counts transform constituents through their own producers.
- A re-aggregation parameter combining several aggregates (DEV-2505).

## Decisions

Decisions log: `(user)` the user's call, `(default)` an obvious default, `(codex)` a Codex plan-review finding folded in.

1. **Structural fix.** One "rows are host cells" rule taken from the plan's own supply, discovery as the only routing decision for transforms, and one definition of a constituent's cells. Alternative rejected: patching the carrier only, which leaves the three gates disagreeing. (default)
2. **The row supply is a compile input.** `compile_synthesized` takes the plan's own optional `PlannedRowSupply`. It is threaded through the producer context and set on the planned query by the compile, replacing the post-compile `model_copy` in `_build_carrier_attach`. One helper decides "rows are host cells" (no supply, or a supply with no branches). `_route_top_level` uses it with the stage bundle's supply. `_route_producer` uses it with the producer's own supply, never `bundle.row_supply`, which can carry an enclosing query's supply. No boolean flag (`test_dev1903`). The supply's grain names come from the carrier prebound, which exists before compiling. (default; codex finding 3)
3. **A constituent's cells, one recursive rule.** For every constituent kind:
   - a plain aggregate supplies its home's cells, by its own home path;
   - a transform or re-aggregation supplies its own operand's cells, by this same rule, projected onto its result grain;
   - an operand with no aggregate constituent supplies the grain anchor's cells.

   Measure-local `FILTER` narrows only the value and leaves the cells unchanged. `_operand_supply` uses this for both the full-grain branches and the anchor restriction. Each contributing aggregate keeps its own home path, and branches stay deduplicated by route. A nested operand that has no full-grain constituent contributes its anchor cells with its own restrictions. (user; codex findings 1, 2, 5)
4. **The nesting rule stops exempting a producer's own transforms.** Every transform that discovery routes nests in its own producer. Transforms reach the `local_producer` routing only through `routes()`: `is_kernel_requiring`, `restricts_own_rows` and the crossing predicate accept only `AggregateKey`. (default)
5. **A transform evaluates over a synthesized plan's rows only when declared `in_place`, or when the plan's rows are its host's cells and it reads only host cells.** This is today's `routes()` clause, now fed the right flag. `_carrier_domain_of`, `_cells_are_the_carrier` and `_assert_in_place_transform_grains` are unchanged. (default)
6. **Rejected (codex finding 4):** guards for transforms emitted as `local_producer` by `combined_node` through `_is_bare_own_rows_local` or crossing. Those predicates are aggregate-only, so no transform reaches them.
7. **Scope extensions:** a coarser transform constituent restricting the anchor's cells; re-aggregation constituents and transforms over them; aggregate-free transforms; `lag` / `cumsum` / `time_shift` beside a cross-dataset sibling; a `FILTER`ed inner. Each is a spec scenario and a test. (user; codex findings 1, 2, 5, 6)
8. **Existing test aligned:** `tests/test_transform_operand_grain.py` `PARAM_SHAPES`. The NULL-status cell goes `sibling-dataset` None→2 and `population` None→3, the metric-position values (Law 4); `cross-dataset` stays None. Drop the stale comment line "Values as before the defaulting pass". (user)
9. **Tests.** In `tests/test_transform_domain_in_aggregation.py`, on SQLite and DuckDB:
   - remove the strict xfail on `test_a_sibling_from_another_dataset_keeps_the_transforms_cells`;
   - add metric-position parity for the issue's three shapes, comparing the whole cell set (codex finding 7);
   - add one test per extension scenario.

   The daily-sales cases reuse `daily_engine` from `tests/test_dev2218_transform_domain.py`. (default; codex finding 7)
10. **Regression scope.** The local run covers the transform / re-aggregation / golden files and the time-spine test files. No new spine or error-mode scenario: no spine-specific or mode-dependent code changes. (default; codex finding 6, partly rejected)
11. **Spec delta:** MODIFIED "Transforms evaluate over their operand's domain", normative text unchanged, seven scenarios added. Same form as the DEV-2494 delta. (default)
12. **No docs, no arc42 edit.** `docs/concepts/expressions.md` § "Transforms read their operand's cells" already says the rule holds inside an aggregation. The test file is already tagged under Axiom 11 and Law 4. (default)

## Risks / Trade-offs

- [Nesting every routed transform forces a producer onto a shape that was right in place] → in-place stays where the plan's rows are its host's cells (decision 5). The probe showed no golden SQL change across 137 files.
- [Recursing into a re-aggregation's operand projects cells it does not reach] → the projection is onto the re-aggregation's result grain, and a scenario pins EAST 25, NORTH 10, WEST −1.
- [A supply threaded into `compile_synthesized` changes interning keys] → the supply is part of the plan already, since it is set today by `model_copy`; interning happens after compiling either way.
