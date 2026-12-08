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

**The query's rows (added during pr-implement, user-approved).** With the three gates fixed (checkpoint `a5f01f8f5`), the issue's values are right but `test_a_sibling_from_another_dataset_keeps_the_transforms_cells` still fails on the WEST row: the inside form has none. The cause is not the carrier. `slayer/engine/population/row_supply.py` `_home` gives a second-order aggregation the home of its first inner constituent only, so `classify_row_sources` and `_spine_witnesses` see one home. Results on that commit, DuckDB, by `customers.region`, each as the only metric:
- `sum(sum(returns.amount) + 0 * count(orders.order_id))`: EAST 25, NORTH 10;
- `sum(0 * count(orders.order_id) + sum(returns.amount))`: EAST 25, WEST NULL;
- `sum(coalesce(sum(returns.amount), 0) + count(orders.order_id))`: EAST 28, NORTH 10;
- the same with the operands swapped: EAST 28, WEST 1;
- the operand as a metric: EAST 28, NORTH 10, WEST 1.

On the spine (seed of `tests/test_dev2218_spine_rows.py`, by `customers.region` and month), `sum(coalesce(sum(orders.amount), 0) + coalesce(sum(returns.amount), 0))` returns N only over Feb–Mar and no rows over Mar–Jun; with the operands swapped it returns the metric form's rows.

Probe (temporary, reverted): every home of the constituents at the operand's union grain, recursively, on the plain and the spine path (decision 13). Results:
- every query above returns its metric form's rows and values, in either order;
- three-level nesting and an outer `partition_by` return EAST 25, NORTH 10, WEST NULL;
- `avg(sum(returns.amount) / sum(orders.amount, partition_by=[]))` still returns EAST and NORTH only;
- 5,107 tests green with no golden SQL change: every `tests/golden`-backed suite, `tests/test_dev2212_*`, `tests/test_dev2218_*`, `tests/test_dev2419_*`, `tests/test_dev2015_*`, `tests/test_dev2429_*`, the re-aggregation suites, nine law suites, and `tests/test_transform_domain_in_aggregation.py` with its three failing shapes on both backends.

Two neighbouring shapes stay wrong under the probe and go to DEV-2517: an operand with no constituent at its union grain, and a windowed or time-shifted operand on the spine.

Principles that apply:
- semantics Axioms 2.3, 2.4 (a second-order operand's rows are its constituents' row supply), 6, 10, 11.5, 11.6, 12.2, 12.3 and 12.4; Laws 3 and 4;
- system P4 (SQL built as AST);
- the no-mode-flag harness `tests/test_dev1903_producer_flag.py`.

The spec delta stays under the cross-cutting `queries` spec group (`architecture/index.yaml`).

## Goals / Non-Goals

**Goals:**
- One rule for whether a plan's rows are its host's cells, for the query and every synthesized plan.
- Discovery is the only routing decision for a transform.
- One recursive definition of a constituent's cells, for every constituent kind, matching `queries/semantics` ("the tuples its row-filtered home rows reach, a measure-local `FILTER (WHERE …)` narrowing only its value") and `queries/transforms` ("a nested transform constituent's cells are its own result cells").
- The query's rows and the carrier's rows read one rule for a second-order aggregation: every constituent at the operand's union grain supplies.
- No golden SQL change for shapes already right.

**Non-Goals:**
- Merging `_plan_domain` (a transform producer's rows, from its combined attaches) with `_operand_supply`. `_plan_domain` already counts transform constituents through their own producers.
- A re-aggregation parameter combining several aggregates (DEV-2505).
- An operand with no constituent at its union grain. The query-level rule, the carrier's rule (the anchor's cells agreeing with every constituent) and the first-order rule (the union of the extended cells, Axiom 12.3) disagree there, and which one is right is a design call (DEV-2517).
- A `window=` or `time_shift` inside a second-order source on the spine: the spine witness does not carry it (DEV-2517).
- Deriving the query's rows and the carrier's rows from one implementation. `row_supply.py` restates Axiom 12.3 over parsed syntax for first-order metrics already; this change extends that restatement and does not merge it with `stages.py`.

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
9. **Tests.** Decision 15 adds the row-supply tests. In `tests/test_transform_domain_in_aggregation.py`, on SQLite and DuckDB:
   - remove the strict xfail on `test_a_sibling_from_another_dataset_keeps_the_transforms_cells`;
   - add metric-position parity for the issue's three shapes, comparing the whole cell set (codex finding 7);
   - add one test per extension scenario.

   The daily-sales cases reuse `daily_engine` from `tests/test_dev2218_transform_domain.py`. (default; codex finding 7)
10. **Regression scope.** The local run covers the transform / re-aggregation / golden files and the time-spine test files. No new error-mode scenario: no mode-dependent code changes. Decision 14 adds one spine scenario. (default; codex finding 6, partly rejected; amended by decision 14)
11. **Spec delta:** MODIFIED "Transforms evaluate over their operand's domain", normative text unchanged, seven scenarios added. Same form as the DEV-2494 delta. The sibling scenario now states that WEST is a row of both forms. Decision 16 adds the `queries/population` and `queries/time-spine` deltas. (default; amended by decision 16)
12. **No other docs, no arc42 edit.** `docs/concepts/expressions.md` § "Transforms read their operand's cells" already says the rule holds inside an aggregation. The test file is already tagged under Axiom 11 and Law 4. Decision 13 needs none either: Axioms 2.4 and 12.3 already state the rule, and `docs/concepts/queries.md` describes the row supply without singling out second-order metrics. (default)
13. **A second-order aggregation supplies the query's rows through every supplying constituent.** In `slayer/engine/population/row_supply.py`:
    - A source with no row-level leaf is second-order (Axiom 2.4). Its homes are the homes of its constituents typed at the operand's union grain, by this same rule for a second-order constituent. A constituent's grain is its explicit `partition_by=`, else the query's dimensions; a windowed one's always includes the query's time bucket (Axiom 11.1). A transform constituent counts through its inner aggregates, as `_leaf_paths` already flattens them.
    - The outer aggregation is then classified once per home, exactly as a first-order aggregate is today: full-grain when that home determines or associates every dimension, coarser under its own `partition_by=` or an unreached dimension. `_operand` yields one `_Operand` per home.
    - Homes are deduplicated in first-seen order, and nothing reads the constituents' order.
    - `_home` keeps only the row-level case; its first-inner shortcut is removed, not kept beside the new rule.
    - `classify_row_sources` and `_spine_witnesses` both use it. A spine witness stays `count(<home>.*)` under the outer aggregation's window and enclosing shifts, one per home.
    - With no constituent at the union grain, every constituent's home supplies. This is an interim: it is order-independent and changes no single-dataset result, and DEV-2517 replaces it.

    The probe's sketch, to start from (it did not add the time bucket to a windowed constituent's grain):

    ```python
    def _homes(agg, *, owner, dims, datasets_by_name) -> list[str]:
        paths, inner = _leaf_paths(agg, owner=owner)
        if paths or not inner:
            home = _home(agg, owner=owner, datasets_by_name=datasets_by_name)
            return [home] if home else []
        grains = [frozenset(dims if (g := _partition_grain(c, owner=owner)) is None else g) for c in inner]
        union = frozenset().union(*grains)
        full = [c for c, g in zip(inner, grains) if g == union] or inner
        return list(dict.fromkeys(h for c in full for h in _homes(c, owner=owner, dims=dims,
                                                                  datasets_by_name=datasets_by_name)))
    ```

    Alternatives rejected: narrowing the acceptance test to run beside sibling metrics, which hides the gap and leaves rows depending on operand order; a strict xfail, which leaves the issue's own acceptance test failing; deriving the query's rows from the bound carrier supply, a larger refactor of where rows are planned. (user)
14. **The spine path is in scope.** `_spine_witnesses` has the same first-home shortcut and the same fix, and leaving it would make one rule hold only off the spine. One scenario pins it. A window or shift inside the operand is DEV-2517. (default; consistency with decision 13)
15. **Tests for the query's rows.** On SQLite and DuckDB, each failing before the fix:
    - in `tests/test_dev2212_row_supply.py`, one test per new `queries/population` scenario: the two-constituent metric in both operand orders against its operand as a metric, with `row_sources`; the nested and the partitioned form; the coarser constituent, which passes before and after and guards against over-supply;
    - in `tests/test_dev2218_spine_rows.py`, the `queries/time-spine` scenario, over Feb–Mar and Mar–Jun.

    `test_a_sibling_from_another_dataset_keeps_the_transforms_cells` stays as written (decision 9) and passes once decision 13 lands. (default)
16. **Spec deltas for the query's rows.** MODIFIED `queries/population` › "Rows of an inferred query are the row supply": one normative sentence after the metric-supply sentence, three scenarios. MODIFIED `queries/time-spine` › "A spine query's population is the spine times P": normative text unchanged, one scenario. Every published scenario is kept verbatim. The new sentence covers only an operand with a constituent at its union grain; the other case stays unspecified until DEV-2517. (default)
17. **The DEV-2418 docs leftover rides along.** One sentence of `docs/concepts/queries.md` § Population is reworded to match the engine. It needs no test because it changes wording only, and no spec delta because the behaviour is unchanged. (user)

## Risks / Trade-offs

- [Nesting every routed transform forces a producer onto a shape that was right in place] → in-place stays where the plan's rows are its host's cells (decision 5). The probe showed no golden SQL change across 137 files.
- [Recursing into a re-aggregation's operand projects cells it does not reach] → the projection is onto the re-aggregation's result grain, and a scenario pins EAST 25, NORTH 10, WEST −1.
- [A multi-dataset second-order metric gains rows, and `row_sources` gains homes] → intended: the rows are those of its operand as a metric, none is removed and no value changes (measure monotonicity is unaffected). The probe ran the row-law suites green.
- [The parsed-level grain test disagrees with the bound one in `stages.py`] → both compare a constituent's grain with the union grain; scenarios pin the nested, partitioned and coarser cases, and the windowed grain follows Axiom 11.1 in both.
- [The interim for an operand with no constituent at its union grain over- or under-supplies] → it can add a row whose value is NULL; the repro and the three disagreeing rules are recorded on DEV-2517.
- [A supply threaded into `compile_synthesized` changes interning keys] → the supply is part of the plan already, since it is set today by `model_copy`; interning happens after compiling either way.
