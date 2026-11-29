## Why

A transform inside an aggregation whose source also reads an aggregate of another dataset evaluates over that dataset's cells, not its operand's: by `customers.region`, `sum(rank(sum(returns.amount), direction='asc') + 0 * count(orders.order_id))` reads EAST 1 where the metric `rank(...)` reads 2, and NORTH is missing. The re-aggregation's operand rows drop every cell only a transform or re-aggregation constituent supplies, and the transform is evaluated over those rows in place (semantics Axioms 2.4, 11.6; Law 4). The same cause crashes or mis-values neighbouring shapes: `lag` / `cumsum` / `time_shift` beside another dataset's aggregate, a transform over a re-aggregation or over a `FILTER`ed aggregate beside one, and aggregate-free transforms.

The rows of the query itself have the same gap one level up. A second-order aggregation supplies the cells of its first constituent's home only (`row_supply.py` `_home`), so by `customers.region` `sum(coalesce(sum(returns.amount), 0) + count(orders.order_id))` returns EAST 28 and NORTH 10 and drops WEST 1; with the two operands swapped it returns EAST 28 and WEST 1 and drops NORTH 10. Its operand as a metric returns all three. Spine queries do the same: over March to June the per-group form returns no rows in one operand order. The carrier fixed above and the query's rows must read one rule (semantics Axioms 2.4, 12.3; Law 4), and the issue's own acceptance test compares whole cell sets, so it cannot pass without this.

## What Changes

- A second-order aggregation's operand rows include the cells of every constituent, whatever its kind: an aggregate supplies its home's cells, a transform or re-aggregation its own operand's cells projected onto its result grain, an operand with no aggregate constituent the grain anchor's cells. Cells only a transform or re-aggregation reaches (NORTH above) are now present, and a coarser such constituent restricts the anchor's cells like any other.
- A transform is evaluated over a synthesized plan's own rows only when the plan declares it in place, or when the plan has no row supply of its own and the transform reads only host cells; every other transform takes its own domain producer. One rule decides whether a plan's rows are its host's cells, for the query and for every synthesized plan.
- A second-order aggregation supplies the query's rows as an aggregate homed on every dataset supplying its operand's rows: the home of each constituent at the operand's union grain, recursively, whatever the order its source writes them in. This holds for plain and spine queries. A coarser constituent beside one at the union grain still supplies none. `row_sources` lists every such home.
- **Changed rows**: a second-order metric over two or more datasets that is the only supplier of a cell now returns that cell. No row is removed and no existing value changes.
- Previously crashing shapes (`NotImplementedError`, "Cross-dataset aggregate slot survived the regroup desugar") return their metric-position values.
- The transforms domain requirement gains scenarios pinning these shapes; its normative text is unchanged. The row-supply requirement gains one normative sentence and three scenarios; the spine population requirement gains one scenario.

## Capabilities

### New Capabilities

(none)

### Modified Capabilities

- `queries/transforms`: "Transforms evaluate over their operand's domain" gains scenarios for a transform beside another dataset's aggregate inside an aggregation, a coarser transform constituent, a transform over a re-aggregation, an aggregate-free transform, time-ordered transforms, a `FILTER`ed inner and an aggregation parameter's NULL cell.
- `queries/population`: "Rows of an inferred query are the row supply" states what a second-order aggregation supplies, with scenarios for two constituents from different datasets in either order, a nested and a partitioned second-order metric, and a coarser constituent.
- `queries/time-spine`: "A spine query's population is the spine times P" gains the per-group scenario for a second-order measure.

## Impact

- `slayer/engine/compile/stages.py`: the re-aggregation carrier and its row supply (`_build_carrier_attach`, `_operand_supply`), `compile_synthesized` / `ProducerContext`, `_route_top_level` / `_route_producer`, the producer nesting rule. `slayer/engine/compile/discovery.py` only if the shared rule lands there.
- `slayer/engine/population/row_supply.py`: the homes of a second-order aggregation (`_home`, `_operand`, `classify_row_sources`, `_spine_witnesses`). Its callers (`plan_rows`, `plan_spine_rows`, `stored_rows`, `refuse_product_split`, the memories resolver) are unchanged.
- Tests: `tests/test_dev2212_row_supply.py` and `tests/test_dev2218_spine_rows.py` (new cases).
- Tests: `tests/test_transform_domain_in_aggregation.py` (strict xfail removed, new cases); `tests/test_transform_operand_grain.py` `PARAM_SHAPES` aligned to the metric-position values (user-approved). No golden SQL change expected (probed for both parts).
- `docs/concepts/queries.md` § Population: a metric's home row with no matching population row counts toward the population row that is NULL in every dimension it cannot reach; with no such row, it counts toward no row. Left over from DEV-2418, verified on `main` at `b778cbde0`.
- No other docs, no arc42 change: `docs/concepts/expressions.md` already states the rule holds inside an aggregation, and the test file is already tagged under Axiom 11 and Law 4. Axioms 2.4 and 12.3 already state the row rule, `docs/concepts/queries.md` § row supply does not single out second-order metrics, and `tests/test_dev2212_row_supply.py` is already tagged under Axiom 12.4.
- Out of scope, owned by DEV-2517: an operand with no constituent at its union grain, and a windowed or time-shifted operand on the spine.
