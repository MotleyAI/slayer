## Why

A transform inside an aggregation whose source also reads an aggregate of another dataset evaluates over that dataset's cells, not its operand's: by `customers.region`, `sum(rank(sum(returns.amount), direction='asc') + 0 * count(orders.order_id))` reads EAST 1 where the metric `rank(...)` reads 2, and NORTH is missing. The re-aggregation's operand rows drop every cell only a transform or re-aggregation constituent supplies, and the transform is evaluated over those rows in place (semantics Axioms 2.4, 11.6; Law 4). The same cause crashes or mis-values neighbouring shapes: `lag` / `cumsum` / `time_shift` beside another dataset's aggregate, a transform over a re-aggregation or over a `FILTER`ed aggregate beside one, and aggregate-free transforms.

## What Changes

- A second-order aggregation's operand rows include the cells of every constituent, whatever its kind: an aggregate supplies its home's cells, a transform or re-aggregation its own operand's cells projected onto its result grain, an operand with no aggregate constituent the grain anchor's cells. Cells only a transform or re-aggregation reaches (NORTH above) are now present, and a coarser such constituent restricts the anchor's cells like any other.
- A transform is evaluated over a synthesized plan's own rows only when the plan declares it in place, or when the plan has no row supply of its own and the transform reads only host cells; every other transform takes its own domain producer. One rule decides whether a plan's rows are its host's cells, for the query and for every synthesized plan.
- Previously crashing shapes (`NotImplementedError`, "Cross-dataset aggregate slot survived the regroup desugar") return their metric-position values.
- The transforms domain requirement gains scenarios pinning these shapes; its normative text is unchanged.

## Capabilities

### New Capabilities

(none)

### Modified Capabilities

- `queries/transforms`: "Transforms evaluate over their operand's domain" gains scenarios for a transform beside another dataset's aggregate inside an aggregation, a coarser transform constituent, a transform over a re-aggregation, an aggregate-free transform, time-ordered transforms, a `FILTER`ed inner and an aggregation parameter's NULL cell.

## Impact

- `slayer/engine/compile/stages.py`: the re-aggregation carrier and its row supply (`_build_carrier_attach`, `_operand_supply`), `compile_synthesized` / `ProducerContext`, `_route_top_level` / `_route_producer`, the producer nesting rule. `slayer/engine/compile/discovery.py` only if the shared rule lands there.
- Tests: `tests/test_transform_domain_in_aggregation.py` (strict xfail removed, new cases); `tests/test_transform_operand_grain.py` `PARAM_SHAPES` aligned to the metric-position values (user-approved). No golden SQL change expected.
- No docs or arc42 change: `docs/concepts/expressions.md` already states the rule holds inside an aggregation, and the test file is already tagged under Axiom 11 and Law 4.
