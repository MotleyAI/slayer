## Why

A `partition_by=` key that is an aggregate carrying its own attached parameter, such as
`weighted_avg(orders.amount, weight=…, partition_by=orders.region)` at a query over `[orders.region]`, fails. As an
outer aggregate's key it raises a bare `RuntimeError` (no resolved home); as a weight's key it raises
`ParameterGrainError`. The key is determined by the query grain, so by closure (Axiom 9) both should compute (DEV-2630).

The cause is structural. The top level expresses "a root with attached inputs, partitioned by exactly the query grain,
is computed inline" by rewriting the key to its ungrained form, deep into other aggregates' interiors. That breaks the
canonical form the elaborator establishes (every nested aggregate carries its grain, Axiom 5) and forces its home to be
carried by hand. Producers already express the same decision as a routing disposition.

## What Changes

- The top-level inline-at-query-grain optimisation becomes a routing disposition, as producers already do: eligible
  roots are routed inline and keep their keys. No key is rewritten for it, so no home is carried for it, and nested
  occurrences are untouched by construction.
- The total-routing invariant accepts a grained aggregate only when it is one of the roots routed inline.
- The issue's queries, their ungrained twins, a key spelled inside an expression, and the filter, order, sibling and
  computed-dimension positions compute.
- The emitted SQL of every shape that computes today is unchanged.

## Capabilities

### New Capabilities

### Modified Capabilities
- `queries/partitioned-aggregates`: "Determined partition keys execute as their by-name spelling" gains scenarios for a
  key aggregate carrying its own attached parameter.

## Impact

- `slayer/engine/compile/stages.py`: the top-level routing (`_route_top_level`), the redundant-partition strip replaced
  by an inline disposition, the regroup result, and the total-routing invariant.
- Tests: `tests/test_aggregate_valued_partition_keys.py` (DEV-2601's strict xfail removed, new scenarios, a strict xfail
  for the transform-input position naming DEV-2655); approved alignments in `tests/test_dev1903_producer_flag.py` and
  `tests/test_transform_operand_grain.py`.
- No API, storage or dialect change.
