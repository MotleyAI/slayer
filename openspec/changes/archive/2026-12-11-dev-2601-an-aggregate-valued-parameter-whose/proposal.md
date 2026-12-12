## Why

An aggregation nested in another — an aggregate-valued parameter such as `weight=`, or a re-aggregation — whose
`partition_by=` key is itself an aggregate or a transform fails with a bare planner `ValueError` ("received no routing
disposition"). The spec already makes these queries legal (closure, `queries/semantics` Axiom 9; determined keys,
Axiom 5), so each must compute.

## What Changes

- An aggregate- or transform-valued partition key of a producer root (a parameter, a re-aggregation, a computed
  dimension's aggregate) is routed in every plan that joins the producer back or supplies rows on it, read through its
  own attached value at its own grain.
- A re-aggregation's aggregate-valued outer key resolves against its operand dataset like any outer key: attributed
  when the operand grain determines it, associated (default mode) or refused with the typed partition-key error
  (`"broadcast"` / `"error"`) when it does not — never computed at the operand's grain.
- Every synthesized producer checks that each aggregate it leaves inline sits at a grain its own grain determines, so a
  misrouted key fails loudly instead of returning wrong values.
- New scenarios pin executed values for these shapes and the result key of an aggregate inside an aggregate-valued
  parameter's grain. No requirement text changes.

## Capabilities

### New Capabilities

(none)

### Modified Capabilities

- `queries/partitioned-aggregates`: scenarios added to "Attached parameters on row-level sources", "A
  re-aggregation's outer grain is judged against its operand dataset" and "Determined partition keys execute as their
  by-name spelling".
- `queries/measure-naming`: a scenario added to "Derived names spell every key from the expression" — an aggregate
  inside an aggregate-valued parameter's grain named as a measure of its own, folded once.

## Impact

- `slayer/engine/compile/discovery.py` — producer roots carry their undimensioned grain keys where they are emitted.
- `slayer/engine/compile/stages.py` — combined re-aggregation join keys read the row-phase answers; the
  re-aggregation operand reads an aggregate-valued outer key at its own grain; a producer-level routing invariant.
- `slayer/engine/compile/row_supply.py` — a nested operand agreeing on no key adds no restriction.
- Tests on SQLite and DuckDB. No API, storage or dependency change.
