## Why

An aggregation over aggregates accepts a parameter that is one aggregate or one transform, but a parameter that
combines them (`weight=sum(...) * sum(...)`, `weight=rank(...) + 0`) hangs or raises `RecursionError` (DEV-2505;
when filed it was a render crash and a wrong `ParameterGrainError`). The requirement already says determination is
closed under row-level combination; the planner does not deliver it for this one input position.

## What Changes

- A parameter of an aggregation over attached values is read as its attached constituents plus its row-level
  fields, like the source: each constituent is carried by the operand dataset and judged as it would be alone.
- The ranking key and the outer `partition_by=` keys of such an aggregation are read by the same rule, so no input
  position inspects a constituent's interior.
- A combined parameter the operand grain does not determine still fails with the parameter-determination error.
- Row-level sources and `FILTER` conditions are unchanged. Single-constituent parameters are unchanged except at a
  reduced home, where a parameter homed on another dataset is now read at the dataset joining both homes.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `queries/semantics`: *Aggregation parameters are typed by the home dataset's grain* states the constituent-wise
  rule for combined parameters, ranking keys and outer keys, with scenarios; *Ungrained aggregate parameters type at
  the query grain* covers an ungrained aggregate inside a combination.

## Impact

- `slayer/engine/compile/stages.py` (the re-aggregation synthesizer, both its carrier and reduced-home routes, and
  the parameter-determination predicate); `slayer/core/keys.py` if the shared input accessor lives there.
- New `tests/test_reagg_combined_inputs.py`.
- `architecture/semantics.arc42.md`: one enforcement tag on Axiom 2.
- No API, storage or dependency change.
