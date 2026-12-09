## Why

A stage that names no population is refused with `PopulationInferenceError` (reason `sibling_stage`) as soon as one of
its filters or metrics reads a sibling stage, even when none of its dimensions do; the message blames its dimensions.
Filters never choose where rows come from and each metric supplies the rows its own home reaches (Axioms 12.2, 12.4,
14), and the same sibling read as an order key is already accepted, so the refusal is wrong and depends on position.

## What Changes

- A sibling stage read in a filter, a metric, an aggregate inside a computed dimension, or an order key no longer
  refuses a stage that omits `population`. Its rows are the row supply, the sibling supplying as a stored dataset does.
- Only a dimension anchored at a sibling stage (a time dimension and a computed dimension's `partition_by` included)
  is refused, and the refusal names that dimension and the sibling.
- A stage with no dimensions returns one row whatever its metrics read and in whatever order they are written. Today a
  metric on a sibling written first fails with `Dataset '<sibling>' not found` once the refusal is lifted.
- A reference anchored at a sibling stage scopes the datasource by the datasets that sibling reads, so a stage naming
  only siblings runs without an explicit datasource when several exist.
- One sentence in `docs/concepts/saved-and-multistage-queries.md`.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `queries/population`: "Inference fails closed" refuses only a dimension anchored at a sibling; "Datasource scoping
  for root-less queries" scopes a sibling reference by the sibling's datasets; a new requirement states what a sibling
  read outside the dimensions does.

## Impact

- `slayer/engine/population/inference.py` (sibling detection, datasource scoping, the host of a no-dimension stage),
  `slayer/engine/query_engine.py` (the host on the direct and the stored path), `slayer/core/errors.py` (refusal text).
- Tests: a new file for the scenarios; two existing tests that pin the removed refusal are aligned (design.md,
  Decisions 7).
- No arc42 or model edit: Axioms 12.2, 12.4 and 14 already state the behaviour.
- Applicable principles: semantics Axioms 12.2–12.4 and 14, Principle 1 (a reference is anchored at its first
  segment); engine principles 3 (storage consulted once) and 11 (stage names are query-local); core principle 5
  (typed errors with a stable format).
