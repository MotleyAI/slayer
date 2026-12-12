## Why

Review of the `E FILTER (WHERE c)` change (DEV-2521) found seven defects on `main`. One is a regression with wrong
numbers: a constant derived dimension on a to-many dataset slips the grain check and fans out. A probe also found a
pre-existing database error for a constant `partition_by=` key. Each is a gap against behaviour the specs already
state; most are one instance of a traversal or closure that is not total.

## What Changes

- Saved-metric dependency checks walk a `FILTER`-ed term and a window: a cycle or an unknown metric under
  `FILTER (WHERE …)` is reported, and the condition is checked like an aggregation's own `FILTER`.
- Parse-tree walkers visit each node once, so `BETWEEN` (which shares its left operand between two comparisons)
  no longer yields duplicate spans: `AGG(m) FILTER (WHERE …) BETWEEN 1 AND 2` saves.
- `E FILTER (WHERE c)` conditions every aggregation inside `E` that reads rows, at any depth: aggregate-valued
  parameters of an aggregation over cells and the aggregations under a measure-level window included.
- A derived field whose definition reads no column of its own dataset keeps that dataset's row in its dependency
  closure: `sum(customers.credit)` by a constant field of `orders` is refused under `to_many_handling="error"` and
  returns 70, not 90, under `associate`.
- A partition key the empty grain determines (a constant on the population) adds no partition, instead of failing
  in the database.
- One total re-rooter: `metric_text_at_path` re-roots every reference and `*` at any depth.
- Help text: a shifted cumulative sum is the prior year-to-date only under a year-to-date range.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

None — every item restores behaviour the specs already state (`skip_specs: true`).

## Impact

- `slayer/core/syntax.py`: `_metric_refs`, `walk_parsed`, `walk_parsed_refs`, `respell_references`, `onto_path`,
  `metric_text_at_path` (and the retired `_onto_path` / `_onto_path_node`).
- `slayer/engine/binding.py`: `_FilterDistribution`; partition-key binding (constant keys).
- `slayer/engine/cardinality/relationship_safety.py`: `undetermined_witness`.
- `slayer/osi/exporter.py`, usage reporting: consumers of the walkers (no code change expected beyond the walker).
- `slayer/memories/help_content/04_transforms.md`.
