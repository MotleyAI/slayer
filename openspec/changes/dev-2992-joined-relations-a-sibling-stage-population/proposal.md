## Why

A joined population whose first stored operand is a query-backed dataset is refused as soon as a join's `on` reads
that dataset's alias: `` `on` of join 't0' reads 't0.service_id', no field of alias 't0' `` (DEV-2992). It is a
regression from DEV-2985 (PR #908): the same queries return their rows on `58a635df`, the merge before it. Found in
rentman-mock-data, whose ledger run builds a sibling-stage population left-joined to a stored query-backed dataset.

## What Changes

- A joined relation returns the same rows whatever backs each operand: a table-backed dataset, a query-backed dataset
  or a sibling stage, at any position, under every join form. The regressed shapes are a query-backed dataset joined
  to a sibling-stage population (the issue), and a query-backed dataset as the first operand, alone, beside a sibling
  stage, or joined to itself.
- The stage planner holds each dataset in one form: a query-backed dataset is never among the statement's datasets
  in stored form, and a name that reaches the planner in two forms is refused instead of one form shadowing the
  other by merge order.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `queries/joined-relations`: a new requirement, *An operand's backing does not change a joined relation's rows*.

## Impact

- `slayer/engine/plan.py` (the stage planner's statement bundle, its as-read dataset map, the joined relation's
  operand lookup).
- No API, storage or SQL-shape change. No new import edge.
- `architecture/python.engine.arc42.md`: principle 5 gains one enforcement tag (approved wording, design decision 3).
- New law test `tests/test_law_joined_operand_parity.py`.
- Docs: none expected; `docs/concepts/cross-dataset-queries.md` already says an operand is a stored dataset or a
  sibling stage.
- Unblocks DEV-2959 (rentman-mock-data).
