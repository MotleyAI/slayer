## Why

`coalesce(sum(items.qty), 0)` reads 0 in a query cell with no `items` rows, but
`max(coalesce(sum(items.qty), 0))` reads NULL there (DEV-2536). A re-aggregation at its operand's
own grain is planned as an aggregation over the operand dataset's cells; where that dataset has no
cell it takes its empty value, and the operand's value in the cell is never read. A wrapper the
spec calls the identity changes a value.

## What Changes

- A second-order aggregation with no `window=` whose grain equals its operand's union grain is
  **degenerate**: in every cell it is read in, it is computed over one row holding the operand's
  value there. Every aggregation, every reading position, named and inferred populations alike.
- **BREAKING** (values): in a cell its operand dataset lacks, a degenerate value aggregation reads
  the operand's value instead of NULL; `count` / `count_distinct` read 1 or 0 by that value instead
  of 0.
- The operand dataset, the rows a measure supplies, `row_sources`, a constituent's cells, a
  transform's domain and the degenerate-re-aggregation warning are unchanged.
- Semantics Axiom 2.4 gains the degenerate clause.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `queries/semantics`: "Second-order aggregation over attached values" points at the degenerate
  rule; new requirement "A degenerate re-aggregation reads its operand's value in every cell".
- `queries/partitioned-aggregates`: "Re-aggregation null, empty, and keyless cases are pinned"
  excepts the degenerate case and pins the keyless one over no rows.
- `queries/transforms`: "An ungrained inner aggregate types at the query grain" — its
  transform-free scenario reads 0 for `max(coalesce(sum(items.qty), 0))` in North April.

## Impact

- `slayer/engine/compile/` (re-aggregation synthesis, the row-supply rule).
- `architecture/semantics.arc42.md` (Axiom 2.4, approved wording in design.md).
- `docs/concepts/expressions.md` (re-aggregation section).
- Tests: new `tests/test_degenerate_reaggregation.py`; the strict xfail in
  `tests/test_transform_operand_grain.py` goes.
- No spec mapping change: all three capabilities sit under the cross-cutting `queries` group.
