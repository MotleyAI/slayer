## Why

One statement plans `sum(orders.amount, partition_by=orders.status)` three times when a query without a population
puts it in a dimension beside a cross-dataset metric (DEV-2599). Two of the three read the same rows and trip the
one-relation law (sql P11) in the nightly generative round-trip test. The third reads unfiltered rows and adds result
rows the query's filters exclude — a wrong result that needs no partitioned aggregate:

| Shop seed, dimension `orders.status`, filter `orders.status = 'paid'` | Rows |
|---|---|
| metric `customers.customer_count` | `paid` |
| metric `orders.revenue` | `paid` |
| both metrics | `paid`, `open` (0, NULL), `void` (0, NULL) |

## What Changes

- A producer inherits its population's field filters in one spelling, whichever plan hands them down and however the
  query wrote them (`date_range`, one filter string, separate filters). The date-range mark leaves synthesized
  producers and plans; frame bounds are recognised by their structure.
- Relations are compared for sharing as the built statement holds them: the rewrite that reads an untrusted hop
  through its distinct projection runs before sharing.
- **BREAKING (wrong rows removed)**: in a query without a population, the cells a dataset supplies by association
  read each dimension only through rows the field filters keep. Rows that no metric supplies disappear; an aggregate
  inside such a dimension reads the filtered rows.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `sql/statement-assembly`: a producer is emitted once however its inherited filters were written or routed;
  relations are compared as the built statement holds them.
- `queries/semantics`: filters restrict the rows a dimension is read through by association, so an inferred query
  returns no row that none of its metrics supplies.

## Impact

- `slayer/engine/compile/stages.py` (producer synthesis, row-supply cells, window `_src` filters),
  `slayer/engine/compile/shift.py` (frame pass-along counts), `slayer/ir/planned.py` (`n_date_range_masks` removed),
  `slayer/sql/generator.py` (order of hop projection and sharing).
- Emitted SQL changes for root-less queries whose row supply has a branch reading a dimension by association under a
  field filter, and for producers that inherited a conjunction whole. Golden SQL for those shapes is re-blessed.
- `tests/test_dev1909_population_pushdown.py` loses two assertions on `n_date_range_masks`.
- No API, query-syntax or storage change.
