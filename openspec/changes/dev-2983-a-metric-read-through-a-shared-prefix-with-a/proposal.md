## Why

A metric read through a path that shares a prefix with a dimension's route is associated with that dimension instead
of split by it whenever the first shared relationship fans backwards, so its value depends on the query's root
(DEV-2983). With `statuses → subscriptions ← plans ← charges`, `sum(statuses.subscriptions.plans.charges.amount)`
grouped by `statuses.subscriptions.plans.product` gives −100 / −100 where the same metric rooted at `subscriptions` or
`plans` gives −40 / −60; filtering on the product disagrees with grouping by it. This breaks semantics Axioms 6 and 7
and Law 5, and contradicts `docs/concepts/cross-dataset-queries.md`.

## What Changes

- A home reads every reference its source anchor reads (dimension, grain key, filter) from the row on its own path:
  the whole prefix shared by the source's path and the reference's route cancels, whatever the cardinality of its
  reverse traversals. Today the cancellation stops at the first shared relationship whose reverse is not provably
  to-one.
- No read adds a test that a source-anchor row reaches the home row. A filter on a joined dataset's field therefore
  keeps a home row no population row reaches, as a reference passing through the home already does. **BREAKING** for
  queries that filter through a fanning shared prefix short of the home: `sum(orders.billing_customer.regions.pop)`
  filtered `orders.billing_customer.tier = 'gold'` now counts the region of a gold customer billed for no order.
- The `read_path_changed` notice is unchanged and announces the reads that change.
- The `whole_periods_only` example in `docs/concepts/time.md` gets a range that returns rows in every month of the
  year (it returns none in January, failing `tests/test_doc_examples_without_population.py` on `main`).

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `queries/references`: requirement "The anchor is reached by its only to-one path" — the shared prefix cancels whole,
  and the read needs no source-anchor row behind the home row.

## Impact

- `slayer/engine/population/home_reading.py` (`_back_then_forward`; `_back_to_one` removed).
- `tests/test_dev2618_source_anchor_reads.py`, `tests/test_law_dice_slice.py`, `tests/test_measures_past_an_alias.py`,
  `tests/test_dev1853_pushdown.py` (one pinned value aligned, approved).
- `docs/concepts/time.md` (one example).
- No arc42, model or API change. Unblocks DEV-2971.
