## Why

The third post of the "SLayer from first principles" series (joins: homes, the join graph and ambiguity) needs a
one-to-one and a many-to-many edge, which the demo lacks, and a notebook that runs its examples and asserts its claims.
Probing the post's ambiguity cases found that population inference ignores a query's extensions, so a tie a query-scoped
relationship creates is never refused and the population chosen depends on the metrics.

## What Changes

- The Jaffle Shop demo gains `loyalty_accounts` (one-to-one with customers through `customer`, a second many-to-one
  `referrer` edge, an un-keyed `home_store_id`) and `promotions` (many-to-many with products on product type), a stored
  derived field `customers.loyalty_tier`, deterministic seeding, `verify()` checks, and every pin on the table set.
- Population inference reads the query's extensions: a query-scoped relationship takes part in choosing the population
  exactly as the binder sees it.
- New notebook `docs/examples/18_first_principles/3_joins_nb.ipynb` running every example of part 3 with its claims
  asserted; two new cells in `2_expressions_nb.ipynb` for part 2's combined-aggregate examples.
- Stored outputs of every notebook listing the demo's datasets are re-executed; `docs/getting-started/cli.md` lists the
  new tables.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `demo/jaffle-shop`: the demo carries a loyalty programme and promotions (added requirement).
- `queries/extensions`: an extension relationship takes part in population inference (added requirement).

## Impact

- `slayer/demo/jaffle_shop.py`, `slayer/engine/population/inference.py` (and the extension-application code it reuses).
- Tests: jaffle ingestion integration tests, demo unit tests, new inference and many-to-many tests,
  `tests/test_docs_guards.py`.
- Docs: `docs/examples/18_first_principles/`, re-executed demo notebooks, `docs/getting-started/cli.md`.
- Existing demo databases are rebuilt on next setup (schema and seed recipe change).
- Merges only after DEV-2574, which part 2's second new example needs.
