## Context

See proposal.md for motivation. The probe ran on a fresh 3-year demo at `main` `3aa3a5f9f` (10 datasets, none with a
stored dataset or field filter). Facts it established:

- Every "Expected" value of DEV-2610 holds. New values: kind 2 without `partition_by=` gives San Francisco 25,299;
  kind 2 across a to-many join (`count(customers.*)`) gives 897 with `semi_join_pushed`; hand SQL averaging over all of
  a customer's orders and filtering completed afterwards gives 4,354 / 1,799 / 313 / 3,010 / 1,676 (vs 4,365 / 1,762 /
  323 / 2,950 / 1,668 when the average reads completed orders only).
- The opening query carries a `semi_join_pushed` warning for `orders.status = 'completed'`.
- `stores.tax_rate` in `metrics` is still moved to `dimensions` (`normalization`, rule `MISPLACED_METRIC`).
- Brooklyn and New Orleans tie at tax rate 0.04.
- A filter fitting no kind: the issue's three candidates are all accepted (every demo dataset is connected;
  `tweets.content > avg(...)` compares text with a number and keeps no row). A stage that outputs a demo key
  unchanged inherits its edges (`supplies.sku` → `products`), so it is connected too. A stage `island` over `supplies`
  with dimensions `upper(supplies.sku)` and `supplies.cost` is isolated; with `"population": "orders"`, the filter
  `island.cost > avg(orders.order_total)` raises `PositionTypingError`, naming why field, metric and attached-values
  typing each failed. Without a population, any filter or metric reading the stage raises `PopulationInferenceError`
  (DEV-2612).
- `count(orders.*, partition_by=stores.id) > 0` as `has_orders`: with `sum(orders.order_total)` only a `true` row;
  adding `count(stores.*)` adds a `false` row (1 store, Los Angeles), the `true` row unchanged.
- Two stages (stores with more than 100,000 orders, then their completed orders) keep Chicago (93,729); they equal one
  query counting completed orders with a conditional aggregate under the result filter `count(orders.*) > 100000`; the
  one query with a row filter instead drops Chicago.
- Stored filters, in a scratch copy of the demo storage: a copy of `orders` with `filters: ["status = 'completed'"]`
  equals an `sql` dataset `SELECT * FROM orders WHERE status = 'completed'` by store and by loyalty tier; the `sql`
  dataset must not carry `enforced_keys` (`EnforcedKeyError`). A field `completed_total` (`order_total`, filter
  `status = 'completed'`) sums to 6,537,364.67 (= hand `CASE WHEN`), splits `is null` 65,631 / 591,443, and in a query
  filter `> 50` keeps 11,687.

No arc42 principle binds: no package code changes. The notebook is example code, not production.

## Goals / Non-Goals

**Goals:** every example and check of DEV-2610 in the notebook, each comparison non-vacuous.

**Non-Goals:**

- Tests for the notebook (it is its own check; the notebook suite runs it).
- Fixing population inference for sibling stages read outside the dimensions: DEV-2612.
- Notebook cells for `MISPLACED_METRIC` and the text-vs-number comparison (reported on the issue only).
- New cells for claims the earlier notebooks already assert (row-level metric refused, coarser grain repeated,
  `partition_by=`-less computed dimension refused, association across a to-many dimension, dice equals slice, the
  negation trap, an aggregate order key supplying no rows).

## Decisions

1. The notebook holds every check of the issue as an `assert`; `NAV_EXEMPT` gains it. (default)
2. "Fits no kind" example: the isolated stage `island` plus `"population": "orders"` and the filter
   `island.cost > avg(orders.order_total)` → `PositionTypingError`, message printed. The issue's three candidates are
   all accepted on the demo. (default)
3. The population-less refusal is not worked around silently: the notebook names the population, the gap is recorded
   on DEV-2610 and filed as DEV-2612; fixing it here rejected (it is population inference, which DEV-2604 is
   reworking). (user)
4. Multistage example: stage `big_stores` (`count(orders.*)` as `orders` by `orders.store_id` as `store_id`, filter
   `orders > 100000`), then population `big_stores`, `count(orders.*)` as `completed` by `stores.name`, filter
   `orders.status = 'completed'`. It equals one query with `sum(CASE WHEN orders.status = 'completed' THEN 1 ELSE 0
   END)` under the result filter `count(orders.*) > 100000`; Chicago is present there and absent from the one query
   with a row filter plus that result filter. (default; CASE spelling and Chicago asserts: codex)
5. Stored filters built in a scratch `YAMLStorage` in a temp directory holding copies of the demo datasource and
   datasets; the stored demo is never written. The `sql` dataset drops `enforced_keys`. (default)
6. `MISPLACED_METRIC` and `tweets.content > avg(...)` reported on DEV-2610 only. (default)
7. `skip_specs: true`: no behaviour changes. (default)
8. The post's draft (`external-brain-prototype/SLayer blog series/3 Positions and filters.md`) is updated from the
   notebook outputs and gains the series' notebook link line; it is outside this repo. (default)
9. Non-vacuous comparisons: each hand-SQL comparison asserts the exact result columns, a non-empty result and the full
   `{dimension: value}` map (`cells`), and each order-key query asserts the key adds no column. (codex)
10. Tax-rate order: assert the rates are non-increasing and equal the hand-sorted rates, and that each rate holds the
    same set of stores as hand SQL; tied stores may come in either order. (codex)
11. Stored filters: expected maps from hand SQL for every group (keys and values identical); the masked field's NULL
    group holds exactly the non-completed rows and no row is removed (group counts sum to all orders). (codex)
12. Helpers copied from part 4; `DeprecatedInputFutureWarning` is an error; no dates in any query. (default)

## Risks / Trade-offs

- [The demo is regenerated with dates shifted to today; counts could drift] → no query reads dates, and every
  hard-coded expected value is backed by a hand-SQL assert, so drift shows as a mismatch with the post, not a false
  pass.
- [Parts 1–4 outputs] → re-execute and diff; any change is a finding.
