## 1. Tests (pr-tests stage; nothing for the notebook itself)

- [x] 1.1 `NAV_EXEMPT` in `tests/test_docs_guards.py` gains `examples/18_first_principles/5_positions_nb.ipynb` (same
      terse comment as parts 1–4). Verify the nav-exemption test fails until the notebook exists.

## 2. Notebook `docs/examples/18_first_principles/5_positions_nb.ipynb`

Every check below is an `assert` (design decision 1); no `DEV-` keys anywhere; metric entries use `alias`; current
spellings only; no dates. Each hand-SQL comparison asserts exact columns, a non-empty result and the full `cells` map
(design decision 9). Section order follows the draft.

- [x] 2.1 Header markdown (title "SLayer from first principles, part 5: positions and filters", one-line purpose, CLI
      `slayer datasources create demo --years 3 --ingest` + one `slayer query` as markdown, the prerequisites line of
      parts 1–4). Setup cell as part 4 (`response`, `frame`, `run`, `warned`, `sql`, `refusal`, `cells`);
      `DeprecatedInputFutureWarning` → error.
- [x] 2.2 Opening example (the issue's query): rows `high` 2,383 / 6,478,576.53 and `low` 205 / 58,788.14 equal hand SQL
      banding each customer by the sum of their completed orders; columns exactly `spend_band`, `customers`,
      `revenue`; row order equals hand revenue/orders per band, descending; the unfiltered bands are computed and
      `high` loses exactly the customers `low` gains (asserted > 0, not hard-coded 30); `semi_join_pushed` present.
- [x] 2.3 Metrics: `sum(orders.order_total, partition_by=customers.id)` by `stores.name` → `refusal(...,
      PartitionKeyError)`, message printed. Markdown callbacks to part 2 for the row-level refusal and part 4 for the
      coarser grain.
- [x] 2.4 Order keys: top 3 by `sum(orders.order_total) / count(items.*)` desc with `revenue` only → columns
      `stores.name`, `revenue`; rows equal the first three of the same query with the ratio as metric `per_item` and no
      `limit`, `revenue` equal. `count(orders.*)` by `stores.name` ordered by `stores.tax_rate` desc: hand
      `tax_rate` per store, the result's rates non-increasing and equal to the hand-sorted rates, each rate holding the
      same store set (design decision 10). Ordered by `orders.order_total` desc equals ordered by
      `max(orders.order_total)` desc (Philadelphia, San Francisco, Chicago, Brooklyn, New Orleans), and by
      `orders.ordered_at` asc equals by `min(orders.ordered_at)` asc; neither adds a column. Result filter
      `count(orders.*) > 100000` + order on `orders` + `limit: 2` equals the first two rows of the no-limit query,
      values unchanged. Markdown callback to part 4 for "an aggregate order key supplies no rows".
- [x] 2.5 Dimensions: `regular` (`count(orders.*, partition_by=customers.id) > 300`) with `count(customers.*)` → false
      1,670 / true 918 = hand SQL. `has_orders` (`count(orders.*, partition_by=stores.id) > 0`) with
      `sum(orders.order_total)`: only `true`; adding `count(stores.*)`: a `false` row with 1 store and NULL revenue,
      the `true` revenue unchanged; hand SQL: exactly one store (Los Angeles) has no orders. Markdown callbacks to
      part 2 (`partition_by=`-less refusal) and part 4 (association).
- [x] 2.6 Filters, the three kinds, on base `count(orders.*)` as `orders` by `stores.name`: kind 1
      `orders.status = 'completed'` = hand `WHERE`; with `count(items.*)` added, `items` = hand items of completed
      orders. Kind 2 `orders.order_total > 2 * avg(orders.order_total, partition_by=customers.id)` = hand window SQL
      (in a visible cell) and = part 2's `sum(CASE WHEN <kind 2> THEN 1 ELSE 0 END)` per store. Kind 3
      `count(orders.*) > 100000`: surviving values equal unfiltered, dropped stores exactly those ≤ 100,000; alias form
      `orders > 100000` equal. One side-by-side table (no filter, 1, 2, 3) as the post's.
- [x] 2.7 More of kind 2: `orders.order_total > avg(orders.order_total)` = hand per-store average (Brooklyn 72,113,
      Chicago 28,052, New Orleans 4,208, Philadelphia 51,400, San Francisco 25,299); opening query plus
      `spend_band = 'high'` is exactly its `high` row; `count(customers.*)` with the kind-2 filter = hand
      `count(DISTINCT customer_id)` over the kept orders (897), `semi_join_pushed` present.
- [x] 2.8 `or`: `orders.status = 'completed' or count(orders.*) > 100000` = hand SQL keeping completed orders or all
      orders of stores with > 100,000 orders overall (252,474 / 104,104 / 14,566 / 192,098 / 82,990).
- [x] 2.9 Steps: kind 2 + kind 1 as a list, swapped, and joined by `and` give one table (4,365 / 1,762 / 323 / 2,950 /
      1,668) = hand SQL averaging over completed orders, and ≠ hand SQL averaging over all orders then filtering
      (both shown). `orders.status = 'completed' and orders > 100000` → Brooklyn 227,349, Philadelphia 172,809, values
      equal kind 1's. `regular` with filter `orders.status = 'completed'` → 1,829 / 759 = hand SQL over completed
      orders.
- [x] 2.10 Never adds a row: each kind's rows are a subset of the unfiltered rows; `sum(orders.order_total)` by
      `stores.name` has no Los Angeles, and with filter `stores.name <> 'Brooklyn'` still none.
- [x] 2.11 Fits no kind (design decision 2): stage `island` (population `supplies`, dimensions `upper(supplies.sku)` as
      `code`, `supplies.cost` as `cost`), then base query with `"population": "orders"` and filter
      `island.cost > avg(orders.order_total)` → `refusal(..., PositionTypingError)`; assert the message names the
      field, metric and attached-values readings.
- [x] 2.12 Multistage (design decision 4): two-stage result {Brooklyn 227,349, Chicago 93,729, Philadelphia 172,809}
      equals the single query with `sum(CASE WHEN orders.status = 'completed' THEN 1 ELSE 0 END)` under
      `count(orders.*) > 100000`; Chicago present in both, absent from the single query with filter
      `orders.status = 'completed' and count(orders.*) > 100000`.
- [x] 2.13 Stored filters (design decisions 5, 11): scratch `YAMLStorage` in a temp dir with copies of the demo
      datasource and datasets; `completed_orders` (copy of `orders`, `filters: ["status = 'completed'"]`) and
      `completed_orders_sql` (`sql: SELECT * FROM orders WHERE status = 'completed'`, no `sql_table`, `source_kind`,
      `enforced_keys`); `count` and `sum(order_total)` by `stores.name`, and `count` by `customers.loyalty_tier`, each
      equal for both and equal to hand SQL. `orders_masked` = copy of `orders` plus field `completed_total`
      (`order_total`, filter `status = 'completed'`): `sum` = hand `sum(CASE WHEN …)`; dimension
      `orders_masked.completed_total is null` splits exactly the non-completed orders and the two counts sum to all
      orders; filter `orders_masked.completed_total > 50` = hand count of completed orders over 50.
- [x] 2.14 Execute with `poetry run jupyter nbconvert --to notebook --execute --inplace`; verify
      `poetry run pytest tests/integration/test_notebooks.py -m integration -k first_principles` and
      `tests/test_docs_guards.py` pass.

- [x] 2.15 Replicate as cells in their sections, each asserted against hand SQL or the refusal class, and drop the
      markdown pointers to parts 2 and 4: row-level metric refused (`PositionTypingError`); coarser grain repeated
      (`partition_by=[]` total on every store); aggregate order key adds no rows (`count(stores.*)`, no Los Angeles);
      `partition_by=`-less computed dimension refused (`ComputedDimensionError`); dimension across a to-many join
      associates (revenue by `products.type` = hand SQL, cells sum > total); dice equals slice
      (`products.type = 'beverage'`); the negation trap (`not orders.status = 'cancelled'`).

## 3. Parts 1–4 and finish

- [x] 3.1 Re-execute parts 1–4; diff stored outputs: unchanged.
- [x] 3.2 Lint, type-check ratchet and `la-arch-check` green.
- [x] 3.3 Comment on DEV-2610: the six reports (numbers vs draft incl. San Francisco 25,299 and 897; the no-kind error
      and the three accepted candidates; kind 2 across to-many by existence; `MISPLACED_METRIC` still rewrites; the
      `has_orders` shape; how stored filters were built), the text-vs-number comparison, and DEV-2612.
- [x] 3.4 Update `external-brain-prototype/SLayer blog series/3 Positions and filters.md` from the notebook outputs
      (numbers, error classes and messages, the no-kind example, the multistage example) and add the series' notebook
      link line.
