## 1. Tests

- [x] 1.1 In `tests/test_docs_guards.py` `NAV_EXEMPT`, replace `"examples/18_first_principles/first_principles_nb.ipynb"`
  with `"examples/18_first_principles/1_semantic_layer_nb.ipynb"` and `"examples/18_first_principles/2_expressions_nb.ipynb"`
  (same terse comment, no issue key); verify `test_nav_exemptions_exist_and_stay_out_of_the_nav` fails until the rename
  and the new notebook exist.

## 2. Rename part 1

- [ ] 2.1 `git mv docs/examples/18_first_principles/first_principles_nb.ipynb docs/examples/18_first_principles/1_semantic_layer_nb.ipynb`,
  cells and outputs unchanged; verify `poetry run pytest tests/integration/test_notebooks.py -m integration -k 1_semantic_layer` passes.

## 3. Part-2 notebook

- [ ] 3.1 Create `docs/examples/18_first_principles/2_expressions_nb.ipynb`: header markdown (title "SLayer from first
  principles, part 2: expressions — fields, aggregates and grain", one-line purpose, CLI
  `slayer datasources create demo --ingest` + one `slayer query` as markdown only, prerequisites); setup cell as part 1
  (`sys.path` to repo root and `../jaffle_data`, `setup_jaffle.ensure_jaffle_shop()`, `warnings.simplefilter("error", ...)`
  for `DeprecatedInputFutureWarning` and `AssociatedGrainWarning`, `run()` converting `Decimal` to float). Early, from a
  read-only `with duckdb.connect(setup_jaffle.DB_PATH, read_only=True)` block, load `stores_with_orders`
  (`SELECT DISTINCT s.name FROM orders o JOIN stores s ON o.store_id = s.id`, asserted non-empty) and `all_stores`
  (`SELECT name FROM stores`). No `DEV-` keys anywhere (docs guard). Metric entries use `alias`, never `name`.
- [ ] 3.2 Opening query: `sum(CASE WHEN orders.order_total > 2 * avg(orders.order_total, partition_by=customers.id) THEN 1 ELSE 0 END)`
  as `unusually_big_orders`, `count(orders.*)` as `orders`, by `stores.name`. Assert the store set equals
  `stores_with_orders`, and per store `0 <= unusually_big_orders <= orders`.
- [ ] 3.3 Stored metrics: `orders.total_revenue`, `orders.avg_order_value` by `stores.name`; display only.
- [ ] 3.4 An aggregate is a dataset: (a) `count_distinct(orders.customer_id)` as `customers` by `stores.name`, filter
  `sum(orders.order_total, partition_by=[stores.name, customers.id]) > 5000` — display only, no assertion;
  (b) `avg(sum(orders.order_total, partition_by=[stores.name, customers.id]))` as `avg_customer_spend` by `stores.name`;
  (c) the post's hand-written SQL verbatim (`per_customer` CTE + `AVG(spend)` by store) via a read-only DuckDB `with`
  connection, in the post's order; (d) the post's two-query list (`per_customer`: dimensions `stores.name` as `store`,
  `customers.id` as `customer`, metric `sum(orders.order_total)` as `spend`; then `population: "per_customer"`,
  dimension `per_customer.store`, `avg(per_customer.spend)` as `avg_customer_spend`). Assert each of (b), (c), (d)
  covers exactly `stores_with_orders`, and their values agree per store (`atol=0.01`).
- [ ] 3.5 Stores with no orders: `population: "stores"`, metrics `count(orders.*)`, `sum(orders.order_total)`,
  `collect(orders.status)` by `stores.name`. Assert the store set equals `all_stores`; at least one store has count 0;
  every count-0 store has `pd.isna` sum and an empty list; every other store has a non-null sum and a non-empty list.
- [ ] 3.6 Spend band without `partition_by=`: dimension `CASE WHEN sum(orders.order_total) > 500 THEN 'high' ELSE 'low' END`
  as `spend_band`, metric `count(customers.*)` as `customers`; `try`/`except ComputedDimensionError` printing the error,
  `else: raise AssertionError(...)`.
- [ ] 3.7 Aggregate with aggregate: `sum(orders.order_total)` as `revenue`, `sum(orders.order_total, partition_by=stores.name)`
  as `store_total`, their ratio as `share`, by `stores.name`, `orders.status`, filter `stores.regions.name = 'Northeast'`.
  Assert non-empty; per store `store_total` has one value across its rows; per store shares sum to 1 (`math.isclose`).
- [ ] 3.8 Field with field: `round(sum(products.price * (1 + stores.tax_rate)), 2)` as `items_with_tax`,
  `sum(orders.order_total)` as `order_total`, by `stores.name`. Assert the store set equals `stores_with_orders`; both
  columns non-null and `order_total > 0` per store; `abs(items_with_tax - order_total) / order_total <= 0.001` per store.
- [ ] 3.9 No home: metric `count(orders.*)`, dimension `orders.order_total * supplies.cost` as `d`; expect
  `UnsafeRelationshipInputError` (try/except/else as 3.6).
- [ ] 3.10 Bare field: `{"metrics": ["orders.order_total"], "dimensions": ["stores.name"]}`; expect `PositionTypingError`
  (try/except/else as 3.6).
- [ ] 3.11 Execute and save outputs: `poetry run jupyter nbconvert --to notebook --execute --inplace` on the new
  notebook; verify `poetry run pytest tests/integration/test_notebooks.py -m integration -k first_principles` (both
  notebooks) and `poetry run pytest tests/test_docs_guards.py` pass, `poetry run ruff check slayer/ tests/` is clean,
  and `poetry run la-arch-check` passes.
