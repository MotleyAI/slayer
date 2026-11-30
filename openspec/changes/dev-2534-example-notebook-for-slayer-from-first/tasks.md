## 1. Tests

- [x] 1.1 Add `"examples/18_first_principles/first_principles_nb.ipynb"` to `NAV_EXEMPT` in `tests/test_docs_guards.py`
  (terse comment, no issue key); verify `test_nav_exemptions_exist_and_stay_out_of_the_nav` fails until the notebook
  exists.

## 2. Notebook

- [ ] 2.1 Create `docs/examples/18_first_principles/first_principles_nb.ipynb` with the standard example setup
  (`sys.path` to repo root and `../jaffle_data`, `setup_jaffle.ensure_jaffle_shop()`, pandas display), the CLI
  `slayer datasources create demo --ingest` / `slayer query` commands as markdown only, and no `DEV-` issue keys
  anywhere (docs guard).
- [ ] 2.2 Fan-out section: the post's naive SQL (orders ⋈ stores ⋈ items, `SUM(o.order_total)`, `COUNT(i.id)` by
  `s.name`) via `duckdb` on `setup_jaffle.DB_PATH` in a `with` connection, BEFORE any SLayer query; then SLayer
  `{"metrics": ["sum(orders.order_total)", "count(items.*)"], "dimensions": ["stores.name"]}`. Assert per store
  (matched by name): naive revenue > SLayer revenue, item counts equal.
- [ ] 2.3 Stored metrics: `orders.total_revenue`, `orders.avg_order_value` by `stores.name`.
- [ ] 2.4 Query-time expressions, metric entries using `alias`: `share_of_region` =
  `sum(orders.order_total) / sum(orders.order_total, partition_by=stores.regions.name)` by `stores.regions.name`,
  `stores.name` (assert per region shares sum to 1 with `math.isclose`); `avg_store_revenue` =
  `avg(sum(orders.order_total, partition_by=stores.id))` by `stores.regions.name`; spend band dimension
  `CASE WHEN sum(orders.order_total, partition_by=customers.id) > 500 THEN 'high' ELSE 'low' END` (alias
  `spend_band`) with `count(customers.*)` as `customers` and `sum(orders.order_total)` as `revenue`. The setup cell
  turns `DeprecatedInputFutureWarning` (`slayer.core.deprecation`) and `AssociatedGrainWarning` (`slayer.core.errors`)
  into errors with `warnings.simplefilter("error", ...)`, so the notebook suite fails if either appears.
- [ ] 2.5 Compositionality: `{"metrics": ["sum(orders.order_total)"], "dimensions": ["stores.name"]}` — assert its
  revenue equals the fan-out query's revenue per store; then add `"filter": "sum(orders.order_total) > 1000000"` and
  `"order": [{"field": "sum(orders.order_total)", "direction": "desc"}]` — assert the rows are exactly the
  single-metric rows with revenue > 1,000,000 with unchanged values, sorted descending, and form a non-empty proper
  subset.
- [ ] 2.6 Fail closed: `{"metrics": ["cumsum(sum(orders.order_total))"], "dimensions": ["stores.name"]}` in
  `try`/`except TimeAxisError` (`slayer.core.errors`), printing the error; raise `AssertionError` if nothing raised.
- [ ] 2.7 Execute and save outputs: `poetry run jupyter nbconvert --to notebook --execute --inplace` on the notebook;
  verify `poetry run pytest tests/integration/test_notebooks.py -m integration -k first_principles` and
  `poetry run pytest tests/test_docs_guards.py` pass, and `poetry run ruff check slayer/ tests/` is clean.
