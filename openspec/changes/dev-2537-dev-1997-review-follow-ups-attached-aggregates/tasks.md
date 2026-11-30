## 1. Tests (pr-tests stage) — executed values on SQLite + DuckDB unless stated

Fixtures: `tests/_dev2212_fixtures.py` (`seed_engine`, `run`, `table`, `rows`; customers / orders / returns), `tests/_dev2137_fixtures.py` (`list_engine`; contractors / assignments, DuckDB), `tests/_dev1739_fixtures.py` + `tests/_dev1997_fixtures.py` (orders). New files `tests/test_dev2537_*.py`. Bands: `BAND_STATUS` = `CASE WHEN sum(orders.amount, partition_by=orders.status) > 250 THEN 1 ELSE 0 END`; `BAND_REGION` = `CASE WHEN sum(orders.amount, partition_by=customers.region) > 300 THEN 1 ELSE 0 END`. Each test from 1.2 on fails on `main` as design.md's Context table says.

- [x] 1.1 Grounded equivalence (passes today; pins the spec): dims `[orders.region]`, filter `orders.amount > avg(orders.amount)` equals the route through `CASE WHEN orders.amount > avg(orders.amount, partition_by=orders.region) THEN 1 ELSE 0 END` filtered to 1 (North, n 2, sum 70); the ungrained computed dimension raises `ComputedDimensionError`. Verify: test passes.
- [x] 1.2 Finding 2 values: population `customers`, dims `[customers.region]`, `count(customers.*)`, filter `orders.amount > avg(orders.amount, partition_by=BAND_STATUS)` → EAST 1, WEST 1, equal to filter `orders.order_id IN ('O1', 'O4')`. Verify: fails today with EAST 2.
- [x] 1.3 Finding 2 shape (dry run): in that query's SQL the outer `FROM` joins neither `orders` nor any `_cm_` relation. Verify: fails today.
- [x] 1.4 Three-level chain: the same query keyed by `CASE WHEN avg(orders.amount, partition_by=BAND_STATUS) > 100 THEN 1 ELSE 0 END` → EAST 1, WEST 1. Verify: fails today (invalid SQL on both backends).
- [x] 1.5 Finding A: no population, dims `[customers.region]`, `returns.total_returns`, filter `orders.amount > avg(orders.amount, partition_by=customers.region)` → EAST 25; same with `partition_by=lower(customers.region)`; same with `population="returns"`. Verify: DuckDB params fail today with NotSupportedError.
- [x] 1.6 Finding A shape, every Tier-1 dialect (dry run, parsed): no join inside the `EXISTS` to an attached relation has an `ON` reading an alias defined outside the subquery. Verify: fails today on every dialect.
- [x] 1.7 Finding B: no population, dims `[customers.region]`, filter `orders.amount > avg(orders.amount, partition_by=BAND_REGION)`, metrics `orders.total_revenue` alone, `returns.total_returns` alone, and both → EAST 200 / 25. Verify: fails today (DuckDB all three; SQLite the both-measures one).
- [x] 1.8 Finding B beside a re-aggregation: population `orders`, dims `[customers.region]`, same filter, metric `avg(sum(orders.amount, partition_by=[customers.region, orders.status]))` → EAST 200; and metric `sum(sum(orders.amount, partition_by=[customers.region, BAND_REGION]))` → EAST 200. Verify: fails today on DuckDB. If neither plan has an attachment with `drives` set among the reordered ones, add a plan-level test of `_driving_relation` over reordered attachments.
- [x] 1.9 Finding 4, only hop: `list_engine`, population `contractors`, dims `[contractors.team]`, `count(contractors.*)`, filter `count(contractors.skills.*, partition_by=contractors.skills.value) > 2` → A 1, B 1; same with `partition_by=upper(contractors.skills.value)`; filter `contractors.rate > avg(contractors.rate, partition_by=contractors.skills.value)` → A 1, B 1, equal to filter `contractors.id IN (2, 5)`. Verify: fail today with AssertionError.
- [x] 1.10 Finding 4, further hop: population `assignments`, dims `[assignments.id]`, `count(assignments.*)`, the first filter of 1.9 → ids 1, 2, 5, each 1. Verify: fails today (unknown alias). Also run on Postgres with the fixture `tests/test_dev2367_list_elements_across_joins.py` uses for `test_elements_per_assignment_on_postgres`.
- [x] 1.11 Finding 3: one `SQLGenerator` renders the 1.2 plan (nested producers) and a plan whose render raises; `_gen_attached_ctes` is empty after each. Verify: fails today (entries remain).
- [x] 1.12 Finding 5: `cell([{"a": 1}], b=None)` raises the no-match assertion; `cell([{"a": 1, "b": None}], b=None)` returns the row. Verify: first fails today.
- [ ] 1.13 Codex-review the tests against this plan.

## 2. Implementation — `slayer/sql/generator.py`

- [x] 2.1 D12: `cell` requires each named column; fix its docstring. Verify: 1.12; the four `tests/test_dev1997_*.py` files pass.
- [x] 2.2 D9: scope `_gen_attached_ctes` per plan render in `_generate_from_planned_impl`. Verify: 1.11.
- [x] 2.3 D7: semi-join-only set as the least fixed point; `_joins_plan_rows` and `_driving_relation` read it unchanged. Verify: 1.2, 1.3.
- [x] 2.4 D8: order the plan's row attachments by grain dependency once, before rendering; join specs and `_driving_relation` read that order; plan order is the tiebreak. Verify: 1.4, 1.7, 1.8.
- [x] 2.5 D11: attachment `ON` conditions take part in the leaf-list hop analysis. Verify: 1.9, 1.10.
- [x] 2.6 D6: project each outer-row operand of an attachment join as a spine column, rebind the `ON` to it, and choose the spine shape whenever one exists. Verify: 1.5, 1.6.
- [x] 2.7 Goldens: any golden SQL that changes is listed with its diff for approval before re-blessing. Verify: golden suites in the local test scope pass.

## 3. Gates

- [x] 3.1 Local test scope (`la-affected-tests --base main`, plus the four `test_dev1997_*` files, `test_dev2367_list_elements_across_joins.py`, `test_dev2426_determined_partition_keys.py`, goldens) green; `poetry run ruff check slayer/ tests/`; `poetry run basedpyright` (no new errors vs baseline); `poetry run la-arch-check`; `openspec validate dev-2537-dev-1997-review-follow-ups-attached-aggregates --strict`.
