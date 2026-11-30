## 1. Tests (pr-tests stage)

- [x] 1.1 Create `tests/test_dev2423_aggregate_time_buckets.py`, executed on SQLite and DuckDB over the `tests/_dev1824_fixtures.py` data (cohort = `min(orders.ordered_at, partition_by=orders.customer_id)`; hand oracles: cohort Jan 140 / Feb 70; `cumsum` 140 / 210; `change` NULL / -70; `time_shift(…, -1)` NULL / 140; `window='3m'` 140 / 210; cohort × order month (Jan, Jan) 55, (Jan, Mar) 85, (Feb, Feb) 70; stage re-bucket at year 210; `last(orders.amount, orders.ordered_at)` Jan 60 / Feb 30; `date_trunc('month', max(orders.ordered_at))` by region North Feb, South Mar, NULL Mar), one test per scenario of every delta spec in this change; verify each fails on the current HEAD for the right reason
- [x] 1.2 Gotcha: `last(orders.amount)` with no ranking argument ranks by the cohort value, which ties within a customer — never assert its value (design D10); use the explicit `orders.ordered_at` key
- [x] 1.3 Gotcha: only a string `dimensions` entry `date_trunc(…)` is rewritten to a time dimension; a dict entry with `field`/`alias` is a computed dimension — the issue's repro is the dict form, test both
- [x] 1.4 Zoned cohort scenario: reuse the zoned fixture of `tests/test_dev2000_time_zones_exec.py`; verify the oracle by hand
- [x] 1.5 Invariant test (design D4): after homing and regroup, `main_time_key` and every transform `time_key` equal a grain member structurally, and every grain member is `ROW`-phase, for the cohort query with `window=` and `cumsum`
- [x] 1.6 Align `tests/test_dev2119_expression_time_dimensions.py::TestExpressionTyping::test_aggregate_inside_rejected` → `test_grained_aggregate_buckets` (executed per-month oracle) plus an ungrained `max(orders.created_at)` sibling asserting the computed-dimension `partition_by=` error (user-approved); verify it fails on HEAD

## 2. Implementation (pr-implement stage)

- [ ] 2.1 D1: the bucket key's phase is its source's; verify the measure-position and attached-value tests progress past binding
- [ ] 2.2 D2: remove `_bind_date_trunc`'s phase refusal and `check_time_dimension_row_level` (its call site and the raise-ledger row in `tests/_dev1871_raise_ledger.py`); verify `tests/test_dev1871_raise_parity.py` passes
- [ ] 2.3 D3: classify the time-dimension prefix as dimension position for the checker and regroup discovery; run `check_computed_dimension` on a time dimension's bucket, located at `time dimension '<name>'`, with ledger rows for any new raise text; verify the cohort, ungrained and raw-rows tests
- [ ] 2.4 D4: one prebound key rewrite feeding every key-bearing field (declared keys, filters incl. date-range masks, order keys, transform `time_key`s, `main_time_key`) at homing and regroup substitution; verify the `window=` and invariant tests
- [ ] 2.5 D5: per-walker bucket handling (dependency / materialisation walks descend; grain typing walks stop at a projected grain member, else descend); verify the measure / filter / order scenarios
- [ ] 2.6 D6: `date_trunc` order-key fallback for an aggregate-reading operand; verify the order-key scenarios, the row-level remedy scenario unchanged
- [ ] 2.7 D10–D11: ranked default key reads the attached value and is judged by Axiom 2.4; bucket granularity / zone provenance typed through value-picking aggregations; verify the ranking, re-bucketing and zoned scenarios
- [ ] 2.8 Run the local test scope (`la-affected-tests` plus the time-dimension, time-spine, date-function, computed-dimension, window and golden suites) and `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs the baseline), `poetry run la-arch-check`

## 3. Docs and architecture

- [ ] 3.1 `docs/concepts/time.md` (the `date_trunc` paragraph) and `docs/concepts/queries.md` (time-dimension `field`): the operand may read grained aggregates, the bucket takes its operand's phase, a cohort-month example; verify `tests/test_docs_guards.py`
- [ ] 3.2 Apply the user-approved arc42 lines verbatim (design.md › Decisions › arc42): `architecture/semantics.arc42.md` Axiom 13 and `architecture/python.engine.arc42.md` Principle 6; verify `poetry run la-arch-check`
