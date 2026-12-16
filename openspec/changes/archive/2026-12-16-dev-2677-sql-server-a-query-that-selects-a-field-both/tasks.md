## 1. Tests (pr-tests)

- [x] 1.1 New unit module `tests/test_dev2677_repeated_order_keys.py` (DuckDB in-process, `retail` data and
  `retail_model`), one test per spec scenario except the SQL Server-only ones: rows equal those the order with only
  each value's first entry gives, and the emitted `ORDER BY` repeats no term; verify each fails on the pre-fix code
  (except the unprojected `MIN`/`MAX` scenario, which pins today's behaviour)
- [x] 1.2 In the same module, T-SQL emission (no execution) for every shape: the statement-level `ORDER BY` repeats
  no term; cover the combined-statement path (the `a09` cross-dataset shape), the host-base path (single-dataset
  shapes), the CTE-chain producer path (a transform with its time dimension selected bare and aliased), a query-list
  final stage, and a saved query run by name
- [x] 1.3 In the same module, the planned order of each shape has unique slot ids, keeping the first entry's
  direction and NULL placement; and constructing a `PlannedQuery` whose order repeats a slot id raises
- [x] 1.4 The unprojected-field scenario (`customers.customer_id` asc then desc, grouped by region) keeps both the
  `MIN` and `MAX` sorts and emits no CTE that nothing reads
- [x] 1.5 Live SQL Server tests in `tests/integration/test_integration_sqlserver.py`: every spec scenario answers on
  SQL Server with its expected rows (SLayer SQL form included); verify they fail with error 169 on the pre-fix code
- [x] 1.6 Remove the `a09_aliases` gap from `CASE_STATES` in `tests/_ossie_gate_suite.py` (declare it PASS on every
  Tier-1 engine with the other passing cases); verify the SQL Server gate case fails on the pre-fix code

## 2. Implementation (pr-implement)

- [x] 2.1 In the order-entry loop of `slayer/engine/compile/stages.py`, drop an entry whose slot already has an
  earlier entry (first entry keeps direction and NULL placement); verify 1.1–1.4 pass
- [x] 2.2 Add a validator on `PlannedQuery.order` in `slayer/ir/planned.py` refusing a repeated slot id; verify 1.3
  passes and no existing test trips it
- [x] 2.3 Add one sentence to the OrderItem section of `docs/concepts/queries.md`: a value named more than once in
  `order` sorts by its first entry
- [x] 2.4 In `docs/interfaces/ossie-compliance.md`, certify Layer 3 on SQL Server (summary row) and remove the
  "Layer 3 is not claimed on SQL Server" paragraph and its `a09_aliases` row; verify
  `tests/test_dev2220_compliance_page.py` passes
- [x] 2.5 Run the SQL Server integration suite and the SQL Server Ossie gate locally; verify 1.5 and 1.6 pass
- [x] 2.6 Merge DEV-2663 (`origin/egor/dev-2663-ossie-layer-1-alignment-structured-table`, or main once it has
  landed) once it no longer conflicts with main, and rerun the local test scope
- [x] 2.7 Run ruff, basedpyright (no new errors vs baseline) and the enforcement bundle (`la-arch-check`, LikeC4
  validation, `trmv-typecheck`); verify all green
