## 1. Tests (pr-tests)

- [x] 1.1 Create `tests/test_definition_reads_from_its_dataset.py` with the issue's fixture (customers
  `customer_key, credit, tier`: `(1, 10, gold)`, `(2, 20, silver)`, `(3, 40, bronze)`; orders `order_key,
  customer_key, status, tier`: orders 1–3 of customer 1, order 4 of customer 2, every `status` `ok`, every `tier` `o`;
  edge `orders.customer` many-to-one; fields `orders.ccred ≔ customer.credit`, `orders.ctier ≔ customer.tier`,
  `customers.utier ≔ upper(tier)`, `orders.cutier ≔ customer.utier`, `orders.rich` = `status` filtered by
  `customer.credit >= 20`, `orders.ustatus ≔ upper(orders.status)`), executed on `BACKENDS` (SQLite, DuckDB) through
  the module-scoped `seeded_exec_engine` pattern; verify it collects.
- [x] 1.2 One test per delta scenario of "Revisits are frame-local" (the new ones): reading back (`sum` and `count`
  rows, plus the dry-run SQL joining `customers` twice), `error` refusal (`AssociationError`), no silent misread
  (`ctier`), derived field read back (`cutier`), field filter read back (`rich`), own-dataset qualifier (`ustatus`),
  population `orders` unchanged (`ccred`); verify the read-back, `ctier`, `cutier` and `rich` tests FAIL on the
  unfixed code (DB error or wrong rows) and the `error` / `ustatus` / population-`orders` guards pass.
- [x] 1.3 A `fragment_closure` unit test (`slayer/engine/reference_closure.py`): the closure of `orders.ccred`'s
  definition at owner path `('customer',)` from root `customers` includes `('customer', 'customer')`; verify it FAILS on
  the unfixed code.
- [x] 1.4 Rename `tests/test_dev1745_mode_a_door.py::test_dual_scan_keeps_paths_that_expansion_removes` (e.g.
  `test_a_crossing_inlined_to_a_constant_keeps_its_path`) and rewrite its docstring: the expansion records the crossed
  path before inlining; assertions unchanged. Verify it passes before and after the fix.

## 2. Implementation (pr-implement)

- [x] 2.1 `slayer/sql/field_expansion.py`: `_resolve_qualifiers` drops at most one leading hop naming the declaring
  dataset's own spelling and never the owner's query alias; remove its `owner_alias` parameter and the argument in
  `_process_reference_site`. Verify 1.2 and 1.3 pass.
- [x] 2.2 `slayer/sql/scope.py`: remove the raw pre-scan in the Mode-A door (`_enter`) and its comment; drop
  `_register_relationship_paths`'s owner parameters (only `materialize_for` remains as caller). Verify
  `tests/test_dev1745_mode_a_door.py` and `tests/test_dev1752_subquery_scope.py` pass.
- [x] 2.3 Run the local test scope (`la-affected-tests --base main` plus the golden SQL modules, the expansion /
  reference / scope modules listed in design.md's probe, and `tests/test_dev2074_frame_local_revisit.py`); goldens
  must stay byte-identical (an ordering-only re-bless needs review). Verify green.
- [x] 2.4 DEV-2652 coordination: after merging `origin/main`, if
  `tests/test_constant_derived_dimension_grain.py::test_a_field_reading_back_into_the_population` exists with its
  strict xfail, drop the marker here and verify it passes; if this PR merges first, message the DEV-2652 session to
  drop it (never edit its worktree).
- [x] 2.5 Lint and type check: `poetry run ruff check slayer/ tests/`, `la-typecheck` (no new errors vs baseline),
  `poetry run la-arch-check`. Verify all clean.
