## 1. Tests

- [x] 1.1 Add `tests/test_association_row_identity.py`: one test per scenario of `queries/attribution-modes` › An
  association counts every row of its home, by executed values on DuckDB and SQLite over the seed of
  `tests/_conditioned_fixtures.py` (`engine`, `all_datasets`, `orders_dataset`, `rel`, `q`); `tier_qb` and `end_qb` are
  `SlayerDataset`s with `source_queries`, a sibling stage a first query in the list. Verify each fails on `main` except
  the regression guards (alias operands, windowed, keyless table, empty list), which pass.
- [x] 1.2 The sibling stage is reached as `orders.customer.s` (the stage inherits `tier_history`'s `holder` edge to
  `customers`); `orders.customer.tier_history` is not a writable route for the table twin, so compare the sibling
  scenario with its stated values. Verify the test returns 1, 1, 0 on `main`.
- [x] 1.3 The single-field scenario asserts the values and that the emitted SQL numbers no rows (no `ROW_NUMBER`);
  verify it fails on `main` on the numbering.
- [x] 1.4 The alias-hop scenario asserts its values over `o.tiers_qb`; the `o.tiers` twin is
  `xfail(strict=True, raises=AmbiguousRelationshipPathError)` with the forward pointer to DEV-2847 in its reason;
  verify it xfails.
- [x] 1.5 The empty-list scenario reuses the contractors seed of `tests/test_dev2367_list_elements_across_joins.py`;
  verify it passes on `main`.

## 2. Implementation

- [x] 2.1 `slayer/sql/generator.py`: remove the entity-key `IS NOT NULL` filters from the association producer's
  level 1 (and its now-stale comment) and from the ranked association path; verify scenarios 1, 2, 4 and the declared
  primary key scenario pass.
- [x] 2.2 `slayer/engine/compile/stages.py`, `_identity_keys`: read the owner's `row_identity_key`, else the per-query
  row number; update its docstring. Verify the single-field scenario passes.
- [x] 2.3 Re-bless the golden SQL the change moves (the 20 cases of `tests/test_dev2218_fanning_axis.py`, and any
  golden over a single-field-grain stage association); verify each diff only drops the filter lines or the numbering
  pass.

## 3. Architecture and docs

- [x] 3.1 `architecture/semantics.arc42.md`: apply design decisions 5 and 6 verbatim (approved wording); verify
  `poetry run la-arch-check` passes.
- [x] 3.2 Update any `docs/` page describing how an association tells rows apart (none mentions it today: `grep -rni
  "row identity\|per-query" docs` is empty); verify by re-running that grep.

## 4. Gates

- [x] 4.1 Run the local test scope, `poetry run ruff check slayer/ tests/`, `poetry run basedpyright`, the enforcement
  bundle and `openspec validate dev-2986-an-associated-aggregation-over-a-keyless-query --strict`; verify all pass.
