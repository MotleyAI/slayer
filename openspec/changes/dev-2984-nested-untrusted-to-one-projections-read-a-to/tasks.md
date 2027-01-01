## 1. Tests (failing first)

- [ ] 1.1 Execution test of the spec scenario "A to-many dataset beneath nested untrusted hops is read row by row": the
  issue's model and query on SQLite and DuckDB, status rows stored in both orders; verify it fails before the fix in at
  least one order and expects eligible, 1, -60 in all four runs
- [ ] 1.2 Execution tests of "Nested untrusted hops return what trusted ones return on clean data": two and three
  nested hops (a dataset related to `charges` for the third), a subscription with no status row, a charge with no plan,
  a plan with no subscription; a dimension alone, a NULL-rejecting filter, a filter that does not reject NULLs; both
  stored orders, both engines; each compared with the same query over trusted relationships
- [ ] 1.3 Unit test in `tests/test_untrusted_projection.py`, hand-built statement with a marked join nested under a
  marked join and a to-many join beneath: one call of `project_untrusted_hops` leaves no marked join at any depth
- [ ] 1.4 Unit test, rank path: the enclosing body has grouped and other reads; the nested projection's output holds the
  to-many dataset's filtered column as a grouped value (not a representative read), and the enclosing rank window's
  `PARTITION BY` and `ORDER BY` read the nested projection's renamed columns
- [ ] 1.5 Unit test, `DISTINCT` path: an enclosing body with no other reads; the nested projection groups the to-many
  dataset's filtered column
- [ ] 1.6 Unit test: two sibling marked hops nested in one body both inherit the grouping

## 2. Implementation

- [ ] 2.1 In `slayer/sql/untrusted_projection.py`, `_project_select` and `_Projection` take a declared grouping and
  `_grouping_parts` adds it; verify 1.4–1.6 pass
- [ ] 2.2 `_inner` projects every marked join of the body it builds before wrapping it, passing the live `PARTITION BY`
  nodes of its rank window, or the select list of a `DISTINCT` body; verify 1.1–1.3 pass
- [ ] 2.3 Update the module and function docstrings, concisely; fix the `_hops_projected` docstring only if it is no
  longer true

## 3. Verification

- [ ] 3.1 The affected tests pass unchanged: `tests/test_untrusted_projection*.py`,
  `tests/test_dev2437_trusted_cardinality.py`, `tests/test_sharing_after_hop_projection.py`,
  `tests/test_dev1748_golden_sql.py`, `tests/test_dev1868_golden_sql.py`, plus `la-affected-tests --base main`
- [ ] 3.2 `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors) and `poetry run la-arch-check`
  are clean
