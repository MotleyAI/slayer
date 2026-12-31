## 1. Tests first (pr-tests)

- [x] 1.1 Build the shared fixture: a synthetic store with a SQL-source dataset of N fields (some windowed, one list field, one derived field reading another) and a query-backed dataset over it, at widths N and 2N, compiled through `SlayerQueryEngine` with `dry_run`; verify it compiles on `main` in about 1 s per test.
- [x] 1.2 Store load (design D2): one store `load_datasets` call per distinct `(data_source, exclude)` per statement (count spy), for a single-stage query, a three-stage query and a query over a nested query-backed dataset, and an unloadable peer gives the same failures across repeated identical loads; verify the count test fails on `main`.
- [x] 1.3 Builders (D3): the number of sqlglot nodes copied (each `Expression.__deepcopy__` call counting the nodes of the tree it copies) while compiling the statement at 2N (N = 16) is at most 2.3 times that at N; an expression used in both SELECT and GROUP BY renders as on `main`; verify the growth test fails on `main`.
- [x] 1.4 Derived facts (D5): per statement, `with_list_children` builds once per universe and the `declared_columns`, column-to-field, windowed-name and default-time-dimension builds once per dataset object (count spies); `datasets_by_name` returns a fresh dict whose edit does not reach the next read; a `model_copy`'d dataset misses; nothing is memoised outside a scope; `windowed_column` records its mint on a hit (`collecting_minted`); `outside_quotes` with and without `strings` differ on a hit; verify the count tests fail on `main`.
- [x] 1.5 Binding and expansion (D6): `bind_dataset` runs once per (dataset, layering, strictness, datasource type, dialect) per statement; strict and non-strict, two dialects, and two datasource types sharing a sqlglot dialect (MySQL and MariaDB) do not share an entry; a derived reference is expanded once per distinct request, the same field at two owner paths and a filter against a definition do not share an entry, and a hit replays the crossed and read paths; verify the count tests fail on `main`.
- [x] 1.6 Unchanged output (D8): each memoised function gives the same result, traversal record and minted record inside a scope as outside one; one statement-level test compiles a wide, a list-field, a derived-field and a multi-stage query with the statement memo on and off and compares SQL, warnings and read notices; verify they pass on `main` where the function exists and are wired to fail if a hit drops a record.
- [x] 1.7 Codex-review the tests against this plan; run the `la-affected-tests --base main` scope and confirm each new count test fails for the planned reason.

## 2. Store load (D2)

- [x] 2.1 Remember the store's `(loaded, failures)` pair per `(data_source, exclude)` in the statement scope, read by every bundle build's `_DatasetReadCache` and by `naming_datasets`; verify 1.2 passes.

## 3. Builders (D3)

- [x] 3.1 Turn each `x = x.<builder>(item)` loop in `slayer/sql/generator.py` into one variadic call with default copying — the `group_by` loops near lines 1971, 3220, 3281–3283, 3590–3592, 3957, 4026, 4077, 4138, 4172, 4378, the `select` loops near 2833, 3138–3142, 3215–3217, 3277–3279, 3517–3522, and `order_by` in `_order_and_paginate` near 8447 — plus any `where` / `join` / `with_` loop found in `slayer/sql`; verify 1.3 and the existing SQL goldens pass.
- [x] 3.2 Re-profile (recipe in design Context); give `copy=False` only to a builder site still above 5% of compile time whose arguments are built fresh at that site and whose instance is owned there, and list each such site in the report; verify the affected tests pass.

## 4. Derived facts (D5)

- [x] 4.1 Serve `ResolvedSourceBundle.datasets_by_name` from the statement memo, keyed on the identity of the population and the referenced datasets, returning a fresh dict; verify its tests in 1.4 pass.
- [x] 4.2 Build `with_list_children` once per universe for `_terminal` and give `list_child_name` an index instead of a scan; verify its tests in 1.4 pass.
- [x] 4.3 Build `declared_columns`, the column-to-field map of `field_for_column`, the windowed-name table of `windowed_column` (the mint still recorded per call) and `effective_default_time_dimension` once per dataset object per statement; verify their tests in 1.4 pass.
- [x] 4.4 Give `outside_quotes` / `looks_like_query` a 16-entry LRU keyed on text, dialect and `strings`; verify its test in 1.4 passes.

## 5. Binding and expansion (D6)

- [x] 5.1 Memoise `bind_dataset` in the statement scope on dataset identity, the layers' contents, `strict_mode_b`, and the bundle's `datasource_type` and `dialect`, after checking it for side effects a hit would skip (bind records, read notices); verify its tests in 1.5 pass.
- [x] 5.2 Memoise `expand_derived_refs_sync` under `_fragment_paths` on every semantic input, replaying crossed and read paths on a hit; verify its tests in 1.5 pass.
- [x] 5.3 Leave unmemoised, and list for the report, any site whose result cannot be keyed or whose side effects cannot be replayed; verify 1.6 passes.

## 6. Gates and measurement

- [ ] 6.1 Run the local test scope (`la-affected-tests --base main` plus goldens pinning SQL output), `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs baseline), `poetry run la-arch-check`, `npx -y likec4@1.47.0 validate architecture`; all green.
- [ ] 6.2 Measure base (the merge-base in a temporary worktree, deleted afterwards) against HEAD in the same window, median of 3, first and second call, all fields and one field: `truth__events`, `int__monthly_customer_data`, `mart__monthly_customer_data`, `mart__kpis_and_targets`, `mart__workspaces` from the rentman store (recipe in design Context); compare each query's SQL text between base and HEAD for equality; verify the table is recorded.
- [ ] 6.3 Answer the issue's open questions by measurement: what the first-call cost of the table-backed one-field query is made of (store load against compile), and how compile time grows with nesting depth (a query-backed dataset over one, two and three levels of query-backed datasets, synthetic); verify both are recorded.
- [ ] 6.4 Re-profile HEAD and list what remains above 5% of compile time, saying for each whether it is one of the four classes or real work; verify the list is recorded.
- [ ] 6.5 Post 6.2–6.4 as one comment on DEV-2950 and put them in the PR description; present the numbers to the user with the PR go-ahead request, so the next step (reuse across queries or not) is decided from them.
