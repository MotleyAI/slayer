## 1. Failing tests (pr-tests)

Every test that executes SQL runs on SQLite and DuckDB (in-process engines: unit tests, not `integration`). The data
is the spec delta's `lines` / `prices` / `price_list`; the issue's script (DEV-2992 body) builds it.

- [x] 1.1 New `tests/test_law_joined_operand_parity.py`: a matrix of backing (table `prices` / `lines`, query-backed,
  sibling stage) × position (first operand, joined operand) × join type (`left`, `inner`), each cell asserting the
  literal rows and that they equal the all-table query's. Verify the cells whose first stored operand is
  query-backed fail today with the `JoinedRelationError` the issue quotes, and the others pass.
- [x] 1.2 In the same file, one test per remaining scenario of the spec delta: `right` and `full`, the self-join,
  two sibling stages then the query-backed dataset, `using` and `natural`, the nested relation, the `unnest` path
  (`price_list` and `prices` each declaring `lined`), the extension with a variable (over `lines` and over `keys`),
  the stored joined query. Verify each fails today, except the extension case over `lines`.
- [x] 1.3 A direct test that the planner refuses one name in two forms (design decisions 5, 9): a statement bundle
  handed to the planner with a stored-form dataset under a name a planned stage or spliced dataset also has raises
  the internal error naming it. Verify it fails today (nothing refuses).
- [x] 1.4 A test of an inferred stage whose host and lowering base is the query-backed population, and the same
  under a query `time_zone` (design decision 10): literal rows, equal to the table-backed twin's. Look first for an
  existing test of that shape and extend its file if there is one. It may pass today; it pins the path decision 4
  changes.
- [x] 1.5 Apply the approved arc42 line of design decision 3 to `architecture/python.engine.arc42.md` principle 5,
  verbatim, once 1.1's file exists; run `poetry run la-arch-check`.
- [x] 1.6 Find existing tests that pin the old behaviour (a stored-form query-backed `population` in the planner's
  bundle; `_known_datasets` overwriting). List each file and the change it needs, and ask for approval before
  aligning any.

## 2. Implementation (pr-implement)

- [ ] 2.1 `_StagePlanner`: one helper builds the statement bundle with no query-backed dataset among its datasets,
  the `population` included (design decision 4); verify by 1.1, 1.2 and 1.4.
- [ ] 2.2 `_known_datasets` refuses a name the statement's datasets already hold (decisions 5, 9); verify by 1.3
  and the existing query-backed suites.
- [ ] 2.3 `_build_joined` looks every operand up in one mapping, checked after extensions (decisions 6, 11); the
  `stages.get(...) or universe.get(...)` two-step goes; verify by 1.1, 1.2 and the existing joined suites.
- [ ] 2.4 If 1.4 fails after 2.1, `_lowered` resolves its base from the planner's as-read map (decision 10).
- [ ] 2.5 Docs: re-read `docs/concepts/cross-dataset-queries.md` on joined populations; change it only if it says
  something the new requirement contradicts.
- [ ] 2.6 rentman-mock-data (issue acceptance): if a local checkout exists, run its `tests/test_ledger.py` against
  this worktree's `slayer`; otherwise note on DEV-2992 that it is checked once the fix is released.
- [ ] 2.7 Gates: the local test scope (with `tests/test_joined_alias_into_query_backed.py`,
  `tests/test_query_backed_named_like_a_table.py`, `tests/test_dev1966_stage_scope.py`,
  `tests/test_law_stage_dataset_parity.py`), `poetry run ruff check slayer/ tests/`, `poetry run basedpyright`
  against the baseline, `poetry run la-arch-check`.
