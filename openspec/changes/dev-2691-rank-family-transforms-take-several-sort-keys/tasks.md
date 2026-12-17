## 1. Tests (pr-tests stage)

- [x] 1.1 Ask the user's approval, before editing, to align the existing tests that pin the behaviour this change
      replaces, naming each file and what changes. Known: `tests/test_rank_direction.py`
      (`test_ntile_and_percent_rank_reject_direction`, the `ntile` / `percent_rank` `direction=` rows of
      `TestImporterParity.test_parse_is_pure_syntax_and_the_binder_judges`, and the assertions reading `direction` from
      `TransformKey.kwargs`: `test_ntile_and_percent_rank_carry_no_direction`, `test_accepts_and_normalises`,
      `test_ntile_keeps_no_direction`, and the `("direction", canonical) in got.kwargs` check);
      `tests/_rank_direction_fixtures.py` (`rank_windows` asserts only `ntile` has later order terms). Grep for more
      before asking; verify by listing each in the approval request.
- [x] 1.2 Write failing tests for every scenario of the `queries/transforms` delta's new requirement "Rank-family
      transforms take several sort keys", on SQLite and DuckDB, with expectations derived from the DEV-1847 fixture
      rows (`tests/_dev1847_fixtures.py`); verify they fail for the missing feature, not for setup errors.
- [x] 1.3 Write failing tests for the modified "Rank-family ordering direction" scenarios (`direction=` on `ntile` /
      `percent_rank`, identity with the `order_by=` and default spellings) and the "Rank-family NULL inputs rank NULL"
      scenarios (NULL first key, NULL later key both directions, tsql NULL placement with two keys); verify they fail.
- [x] 1.4 Write failing stored-upgrade tests: `order_by=` calls left byte-identical in every persisted Mode-B field,
      nested and multi-line, beside a bare `rank(` that is filled in; verify they fail.
- [x] 1.5 Write failing naming tests for the `queries/measure-naming` delta, asserting the parse-tree name and the
      bound-key name agree; verify they fail.
- [x] 1.6 Add multi-key golden SQL baselines for postgres, sqlite, duckdb, tsql and bigquery (two keys, each
      direction; first key guarded, later key with explicit NULL placement), extending
      `tests/test_rank_direction_golden_sql.py`; verify the new cases fail before the implementation.
- [x] 1.7 Codex-review the tests against the plan (`reviewers.codex`); fold or reject each finding with the user.

## 2. Key and binding

- [x] 2.1 Give the rank-family `TransformKey` its canonical sort keys (design › Decision 7): `input` the first key,
      `order` the later keys, `descending` one flag per key; no `direction` kwarg on the key; hash, eq, `children()`,
      `map_children()`, `map_child_edges`, rerooting and path mapping include them. Verify with the identity and
      dedupe tests.
- [x] 2.2 Rework `core/direction.py` so `direction` is the one-key shorthand on all four (required on `rank` /
      `dense_rank` without `order_by=`, default `asc` on `ntile` / `percent_rank`), advertised for all four, with the
      `order_by=` conflict and item messages. Verify with the refusal tests.
- [x] 2.3 Bind `order_by=` in `engine/binding.py` (design › Decision 10): no-positional form only with `order_by=`,
      single item normalised, conflict checks before binding either side, items recognised from the parse tree.
      Verify with the binding and refusal tests.
- [x] 2.4 Add the shared fail-closed check for `asc` / `desc` outside `order_by=` (design › Decision 11). Verify with
      the "asc and desc outside order_by are refused" tests in every position.
- [x] 2.5 Route the importer validator (`core/formula.py`) through the same rank-family argument normaliser. Verify
      with the importer-parity tests.

## 3. Readers of a transform's operands

- [x] 3.1 Make every reader of a rank-family key read all sort keys (design › Decision 8): `transform_operands`,
      `cell_read_keys`, `transform_operand_grain` / `_operand_grain`, the grain-refining-leaf check,
      `refs._transform_display`, `spine._reads_spine`, `elaborate_env._time_search_children` / `_first_row_leaf`,
      `engine/compile/stages.py` substitution, binder provenance, row supply. Sweep for any other `.input` reader of a
      rank-family key (LSP references on `TransformKey.input`). Verify with the grain-refining tie key, nested-transform
      first key and every-position tests.

## 4. Rendering and naming

- [x] 4.1 Render the window from the canonical keys (design › Decision 9): NULL guard and flag from the first key;
      later keys through `SqlDialect.window_order_item` with NULL-largest placement; `ntile` grain ties after the
      written keys. Verify with the execution tests and the golden baselines on all five dialects.
- [x] 4.2 Extend both namers in `sql/naming.py` (design › Decision 12). Verify with the naming tests, and that every
      existing name test still passes.

## 5. Stored upgrade

- [x] 5.1 Make the `direction='desc'` fill-in in `storage/rank_direction_migration.py` skip a call carrying a
      top-level `order_by=`. Verify with the stored-upgrade tests.

## 6. Docs

- [x] 6.1 Update `docs/concepts/expressions.md` (transforms table signatures, the rank-family section: `order_by=`,
      `direction=` on `ntile` / `percent_rank`, the NULL rule for later keys, and a top-N-per-group example with a
      tie-break, e.g. `rank(order_by=[desc(sum(orders.revenue)), asc(products.name)], partition_by=customers.region)
      <= 3`) and `slayer/memories/help_content/04_transforms.md`; check every other page showing the rank family
      (`docs/concepts/queries.md`, `docs/concepts/references.md`, `docs/examples/*`, help `03_aggregations.md`).
      Verify by grepping docs for `direction=` / `ntile(` / `percent_rank(` and the zensical nav for any new page.

## 7. Close-out

- [x] 7.1 Run the local test scope, `ruff`, `basedpyright` (no new errors vs baseline) and the enforcement bundle
      (`la-arch-check`, likec4 validate, `trmv-typecheck`); verify each is green.
- [ ] 7.2 When the PR opens, draft the GitHub #577 reply describing both forms as landed (the function form's
      `order_by=` / `direction=` and the `OVER` form with its `NULLS LAST` caveat) and get the user's approval of the
      exact wording before posting it; verify the reply URL.
