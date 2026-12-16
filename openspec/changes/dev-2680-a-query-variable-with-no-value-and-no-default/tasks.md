## 1. Tests (pr-tests)

- [x] 1.1 Engine tests for "A Mode-A placeholder with no value is refused when read" (SQLite and DuckDB, the `tests/_dev2212_fixtures.py` seed): population quoted/bare/`sql` placeholder with no variables and with an unrelated variable; related model read through a dimension, a query filter and a measure (`returns` filter `amount > {m}`); related model not read; column `scaled` / derived `scaled_plus` not read, read, read only through the derived column, at the population and through a relationship; a named stage supplying the value vs one not; a query-backed dataset whose stored stage lacks the value. Each refusal asserts the `VariableError` naming the variable, the `{{ }}` hint, and that no SQL executes; bare placeholders on SQLite assert the `VariableError`, not a parse or database error. Verify: they fail before the implementation.
- [x] 1.2 Lexing tests for the modified "Mode-A surfaces bind variables as literals": `'{"a": 1}'`, `'{a,b}'`, `'{1,2,3}'`, `'{}'`, DuckDB `{'a': 1}`, `'{bad-name}'` verbatim with no variables and with an unrelated one, on model `sql`, model filters and column `sql`; `'{{tag}}'` reads `{tag}`; `'{abc}'` refused with the hint; one classification across inspection demand, save-time position check, dependency analysis and binding (including `{x}` inside a comment still refused at save). Verify: they fail before the implementation.
- [x] 1.3 Save tests: a table-mode and a sql-mode model with an undefaulted placeholder still save; `SELECT * FROM {table}` still refused at save.
- [x] 1.4 Regression pins: an unread population saved measure `sum(amount) * {k}` with no default keeps today's refusal (the undefined-variable error naming `k`), with no variables and with an unrelated one; direct, joined and extension measure binding unchanged (existing suites); `{? ?}` optional blocks and the Cube import fixtures unchanged (existing suites).
- [x] 1.5 Surface tests: REST `POST /query` answers HTTP 400 "Undefined variable" for the issue's two bodies; MCP's query tool returns the same error; GraphQL "The variable is missing" is `null` with `BAD_QUERY` naming `region`; "A related field that uses a variable"; "A variable that only a field uses is optional"; "A field that needs a variable GraphQL cannot name".
- [x] 1.6 Ask for approval, then align the existing tests that pin the retired behaviour: `tests/test_mode_a_variable_substitution.py::TestBraceLiterals::test_placeholder_shaped_literal_in_variable_free_model_not_raised`, `tests/test_mode_a_optional_blocks_engine.py::test_blockfree_required_var_zero_vars_is_untouched_not_raised`, `tests/test_models.py` `test_invalid_variable_name_raises` (Mode-A `'{bad-name}'`), `tests/gql/test_variables.py::test_the_variable_is_missing`, and any GraphQL schema test pinning a field-only variable as `Value!`. Grep the suite for further pins of the exemption or of Mode-A "Invalid variable name" before asking.

## 2. Lexer

- [ ] 2.1 One Mode-A lexer in `slayer/core/query.py`: only `{identifier}` is a placeholder, `{{`/`}}` literal braces, other brace text literal; Mode B untouched. Route `mask_placeholders` (Mode-A use), `resolve_optional_blocks`, `extract_variable_refs` / `dataset_placeholder_names`, `check_mode_a_placeholders` and `field_dependency`'s Mode-A readers through it. Verify: 1.2 passes.

## 3. Binding

- [ ] 3.1 `substitute_dataset_sql_surfaces`: Mode-A surfaces always bind; the early return keeps gating only the saved-measure pass. Each failing surface keeps its template and records its `VariableError` in `_binding_error` (on `SlayerDataset` for `sql`/`filters`, on `DatasetField` for `sql`/`filter`/native expression); binding never raises. Add the `{{ }}` hint to the undefined-variable message in `bind_mode_a`. Verify: unit tests in 1.1/1.2 for substitution pass.
- [ ] 3.2 `bind_read_datasets` / `bind_dataset`: drop `strict_population` and the swallow-and-keep fallback; the population's `_binding_error` raises at bind; every other dataset carries it. Stage rebinds (`_StagePlanner`, `resolve_rebound`, the `stage_source_datasets` rebind in `query_engine.py`) carry their own. Verify: population and stage scenarios of 1.1 pass.

## 4. Refusal points

- [ ] 4.1 `_emit_relation` (`slayer/sql/generator.py`): a dataset with `_binding_error` raises it; windowed columns it materialises are checked there too. Verify: related-model scenarios of 1.1 pass, unread ones still run.
- [ ] 4.2 `_check_evaluable` (`slayer/engine/binding.py`): a column with `_binding_error` raises it where it binds, derived-column definitions included; planning analyses (`field_dependency`, `reference_closure`, `dataset_reads`, `compile/stages`) treat such a column as unanalysable, never parse its template. Verify: column scenarios of 1.1 pass, including bare placeholders on SQLite.

## 5. GraphQL

- [ ] 5.1 Field-only root variables nullable, and an unnameable undefaulted field-only variable skips the field (and fields reading it) as `kind="field"` / `needs a variable`: on DEV-2681's per-kind split in `slayer/graphql/catalog.py` if merged, else minimally on the current `dataset_variables`. Verify: GraphQL tests of 1.5 pass.

## 6. Docs and finish

- [ ] 6.1 Update `docs/concepts/datasets.md` (replace the "Variable-free executions treat braces as literals" bullet with the always-bind rule, the per-read refusal and the lexing rule), `docs/concepts/references.md:25`, `docs/examples/14_variable_substitution/variable_substitution.md`; edit the notebook's matching cell and re-run it with `jupyter nbconvert --to notebook --execute --inplace`. Verify: grep finds no "variable-free" brace contract left.
- [ ] 6.2 Run the local test scope (`la-affected-tests --base main` plus GraphQL, Mode-A, Cube-import and optional-block suites), `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors), `la-arch-check`, and `openspec validate dev-2680-a-query-variable-with-no-value-and-no-default --strict`.
