## 1. Tests (each failing before the fix)

- [ ] 1.1 Mode B, executed on SQLite and DuckDB: dimension `'x{n}'` on `orders` with `n = true` returns `xtrue`, with `n = false` returns `xfalse`
- [ ] 1.2 Mode B, executed on SQLite and DuckDB: filter `status = '{n}'` with `n = true` keeps exactly the rows whose status is the text `true` (data holding `true`, `True` and another status)
- [ ] 1.3 SLayer SQL statement selecting `'x{n}'` with `n = true` / `false` returns `xtrue` / `xfalse`
- [ ] 1.4 Mode A, executed, one case per surface with `flag = true`: column `sql` `name || '{flag}'` values end in `true`; column `filter` and model filter `status = '{flag}'` keep exactly the `true` rows; model `sql` `SELECT id, 'x{flag}' AS t FROM orders` gives `t = xtrue`
- [ ] 1.5 Mode A, unit: binding `x = '{v}'` with `v = True` / `False` yields a string literal node whose value is `true` / `false`
- [ ] 1.6 Verify the existing boolean tests pass unchanged before and after: `test_bool_value_accepted`, `test_sql_list_numbers_and_bools_bare` (`tests/test_mode_a_variable_substitution.py`), the `iif({on}, …)` case in `tests/test_dev2101_variables.py`

## 2. Implementation

- [ ] 2.1 `value_text` (`slayer/core/syntax.py`) returns `true` / `false` for a boolean, and its refusal names booleans among the accepted types; verify 1.1–1.5 pass

## 3. Docs

- [ ] 3.1 `docs/concepts/filters.md`, variables section: one sentence that a boolean inside quotes reads `true` / `false`; verify the page still builds in the nav

## 4. Gates

- [ ] 4.1 Local test scope green; `ruff check slayer/ tests/`; `basedpyright` no new errors; `la-arch-check`
