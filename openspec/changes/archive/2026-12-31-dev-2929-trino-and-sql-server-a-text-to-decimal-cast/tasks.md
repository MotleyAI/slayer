## 1. Tests (pr-tests stage; each must fail on main where it pins new behaviour)

- [x] 1.1 `bind` behaviour tests: the default writes a copy of `value` at each read of `name`, replaces only `name`, never mutates `value` or `body`; nested binds get distinct minted names; a real column spelled like the placeholder is left alone (design 5, 6, 16, 20); verify they fail on main (no hook)
- [x] 1.2 Extend `tests/test_law_ast_dialect_hooks.py` coverage to `bind` (typed expression operands) and verify it collects the new hook
- [x] 1.3 Emission tests: on Trino, Presto and Athena a text-to-DECIMAL cast over a sentinel column holds it once, including the `ILIKE` test and both branches (design 7, 10); verify they fail on main
- [x] 1.4 Emission growth test: on SQL Server (`CAST`) and Redshift (`TRY_CAST`), lengthening the input by `n` characters grows the cast's SQL by at most a fixed multiple of `n`, the same for two different inputs, and the cast holds its input at most 300 times (main: 1,193 on SQL Server, 420 on Redshift) (design 22); plus a per-cast size budget on each affected dialect; verify they fail on main
- [x] 1.5 Whole-query size test: the `check_author_casts` matrix query rendered for Trino, pretty-printed, stays well under 1,000,000 characters (design 19); verify it fails on main
- [x] 1.6 Semantics tests in `tests/dialects/test_exponent_decimal_text.py`: every existing case runs twice, inline `bind` and a DuckDB lambda `bind` (`list_transform`) (design 11); add the pad edges — `1e-80` → 0, `1e80` overflows (NULL under `TRY_CAST`), 45 whole digits with `e-44`, `0.<40 zeros>1e45`, the exact ±40 boundaries at precisions 1 and 38 (design 4, 12)
- [x] 1.7 Semantics tests for exponents outside `INT`: `'1e-2147483649'` → `0.00` under `CAST` and `TRY_CAST`; `'1e2147483648'` → NULL under `TRY_CAST`, an overflow failure under `CAST` (design 13); verify they fail on main
- [x] 1.8 Live Trino / Presto / SQL Server tests (in `tests/integration/_presto_family_suite.py` and `test_integration_sqlserver.py`): the two new `queries/casts` scenarios (an exponent of any size; a `CHAR` value) and a text-to-DECIMAL cast as a dimension (GROUP BY) and in a filter (design 14, 15, 17); verify the CHAR and huge-exponent cases fail on main against local Docker containers
- [x] 1.9 Confirm the existing live `test_author_casts` (whole matrix, one query) covers "Many casts fit one Trino query" on Trino, Presto, SQL Server and Redshift; no new test needed beyond 1.5

## 2. Implementation (pr-implement stage)

- [x] 2.1 Add `bind(value, body, *, name)` to `SqlDialect` (default: copy `value` into each read of `name`) and a name-minting helper (system P16), and `bind_steps` (default: each value written out at each read), with behaviour tests; verify 1.1 and 1.2 pass
- [x] 2.2 Presto family (`slayer/sql/dialects/trino.py`): `bind` as `element_at(transform(repeat(value, 1), name -> body), 1)`; `bind_steps` as the ROW pipeline (design 3); verify 1.3 passes for Trino, Presto and Athena
- [x] 2.3 Rewrite `_exponent_shifted` with the fixed-width pad and point clamp (design 4) and the clamped exponent (design 13), its steps bound through `bind`; verify 1.6 and 1.7 pass
- [x] 2.4 `build_decimal_cast`: one outer `bind` of the trimmed input around the whole cast (design 7); the Presto family reads the input as `VARCHAR` before trimming (design 14); verify 1.3, 1.4, 1.5 pass
- [x] 2.5 Redshift: delete `_exponent_plain`; `_decimal_text_try_cast` uses the shared shift behind its `_EXPONENT_DECIMAL` guard and reads the shifted text a fixed small number of times (design 2, 18, 22); verify 1.4 passes for Redshift, the existing Redshift unit tests pass, and Redshift's live cast matrix and `TRY_CAST` exponent cases pass
- [x] 2.6 Run the live suites locally via Docker — Trino, Presto, SQL Server (`test_author_casts` and 1.8) — and Redshift through `integration-redshift.yml` (or `slayer-ci` via `aws sso login --profile slayer-ci`); verify all pass
- [x] 2.7 Grep `docs/` for the exponent-cast and SQL-size wording (`docs/database-support.md`, `docs/concepts/`); update only if a user-facing statement changes; verify the docs build nav is unaffected
- [x] 2.8 Gates: `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors), `poetry run la-arch-check`, LikeC4 validate; verify all green
