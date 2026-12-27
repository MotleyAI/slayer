## 1. Tests (pr-tests stage)

- [x] 1.1 A fixture store holding `orders` (`order_total`, `ordered_at`), `customers`, a hidden dataset, a hidden field and measure, a tag-restricted `hr`, a dataset in a second datasource, and one store with more than 20 datasets; verify the fixture builds in-process (SQLite/DuckDB, unit tests)
- [x] 1.2 Tests for every scenario of `specs/lang/relations` and `specs/lang/statements`, failing on `main`; verify each fails for the missing guess / misplaced refusal, not for setup
- [x] 1.3 Tests for the `aggregations/functional-form`, `models/extended-metadata` and `queries/saved-measures` scenarios on the JSON route (`SUMM`, `DATEPART`, `customers.REGON`, hidden members unlisted); verify each fails on `main`
- [x] 1.4 A test that `core/names.py`'s guess helper ignores letter case, returns the declared spelling and gives no guess below the cutoff, and that a saved metric's unknown peer (`core/syntax.py` `_not_a_metric`) guesses ignoring case; verify they fail on `main`
- [x] 1.5 Extend the `tests/test_slayer_errors_on_surfaces.py` round-trip matrix with a relation, column and syntax error carrying a suggestion and a `relation_word`; verify the new rows fail on `main`
- [x] 1.6 The every-door scenario: the same relation guess through MCP, REST, the CLI, the Python client, the Postgres wire and Flight SQL; verify it fails on `main`

## 2. The guess helper

- [x] 2.1 Add the case-insensitive close-match helper and its `Did you mean` text to `slayer/core/names.py`; verify 1.4's helper test passes
- [x] 2.2 Replace the three `difflib.get_close_matches` sites (`engine/binding.py` ×2, `core/syntax.py` ×1) with it; verify 1.3 and 1.4 pass and no `get_close_matches` remains outside `core/names.py`
- [x] 2.3 Leave hidden members out of `UnknownReferenceError`'s listings in `engine/binding.py`; verify the `models/extended-metadata` scenario passes

## 3. SLayer SQL errors

- [x] 3.1 Add `suggestion` to `SlayerSqlRelationError` / `SlayerSqlColumnError` / `SlayerSqlSyntaxError` and `relation_word` to the last, in `core/errors.py`; verify 1.5 passes
- [x] 3.2 Carry the refused relation token through `_StatementSyntax` on every relation-name failure path in `core/syntax.py` into `parse_statement()`'s error; verify a parse of `FROM order` yields `relation_word`
- [x] 3.3 `Column.unlisted` in `lang/scope.py`, filled from the catalog; listings skip hidden columns; verify the hidden-name scenario's listing half passes
- [x] 3.4 Relation candidates and listings in `Lowering.relation()` (CTEs, spine, datasource filter, ≤ 20 rule); verify the `lang/relations` relation scenarios pass
- [x] 3.5 Column guesses at the binder's clause-aware failure point (columns, aliases, model-scoped metrics); verify the column scenarios pass
- [x] 3.6 The keyword-relation suggestion: a `lang` function over the resolver, called from `engine/slayer_sql._read`; verify the `lang/statements` keyword scenarios pass

## 4. The unknown-function check

- [x] 4.1 `CatalogResolver.check_call` in `lang/catalog.py`; `StorageCatalog.check_call` sharing one vocabulary function with `binding._unknown_function_error`; `RelationSnapshot.check_call` delegating; verify the custom-aggregation scenario (a direct call and one inside a `WITH EXTEND` metric) passes
- [x] 4.2 Call it from `lang/bind.py` `_call` before an `AggCall` is classified, the binder placing the error at its clause; verify the unknown-function scenarios in every clause pass

## 5. Finish

- [x] 5.1 Update any `docs/` page or help topic showing these messages; verify `grep -rn "no relation\|no column '" docs/ slayer/help/` shows no stale example
- [x] 5.2 Run the local test scope, `ruff check`, `basedpyright` (no new errors vs the baseline) and `la-arch-check`; verify all green
