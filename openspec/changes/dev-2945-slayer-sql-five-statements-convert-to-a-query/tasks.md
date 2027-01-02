Notes for every stage:
- This change merges after DEV-2841 (design.md, decision 8). Merge `origin/main` at the start of each stage; code
  DEV-2841 touches in `slayer/lang` may have moved, so re-locate each cause by what it does, not by line.
- The harvest runs with `env SLAYER_SQL_HARVEST=1 poetry run pytest <files> -n 8`. New tests do not need the
  variable: they wrap their queries in `strict_round_trip(rows=…)` from `tests/_slayer_sql_harvest.py`.
- SQLite and DuckDB engines are unit tests: no `integration` marker.
- Row values in the spec scenarios for item 1 describe a fixture to build; `tests/test_dev2579_query_windows.py`
  holds the orders fixture the issue's rows `(1, 120)`, `(3, 90)` come from.

## 1. Tests (each fails before its fix)

- [x] 1.1 Window grouping key: the `lang/query-results` scenarios (beside `HAVING` by ordinal, alias and written
  expression; with and without `HAVING` and with `WHERE`; beside a window over the groups; `ROLLUP`; `GROUP BY ALL`)
  and the `lang/printer` scenario with `rows=True`, on SQLite and DuckDB. Verify: the `HAVING` cases fail on the base.
- [x] 1.2 Row limits: `OFFSET 0`, `LIMIT 0`, no limit convert as written, and the `lang/printer` zero-offset scenario.
  Verify: the `OFFSET 0` case fails on the base.
- [x] 1.3 Aliases: the three `lang/result-names` scenarios and the `lang/printer` alias scenario (order entry, filter,
  later stage). Verify: the non-identifier cases fail on the base, save the printer's order-entry and later-stage
  cases, which the printed `native_names = TRUE` keeps passing until DEV-2841; the repeated-alias scenario fails on the
  base on its first alias (`x_y_1`).
- [x] 1.4 Cover rule: the four `lang/conformance` scenarios and the `lang/printer` scalar scenario. Verify: the scalar
  and the `ossie` aggregate cases fail on the base.
- [x] 1.5 Composite `EXTEND`: the two `lang/extensions` scenarios over the key, shared and base composites of
  `tests/test_law_stage_dataset_parity.py`, and the `lang/printer` scenario. Verify: the three fail on the base with
  `RelationshipKeyError`.
- [x] 1.6 Quoted star: the two `lang/relations` scenarios and the `lang/printer` scenario with `rows=True`. Verify:
  they fail on the base.
- [x] 1.7 Record the harvest's problems over the tests the issue names, on the base commit, in the PR-tests commit
  message body (counts per file), so task 3.2 can compare. Verify: the counts are in `git log -1`.

## 2. Implementation

- [x] 2.1 `slayer/lang/staging.py`: a select item `GROUP BY` names is a grouping key; it does not make `restaged()`
  restage; when the statement restages for another reason it is held with the groups, and a subtree equal to a key is
  read from the groups. Verify: 1.1 passes.
- [x] 2.2 `slayer/lang/native.py`: `dump` writes `limit` and `offset` when not `None`. Verify: 1.2 passes.
- [x] 2.3 `slayer/lang/lower.py`: `native_aliases` keeps the alias save on a case-insensitive repeat; every native text
  reading an alias spells it with core's name speller. A stage the converter emits gives an entry alias reading as a
  dotted path a fresh name. Verify: 1.3 passes.
- [x] 2.4 `slayer/lang/lower.py`: one cover predicate used by both branches of `grouping_keys`. Verify: 1.4 passes.
- [x] 2.5 `slayer/engine/slayer_sql.py`: one method reads a dataset as the statement does (composite resolved);
  `dataset()` and `extended()` use it, `extended()` keeping `paths`, `members`, `member_fields`. Verify: 1.5 passes.
- [x] 2.6 `slayer/lang`: every test of a last segment `*` uses `wildcard_ref`; a reference rebuilt from parsed names
  keeps its quoted flags. Verify: 1.6 passes, and no `parts[-1] == "*"` or `!= "*"` test is left under `slayer/lang`.

## 3. Verification

- [x] 3.1 Run the local test scope, `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` and
  `poetry run la-arch-check`. Verify: all pass; re-bless any golden pinning a minted alias label.
- [x] 3.2 Run the harvest over the tests the issue names. This change merges after DEV-2841: if `origin/main` holds
  DEV-2841, merge it first, and verify the harvest reports no problem at all over those tests. If it does not yet,
  verify against 1.7 that no problem from the six causes is left and none is new, and repeat this task after the
  merge that brings DEV-2841 in, before the PR is declared ready.
  Done after merging DEV-2841: only the two `set_query` cases of `tests/test_law_stage_dataset_parity.py` fail, as a
  set query cannot be printed yet (DEV-2570, exempt under `lang/printer`).
- [x] 3.3 Check `docs/interfaces/slayer-sql.md` and `slayer/help/content/sql/` for text the six changes make wrong
  (aliases, `OFFSET`, grouping). Verify: each is updated or confirmed untouched.
