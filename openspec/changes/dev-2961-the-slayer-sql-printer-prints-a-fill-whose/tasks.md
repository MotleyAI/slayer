## 1. Base (tests stage, FIRST)

- [x] 1.1 Verify DEV-2841 is on `origin/main` (its change is under `openspec/changes/archive/`, and `lang/printer` holds the scenario "A fill of written values is refused"). If not, STOP and tell the user: nothing below can be written against today's printer. Then merge `origin/main`
- [x] 1.2 Re-copy `lang/printer`'s requirements "Every native query prints as one statement" and "A printed query converts back to an equivalent query" from the merged `openspec/specs/lang/printer/spec.md` into this change's delta and re-apply exactly the three edits design.md › Context names; verify `git diff --no-index` of corpus against delta shows only those, and `openspec validate dev-2961-the-slayer-sql-printer-prints-a-fill-whose --strict` passes. Do the same check for `lang/extensions` › "WITH FILL fills a GROUP BY key" (edits: this change's delta against `1154d0c5b`); if main changed that requirement, STOP and show the user the conflict
- [x] 1.3 If DEV-2570 merged first after all (`lang/printer` has "A native query or stage list prints as one statement"), STOP and show the user: the delta's requirement names no longer exist

## 2. Failing tests (tests stage)

- [x] 2.1 Probe on the scott model, then revert: `GROUP BY deptno WITH FILL FROM ((SELECT deptno FROM scott_model.dept))` runs and returns the four departments; `GROUP BY ROLLUP (deptno WITH FILL FROM dept.deptno)` returns `(10, 3)`, `(20, 5)`, `(30, 6)`, `(40, 0)`, `(NULL, 14)`. If either differs, STOP and show the user before pinning (scenarios "Parentheses after FROM", "A fill field before trailing settings and in ROLLUP")
- [x] 2.2 `tests/test_slayer_sql_group_fill.py`: align `MALFORMED["from a literal"]` (design.md decision 4); add `FROM dept.deptno + 1` with the fill-field error, the database sealed; add the scenarios "Parentheses after FROM" and "A fill field before trailing settings and in ROLLUP"; parser cases that `FROM (dept.deptno)`, `FROM ([10, 20])`, `FROM (order)`, `FROM {v}`, `FROM dept.deptno::int` parse and `render_statement` writes them back unchanged, and that `FROM SELECT …` stays the syntax error
- [x] 2.3 Printer (the file holding DEV-2841's test for "A fill of written values is refused", which this replaces): `fill(emp.deptno, [10, 20])`, `fill(emp.deptno, dept.deptno + 1)`, `fill(emp.deptno, order)` print the texts of scenario "A fill whose values are no field prints and is refused when read", read nothing, and each printed statement parses; a bare-name `V` printed with a catalog is rewritten as a dimension's bare name is (design.md decision 13)
- [x] 2.4 `tests/test_filled_dimensions.py` (SQLite, DuckDB, Postgres engines): scenario "A fill field in parentheses, quoted, and on a time dimension": printed text, converted query's generated SQL equal to the original's, same rows
- [x] 2.5 The refusal: the statements printed for `[10, 20]` and `dept.deptno + 1` fail when converted with `MeasureTypeError` naming `FILL` and `WITH FILL FROM (<query>)`, the database sealed; their JSON queries keep `PartitionKeyError`; `PER (deptno WITH FILL FROM 1)` keeps its error (one shared check)
- [x] 2.6 Remove DEV-2961 from the round-trip harvest's excepted families (`tests/_slayer_sql_harvest.py` or wherever DEV-2841 lists them); verify no test or source file names DEV-2961 afterwards
- [x] 2.7 Verify each new test fails for the right reason (the printer's `UnsupportedSlayerSqlError`, the parser's syntax error), and Codex-review the tests against this change

## 3. Implementation (implement stage)

- [x] 3.1 `slayer/core/syntax.py`: `filled_key` reads what follows `FROM` as the delta states (a parenthesis opening a query → fill query; a bare query start → the syntax error; else one expression, any tree); `_fill_text` writes the fill field through `_expression_text`
- [x] 3.2 One fill-field check (bound value is a column the statement reads, no aggregate, not correlated; the existing `MeasureTypeError` wording) used by `slayer/lang/bind.py` `_per_key` and `slayer/lang/lower.py` `filled_values`; delete the two copies
- [x] 3.3 `slayer/lang/printer.py`: delete `_fill_field` and its refusal; a fill's `V` prints for every `V` and is among the texts the printer analyses and rewrites
- [x] 3.4 Run the affected tests (`la-affected-tests --base main`, plus the printer, round-trip, group-fill, PER and filled-dimension tests), `poetry run ruff check slayer/ tests/`, `poetry run basedpyright`, `poetry run la-arch-check`, `npx -y likec4@1.47.0 validate architecture`; fix until green
- [x] 3.5 core.syntax query_words_quoted, applied by the printer to every text it writes; golden "a bare with is quoted" aligned
- [x] 3.6 The printer's qualified order key quotes the population name; round trips over "My Orders" by order_id and select
