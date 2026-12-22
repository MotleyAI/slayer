## 1. Base

- [x] 1.1 Before writing tests, merge DEV-2722's branch (`egor/dev-2722-grain-relative-aggregates-filled-inner-levels`, `git merge -m "Merge branch 'egor/dev-2722-…' …"`, never rebase) and read its OpenSpec change; verify `plus(…)`, `except(…)` and `fill(…)` are spelled and mean what design.md Context says. If they differ, stop and present the plan diff before going on.
- [x] 1.2 Merge `origin/main` and re-run `openspec validate dev-2721-slayer-sql-per-and-nested-aggregates-qualify --strict`; verify green.

## 2. Tests (pr-tests stage)

- [x] 2.1 Write one failing test per scenario of every delta spec (`lang/measures`, `lang/extensions`, `lang/statements`, `lang/conformance`, `lang/query-results`, `lang/relations`, `lang/printer`, `queries/joined-relations`) on the in-process engines; the `customers` list fixture (tags `[a, b]`, `[b, b, NULL]`, `[]`, `NULL`) and the shop model's one-to-many `orders` relationship are added to the SLayer SQL fixtures. Verify each fails for the stated reason.
- [x] 2.2 Cover Codex's gaps: grouping sets with windows, `HAVING`, `QUALIFY` and limits; `PER` keys absent from a grouping set; `WITH FILL FROM` with duplicates, NULL-only, empty, ordered and limited sources; `AVG(AGG(…))`, `SUM(metric)`, `METRIC(…)` over nested aggregates and aggregates over CTE-carried measures; `QUALIFY` alias collisions with `DISTINCT`, `ORDER BY` and window predicates; the `unnest` operand saved, stored, loaded and refused at save time.
- [x] 2.3 Point the DEV-2572 acceptance at `tests/test_dev2420_metric_name_parity.py` through SLayer SQL, and make the round-trip harvest over it, `TestAggregationScopeExpanded` and `TestSavedMeasureExecution` strict; verify they fail today. (The parity suite failed before the change; the other two already round-tripped cleanly, so their strict harvest is a regression guard.)
- [x] 2.4 Align existing tests that pin the old behaviour (the nested-aggregate "not supported yet" refusal, the HAVING-masked and per-set window ranks, the printer's `HAVING` for window filters) — ask for approval naming each file first.

## 3. Grammar (`slayer/core/syntax.py`)

- [x] 3.1 Read `QUALIFY`, `PER (… [WITH FILL [FROM (…)]])`, `PARTITION BY EXCLUDING` and `UNNEST(…) [WITH ORDINALITY] [AS] alias [(cols)]` into the statement tree; the new words reserve no field name, `qualify` ends an expression where a clause can begin. Verify the `lang/statements` tests.
- [x] 3.2 Render each new node back in `render_statement`; verify the printer tests that print them.

## 4. Conversion (`slayer/lang`)

- [x] 4.1 Binding: nested aggregates, `AGG` and bare measures inside aggregates read natively under `slayer` and as `ossie` refusals (`bind.py`); verify the `lang/measures` and `lang/conformance` tests.
- [x] 4.2 `PER` → `partition_by=plus(…)` on each aggregate of its expression, measure definitions expanded, explicit grains kept; `WITH FILL` → `fill(…)` (subquery → stage); `EXCLUDING` → `except(…)`; verify the `lang/extensions` tests.
- [x] 4.3 `QUALIFY` → native filters; the final-groups stage when a window over aggregates or `QUALIFY` meets `HAVING` or several grouping sets; verify the `lang/query-results` and `QUALIFY` tests.
- [x] 4.4 `UNNEST` → the native `unnest` join operand, in joins and as a subquery's `FROM`; verify the `lang/relations` tests.

## 5. Native `unnest` operand

- [x] 5.1 `RelationJoin` takes `unnest` (`slayer/core/query.py`): construction refusals, `check_joined_population` and save-time path checks, storage round trip; verify the `queries/joined-relations` construction and saved-operand tests.
- [x] 5.2 Planning and SQL in `slayer/engine/joined.py`: a relationship path as a join on its key, a list as the list child's lateral expansion (reusing list-children emission), row identity per spec, dialect capability; verify the joined-relation execution tests on every in-process engine and the Tier-1 live suites.

## 6. Printer (`slayer/lang/printer.py`)

- [x] 6.1 Print joined populations and `UNNEST` operands as `FROM`; window-reading filters, and aggregate filters beside a window over aggregates, as `QUALIFY`; drop DEV-2572 from the round-trip exemptions; verify the `lang/printer` tests and a clean harvest.

## 7. Docs and gates

- [x] 7.1 Update `docs/interfaces/slayer-sql.md` (Measures, Relations, PER / WITH FILL / EXCLUDING / QUALIFY / UNNEST, Conformances table, Extensions, "Not supported yet") and the joined-relation docs for the `unnest` operand; verify `tests/test_doc_examples.py` and every page linked in `zensical.toml`.
- [x] 7.2 Run the local test scope, `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors) and the enforcement bundle (`la-arch-check`, `npx -y likec4@1.47.0 validate architecture`); verify all green.
