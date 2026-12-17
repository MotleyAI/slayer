## 1. Tests (failing first)

- [x] 1.1 Create `tests/test_ordered_transforms.py` with the size seed and the Pareto seed, and one executed-value test per scenario of "Ordered transforms take an explicit order and series", on SQLite and DuckDB; verify each fails for the missing `order_by=` support
- [x] 1.2 Add the scenarios of "A calendar order keeps the time-axis behaviour" on the existing `monthly` and customer-1 fixtures (reuse them, do not copy the rows); verify the equality-with-no-`order_by=` tests fail only on the unsupported keyword
- [x] 1.3 Add the scenarios of "A general order steps over cells": all seven transforms, a descending key, NULL placement, the field filter, the measure filter, the extraction key, the `time_shift` unit refusal
- [x] 1.4 Add the scenarios of "An explicit order is accepted in every transform position": filter, order key, aggregation source, nested transform, mixed-grain operand, stored metric through engine and storage backend with its canonical text
- [x] 1.5 Add Mode B reader / writer tests: `order_by=` single item and list, each direction and NULL placement, round trip of canonical text, `order_by=` refused on the rank family and on an aggregation
- [x] 1.6 Add key-identity tests: omitted `partition_by` and `partition_by=[]` are distinct keys; items differing only in direction or NULL placement are distinct; a transform writing neither equals today's key
- [x] 1.7 Add golden SQL cases for the seven transforms under a general order on the golden dialect set; verify the existing transform goldens are untouched
- [x] 1.8 Add the Tier-1 cases (cell streak, Pareto running total) to the PostgreSQL, MySQL, ClickHouse and SQL Server integration files
- [x] 1.9 Update the tests pinning the modified requirements: the no-time-dimension message now names `order_by=`; `cumsum(x, order_by=…)` no longer raises "'order_by' is not a parameter of cumsum()"

## 2. Syntax and keys

- [x] 2.1 Read and write `order_by=` on the seven transforms through the existing order-item node; verify 1.5 passes
- [x] 2.2 Give the transform key a canonical order and a written-or-not partition (design.md Decision 13); verify 1.6 passes and `trmv-typecheck` shows no new errors
- [x] 2.3 Migrate the existing tests that construct `TransformKey(…, time_key=…)` or read `.time_key` to the new key shape, changing only the spelling of the key, never what a test asserts (user-approved); find them by grepping `tests/` for `time_key`; verify each migrated file passes

## 3. Semantics and SQL

- [x] 3.1 Bind and validate order and partition keys by the measure-level window rule; raise the typed errors for an undetermined key and a one-cell series; verify the refusal tests of 1.1 pass
- [x] 3.2 Classify each ordered transform as calendar, several-cells or general at plan time; raise the two-remedy error for the calendar-stepped transforms; verify 1.2 passes
- [x] 3.3 Lower a general order through the measure-level window path, implicit tie-break keys included, and `consecutive_periods` over cells; verify 1.3, 1.4 and 1.7 pass
- [x] 3.4 Let `order_by=` select the axis among several time dimensions; add `order_by=` to the transform no-time-dimension error; verify 1.2 and 1.9 pass
- [x] 3.5 Save-time check of a stored metric writing `order_by=` / `partition_by=`; verify the stored-metric test of 1.4 passes

## 4. Architecture and docs

- [x] 4.1 Replace Axiom 11.3 in `architecture/semantics.arc42.md` with the wording of design.md Decision 9, verbatim; verify `poetry run la-arch-check` passes
- [x] 4.2 `slayer/memories/help_content/04_transforms.md`: replace "Every transform except the rank family … needs a time dimension" and "`partition_by=` is accepted on the rank family only; other transforms partition by the query's dimensions" with the order and series rules, and add the Pareto query; verify the help-content tests pass
- [x] 4.3 `docs/concepts/expressions.md`: the Pareto question ("how many customers account for 80% of last year's revenue?") as a worked example with `cumsum(…, order_by=…, partition_by=[])`, beside the existing `SUM … OVER` example; update the transform table rows; `docs/concepts/time.md` and the MCP / GraphQL reference text where they say a transform needs a time dimension; verify by grepping `docs/` for "needs a time dimension"
- [ ] 4.4 Draft the reply for GitHub #578 (the `order_by=` spelling with SQL order items, and the `OVER` form that works on released versions) and show it to the user; post only on the user's go-ahead

## 5. Gates

- [x] 5.1 Run the local test scope (`la-affected-tests --base main` plus the goldens) and verify it passes
- [x] 5.2 Run `poetry run ruff check slayer/ tests/`, `poetry run basedpyright`, `poetry run la-arch-check` and `npx -y likec4@1.47.0 validate architecture`; verify all pass
