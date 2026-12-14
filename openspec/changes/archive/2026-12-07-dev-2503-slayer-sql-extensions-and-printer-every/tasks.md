## 1. Prerequisites

- [x] 1.1 Branch at `origin/main` `bc8837118` (DEV-1768 merged as #689); verify `openspec/specs/lang/` holds its eight groups and `poetry run python -c "import slayer.lang"` succeeds
- [x] 1.2 Add `hypothesis` to `[tool.poetry.group.dev.dependencies]` and run `poetry lock` and `poetry install -E all`; verify `poetry run python -c "import hypothesis"` succeeds

## 2. Tests first (pr-tests stage)

- [x] 2.1 Write tests for every scenario of `lang/extensions`, `lang/statements`, `lang/relations`, `lang/conformance`, `lang/query-results`, `lang/printer` and `queries/date-range`, on SQLite and DuckDB where rows are returned, refusals checked to read no database; verify each fails for the missing feature, not for a fixture error
- [x] 2.2 Grammar edge tests (decision 23): `SELECT x AS "with" WITH (…)`; a bare alias `with` refused; last-item metadata followed by trailing settings; metadata on several items; a root-less statement's last `WITH (…)` read by its keys (item keys, settings keys, mixed, empty); malformed and misplaced parentheses; a test pinning the item and settings key sets disjoint; verify each fails for the missing feature
- [x] 2.3 Root-less tests (decision 19): inferred dimension-only, metric-only, mixed-dataset, literal-only (the native `NoRowSourceError`), literal plus dataset references; extension metric expressions (decision 21): shorthand, `sql` only, an `OSSIE`-only dialect entry, a foreign dialect plus `OSSIE`, `sql` plus dialects; grouping (decision 22): a metric with one time dimension, mixed dimensions and time dimensions, a custom granularity, several time dimensions; verify each fails for the missing feature
- [x] 2.4 The round-trip helper (design "Round-trip check") and its own tests: equal for the three filter shapes of `lang/printer`, unequal for an added alias, a different `NULLS` placement and a different stage name; verify the helper tests pass
- [x] 2.5 Printer golden tests, one per row of `lang/printer`'s canonical form, plus the parenthesised bare `with`; verify they fail for the missing printer
- [x] 2.6 Generative round trips with `hypothesis` over a DuckDB fixture catalog with relationships, a custom granularity and model-scoped metrics, covering every `SlayerQuery` field and decision 24's boundaries; a unit test round-tripping every docs query (`tests/_doc_examples.py`) and every golden-SQL fixture query; verify they fail for the missing printer
- [x] 2.7 The harvest plugin (env var; wraps `SlayerQueryEngine.execute`; round-trips each successful run with the helper; fails the session listing test ids) and `.github/workflows/` job running the unit suite with it, path-gated to `slayer/lang/**`, `slayer/core/syntax.py`, `slayer/core/query.py`, plus nightly on `main`; verify the plugin's own test (a deliberately unprintable stub fails the session) passes
- [x] 2.8 SQL Server emission test: `NULLS DEFAULT` and `nulls` unset emit the same `ORDER BY`, `NULLS LAST` a different one; verify it fails for the missing `NULLS DEFAULT`
- [x] 2.9 Present, for approval per file, every existing test that pins the old lowering (`_N` aliases, `sql_stage_N`, `nulls` set by an omitted placement in the converted query, a composed field-only CTE, the "no FROM" refusal under `slayer`) and the `tests/test_law_sql_built_as_ast.py` allowlist entry for the `core.syntax` renderer; align only the approved ones

## 3. Grammar (`core.syntax`)

- [x] 3.1 Statement tree nodes and grammar for `EXTEND` entries, item and trailing `WITH (…)`, `NULLS DEFAULT`, value literals; `with` ends an expression at depth 0; the key-directed reading of the last `WITH (…)`; verify the grammar scenarios and the whole existing expression and statement suites pass
- [x] 3.2 The one SLayer SQL renderer from a statement tree; verify a parse–render–parse of every statement in the `lang/*` scenarios gives an equal tree

## 4. Converter (`slayer.lang`)

- [x] 4.1 Native fallback for names no SQL scope resolves, and a `partition_by=` aggregate as a per-row value; verify `lang/relations` and `lang/conformance`
- [x] 4.2 Aliases only where written, synthesised on a native-key collision; the door relabels by native result keys; verify `lang/result-names` still passes and converted queries carry no `_N` alias
- [x] 4.3 Stages named by their CTEs, once, in `WITH` order, read or not; field-only CTEs as stages; verify `lang/query-results` and `lang/measures` still pass
- [x] 4.4 Order entries keep the written field and placement (`NULLS DEFAULT` unset); verify `lang/query-results`
- [x] 4.5 Trailing settings, item metadata, `WITH EXTEND`, root-less statements, `native_names`; the `ossie-l2` refusals of each; verify `lang/extensions` and `lang/conformance`
- [x] 4.6 An `ORDER BY` name two select items carry fails as ambiguous (decision 34); verify `lang/query-results`

## 5. Printer (`slayer.lang`)

- [x] 5.1 `to_slayer_sql` building the statement tree per `lang/printer` and rendering it through `core.syntax`; verify the golden tests
- [x] 5.2 Round trips: verify the generative, docs and golden-fixture round trips pass, and the harvest run over the local test scope reports no failure. If the contract proves a real struggle for some shape, STOP and re-evaluate with the user (decision 7) — never widen the comparison or skip the shape
- [x] 5.3 Fix every full-suite harvest failure outside the families DEV-2570–DEV-2573 track (decision 37); the harvest
  workflow runs report-only (`continue-on-error`) until those land; verify its JUnit report holds only those families

## 6. Architecture and docs

- [x] 6.1 Apply the approved wording of principles 4 and 8 to `architecture/system.arc42.md` (decision 8), verbatim; verify `poetry run la-arch-check` passes
- [x] 6.2 Extend `docs/interfaces/slayer-sql.md` with every extension and an example each, `native_names`, `NULLS DEFAULT`, root-less statements, the printer and its round-trip guarantee; examples as SQL text and query objects as JSON; verify `tests/test_doc_examples.py` passes

## 7. Finish

- [x] 7.1 Run the local test scope (`la-affected-tests --base main` plus the `lang` corpus, gate-harness, one-reader and law tests); verify all pass and every strict xfail still fails
- [x] 7.2 Run `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors against the baseline) and the enforcement bundle; verify all pass
