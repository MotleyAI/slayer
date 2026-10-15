## 0. Prerequisites

- [ ] 0.1 Merge DEV-2101 and DEV-2102 into this branch once each lands (merge, never rebase; first line `Merge branch '<ref>' …`); verify `core.syntax`, the pyparsing Mode-B grammar, `OrderItem.nulls` and `SlayerQuery.extensions` exist. Tests in stage 2 that need them stay red until then — do not stub them.

## 1. Architecture (each harness edit needs explicit user OK of the exact diff)

- [ ] 1.1 Propose and, once approved, add node `lang` (package `slayer.lang`, `specs ['lang']`) with arrows `lang → core`, `engine → lang`, `protocols → lang` to `architecture/model.c4`; verify `poetry run la-arch-check`
- [ ] 1.2 Propose and, once approved, add one `system.arc42.md` §3 principle (SLayer SQL is a concrete syntax of `SlayerQuery`; every SQL door uses the one converter; round-trip up to filter order and `date_range` ↔ filter) tagged `[target: DEV-1768]` (BI clause `[target: DEV-2103]`); flip to `enforced:` with the round-trip test id; verify `la-arch-check` and `la-arch-diagrams`

## 2. Statement grammar and model

- [ ] 2.1 `slayer/lang/statement.py` Pydantic statement model (clauses, verbatim slot strings, offsets); verify by its unit tests
- [ ] 2.2 `slayer/lang/grammar.py` pyparsing grammar per design §1–2 (WITH declarations, SELECT/DISTINCT, FROM / JOIN / subqueries, WHERE, GROUP BY incl. ordinal / ALL / `()`, HAVING, ORDER BY with NULLS, LIMIT / ALL / OFFSET, trailing and item `WITH (…)`); verify verbatim-slot and negative tests (misplaced `WITH`, columns named `model` / `extend` / `source` / `variables` / `with`)
- [ ] 2.3 Statement-parse `lru_cache` + a pytest-benchmark test on a 50-item / 3-CTE statement; verify it runs and records the timing

## 3. Lowering

- [ ] 3.1 `slayer/lang/resolver.py` protocol + engine storage-backed implementation (one storage pass, lazy dotted prefixes); verify resolver tests incl. FROM-less
- [ ] 3.2 FROM / stages / CTE / subquery / FROM-less / root-alias lowering; verify the spec scenarios for those requirements
- [ ] 3.3 Classification + grouping (GROUP BY text / alias / ordinal / ALL / `()`, DISTINCT, implicit grouping, hidden-grouping error, grained aggregate in GROUP BY, time dimensions incl. custom granularities); verify the scenario matrix
- [ ] 3.4 JOIN → `extensions` (owner of the `ON` left-hand columns, chains); verify scenarios
- [ ] 3.5 `IN (SELECT …)` → minted stage + INNER join; one-column / uncorrelated checks; `NOT IN` / scalar / correlated errors; verify scenarios incl. executed top-N values
- [ ] 3.6 WHERE / HAVING → `filters` (outer-paren rule, BETWEEN kept); trailing `WITH (…)` settings, variables, `name`; item metadata; verify scenarios
- [ ] 3.7 `EXTEND` / `MODEL` declarations covering every field in design §8; verify scenarios
- [ ] 3.8 Directive errors (set ops, `OVER`, RIGHT / FULL / comma / CROSS, `SELECT *`); verify each message names the construct and the idiom

## 4. Printer and round-trip

- [ ] 4.1 `slayer/lang/printer.py` `to_slayer_sql` per design §7–8; verify printer golden tests
- [ ] 4.2 Empty-list → `None` normalisation in `SlayerQuery`; run the full non-integration suite and fix fallout
- [ ] 4.3 Round-trip oracle (design §9) + corpus test over every query in tests and docs; verify green
- [ ] 4.4 Generative round-trip over the `SlayerQuery` schema (incl. extensions, inline models, variables, labels, stages); verify green
- [ ] 4.5 `date_range` ↔ filter equivalence matrix executed on DuckDB / SQLite (one point, open bounds, several time dimensions, transforms, `whole_periods_only`); verify identical rows

## 5. Naming and entry points

- [ ] 5.1 `slayer/lang/naming.py` SQL result names; verify scenarios
- [ ] 5.2 `engine.execute_slayer_sql(text, variables, dry_run, explain)` with runtime-variable override and SQL result naming; verify executed scenarios and SQL ↔ JSON result parity
- [ ] 5.3 Export `to_slayer_sql` from `slayer.lang`; verify import test

## 6. Docs and gates

- [ ] 6.1 New `docs/concepts/slayer-sql.md` (grammar, lowering, round-trip, examples) + `zensical.toml` nav; Python getting-started section; verify docs build and every example converts
- [ ] 6.2 Full non-integration suite, ruff, basedpyright (no new errors), `la-arch-check`, `openspec validate --strict`; all green
