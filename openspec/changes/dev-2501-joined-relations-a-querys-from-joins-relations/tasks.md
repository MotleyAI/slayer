## 1. Preparation

- [x] 1.1 Merge `origin/main`; if DEV-2502 has landed, merge it and re-base the shared deltas (design Risks) — present the exact spec diff for approval; verify `openspec validate dev-2501-joined-relations-a-querys-from-joins-relations --strict` passes
- [x] 1.2 Re-vendor upstream `main`: full `scripts/ossie_schema_drift.py --vendor <checkout>` if DEV-2463 is on `main`, else add a path filter to `--vendor` and vendor `compliance/query/` and `core-spec/relational_semantics.md` only; verify the drift check reports no drift in `compliance/query/` or `core-spec/relational_semantics.md` and the provenance lists 37 query scripts
- [x] 1.3 Land the approved harness edits verbatim (design decisions 5 and 6) in `architecture/semantics.arc42.md`; verify `poetry run la-arch-check` passes

## 2. Tests first (pr-tests)

- [x] 2.1 `tests/test_dev2501_joined_relations.py`: every scenario of `queries/joined-relations` and `queries/population`, native, on SQLite and DuckDB; verify each fails for the missing feature, not a fixture error
- [x] 2.2 Multi-stage carried-measure tests (`queries/multi-stage` › A raw-row stage carries its population's measures), nested stages and joins included (design decision 21)
- [x] 2.3 SLayer SQL tests for every scenario of the `lang/*` deltas, `METRIC`, the `TO MEASURE` deprecation and refusal, and each correlated-subquery form (design decisions 23 and 24)
- [x] 2.4 Gate harness: the case reader reads `modelInline` and `> error:` cases; remove the `JOINED_RELATIONS` strict xfails from every `b*` case and from Appendix A.2–A.7 (A.3 included); move `_REGION_METRICS` to `METRIC` (approval asked: an existing test aligned with the plan)
- [x] 2.5 Extend the DEV-2400 differential check's generator to join types, non-equality predicates and groupings; verify it runs on DuckDB
- [x] 2.6 Postgres (`pytest-postgresql`) runs of the native join-type matrix; verify they are collected by the unit suite

## 3. Grammar and IR

- [x] 3.1 `core.syntax`: `NATURAL`, `USING`, parenthesised joins, `METRIC(…)`; verify the statement-grammar tests and the existing expression suite pass
- [x] 3.2 `core.query`: `JoinedRelation` / `RelationJoin`, construction refusals, classification before the legacy root-extension conversion, JSON schema; verify the population and construction tests pass
- [x] 3.3 Save-time checks for a stored query with a joined population (system principle 11); verify the save-refusal tests pass

## 4. Binding and planning

- [x] 4.1 Anchor alias-qualified references at the joined relation (Principle 1); bare-metric resolution across aliases; extensions applied to every alias; verify the reference tests pass
- [x] 4.2 Planned joined relation: operands through the relation door, identity columns and presence markers, keyless numbering once per statement; verify the raw-row and plain-aggregate tests pass
- [x] 4.3 Alias-measure producers over the joined relation's filtered rows (design decisions 18–20); verify the per-join-type, joint-filter, empty-group and closure tests pass
- [x] 4.4 Stage operands (grouped, raw-row) and raw-row stages carrying measures through identity edges (decision 21); replace DEV-1768's re-definition in `slayer/lang/lower.py`; verify the stage and limited-subquery tests pass
- [x] 4.5 Session row-level policy and dataset filters under self-joins; verify the policy tests pass

## 5. SQL emission and dialects

- [x] 5.1 Emit every join type with its predicate as sqlglot AST; verify the SQLite, DuckDB and Postgres matrices pass
- [ ] 5.2 Per-dialect join support and emulation in `slayer/sql/dialects/` (`FULL` on MySQL and BigQuery non-equality, ClickHouse NULL padding and non-equality `ON`, older SQLite), each probed on its database; verify the dialect emission tests pass and the nightly gate is green or each refusal is typed and listed

## 6. SLayer SQL lowering

- [x] 6.1 Lower `FROM` trees, `USING`/`NATURAL` merged columns, ambiguity errors, `ON` measure refusals (R1), `e01`; verify the `lang/relations` and `lang/query-results` tests pass
- [x] 6.2 `METRIC` definitions (over joins included), `TO MEASURE` deprecation under `slayer` and refusal under `ossie-l2`; verify the `lang/measures` and `lang/conformance` tests pass
- [x] 6.3 Decorrelate the correlated forms DEV-2502 refuses and lift its refusal (after DEV-2502 is merged); verify each correlated-subquery scenario passes (design decisions 23 and 24)
- [x] 6.5 Lower a `SELECT` without `FROM` as a one-row relation, natively a stage of constant dimensions over the unit (design decision 26); verify `join_without_measures` .3, .5, .6 and the `lang/statements` › A SELECT without FROM is one row scenarios pass
- [x] 6.6 A restricted raw-row stage's carried measures count only its rows (design decision 25, semantics Axiom 14); verify `test_a_row_limited_measure_reading_another_dataset` passes
- [x] 6.4 Run the query-case gate and the appendix on SQLite and DuckDB under both conformances; verify every case passes or is the declared DEV-2502 expected failure

## 7. Docs and finish

- [x] 7.1 `docs/interfaces/slayer-sql.md` (joins, `METRIC`, the deprecation), `docs/concepts/queries.md` (joined population, the two counting rules), the agent help memory on queries, `docs/interfaces/ossie-compliance.md` (per-database refusals); verify the docs build and anchor guard pass
- [x] 7.2 Enforcement bundle: `poetry run la-arch-check`, `npx -y likec4@1.47.0 validate architecture`, `poetry run basedpyright`, `poetry run ruff check slayer/ tests/`; verify each passes
