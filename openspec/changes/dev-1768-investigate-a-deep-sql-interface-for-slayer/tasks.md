## 1. Prerequisites

- [x] 1.1 Run `poetry install -E all` in this worktree (its `.venv` lacks `pyparsing`); verify `poetry run python -c "import slayer.core.syntax"` succeeds
- [x] 1.2 Merge `origin/main` once DEV-2420 and DEV-2463 have landed there (commit local changes first, merge, never rebase); verify a native query with filter `AGG(emp.emp_count) > 2` and no such metric selected runs on the scott model. If either has not landed, STOP and ask the user

## 2. Tests first (pr-tests stage)

- [x] 2.1 Vendor `compliance/query/*.ost` and `compliance/query/README.md` at the pinned commit: add `compliance/query/` to `MANAGED_DIRS` in `scripts/ossie_schema_drift.py`, run `--vendor` on a checkout of apache/ossie `c2980498`; verify provenance lists 35 scripts and the drift test passes
- [x] 2.2 Extend the one case-script reader (`tests/_ossie_case_scripts.py`) to `executeExpand` cases and scripts with several cases, failing closed; add the `scott` fixture (SQLite and DuckDB) to the gate harness; change `"scott"` to `"nosuch"` in `tests/test_ossie_gate_case_scripts.py::test_an_unknown_connect_name_is_refused`; verify reader tests pass
- [x] 2.3 Write the query-case run (`lang/compliance-cases`): pass list `a01`–`a08`, `a10`, `a13`, `a15` under both conformances, strict xfails for `a09`, `a11`, `a12`, `a14` and `b01`–`b20`, upstream's comparison rules, Appendix A.1; verify the pass-list tests fail only for the missing entry point
- [x] 2.4 Write tests for every scenario of `lang/statements`, `lang/relations`, `lang/measures`, `lang/conformance`, `lang/query-results`, `lang/result-names` and `lang/entry-point`, on SQLite and DuckDB where rows are returned; verify each fails for the missing feature, not for a fixture error
- [x] 2.5 Extend `tests/test_dev2172_one_mode_b_reader.py` and `tests/test_dev2187_one_reader_law.py` to statement text; add keyword-named-field regressions for native queries; verify the regressions pass on the current parser and the statement cases fail

## 3. Grammar (`core.syntax`)

- [x] 3.1 Add the statement tree nodes (Pydantic) and the statement grammar with contextual keywords, subqueries in `FROM` and in expressions, and one statement entry point; verify the `lang/statements` parsing scenarios pass and the whole existing expression suite passes unchanged
- [x] 3.2 Add the typed syntax error with position; verify the "text that is not a statement" scenarios

## 4. `slayer.lang`

- [x] 4.1 Create the package with the catalog model and resolver protocol; present the approved `model.c4` edit (design decision 12) and apply it, add `python.lang` to the `lang` entry's `touches` in `architecture/index.yaml` (the plan stage mapped the group to `python.core` and `python.engine` only, because the node did not exist yet), run `poetry run la-arch-diagrams`; verify `poetry run la-arch-check` passes
- [x] 4.2 Binder: relation, CTE, alias, column, ordinal and select-alias resolution in the orders of `lang/relations`; verify its scenarios
- [x] 4.3 Analysis: aggregated-or-not classification, the measure type, `AGG`, `GROUP BY ALL`, propagation, `TO MEASURE`, the refusals of `lang/measures` and the "unsupported yet" refusals of `lang/statements`; verify those scenarios
- [x] 4.4 Conformance: the `slayer` readings and the `ossie-l2` refusals, with the general Layer 1 expression check added to `core.ossie_conformance`; verify `lang/conformance`
- [x] 4.5 Lowering per design.md's table (composition, raw-row stages, grouped stage plus projection, filters per conjunct, `nulls` always set); verify `lang/query-results` and the pass-through scenarios of `lang/measures`
- [x] 4.6 Result naming and column order; verify `lang/result-names`

## 5. Entry point (`engine`)

- [x] 5.1 Implement the engine's catalog resolver and `execute_slayer_sql` with its sync twin, the conformance check, `dry_run`, `explain`, `variables`, `data_source`, and the response relabelling; verify `lang/entry-point` and that the eleven pass-list cases pass under both conformances on SQLite and DuckDB
- [x] 5.2 Add the typed errors to `core.errors` with the shared formatter, naming no tracker issue; verify each refusal scenario asserts its error class and that no database is read

## 6. Architecture and docs

- [x] 6.1 Apply the approved wording of principles 8 and 13 to `architecture/system.arc42.md` (design decisions 13 and 14), verbatim; verify `poetry run la-arch-check` passes
- [x] 6.2 Write `docs/interfaces/slayer-sql.md` (the language, both conformances, the `slayer` readings, what is not supported yet) and add it to the `nav` in `zensical.toml`; add `execute_slayer_sql` to `docs/getting-started/python.md`; verify `tests/test_doc_examples.py` passes

## 7. Finish

- [ ] 7.1 Run the local test scope (`la-affected-tests --base main` plus the corpus, gate-harness and one-reader tests); verify all pass and every strict xfail still fails
- [ ] 7.2 Run `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors against the baseline) and the enforcement bundle; verify all pass
