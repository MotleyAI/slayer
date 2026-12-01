## 1. Base

- [x] 1.1 Merge `origin/main` if DEV-1768 (#689) has landed there, else `origin/egor/dev-1768-investigate-a-deep-sql-interface-for-slayer` (commit local changes first, merge, never rebase; the merge message quotes the ref); run `poetry install -E all`; verify `poetry run python -c "from slayer.engine.query_engine import SlayerQueryEngine; SlayerQueryEngine.execute_slayer_sql"` succeeds and `poetry run pytest tests/test_ossie_query_cases.py -q` passes. If any harness name in design.md "Context" was renamed, follow it; if behaviour changed, STOP and ask

## 2. Tests first (pr-tests stage)

- [x] 2.1 Gate modules: in `tests/test_ossie_gate.py` and `tests/integration/test_integration_ossie_gate.py` add the scott engine fixture and `test_query_case` (every discovered case × both conformances, `mark_cell` from `QUERY_CASE_STATES`), and assert the query-case declarations in `tests/test_ossie_gate.py`; verify they fail only for the missing declarations and seed
- [x] 2.2 `tests/test_ossie_query_cases.py`: remove the run and the A.1 test (they move), rewrite `test_the_pass_list_is_the_eleven_cases` and `test_every_other_case_names_the_change_it_waits_for` over `QUERY_CASE_STATES` with the same assertions (approved in the plan); verify reader and comparison tests still pass
- [x] 2.3 Seed read-back: the scott and Appendix A tables are among `seeded_tables()`; verify `test_every_fixture_table_reads_back` fails for them only
- [x] 2.4 `tests/test_ossie_l2_differential.py`: reference self-tests on DuckDB (one-row empty grand total for `COUNT`, `SUM`, `AVG`; `bonus`'s two JONES rows counted as two; a DuckDB-only table with a NULL key column counted; self-join sides independent; NULL-bearing two-column groups; closure domain from a field-only grouped query), the approximate flag on a renamed average and a mixed expression, every scenario of "Generated queries match the reference strategy", and the run on SQLite and DuckDB under both conformances (joined families strict xfail on DEV-2501); add the server run to the integration module; verify each fails for the missing generator, not a fixture error
- [x] 2.5 `tests/test_ossie_l2_appendix.py`: the fixture data (an order with several items, a region with sales and no tickets, an order with a NULL `state_id`), the model with `total_quantity`, `total_revenue`, `total_sales`, `ticket_count`, hand-computed exact rows for A.1–A.7 (A.6 both queries; A.7 alone and joined to `orders`; total orders where order is asserted), the stated-rows-equal-reference test, and the run on SQLite and DuckDB under both conformances with A.1 passing and the rest strict xfail (A.3 naming DEV-2501 and DEV-2502); add the server run to the integration module; verify the hand rows are right by computing them by hand in the test's docstring table, and that tests fail for the missing helpers only
- [x] 2.6 `tests/test_dev2220_compliance_page.py`: Layer 2 counts per database equal `QUERY_CASE_STATES`, the planned and refused sets include Layer 2's cases, examples, join families and open claim conditions, and the Layer 2 claim holds iff every Layer 2 cell passes and no condition is open; verify they fail against the current page
- [x] 2.7 Codex review of the tests against the plan; fold in or log each finding in design.md (with the user's OK)

## 3. Implementation

- [ ] 3.1 Seed: `gate_tables()` gains the scott tables (corpus root) and the Appendix A tables; fix `query_fixture`'s docstring; verify 2.3 passes on SQLite and DuckDB
- [ ] 3.2 Declarations: `QUERY_CASE_STATES` replaces `QUERY_PASSES` / `query_case_gap` in `tests/_ossie_gate_suite.py`, with `query_case_state`; verify 2.1 and 2.2 pass on SQLite and DuckDB
- [ ] 3.3 Generator `tests/_ossie_l2_differential.py` (Pydantic models, fixed enumeration, §9 reference with presence columns, per-occurrence key grouping, one-row spine, null-safe correlation per grouping expression, approximate flags, closure groups, measures from the model document); verify 2.4 passes on SQLite and DuckDB
- [ ] 3.4 Appendix helpers `tests/_ossie_l2_appendix.py` (tables, model, examples, reference SQL, states); verify 2.5 passes on SQLite and DuckDB
- [ ] 3.5 Run the integration module on Postgres locally (`SLAYER_GATE_ENGINES=postgres`), then MySQL, ClickHouse and Trino through testcontainers, SQL Server if ODBC Driver 18 is present, Snowflake and BigQuery if credentials are present; a failure caused by a SLayer bug, or a construct a database lacks, is a STOP-and-ask with the evidence; verify every cell matches its declaration
- [ ] 3.6 `.github/workflows/ossie-compliance.yml`: the weekly in-process pytest list adds `tests/test_ossie_query_cases.py`, `tests/test_ossie_l2_differential.py`, `tests/test_ossie_l2_appendix.py`; verify the YAML parses and the list names existing files
- [ ] 3.7 `docs/interfaces/ossie-compliance.md`: the Layer 2 section (what runs, per-database counts table, planned and refused rows, the two open claim conditions, link to the SLayer SQL page; no tracker issues) and the summary row; verify 2.6 passes and `tests/test_docs_guards.py` passes

## 4. Finish

- [ ] 4.1 Run the local test scope (`la-affected-tests --base <PR base>` plus the gate, page, corpus and case-script tests); verify all pass and every strict xfail still fails
- [ ] 4.2 Run `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors against the baseline) and the enforcement bundle; verify all pass
- [ ] 4.3 After the PR is open, dispatch `ossie-compliance.yml` with `corpus: vendored` on the branch, and once with `corpus: upstream`; verify every server engine passes and a red weekly run is explained by upstream's movement only
