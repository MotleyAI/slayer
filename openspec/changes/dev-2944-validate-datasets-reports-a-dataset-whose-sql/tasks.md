## 1. Tests (pr-tests; in-process DuckDB/SQLite, unit — not `integration`)

- [x] 1.1 Bound-source function: block collapsed, block kept when its variable is defaulted, bare `{var}` bound from `query_variables`, list-valued default, and each unbindable case with its reason (undefaulted `{var}` outside a block, placeholder outside a literal position, default that is no literal); a dataset with `source_dataset_origin` comes back unbound; a source with no placeholder comes back as is. Verify each test fails before the function exists
- [x] 1.2 Drift: the `fx` optional-block scenario and the defaulted-`{var}` scenario give no entry (each must fail on main with a whole-dataset delete); dropped column under a block-bearing source; broken block-bearing source gets the entry its collapsed text gets (invalid SQL vs drift); two templates binding to one text share a trial and a third runs its own (count the trials)
- [x] 1.3 `source_not_checked`: undefaulted `{var}` gives one finding naming the variable and no delete; query-time attribution does not blame the dataset; CLI text line, JSON shape on engine/MCP/REST, `--force-clean --yes` leaves the dataset stored
- [x] 1.4 Ingest re-typing: a stale non-list field over a block-bearing source is re-typed, and `validate_datasets` reports the re-type finding before the re-ingest. `tests/test_drift_list_retype.py::test_re_ingest_skips_a_parameterized_model` (undefaulted `{min_id}`) stays as is and already matches the plan
- [x] 1.5 Save time: valid block-bearing source saves after a trial; broken one is refused; valid defaulted source saves; one broken under its defaults is refused; undefaulted `{var}` skips and saves
- [x] 1.6 Existing test contradicting the plan — ASK the user's approval to align it before editing: `tests/test_save_time_sql_validation.py::test_optional_block_placeholder_skipped_and_persists` asserts a block-only source (`SELECT id FROM orders {? WHERE status = {status} ?}`) skips the trial; under the plan it is trial-run bound. Check what that text binds to with no variables before proposing the aligned assertion; also re-read the class docstring at line ~206 ("parameterized datasets never trial-execute")
- [x] 1.7 Unknown types: an untyped field over a block-bearing source aggregates, with and without the variable passed
- [x] 1.8 Codex-review the tests against this change; verify every new test fails for the right reason

## 2. Bound source

- [x] 2.1 Add the bound-source function to `slayer/sql` (beside `bind_mode_a`), binding the source as `substitute_dataset_sql_surfaces` does (`bind_mode_a` over the list-coerced `query_variables`); result is a Pydantic model holding the bound text or the reason. Verify 1.1 passes

## 3. Drift

- [x] 3.1 Carry one bound-source result per dataset through `_sql_trials`, `_collect_sql_diffs`, `_live_columns_for_sql_dataset` and `_source_tables_resolve`; key trials (and `DriftSnapshot.sql_trials`) by bound text. Verify 1.2 passes
- [x] 3.2 Add the `source_not_checked` finding model with a `summary`; add it to `REPORT_ONLY_FINDINGS` and `DriftReportEntry`; emit it from explicit validation only. Add it to the CLI's `_FINDING_KINDS` and `_finding_line`. Verify 1.3 passes

## 4. Ingest, save, unknown types

- [x] 4.1 `ingestion._retype_sql_datasets` trial-runs the bound source and skips one that cannot be bound; the concurrent-edit re-read still compares the stored source. Verify 1.4 passes
- [x] 4.2 `query_engine.validate_sql_dataset_source` / `_trial_execute_sql_source` trial-run the bound source after the static checks; unbindable keeps the info-logged skip. Verify 1.5 and the aligned 1.6 pass
- [x] 4.3 `engine/unknown_types._probe` reads the bound source; unbindable returns as a probe that did not run. Verify 1.7 passes

## 5. Docs

- [x] 5.1 `docs/concepts/schema-drift.md` and `docs/examples/schema-drift.md`: parameterized sources and `source_not_checked`; grep `docs/` for "parameterized" / "not trial" and update the save-time note; verify each finding list in `docs/reference/` (cli, mcp, rest-api, python-client) names the new finding
- [x] 5.2 MCP `validate_datasets` description: add the finding's name only, within the surface-text budget; verify the MCP surface-text tests pass

## 6. Gates

- [x] 6.1 Run the local test scope (`la-affected-tests --base main`), `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs baseline), `la-arch-check`, and `openspec validate dev-2944-validate-datasets-reports-a-dataset-whose-sql --strict`; all green
