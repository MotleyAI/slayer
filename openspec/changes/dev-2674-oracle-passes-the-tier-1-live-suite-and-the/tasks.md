## 0. Sequencing

- [ ] 0.1 Before the live suite or the gate is expected green: DEV-2654 and DEV-2620 are merged into `main` (their own PRs) and this branch has merged `origin/main`; verify with `git log origin/main` naming both merges and `git merge-base --is-ancestor`.

## 1. One Tier-1 set in the tests

- [ ] 1.1 Add `"oracle"` to `SERVER` / `TIER1` (and `DISPLAY`, `INT_BOOLEANS` as applicable) in `tests/_ossie_gate.py`; update `test_dev2120_library_matrix.py`'s shape assertion and `tests/test_set_operation_emulation.py`'s partition; verify both pass.
- [ ] 1.2 Replace every hard-coded Tier-1 copy with an import of `TIER1`: `tests/_dev2000_emission_fixtures.py`, `tests/_dev1965_fixtures.py`, `tests/test_dev1934_formula_agg.py`, `tests/dialects/test_dev1753_scalar_emission.py`, `test_dev2015_spine_emission.py`, `test_dev1737_date_add_parity.py`, `test_date_functions.py`, `test_time_points_emission.py`, `test_dev2018_bucket_emission.py`, `test_dev2458_emission.py`; verify by grep that no Tier-1 list literal remains outside `tests/_ossie_gate.py`.
- [ ] 1.3 Move Oracle out of the Tier-2 pins: `TIER2` in `tests/test_dev2169_dialect_library_support.py` (keep it in `NO_LIST`), `TIER2_CASTS` in `tests/dialects/test_time_of_day_emission.py`, the Oracle cases of `tests/dialects/test_default_tier2.py`, `_UNSUPPORTED`; ask the user before changing any test's logic beyond moving Oracle between these lists.

## 2. Version reading

- [ ] 2.1 Oracle `server_profile_sql` / `parse_server_profile` reading the major release once per connection (database §3.5); unit tests pin 18 / 21 / 23 / unknown, and a one-request-per-statement test covers Oracle.
- [ ] 2.2 Release gates as design decision 2 lists; emission tests per release (18, 21, 23, unknown) for each gated construct.

## 3. Oracle dialect

- [ ] 3.1 Portable library: `library_functions = PORTABLE_LIBRARY` minus nothing; translations per design decision 7 (`TRY_CAST` with the exact integer-family rules, `ascii` / `chr` on code points, `cbrt`, `split_part`, `ilike`, `json_value`); the regex translator (class expansion inside and outside brackets, `.` matches newline, whole-string anchors); `regexp_count` of an empty-matching pattern refused. Verify with the library matrix on Oracle emission and the docs-table test.
- [ ] 3.2 Empty string: `||` NULL-propagating wrap; `concat` / `concat_ws` skip NULLs; verify the "Oracle has no empty string" scenarios in emission tests and live.
- [ ] 3.3 Time of day per design decision 5 (literal, casts with `HH:MM` padding, `TRY_CAST`, timestamp-to-time, time-to-text, `current_time`, parts, strict result decoding); verify with `tests/dialects/test_time_of_day_emission.py` on Oracle and the live time-of-day class.
- [ ] 3.4 Dates per design decision 8 (`TRUNC` masks cast back to `TIMESTAMP`, second truncation without rounding, `ADD_MONTHS`, exact epoch / `date_diff` / `date_part`); verify with the date-function matrix on Oracle and the "Oracle month ends and seconds" scenario.
- [ ] 3.5 Zones per design decision 8 (`convert_zone`, `instant_literal`, `SYS_EXTRACT_UTC` reads, DST by the Postgres rule through UTC offsets, never `FROM_TZ` of a skipped wall time); verify the time-zone scenarios live on all three releases.
- [ ] 3.6 Booleans per design decision 3; verify emission per release and the live boolean checks.
- [ ] 3.7 Aggregates and windows per design decision 9 (constant order key for orderless ranking/offset windows, `PARTITION BY`-only holistic windows, release-gated `GROUPS` / `EXCLUDE`); verify the window matrix and the new Oracle window scenarios.
- [ ] 3.8 Reserved words: run the reserved-alias probe with Oracle added to `tests/_reserved_alias_probe.py`; add the failing words to `slayer/sql/reserved_keywords.py`; verify the probe reports no unquoted-alias failure on Oracle.

## 4. Database access and ingestion

- [ ] 4.1 Statement timeout per design decision 10 (`client_side_timeout`, `cancel_statement`, `abort_connection`); verify the "Oracle timeout is enforced by the client" scenario on the sync and async paths on 21c / 23ai and the 18c discard scenario.
- [ ] 4.2 Type map per design decision 11 for ingestion, drift, the column-type probe and decoding, with a per-connection output type handler for exact `NUMBER`s; verify ingestion, drift, probe and decimal-precision tests on Oracle.
- [ ] 4.3 Dotted schemas: verify the dotted-schema ingestion and client-contract scenarios on Oracle (a user named `"sales.v1"`).

## 5. Live suite

- [ ] 5.1 Give every shared live-check module an `oracle` entry (seed statements, DDL types, literals): `_cast_fixtures`, `_dev1737_fixtures`, `_dev2458_matrix`, `_dev2120_fixtures`, `_dev2137_fixtures` / `_list_mixed_numbers` (refusal mode), `_dev2457_matrix` / `_dev2457_fixtures`, `_dev2015_server`, `_dev2018_fixtures`, `_consecutive_periods_calendar`, `_one_request`, `_json_cells`, `_reserved_alias_probe`, `_dotted_schema`; text cells compare `''` equal to NULL on Oracle only.
- [ ] 5.2 Rebuild `tests/integration/test_integration_oracle.py`: fixture over `gvenzl/oracle-xe:18-slim-faststart`, `gvenzl/oracle-xe:21-slim`, `gvenzl/oracle-free:23-slim-faststart`, skipping through `skip_unavailable`; every Trino-suite class through the shared checks; Oracle's own time-of-day, statement-timeout and 18c version-gate classes; the existing read-only and schema tests kept; verify locally on all three images (Docker).
- [ ] 5.3 `.github/workflows/integration-oracle.yml`: one job per image, `SLAYER_REQUIRE_LIVE_ENV=1`, raised timeout, nightly and by hand only; update `tests/test_ci_workflows.py` and `.github/workflows/README.md`; verify `tests/test_ci_workflows.py` passes.

## 6. Ossie gate

- [ ] 6.1 Oracle provider in `tests/integration/_ossie_gate_servers.py` per release; DDL types, literals and integer booleans before 23ai in `tests/_ossie_gate_fixtures.py`; verify every fixture table reads back on each release.
- [ ] 6.2 Release-keyed cell declarations for Oracle (each release its own database); `declaration_problems` requires one state per Oracle release; verify the completeness check.
- [ ] 6.3 Add `oracle` to the server matrix of `.github/workflows/ossie-compliance.yml`; verify the full gate passes locally on each release.
- [ ] 6.4 `docs/interfaces/ossie-compliance.md`: databases (each Oracle release) and the `''` rule; verify `tests/test_dev2220_compliance_page.py`.

## 7. Docs

- [ ] 7.1 `docs/database-support.md`: Oracle in the Tier-1 table; out of the Tier-2 sentences; its library column; time-of-day, window, aggregation and `percentile_disc` tables; an "Oracle caveats" section (releases tested, 18c as 19c's stand-in, version gates, `''` is NULL, `DATE` holds a time of day, timeouts and the dropped connection before 21c, lists refused); verify the docs-table test.
- [ ] 7.2 `docs/configuration/datasources.md` (the smoke-test sentence, releases) and `docs/getting-started/index.md` (support table); verify `tests/test_doc_examples.py`.

## 8. Finish

- [ ] 8.1 Run the enforcement bundle (`la-arch-check`, `npx -y likec4@1.47.0 validate architecture`, `poetry run basedpyright` against its baseline) and `poetry run ruff check slayer/ tests/`; all green.
