## 0. Sequencing

- [ ] 0.1 Before the live suite or the gate is expected green: DEV-2654 and DEV-2620 are merged into `main` (their own PRs) and this branch has merged `origin/main`; verify with `git log origin/main` naming both merges and `git merge-base --is-ancestor`.

## 1. One Tier-1 set in the tests

- [ ] 1.1 Add `"oracle"` to `SERVER` / `TIER1` (and `DISPLAY`, `INT_BOOLEANS` as applicable) in `tests/_ossie_gate.py`; update `test_dev2120_library_matrix.py`'s shape assertion and `tests/test_set_operation_emulation.py`'s partition; verify both pass.
- [ ] 1.2 Replace every hard-coded Tier-1 copy with an import of `TIER1`: `tests/_dev2000_emission_fixtures.py`, `tests/_dev1965_fixtures.py`, `tests/test_dev1934_formula_agg.py`, `tests/dialects/test_dev1753_scalar_emission.py`, `test_dev2015_spine_emission.py`, `test_dev1737_date_add_parity.py`, `test_date_functions.py`, `test_time_points_emission.py`, `test_dev2018_bucket_emission.py`, `test_dev2458_emission.py`, `tests/dialects/test_dev2210_filtered_dataset_emission.py` (`DIALECTS`), `tests/test_dev1753_last_four_scalars.py` (four copies), `tests/test_quoted_aggregation_placeholders.py`, `tests/test_dev1744_value_expr.py` (the Tier-1 list near line 1846), `tests/test_law_one_thread_per_connection.py` (`TIER1_TYPES`, as datasource types), and an Oracle entry in `tests/test_dev1686_reserved_word_identifiers.py` `_QUOTE_CHAR`; verify by grep that no Tier-1 list literal remains outside `tests/_ossie_gate.py`.
- [ ] 1.3 Move Oracle out of the Tier-2 pins: `TIER2` in `tests/test_dev2169_dialect_library_support.py` (keep it in `NO_LIST`, now by an explicit `"oracle"`; drop it from the Tier-2 registry literal near line 260), `TIER2_CASTS` in `tests/dialects/test_time_of_day_emission.py`, the Oracle cases of `tests/dialects/test_default_tier2.py`, `_UNSUPPORTED`; ask the user before changing any test's logic beyond moving Oracle between these lists.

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
- [ ] 3.9 Floating-point ties per design decision 17 (`build_round` for floating input with `BINARY_DOUBLE` literals); verify the round-tie columns of the library matrix and the Layer 1 tie rows on Oracle, `round(2.5)` = 3 and `round(0.125, 2)` = 0.13 over `BINARY_DOUBLE`.
- [ ] 3.10 Names holding `"` per design decision 18 (`encode_names` encoding `"` only); verify the odd-names compile test (`tests/test_ossie_gate_compile.py`) on Oracle and the odd-names gate case live.
- [ ] 3.11 Exact decimals per design decision 19: verify `tests/test_exact_decimals.py`, `tests/test_exact_decimals_rendering.py` and the cast / quotient scenarios on Oracle emission (`NUMBER(38, 9)`).
- [ ] 3.12 ISO `DAYOFWEEK` per design decision 20; verify `dayofweek_iso` and the Layer 1 `DAYOFWEEK` row on Oracle under a non-ISO `NLS_TERRITORY`.

## 4. Database access and ingestion

- [ ] 4.1 Statement timeout per design decision 10 (`client_side_timeout`, `cancel_statement`, `abort_connection`); verify the "Oracle timeout is enforced by the client" scenario on the sync and async paths on 21c / 23ai and the 18c discard scenario.
- [ ] 4.2 Type map per design decision 11 for ingestion, drift, the column-type probe and decoding: SQLAlchemy's oracledb output type handler kept (no handler of SLayer's own), Oracle's `decimal_cells` turning a whole-valued `Decimal` cell fetched as `int` into a `Decimal`; verify ingestion, drift, probe and decimal-precision tests on Oracle, and that `SUM` of a `Decimal` totalling a whole number returns a `Decimal`.
- [ ] 4.3 Dotted schemas: verify the dotted-schema ingestion and client-contract scenarios on Oracle (a user named `"sales.v1"`).

## 5. Live suite

- [ ] 5.1 Give every shared live-check module an `oracle` entry (seed statements, DDL types, literals): `_cast_fixtures`, `_dev1737_fixtures`, `_dev2458_matrix`, `_dev2120_fixtures`, `_dev2137_fixtures` / `_list_mixed_numbers` and `_array_agg_fixtures` (refusal mode, `ARRAY_AGG` naming `collect(x)`), `_exact_decimal_fixtures` (columns and an `INSERT ALL` seed per design decision 21), `_dev2457_matrix` / `_dev2457_fixtures`, `_dev2015_server`, `_dev2018_fixtures`, `_consecutive_periods_calendar`, `_one_request`, `_json_cells`, `_reserved_alias_probe`, `_dotted_schema`; text cells compare `''` equal to NULL on Oracle only. Write against main's current names (`source=` / `source_table()`, `filters`, the dataset's `primary_key=[…]`).
- [ ] 5.2 Rebuild `tests/integration/test_integration_oracle.py`: fixture over `gvenzl/oracle-xe:18-slim-faststart`, `gvenzl/oracle-xe:21-slim`, `gvenzl/oracle-free:23-slim-faststart`, skipping through `skip_unavailable`; every Trino-suite class through the shared checks (the exact-decimals class included); Oracle's own time-of-day, statement-timeout and 18c version-gate classes; the existing read-only and schema tests kept; verify locally on all three images (Docker).
- [ ] 5.3 `.github/workflows/integration-oracle.yml`: one job per image, `SLAYER_REQUIRE_LIVE_ENV=1`, raised timeout, nightly and by hand only; update `.github/workflows/README.md` (its invariant names only key-gated workflows as setting `SLAYER_REQUIRE_LIVE_ENV`) and give Oracle its own assertions in `tests/test_ci_workflows.py`, not a `KEY_GATED_SUITES` entry (that test asserts a key gate and a record job); verify `tests/test_ci_workflows.py` passes.

## 6. Ossie gate

- [ ] 6.1 Oracle provider in `tests/integration/_ossie_gate_servers.py` (`server_provider`), started per release; Oracle entries in `tests/_ossie_gate_fixtures.py` `TYPES` (all kinds, `DECIMAL` included), `literal()`, `schema_statements` / `table_statements`, integer booleans before 23ai and the `INSERT ALL` seed of design decision 21, covering every fixture `fixture_inventory()` yields (`history`, `LEDGER` and `ODD_ORDERS` included); verify every fixture table reads back on each release.
- [ ] 6.2 Oracle's cell declarations: one `oracle` entry with one state per cell (design decision 14), every wide-table, query-case and exact-aggregates cell pass; `SLAYER_GATE_ORACLE_RELEASE` selects the release the provider starts (unset: 23ai; an unknown value fails), the provider reports it, and `INT_BOOLEANS` is keyed by engine and release (integer booleans on Oracle only before 23ai); a release whose result differs from the declaration fails; verify the completeness check, `pin_gap_problems`, the exact-aggregates-everywhere test, the release selection (each value, unset, unknown) and boolean normalisation per release.
- [ ] 6.3 Add `oracle` to the server matrix of `.github/workflows/ossie-compliance.yml`, one entry per release setting `SLAYER_GATE_ORACLE_RELEASE`, and Oracle to `.github/actions/engine-setup/action.yml`; verify `tests/test_ossie_compliance_workflow.py` (asserting the three Oracle entries) and the full gate locally on each release.
- [ ] 6.4 `docs/interfaces/ossie-compliance.md`: Oracle in the three "Certified on" cells and both per-database count tables, the release sentence (18c, 21c, 23ai, as the ClickHouse server sentence), "all ten", and the `''` rule; verify `tests/test_dev2220_compliance_page.py`.

## 7. Docs

- [ ] 7.1 `docs/database-support.md`: Oracle in the Tier-1 table; out of the Tier-2 sentences; its library column; time-of-day, window, aggregation and `percentile_disc` tables; an "Oracle caveats" section (releases tested, 18c as 19c's stand-in, version gates, `''` is NULL, `DATE` holds a time of day, timeouts and the dropped connection before 21c, lists and `ARRAY_AGG` refused); Oracle beside Trino and SQL Server in the Exact decimals section's precision sentence; verify the docs-table test. Any new test module that reads `docs/` is listed in `DOCS_READERS` (`scripts/expensive_ci_gate.py`).
- [ ] 7.2 `docs/configuration/datasources.md` (the smoke-test sentence, releases) and `docs/getting-started/index.md` (support table); verify `tests/test_doc_examples.py`.

## 8. Finish

- [ ] 8.1 Run the enforcement bundle (`la-arch-check`, `npx -y likec4@1.47.0 validate architecture`, `poetry run basedpyright` against its baseline) and `poetry run ruff check slayer/ tests/`; all green.
