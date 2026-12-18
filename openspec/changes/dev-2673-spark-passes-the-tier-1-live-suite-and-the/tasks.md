Notes for every stage:

- The live suite runs locally through testcontainers; `apache/spark:3.5.10` and `apache/spark:4.3.0`
  are already pulled. The driver is in the `spark` extra (`poetry install -E all`).
- A server fact not in design.md's probe table is probed before it is relied on: start the image with
  `SPARK_NO_DAEMONIZE=true /opt/spark/sbin/start-thriftserver.sh`, then
  `docker exec <c> /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000 --force=true -f <file>`.
- Expected values come from the shared Python oracles. A Spark-specific skip or expected failure is
  not allowed; a gap that looks unrelated is raised with the user.
- `TIER1` in `tests/_ossie_gate.py` is not touched here (DEV-2676).

## 1. Tests: unit and emission

- [x] 1.1 Align `tests/test_dev2169_dialect_library_support.py` per design decision 14 (`TIER2`, `EXPECTED`, `NO_LIST`, the layout check, the list-refusal suggestion text); verify the new Spark and Databricks expectations fail before the dialect work
- [x] 1.2 Align `tests/dialects/test_time_of_day_emission.py` (`TIER2_NO_CAST` is Databricks only) and add Spark text-time emission cases for the literal, the cast, each part, `current_time()` and a comparison; verify they fail first
- [x] 1.3 Add emission tests for the Spark family (Spark and Databricks): exact `median` / `percentile`, ranked `percentile_disc` over a date and text, `percentile_approx`, `DATE_TRUNC` buckets at every granularity, ISO parts and `epoch`, `date_diff` and `date_add`, the integer sequence without `WITH RECURSIVE`, `TRY_CAST`, regex and `json_value`, `\'` escapes, list constructs and `collect`, the windowed `MEDIAN` and the refused windowed `COUNT(DISTINCT)`; verify they fail first
- [x] 1.4 Add Spark zone-conversion emission cases to `tests/dialects/test_dev2000_zone_emission.py` and its fixtures, and a Databricks case that still refuses; verify the Spark cases fail first
- [x] 1.5 Add unit tests for Spark timestamp typing: `TIMESTAMP` / `TIMESTAMP_LTZ` ingest as `DateTimeTz`, `TIMESTAMP_NTZ` as `DateTime`, a stored `DateTime` field with `db_type: TIMESTAMP` loads as `DateTimeTz`, a query with no zone is unchanged; verify they fail first
- [x] 1.6 Add client tests for the Spark statement timeout on a fake connection: sent once per connection, re-sent on a changed value, sent on a replaced connection, sync and async, the type probe timed; verify they fail first
- [x] 1.7 Add a test that Databricks' reflection settings (system schemas, name equality), its zone, time-of-day and `current_time` refusals and its timeout statements are what they were before this change (finding C4); verify it passes before and after
- [x] 1.8 Add the Spark column to the reserved-keyword test of `slayer/sql/reserved_keywords.py`; verify it fails first
- [x] 1.9 Add workflow tests to `tests/test_ci_workflows.py`: `integration-spark.yml` has schedule and dispatch triggers only, a two-version matrix, `SLAYER_REQUIRE_LIVE_ENV=1` and the driver import check; verify they fail first

## 2. Tests: shared fixtures and the live suite

- [x] 2.1 Give every shared fixture module the Trino suite seeds from a Spark variant (`tests/_dev1737_fixtures.py`, `tests/_dev2457_fixtures.py`, `tests/integration/_dev2015_server.py`, `tests/_dev2018_fixtures.py`, `tests/integration/_dev2458_matrix.py`, `tests/_dev2120_fixtures.py`, `tests/_list_mixed_numbers.py`, `tests/_dev2137_fixtures.py`, `tests/_dev2000_fixtures.py`, `tests/_dev2101_fixtures.py`, `tests/_reserved_alias_probe.py`, `tests/_dotted_schema.py`, `tests/integration/_one_request.py`, `tests/integration/_json_cells.py`, `tests/integration/_consecutive_periods_calendar.py`); verify with a regression test that every other backend's seed SQL is byte-identical to main's
- [x] 2.2 Parametrise `tests/integration/test_integration_spark.py`'s servers over `apache/spark:3.5.10` and `apache/spark:4.3.0`, replace `importorskip` and the raw Docker `pytest.skip` with `skip_unavailable`, and verify the existing smoke, naming, drift, TLS and LDAP tests are collected once per version
- [x] 2.3 Add the query groups: casts and the Mode-B grammar; basic queries and invariants; cross-model and multistage queries; decimal sums; verify they are collected and fail before the dialect work
- [x] 2.4 Add the date groups: the 118-case date matrix and server scenarios, the time spine, calendar streaks, logical bucket types; verify collection and failure first
- [x] 2.5 Add the aggregate groups: the percentile / distinct matrix, median and percentile, statistics, `count_distinct_approx`, `first` / `last`; verify collection and failure first
- [x] 2.6 Add the portable-library group, the list and mixed-number list groups (with the correlated element-filter case of finding C6) and the window group; verify collection and failure first
- [x] 2.7 Add the time-of-day group and the time-zone group (a server whose session zone is `Asia/Kolkata`); verify collection and failure first
- [x] 2.8 Add ingestion types and comments (array, decimal, `TIMESTAMP`, `TIMESTAMP_NTZ` columns), reserved aliases and one-request-per-warm-statement; verify collection and failure first. No dotted-schema group: Spark refuses a database name holding a dot (probed on 3.5.10 and 4.3.0). No JSON-cell group: 3.5 has no JSON type, and Spark 4's `VARIANT` is a non-goal (decision 13)
- [x] 2.9 Add the statement-timeout group (over-time statement cancelled on async and sync, connection usable afterwards, the type probe timed) and the read-only check (a write refused by the client); verify collection and failure first

## 3. Dialect

- [ ] 3.1 Introduce the Spark family class holding the shared grammar; `SparkDialect` and `DatabricksDialect` extend it and keep their own connection, reflection and naming settings; verify task 1.7 and the dialect registry tests pass
- [ ] 3.2 Translate the whole portable library on the family (text, math, regex, `json_value`, `TRY_CAST`, quote escaping); verify tasks 1.1 and 1.3 and the live portable-library group pass on both versions
- [ ] 3.3 Implement list fields, the list functions and `collect` on the family; verify the list emission tests and the live list groups pass on both versions
- [ ] 3.4 Implement exact percentiles, `percentile_disc` by rank for non-numbers, `percentile_approx` and the windowed median; verify the live aggregate and window groups pass on both versions
- [ ] 3.5 Implement the date functions, buckets and the integer sequence on the family, with `TIMESTAMP_NTZ` as the naive timestamp; verify the live date groups pass on both versions
- [ ] 3.6 Implement Spark's text time of day on every path of finding C2; verify task 1.2 and the live time-of-day group pass on both versions
- [ ] 3.7 Implement Spark's zone conversion and instant typing; verify tasks 1.4 and 1.5 and the live time-zone group pass on both versions
- [ ] 3.8 Implement Spark's statement timeout through the per-connection statement path; verify task 1.6 and the live timeout group pass on both versions
- [ ] 3.9 Add Spark's reserved keywords, found by the live reserved-alias probe, to the static set; verify task 1.8 and the live reserved-alias test pass
- [ ] 3.10 Re-bless `tests/golden/dev1934_dialect_hooks.json` for the `spark|…` and `databricks|…` entries only; verify the diff touches no other dialect's entries

## 4. CI and docs

- [ ] 4.1 Make `.github/workflows/integration-spark.yml` a two-version matrix with `SLAYER_REQUIRE_LIVE_ENV=1` and the driver import check, nightly and dispatch only; update `.github/workflows/README.md`; verify task 1.9, `tests/test_ci_workflows.py` and `tests/test_expensive_ci_gate.py` pass
- [ ] 4.2 Update `docs/database-support.md`: the Spark and Databricks columns of the portable-library table, the lists sentence, the time-of-day section, the Tier-2 paragraph, and a Spark caveats section (versions tested, the Thrift server, text time of day, the timeout, ANSI mode, changed values); verify `TestDocsSupportTable` passes
- [ ] 4.3 Update the sentences that say Spark refuses in `docs/configuration/datasources.md`, `docs/concepts/time.md` and `docs/upgrading/2.0.md`; verify by grep that no doc still says Spark refuses a construct it now runs
- [ ] 4.4 Run the full live Spark suite on both versions, the local test scope, `ruff`, `basedpyright` and the enforcement bundle; verify all pass
