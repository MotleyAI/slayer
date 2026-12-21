Notes for every stage:

- The live suite runs locally through testcontainers; `apache/spark:3.5.10` and `apache/spark:4.3.0`
  are already pulled. The driver is in the `spark` extra (`poetry install -E all`).
- A server fact not in design.md's probe table is probed before it is relied on: start the image with
  `SPARK_NO_DAEMONIZE=true /opt/spark/sbin/start-thriftserver.sh`, then
  `docker exec <c> /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000 --force=true -f <file>`.
- Expected values come from the shared Python oracles. A Spark-specific skip or expected failure is
  not allowed; a gap that looks unrelated is raised with the user.
- `TIER1` in `tests/_ossie_gate.py` is not touched here (DEV-2676).
- After merging main (design decisions 16–21), tasks 1.5, 1.10–1.14 and 2.10–2.12 were reopened or
  added: they are test tasks, run by the `pr-tests` stage (name it explicitly: tests already exist,
  so stage detection would pick `pr-implement`), and each behavioural one must fail before the
  section-3 work it verifies (1.14 is a mechanical respelling, finding C13). The merge left the stored retype in the code at SlayerModel 37 (`instant_field_migration.py`,
  `CURRENT_VERSIONS`, `SparkDialect.instant_fields_since`); task 3.11 removes it.

## 1. Tests: unit and emission

- [x] 1.1 Align `tests/test_dev2169_dialect_library_support.py` per design decision 14 (`TIER2`, `EXPECTED`, `NO_LIST`, the layout check, the list-refusal suggestion text); verify the new Spark and Databricks expectations fail before the dialect work
- [x] 1.2 Align `tests/dialects/test_time_of_day_emission.py` (`TIER2_NO_CAST` is Databricks only) and add Spark text-time emission cases for the literal, the cast, each part, `current_time()` and a comparison; verify they fail first
- [x] 1.3 Add emission tests for the Spark family (Spark and Databricks): exact `median` / `percentile`, ranked `percentile_disc` over a date and text, `percentile_approx`, `DATE_TRUNC` buckets at every granularity, ISO parts and `epoch`, `date_diff` and `date_add`, the integer sequence without `WITH RECURSIVE`, `TRY_CAST`, regex and `json_value`, `\'` escapes, list constructs and `collect`, the windowed `MEDIAN` and the refused windowed `COUNT(DISTINCT)`; verify they fail first
- [x] 1.4 Add Spark zone-conversion emission cases to `tests/dialects/test_dev2000_zone_emission.py` and its fixtures, and a Databricks case that still refuses; verify the Spark cases fail first
- [x] 1.5 Revise the unit tests for Spark timestamp typing (`tests/test_spark_timestamp_typing.py`) per decision 8: `TIMESTAMP` / `TIMESTAMP_LTZ` ingest as `DateTimeTz`, `TIMESTAMP_NTZ` as `DateTime`; a stored `DateTime` field with `db_type: TIMESTAMP`, in the current document format and in a 2.3 store, loads as `DateTime`, converts as an instant under a zone (a bucket and a zoned filter), is no `validate-datasets` finding, and re-ingest retypes it `DateTimeTz` (finding C12); a query with no zone is unchanged; BigQuery's v31 stored typing is unchanged. Restore the SlayerModel version pins the merge moved to 37 back to main's 36 (`tests/test_dev1920_stored_colon_upgrade.py`, `tests/test_dev2000_ingestion_storage.py`, `tests/test_dev2277_stored_migration.py`, `tests/test_dev2437_documents_upgrade.py`, `tests/test_dev2446_v30_migration.py`, `tests/test_ossie_vocabulary_stored_migration.py`, `tests/test_stored_upgrade_distinct_and_gate.py`, `tests/test_dev2547_stored_upgrade_dialects.py`); verify the new expectations fail first
- [x] 1.6 Add client tests for the Spark statement timeout on a fake connection: sent once per connection, re-sent on a changed value, sent on a replaced connection, sync and async, the type probe timed; verify they fail first
- [x] 1.7 Add a test that Databricks' reflection settings (system schemas, name equality), its zone, time-of-day and `current_time` refusals and its timeout statements are what they were before this change (finding C4); verify it passes before and after
- [x] 1.8 Add the Spark column to the reserved-keyword test of `slayer/sql/reserved_keywords.py`; verify it fails first
- [x] 1.9 Add workflow tests to `tests/test_ci_workflows.py`: `integration-spark.yml` has schedule and dispatch triggers only, a two-version matrix, `SLAYER_REQUIRE_LIVE_ENV=1` and the driver import check; verify they fail first
- [x] 1.10 Align `tests/_array_agg_fixtures.py` (`REFUSING_DATABASES` loses Spark and Databricks) and the offline refusal tests that read it (decision 16, approved); add Spark-family emission cases for `ARRAY_AGG`: plain, `DISTINCT`, `ORDER BY` of two keys with each NULL placement, `FILTER`, NULL over no rows; verify they fail first
- [x] 1.11 Add Spark-family emission cases for `round` with a non-literal digit count and numeric `trunc(x, d)` (decision 18); verify they fail first
- [x] 1.12 Add a Spark-family emission case for a rounded decimal quotient over a fractional divisor whose rendered quotient scale reaches `n + 10` (decision 17); verify it fails first
- [x] 1.13 Add a Databricks case to each of 1.10–1.12 rendering the Spark SQL; verify they fail first
- [x] 1.14 Respell the deprecated keys in `tests/integration/test_integration_spark.py` (`sql_table=`, field `primary_key=True`, `"filter":`, `filter=[`) as main did in the other suites (decision 21); verify collection is unchanged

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
- [x] 2.10 Add the `ARRAY_AGG` group: a Spark seed for `tests/_array_agg_fixtures.py` and a `check_array_agg` test on both versions, plus Spark cases for DATE, DECIMAL and TIMESTAMP elements, an `ORDER BY` over a DATE key, `length` / `contains` over the result and the result as a later stage's list column (finding C9); verify collection and failure first
- [x] 2.11 Add the exact-decimal group: a `"spark"` entry in `_SERVER_COLUMNS` and `_SUFFIX` (`USING parquet`) of `tests/_exact_decimal_fixtures.py`, a `check_decimal_scenarios(..., dialect="spark")` test on both versions, and the fractional-divisor quotient of `queries/exact-decimals` › A quotient over a fractional divisor, asserting every `Decimal` cell arrives as a `decimal.Decimal` (finding C8); verify collection and failure first
- [x] 2.12 Confirm the library matrix's numeric-semantics cases (`tests/_dev2120_fixtures.py`, new on main: column-valued `round` digits, ±400 digits, near DOUBLE max, `greatest` / `least` NULL propagation) are collected on both versions, and add the `trunc(d, 2)` case of `queries/scalar-functions` › trunc to digits if the matrix lacks it; verify the failing ones fail first
- [x] 2.13 Add the daylight-saving-gap cases (buckets and the time-of-day cast under `America/New_York`) to the live suite; verify they fail first

## 3. Dialect

- [x] 3.1 Introduce the Spark family class holding the shared grammar; `SparkDialect` and `DatabricksDialect` extend it and keep their own connection, reflection and naming settings; verify task 1.7 and the dialect registry tests pass
- [x] 3.2 Translate the whole portable library on the family (text, math, regex, `json_value`, `TRY_CAST`, quote escaping); verify tasks 1.1 and 1.3 and the live portable-library group pass on both versions
- [x] 3.3 Implement list fields, the list functions, `collect` and `ARRAY_AGG` (decision 16) on the family; verify the list emission tests, task 1.10 and the live list and `ARRAY_AGG` groups pass on both versions
- [x] 3.4 Implement exact percentiles, `percentile_disc` by rank for non-numbers, `percentile_approx` and the windowed median; verify the live aggregate and window groups pass on both versions
- [x] 3.5 Implement the date functions, buckets and the integer sequence on the family, with `TIMESTAMP_NTZ` as the naive timestamp; verify the live date groups pass on both versions
- [x] 3.6 Implement Spark's text time of day on every path of finding C2; verify task 1.2 and the live time-of-day group pass on both versions
- [x] 3.7 Implement Spark's zone conversion and instant typing; verify tasks 1.4 and 1.5 and the live time-zone group pass on both versions
- [x] 3.8 Implement Spark's statement timeout through the per-connection statement path; verify task 1.6 and the live timeout group pass on both versions
- [x] 3.9 Add Spark's reserved keywords, found by the live reserved-alias probe, to the static set; verify task 1.8 and the live reserved-alias test pass
- [x] 3.10 Re-bless `tests/golden/dev1934_dialect_hooks.json` for the `spark|…` and `databricks|…` entries only; verify the diff touches no other dialect's entries
- [x] 3.11 Remove the stored retype (decision 8, finding C11): restore `slayer/storage/instant_field_migration.py` and its caller in `slayer/storage/base.py` to main's form exactly (BigQuery-only v31 typing kept), `CURRENT_VERSIONS["SlayerModel"]` back to 36, and remove this change's `instant_fields_since` hook from `SqlDialect`, `BigqueryDialect` and `SparkDialect`; keep `holds_instant` true for a `DateTime` field over `TIMESTAMP` / `TIMESTAMP_LTZ`; verify task 1.5 and the storage tests it names pass
- [x] 3.12 Implement exact decimals on the family: the rounded quotient whose scale reaches `n + 10` over any operand scales, and `Decimal` cells returned as decimals (decision 17); verify tasks 1.12–1.13 and the live decimal group pass on both versions
- [x] 3.13 Implement `round` with a non-constant digit count (through the base `exact_tie_round`, as MySQL and Snowflake do, finding C10) and numeric `trunc(x, d)` on the family (decision 18); verify tasks 1.11 and 2.12 pass on both versions
- [x] 3.14 Build Spark buckets and the time-of-day cast of a naive value in civil time (decision 23); verify task 2.13 passes on both versions

## 4. CI and docs

- [x] 4.1 Make `.github/workflows/integration-spark.yml` a two-version matrix with `SLAYER_REQUIRE_LIVE_ENV=1` and the driver import check, nightly and dispatch only; update `.github/workflows/README.md`; verify task 1.9, `tests/test_ci_workflows.py` and `tests/test_expensive_ci_gate.py` pass
- [x] 4.2 Update `docs/database-support.md`: the Spark and Databricks columns of the portable-library table, the lists sentence and its `ARRAY_AGG` sentence, the exact-decimals section, the time-of-day section, the Tier-2 paragraph, and a Spark caveats section (versions tested, the Thrift server, text time of day, the timeout, ANSI mode and a decimal overflow, changed values, a stored `TIMESTAMP` field keeping `DateTime` until re-ingest); verify `TestDocsSupportTable` passes
- [x] 4.3 Update the sentences that say Spark refuses in `docs/configuration/datasources.md`, `docs/concepts/time.md` and `docs/upgrading/2.0.md`; verify by grep that no doc still says Spark refuses a construct it now runs
- [x] 4.4 Run the full live Spark suite on both versions, the local test scope, `ruff`, `basedpyright` and the enforcement bundle; verify all pass
