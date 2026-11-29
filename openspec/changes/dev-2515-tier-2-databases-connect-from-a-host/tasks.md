## 1. Tests first

- [x] 1.1 Align the existing tests listed in design.md ("Existing tests aligned with this plan") and
      verify each changed assertion fails against the current code for the reason the plan gives
- [x] 1.2 Add unit tests for typed-field URLs and connect arguments of the five types (spec:
      "connect from typed fields") and verify they fail
- [x] 1.3 Add unit tests for every refusal, the shipped-type warning, the no-type error and the
      no-secret-in-errors rule (spec: "Connection fields are checked…") and verify they fail; assert the
      save path and the connect path raise the same error
- [x] 1.4 Add storage round-trip tests on each storage backend, and a fixture of a datasource stored by
      1.x with the new fields, loaded on `main` unchanged (spec: "additive in storage")
- [x] 1.5 Add unit tests for the connect limit per driver, typed and raw URL, and the non-positive
      refusal (spec: "Connecting is bounded in time")
- [x] 1.6 Add unit tests for Databricks token and service-principal sign-in, mocking the connector and
      `databricks-sdk` at the boundary SLayer calls
- [x] 1.7 Add unit tests for Athena: refusals without keys and with a profile or role, explicit keys
      passed, with AWS credentials set in the test's environment and no AWS call made
- [x] 1.8 Add unit tests for TLS: verification arguments per driver, the raw-URL refusals and
      acceptances, the Presto password rule, the CA file's mode, its survival of `dispose()`, and its
      removal on finalisation, on a failed build and on a lost cache race
- [x] 1.9 Add unit tests for engine cache identity: each value in "A changed connection setting builds a
      new engine", and the key holding no secret
- [x] 1.10 Add missing-driver tests: each of the five names its extra; a raw `hive://` Spark URL does
      not; every dialect's `install_extra` exists in the package metadata and is in `all`
- [x] 1.11 Add a law test that `slayer/core/models.py` branches on no datasource type when building a
      URL, and a test that Athena's driver facts name nothing of Presto's
- [x] 1.12 Extend `tests/test_law_read_only_datasources.py` and the read-only matrix with the five
      types: Oracle read-only (session-level and per-transaction paths), the other four recorded as
      having no mode; extend `tests/test_law_one_request_per_statement.py` for the Oracle clause
- [x] 1.13 Add container smoke tests under `tests/integration/`, marked `integration`:
      `test_integration_oracle.py` (`gvenzl/oracle-free:23-slim-faststart` and `gvenzl/oracle-xe:21-slim`),
      `test_integration_presto.py` (`prestodb/presto`, `tpch` catalog plus a `memory` table with
      `varchar(n)`, decimal and array columns), `test_integration_spark.py` (`apache/spark:3.5.3`
      running `HiveThriftServer2`; a second instance with TLS and a private CA made in the fixture).
      Each covers its scenarios in the spec; verify they are collected and fail or skip for the right
      reason
- [x] 1.14 Add credential-gated `test_integration_databricks.py` and `test_integration_athena.py` that
      skip without their environment variables, and verify they skip cleanly

## 2. Packaging

- [x] 2.1 Add optional dependencies and extras `databricks`, `oracle`, `athena`, `presto`, `spark` to
      `pyproject.toml`, add them to `all`, add the Oracle `testcontainers` extra to the dev group, run
      `poetry lock`, and verify `poetry install -E all` succeeds and test 1.10's metadata check passes

## 3. Move the dialects

- [x] 3.1 With the `trmv:rename-move` skill, move `RedshiftDialect`, `PrestoDialect`,
      `DatabricksDialect`, `SparkDialect`, `OracleDialect` from `_tier2.py` to `redshift.py`,
      `presto.py`, `databricks.py`, `spark.py`, `oracle.py`; move `TIER2_LIBRARY` beside
      `PORTABLE_LIBRARY`; delete `_tier2.py`; rename `tests/dialects/test_default_tier2.py` if its name
      no longer fits; verify the tool's full gate and `la-arch-check` pass
- [x] 3.2 Add `AthenaDialect` in `athena.py`, a subclass of the Presto dialect that takes over the
      `athena` type and overrides every connection and driver fact; verify the Athena tests of 1.2 and
      1.11 pass and SQL-generation tests for `athena` are unchanged

## 4. The connection mechanism

- [x] 4.1 Add the new fields to `DatasourceConfig`, all defaulting to `None`, `client_secret` and
      `ca_certificate` hidden from repr; verify 1.4 passes
- [x] 4.2 Add the dialect hooks: the connection fields a dialect reads, one check hook, and a typed
      SLayer error naming datasource, type and fields; call the check from `save_datasource` and from
      URL and engine building; verify 1.3 passes
- [x] 4.3 Move the sqlite, duckdb, SQL Server and generic URL forms out of
      `DatasourceConfig._unpinned_connection_string` into `build_connection_url` on their dialects and
      the base dialect; verify 1.11's law test and `test_structured_url_unchanged` pass
- [x] 4.4 Make every build-time value not in the URL part of the engine cache identity through the
      dialect's fingerprint; verify 1.9 passes
- [x] 4.5 Add the engine-owned CA file: atomic create, mode `0600`, shared by PEM digest, removed on
      engine finalisation, build failure and lost cache race; verify 1.8's file tests pass and
      `tests/test_law_resource_ownership.py` still passes

## 5. The five engines

- [x] 5.1 Databricks: scheme, extra, URL, field check, build hook with both time limits and the
      service-principal credentials provider; verify 1.2, 1.5, 1.6 pass for Databricks
- [x] 5.2 Oracle: scheme, extra, URL (service name or SID), field check, build hook with
      `tcp_connect_timeout`, TLS with host-name match, thin mode only; `begins_read_only` and the
      session-level mode chosen by server version; verify 1.2, 1.5, 1.8, 1.12 pass for Oracle and
      `test_integration_oracle.py` passes locally on both images
- [x] 5.3 Athena: scheme, extra, URL, field check, build hook passing keys and region explicitly with
      bounded botocore timeouts, raw-URL refusals; verify 1.2, 1.5, 1.7 pass
- [x] 5.4 Presto: scheme, extra, URL, field check, build hook with the request timeout and TLS
      verification, password rule, raw-URL refusals, columns through the `information_schema` path,
      backend name; verify 1.2, 1.5, 1.8 pass for Presto and `test_integration_presto.py` passes
      locally
- [x] 5.5 Spark: scheme `impala`, extra, URL, field check, build hook passing impyla's options as
      connect arguments (`auth_mechanism`, `use_http_transport`, `http_path`, `use_ssl`,
      `verify_cert=True`, `ca_cert`, `timeout`), backends `impala` and `hive`, raw `hive+https://`
      refusals; verify 1.2, 1.5, 1.8 pass for Spark and `test_integration_spark.py` passes locally

## 6. Architecture

- [x] 6.1 Apply the approved wording of design.md decision 10 to `architecture/python.sql.arc42.md`
      principle 2, verbatim
- [x] 6.2 Apply the approved wording of design.md decision 14 to
      `architecture/python.database.arc42.md` principle 5, verbatim
- [x] 6.3 Run `poetry run la-arch-check`, `npx -y likec4@1.47.0 validate architecture` and
      `poetry run basedpyright`; if `la-arch-check` asks for a model or arrow change, stop and present
      the exact edit to the user

## 7. CI

- [x] 7.1 Add path-gated `integration-oracle.yml`, `integration-presto.yml`, `integration-spark.yml`
      modelled on `integration-trino.yml`, and add the three test files to the `--ignore` list of the
      main integration job in `ci.yml` and to CLAUDE.md's copy of that command; verify with
      `actionlint` or a dry parse that the workflows load
- [x] 7.2 Add `integration-databricks.yml` and `integration-athena.yml` modelled on
      `integration-snowflake.yml`, behind `expensive-job-gate.yml`, skipping without their secrets,
      triggered only by hand (`workflow_dispatch`; their PR and push triggers commented out);
      verify the same way

## 8. Docs

- [x] 8.1 `docs/configuration/datasources.md`: move the five types into the driver table with their
      extras and example URLs, drop them from "Additional support", add every new field to the field
      reference, and add a section per engine (fields, sign-in, TLS and `ca_certificate`,
      `connect_timeout`, the classic-warehouse note for Databricks); verify the docs build
- [x] 8.2 `docs/database-support.md`: Tier 2 wording of design.md decision 23, Athena as its own type,
      the read-only table with Oracle "Yes" (how, per server version); verify the docs build
- [x] 8.3 Grep `docs/` for `databricks-sql-connector`, `PyAthena`, "Athena uses the Presto dialect" and
      the old hand-install hints, and correct each; verify no stale mention remains

## 9. Finish

- [x] 9.1 Run the local test scope, `poetry run ruff check slayer/ tests/`, and the enforcement bundle;
      verify all pass
