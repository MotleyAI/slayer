Reference for every port below: `git diff cde78a846^1 cde78a846 -- <path>` on `origin/main`, adapted per design.md
"Where 1.x differs from `main`". Keep `main`'s file, test, symbol and fixture names.

## 1. Tests first

- [x] 1.1 Align the existing tests listed in design.md ("Existing tests aligned with this plan") as `main` did, and
      verify each changed assertion fails against the current code for the reason the plan gives
- [x] 1.2 Port `tests/_tier2_connect.py`, `tests/test_tier2_typed_connections.py`,
      `tests/test_tier2_connection_checks.py`, `tests/test_tier2_connection_tls.py` and
      `tests/dialects/test_tier2_connection_facts.py`, dropping only assertions about Oracle read-only behaviour;
      verify they fail for missing behaviour, not for imports of `main`-only modules other than those this change adds
- [x] 1.3 Port `tests/test_tier2_datasource_storage.py` with the version pinned at 2, and add the test that saves a
      datasource setting every field in `NEW_FIELDS` through YAML and SQLite storage and asserts the stored document
      equals `tests/fixtures/stored_datasource_1x_tier2.yaml` (spec: "The stored document is the one SLayer 2.x
      loads"); the fixture is written once the fields exist (4.1) from what 1.x stores, and its 1.x loading test
      compares every field in `NEW_FIELDS`; verify the tests fail now
- [x] 1.4 Extend `tests/test_missing_driver.py` and `tests/test_dialect_driver_facts.py` as `main` did (five extras,
      Databricks SDK, raw non-impala Spark URLs, extra metadata); verify they fail
- [x] 1.5 Port `tests/integration/_tier2_smoke.py` and the five `tests/integration/test_integration_*.py` files,
      marked `integration`, with `test_integration_oracle.py`'s read-only scenarios removed; verify they are
      collected and skip or fail for the right reason

## 2. Packaging

- [x] 2.1 Add `databricks-sqlalchemy`, `databricks-sdk`, `oracledb`, `pyathena[sqlalchemy]`, `pyhive[presto]`,
      `impyla` at `main`'s lower bounds, the five extras, their place in `all`, and the `oracle-free` testcontainers
      extra; run `poetry lock` and verify `poetry install -E all` succeeds and 1.4's metadata tests pass. A
      resolution conflict with 1.x's pins is a stop-and-ask

## 3. Move the dialects

- [x] 3.1 With the `trmv:rename-move` skill, move `RedshiftDialect`, `PrestoDialect`, `DatabricksDialect`,
      `SparkDialect`, `OracleDialect` from `_tier2.py` to `redshift.py`, `presto.py`, `databricks.py`, `spark.py`,
      `oracle.py`, by hand where the tool refuses because the tests already import the new paths; 1.x has no
      `TIER2_LIBRARY` / `TIER2_NATIVE_FUNCTIONS` to move; delete `_tier2.py`; verify the tool's full gate and
      `poetry run la-arch-check` pass
- [x] 3.2 Add `AthenaDialect` in `athena.py` as a ds-type-only dialect; verify the registry tests and the SQL
      generation tests for `athena` pass unchanged

## 4. The connection mechanism

- [x] 4.1 Add the 14 fields to `DatasourceConfig`, all `None` by default, `password`, `client_secret` and
      `ca_certificate` hidden from repr; write the 1.x fixture of 1.3 from what 1.x stores; verify 1.3 passes
- [x] 4.2 Add `DatasourceFieldError`, `SlayerUnreadConnectionFieldWarning`, `slayer/sql/dialects/connection.py`, the
      base dialect's `connection_fields` and `check_connection_fields`, `DatasourceConfig.check_connection`, and the
      call from `save_datasource`; verify the save-and-connect refusal tests pass
- [x] 4.3 Move the sqlite, duckdb, SQL Server and generic URL forms into `build_connection_url` on their dialects and
      the base; make `split_host_port` public; verify the no-type-branch law test and `test_structured_url_unchanged`
      pass
- [x] 4.4 Add `engine_fingerprint` to 1.x's `_runtime_fingerprint` in `slayer/sql/engine_factory.py`; verify the
      cache-identity tests pass
- [x] 4.5 Add `slayer/sql/dialects/ca_files.py` and `_discard_unused` on a failed build and a lost cache race;
      verify the CA-file tests and `tests/test_law_resource_ownership.py` pass
- [x] 4.6 Move `SqlClientError` and its subclasses to `slayer/sql/errors.py`, re-exported from `slayer/sql/client.py`;
      add `connect_limit`, `credentials_rejected`, the connect-failure `handle_error` listener and the driver-failure
      wrapper to the engine factory; add `AuthenticationRefused` to `_AUTH_ERROR_TYPE_NAMES`; verify the
      connect-limit failure tests pass and existing imports from `slayer.sql.client` still work
- [x] 4.7 Add `builds_sync_engines` and make the client's `_async_url` follow it; verify the async-path tests for the
      five types pass

## 5. The five engines

- [x] 5.1 Databricks: scheme, extra, URL, field check, build hook with both time limits and the service-principal
      credentials provider (`sa.create_engine(url, pool_pre_ping=True, connect_args=…)`); verify its unit tests pass
- [x] 5.2 Oracle: scheme, extra, URL (service name or SID), field check, build hook with `tcp_connect_timeout` and
      TLS with host-name match, thin mode only, `credentials_rejected`; no read-only hooks; `NUMBER` and `DEC` as
      exact numerics in `reflection.py`; verify its unit tests pass
- [x] 5.3 Athena: scheme, extra, URL, field check, build hook passing keys and region explicitly with bounded
      botocore timeouts, raw-URL refusals; verify its unit tests pass
- [x] 5.4 Presto: scheme, extra, URL, field check, build hook with the request timeout and TLS verification, the
      password rule, raw-URL refusals, the backend name, and `main`'s `columns_from_inspector` /
      `catalog_types_query` split of `reflect_columns`; verify its unit tests pass
- [x] 5.5 Spark: scheme `impala`, extra, URL, field check, build hook with impyla's options and the bounded HTTP
      exchanges, raw-URL refusals, `credentials_rejected`; verify its unit tests pass
- [x] 5.6 Add the five extras to `ExtraToken` in `slayer/usage_reporting/payload.py`; verify the usage-reporting tests
      pass

## 6. Architecture

- [x] 6.1 Apply decision 3's approved wording to `architecture/python.sql.arc42.md` principle 2, verbatim
- [x] 6.2 Run `poetry run la-arch-check`, `npx -y likec4@1.47.0 validate architecture` and `poetry run basedpyright`;
      if `la-arch-check` asks for a model or arrow change, stop and present the exact edit to the user

## 7. CI

- [x] 7.1 Add `integration-oracle.yml`, `integration-presto.yml` and `integration-spark.yml` as on `main` with
      `workflow_dispatch` as their only trigger, and the three `--ignore`s to `ci.yml`'s integration job,
      `CLAUDE.md` and `CONTRIBUTING.md`; verify the workflows parse (`actionlint` or a YAML load)
- [x] 7.2 Add `integration-databricks.yml` and `integration-athena.yml` as on `main` without the
      `expensive-job-gate.yml` job, triggered by `workflow_dispatch` only; verify the same way
- [x] 7.3 Once pushed, dispatch the Oracle, Presto and Spark workflows on this branch and verify they pass (the
      issue's smoke-test evidence)

## 8. Docs

- [x] 8.1 `docs/configuration/datasources.md`: the five types in the driver table with extras and example URLs, every
      new field in the field reference, a section per engine, and a note on the Oracle section that 1.x connections
      are not read-only; verify the docs build
- [x] 8.2 `docs/database-support.md`: `main`'s Tier 2 wording and Athena as its own type, no read-only rows; verify
      the docs build
- [x] 8.3 Grep `docs/` for `databricks-sql-connector`, `PyAthena`, "Athena uses the Presto dialect" and the old
      hand-install hints, and correct each; verify no stale mention remains

## 9. Finish

- [x] 9.1 Run the local test scope, `poetry run ruff check slayer/ tests/` and the enforcement bundle; verify all
      pass
- [x] 9.2 Make the connect-failure listener leave pool pre-ping errors to SQLAlchemy (`context.is_pre_ping`, read
      with `getattr`), test first: a pooled connection the server dropped is replaced and the query succeeds; verify
      the test fails without the guard
- [x] 9.3 Raise `pytest-asyncio` to `^1.4.1` as on `main` and `poetry lock` without updating anything else; remove
      `tests/_event_loop_hygiene.py`, `tests/test_event_loop_hygiene.py` and their `pytest_plugins` entry; verify the
      async-heavy suites and `tests/test_law_resource_ownership.py` pass
