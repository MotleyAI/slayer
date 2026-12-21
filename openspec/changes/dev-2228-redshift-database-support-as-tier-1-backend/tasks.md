## 1. Tests (pr-tests)

- [x] 1.1 Align every existing test that pins Redshift as Tier 2, list-less, driverless or without read-only —
  at least `tests/_dev2000_emission_fixtures.py`, `tests/test_dev2169_dialect_library_support.py`,
  `tests/dialects/test_default_tier2.py`, `tests/dialects/test_time_of_day_emission.py`,
  `tests/dialects/test_dev2018_bucket_emission.py`, `tests/test_integrator_1x_dry_run.py`,
  `tests/_array_agg_fixtures.py`, `tests/test_missing_driver.py`, `tests/test_default_driver_pin.py`,
  `tests/test_dialect_driver_facts.py`, `tests/test_read_only_engine_build.py`, `tests/test_sql_client.py` — each
  file only after the user approves its alignment; local Tier-1 / Tier-2 tuples read `tests._ossie_gate`. Verify:
  each aligned test fails on the current code for the planned reason.
- [x] 1.2 Add `redshift` to `tests/_ossie_gate.py` `SERVER` / `TIER1` / `DISPLAY` and a Redshift provider in
  `tests/integration/_ossie_gate_servers.py` (credentials as in 1.4). Verify: the Tier-1 emission matrices collect
  Redshift cases.
- [x] 1.3 Unit tests for the connection: default driver pin (`redshift://` → `redshift+redshift_connector`), driver
  facts, the `[redshift]` install hint and the generic hint for a missing `psycopg2`, refusal of any other driver
  and of a non-`redshift` URL backend, typed fields (required fields, port 5439, `schema_name`, `connect_timeout`,
  unread `tls` / `ca_certificate` refused), the URL built from fields, the connect limit per driver (`timeout` /
  `connect_timeout`), TLS (`verify-full` by default per driver; `sslmode` other than `verify-full`, `ssl=false`,
  `ssl_insecure=true` refused; no TLS option accepted). Verify: they fail on the current code.
- [x] 1.4 Unit tests for the session: `dialect_autocommit`; `SET statement_timeout = <ms>` sent once per connection,
  re-sent only on change, a rejected one failing the query; read-only engine arguments — psycopg2's startup option
  merged with the URL's own `options`, `redshift_connector`'s connect listener ordered before every other session
  statement. Verify: they fail on the current code.
- [x] 1.5 Unit tests for JSON and lists: `SUPER` as the JSON type; `json_value` over `SUPER`; `SUPER` cells decoded
  per driver (OID 4000) on query results, raw rows, stage results and JSON output, NULL kept; native lists on;
  emitted SQL for element reads, positions, `contains` / `contains_any` / `contains_all` / `length`, literals, list
  children (every `queries/list-children` scenario), element-set grouping and comparison, `collect`, `ARRAY_AGG`
  (DISTINCT, ORDER BY, FILTER, no rows → NULL); DATE / TIMESTAMP elements as ISO JSON strings decoded by
  `element_type`; the list-database refusal texts generated from the registry.
  Verify: they fail on the current code.
- [x] 1.6 Unit tests for the library verdicts: Redshift's translated set equals `PORTABLE_LIBRARY` minus the
  functions the live check refuses, `TRY_CAST`, `CORR` / `COVAR_*`, `convert_zone`; the Tier-2 set no longer
  holds Redshift. Verify: they fail on the current code.
- [x] 1.7 `tests/integration/test_integration_redshift.py`: credentials from `SLAYER_REDSHIFT_HOST` / `_USER` /
  `_PASSWORD` (optional `_DATABASE` = `slayer_ci`, `_PORT` = 5439), else `~/.redshift/slayer_ci.env`; module skip
  without them, `SLAYER_REDSHIFT_REQUIRED=1` turning a skip into a failure; one `slayer_test_<uuid12>` schema per
  session seeded through a plain engine (regions / customers / products / orders with comments, PKs, FKs, a
  `SUPER` list column and a `SUPER` JSON column) and dropped on teardown; queries through SLayer-built engines.
  Coverage: both connection paths on both drivers; ingestion (comments, PK / FK joins, idempotent re-ingest,
  `SUPER` inference classification of every shape (integral / other numbers, booleans, strings, mixed, objects,
  nested, `[]`, `[null]`, empty column, any non-array value) and the re-ingest transitions (JSON → `ARRAY`,
  never back; UNKNOWN re-inferred)); joins and the cardinality / sum-of-grouped-equals-total invariants; time grains
  and shifts; the dev2120 library; `CORR` / `COVAR_*` edge cases (NULL pairs, one row, zero variance, large
  magnitudes); time zones; lists, `collect`, `ARRAY_AGG` and every list-children scenario; the 16 MB list-building failure;
  JSON cells (JSON null as NULL); windows; distinct / percentiles; statement timeout (aborts, connection usable,
  re-sent on change); read-only (write fails, reads and probes work, survives pool reuse, both drivers); one
  request per warm statement; EXPLAIN; identifier folding and reserved aliases; dotted schemas and name equality.
  Verify: it runs against the CI workgroup and fails for the planned reasons on the current code.
- [x] 1.8 `tests/test_ci_workflows.py` (and `tests/test_expensive_ci_gate.py` if the gate's sets change):
  `integration-redshift.yml` triggers, paths matching push and PR, cron at the Ossie nightly slot, billed gate,
  fork / missing-secret skip, `SLAYER_REDSHIFT_REQUIRED=1`; Redshift a required server in
  `ossie-compliance.yml` (missing secret fails). Verify: they fail before the workflow exists.
- [x] 1.9 `tests/integration/test_integration_redshift.py`: a naive `DateTime` field with `time_zone:
  America/New_York` holding the skipped `2025-03-09 02:30` and the repeated `2024-11-03 01:30` reads `07:30` and
  `06:30` under `time_zone: UTC` (`queries/time-zones` › DST resolves by the Postgres rule). Verify: it fails on the
  current code.

## 2. Dependencies

- [x] 2.1 `pyproject.toml`: extra `redshift = ["sqlalchemy-redshift", "redshift-connector"]` (`>=1.0.0`, `>=2.2`),
  in `all`; `sqlalchemy = ">=2.0.45,<2.1"`; `poetry lock`. Verify: `poetry install -E redshift` and importing both
  drivers succeed.

## 3. Connection

- [x] 3.1 `RedshiftDialect` driver facts: `url_scheme = "redshift+redshift_connector"`, `install_extra = "redshift"`,
  `extra_drivers`, `supported_drivers = {redshift_connector, psycopg2}`, refusal of a non-`redshift` URL backend.
  Verify: 1.3's driver tests pass.
- [x] 3.2 Typed fields: `connection_fields`, `check_connection_fields`, `build_connection_url`, `build_engine`
  passing `connect_limit()`. Verify: 1.3's field tests pass.
- [x] 3.3 TLS: `verify-full` always, weakening URLs refused with `unverified_tls`. Verify: 1.3's TLS tests pass.

## 4. Session

- [x] 4.1 `transaction_mode = "dialect_autocommit"`; session `statement_timeout`, not best effort. Verify: 1.4's
  timeout tests pass.
- [x] 4.2 Read-only at session level on both drivers. Verify: 1.4's read-only tests and the live read-only checks
  pass.

## 5. Dialect parity

- [x] 5.1 Widen `library_functions` / `native_functions` to what Redshift computes exactly, each verified by the live
  `check_library`; `TRY_CAST` native; `CORR` / `COVAR_*` through the base's variance emission; `CONCAT_WS` translated
  exactly or refused; `json_value` (and the JSON arrows / `json_extract*`) over text refused (decision 39). Verify: 1.6
  and the live library check pass.
- [x] 5.2 Time zones (`convert_zone`, `instant_literal`) and every other Tier-1 enumeration (time of day, time
  points, date functions, regex, windows, distinct / percentiles): an override wherever the live suite shows one is
  needed. Verify: the Tier-1 matrices and the live suite pass on Redshift.
- [x] 5.3 `TIER2_LIBRARY`'s comment drops Redshift. Verify: by reading.

## 6. JSON and lists

- [x] 6.1 `SUPER` as `json_db_types`; `json_value` over `SUPER`; result readers decoding `SUPER` cells into the one
  result codec. Verify: 1.5's JSON tests and the live JSON-cell checks pass.
- [x] 6.2 `native_lists = True`; element reads and positions via PartiQL (overrides of `list_relation`,
  `positioned_elements`, `list_exists`); list functions, literals and element sets via the `SUPER` array functions
  (decision 40); list children. Verify: 1.5's list emission tests and the live list checks pass.
- [x] 6.3 List building — `collect`, `ARRAY_AGG` — via `JSON_PARSE` over `LISTAGG` with typed
  ordering; DATE / TIMESTAMP elements as ISO JSON strings. Verify: 1.5's building tests and the live `collect` /
  `ARRAY_AGG` checks pass.
- [x] 6.4 `SUPER` ingestion inference and re-ingest re-typing. Verify: 1.5's inference tests and the live ingestion
  checks pass.
- [x] 6.5 The list-database enumerations in refusal texts (`slayer/engine/elaborate_env.py`) generated from the
  registry. Verify: 1.5's refusal-text test passes.
- [x] 6.6 Refuse element access on a computed list on Redshift (decision 41); docs caveat in 8.2. Verify: a unit test of
  the refusal.

## 6a. Names

- [x] 6a.1 Redshift name equality read live from `enable_case_sensitive_identifier` (ASCII case-insensitive when
  off, exact when on; exact when unreadable). Verify: a unit test per setting and the live name-equality check.
- [x] 6a.2 Result columns map to their keys independently of Redshift's lower-casing of quoted aliases, without
  touching `enable_case_sensitive_identifier`. Verify: a live query over mixed-case dataset and field names returns
  its exact result keys on both drivers.

## 7. Live suite and CI

- [x] 7.1 Run the live suite locally against the CI workgroup on both drivers. Verify: green.
- [x] 7.2 `.github/workflows/integration-redshift.yml` (mirroring `integration-snowflake.yml`); `ossie-compliance.yml`
  matrix, secrets and wipe; `.github/actions/engine-setup`; `expensive-job-gate.yml` comment; the
  `.github/workflows/README.md` row; `full-tier.yml` / `CLAUDE.md` / `CONTRIBUTING.md` `--ignore` lists where
  applicable. Verify: 1.8 passes.
- [ ] 7.3 With the user's go-ahead, set repo secrets `REDSHIFT_HOST`, `REDSHIFT_USER`, `REDSHIFT_PASSWORD` from
  `~/.redshift/` (`gh secret set … < file`, no value in the transcript). Verify: `gh secret list` shows all three.
- [ ] 7.4 After the first green CI runs, report the RPU-hours they used against the 50 RPU-hour/month cap.
  Verify: the figures are reported to the user.

## 8. Example and docs

- [x] 8.1 `examples/redshift/` (`README.md`, `verify.py` on `examples/verify_common.py`). Verify: `verify.py` runs
  green against the CI workgroup.
- [x] 8.2 `docs/database-support.md` (Tier-1 table; out of the Tier-2 prose and the no-lists sentence; read-only
  "Yes"; library matrix column; a Redshift caveats section: `SUPER` lists and JSON, JSON null as NULL, the 16 MB
  list ceiling, informational keys); `docs/configuration/datasources.md` (First-class support with its extra, typed
  fields, the statement-timeout list; out of "Additional support"); the Tier-1 lists in
  `docs/getting-started/index.md`, `docs/interfaces/ossie-compliance.md`, `docs/concepts/references.md`. Verify:
  every Redshift statement in `docs/` matches the code (grep).

## 9. Finish

- [x] 9.1 The local test scope (`la-affected-tests`) green; `poetry run ruff check slayer/ tests/`; the type-check
  ratchet; `la-arch-check`; `npx -y likec4@1.47.0 validate architecture`; `openspec validate
  dev-2228-redshift-database-support-as-tier-1-backend --strict`. Verify: all pass.
