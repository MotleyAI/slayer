Credentials for local live runs: token in `~/.config/motherduck/token` (never write it into the repo or a command
line), region `eu-central-1`, admin database `slayer_probe`. Export them as `SLAYER_MOTHERDUCK_TOKEN`,
`SLAYER_MOTHERDUCK_REGION`, `SLAYER_MOTHERDUCK_DATABASE` from a scratch script, not inline.

## 0. Precondition

- [ ] 0.1 Confirm DEV-2482 (DuckDB 2.0 support) is merged into `main` and `main` is merged into this branch
      (`poetry run python -c "import duckdb; print(duckdb.__version__)"` prints 2.x after `poetry install -E all`);
      if not, STOP and tell the user before writing any test

## 1. Gate engines and dialects

- [ ] 1.1 `tests/_ossie_gate.py`: engine→dialect map; `motherduck` in `SERVER` and `TIER1`, `DISPLAY` "MotherDuck";
      new `TIER1_DIALECTS` (nine distinct dialects); verify `required_servers()` accepts `motherduck`
- [ ] 1.2 Switch every importer of `TIER1` that compiles or emits per dialect to `TIER1_DIALECTS`
      (`grep -rn "from tests._ossie_gate import" tests`); keep engine-keyed users (declarations, compliance page,
      appendix, required manifest) on `TIER1`; verify those test files pass unchanged in count of dialect cases
- [ ] 1.3 Datasource-type Tier-1 lists gain `motherduck` (`TIER1_TYPES` in `tests/test_law_one_thread_per_connection.py`,
      and any other list of datasource types found by grep); verify the law test runs a `motherduck` case
- [ ] 1.4 The gate's per-engine seed tables (`TYPES`, `literal()`, `schema_statements()` in
      `tests/_ossie_gate_fixtures.py`) read through the engine's dialect; verify seeding statements for `motherduck`
      equal DuckDB's
- [ ] 1.5 Declarations that list engines explicitly gain `motherduck` beside `duckdb`; `declaration_problems` is empty
      (verify `tests/test_ossie_gate.py`, `tests/test_dev2446_required_constructs.py`, `tests/test_ossie_l2_appendix.py`)
- [ ] 1.6 `docs/interfaces/ossie-compliance.md` gains the MotherDuck column and "all ten"; verify
      `tests/test_dev2220_compliance_page.py`

## 2. Shared seeds gain DuckDB

- [ ] 2.1 Every shared server seed/type map used by the server suites gains a `duckdb` entry (`SERVER_TYPES` in
      `_dev1737`, `SERVER_LIB_TYPES` and `_SERVER_LIST_TYPES` in `_dev2120`, `_DDL_TYPES`/`_SERVER_PARAMS` in
      `_dev2101`, `_dev2137`, `_list_mixed_numbers`, `_dev2018`, `_dev2457`, `_dev2530`, `_dev2000`,
      `integration/_dev2015_server`, `integration/_dev2458_matrix`, `integration/_consecutive_periods_calendar`,
      `_reserved_alias_probe`, `_dotted_schema`); verify each module's statements for `duckdb` execute on an in-process
      DuckDB file

## 3. One DuckDB-family check module

- [ ] 3.1 New shared module (e.g. `tests/_duckdb_family.py`) with a provider abstraction: a file provider (in-process
      DuckDB) and a MotherDuck provider (decision 1: per-run `slayer_ci_<utc-stamp>_<rand>` database, raw psycopg
      autocommit admin connection, 6-hour sweep, teardown `engine_factory.reset_cache()` → close admin → drop owned
      database); verify a provider round-trip test seeds and reads a table on both
- [ ] 3.2 Move `test_integration_duckdb.py`'s checks and `test_schema_drift_duckdb.py`'s checks into the module,
      assertions unchanged; verify the DuckDB run passes with the same test count as before
- [ ] 3.3 Add the shared server checks to the module: casts, date functions (`_dev1737`), buckets/mixed (`_dev2018`),
      spines (`_dev2015`), consecutive periods, `_dev2101` forms, aggregate matrix (`_dev2458`), library + native JSON
      (`_dev2120`), lists and mixed numeric lists, time of day, windows and frames (`_dev2457`, `_dev2530`), instant
      typing (`_dev2000`), dotted schema, reserved aliases, JSON cells, ingestion (types, relationships, comments,
      re-ingest), drift; verify all pass on in-process DuckDB (unmarked, unit suite)
- [ ] 3.4 MotherDuck-only checks in the module's MotherDuck suite: read-only refusal of writes, client-side timeout
      (fails in about 1 s naming the datasource, connection usable after), wrong token, certificate by IP, one request
      per statement as `START TRANSACTION READ ONLY` + statement + `COMMIT` captured on the client wire (seeder closed
      first); verify on the live endpoint
- [ ] 3.5 Rewrite `tests/integration/test_integration_motherduck.py` to run the module on the MotherDuck provider
      (marked `integration`; skips without `SLAYER_MOTHERDUCK_*`, fails with `SLAYER_MOTHERDUCK_REQUIRED=1`); the
      hand-made `slayer_probe.shop` is no longer read
- [ ] 3.6 Tests for each spec scenario of `database/execution` "A MotherDuck datasource behaves as a DuckDB datasource"
      (library value, list filter, time of day µs, window frame rows, nested list as list, ingestion, drift)

## 4. Make MotherDuck pass

- [ ] 4.1 Run the live MotherDuck suite; for each failure: a translation or decoding in `MotherDuckDialect`
      (`DuckdbDialect` when not MotherDuck-specific), each with a unit test that fails without it (e.g. via
      `tests/_motherduck_fake.py`); STRUCT, MAP and nested-list text decoded by known column type, else fail closed
- [ ] 4.2 A construct the endpoint cannot run: typed plan-time refusal naming function and database, a unit test, a
      per-function line in `docs/database-support.md`; any failure that looks outside this change → STOP and ask the
      user (searching Linear first) before any xfail or narrowing
- [ ] 4.3 `tests/integration/_ossie_gate_servers.py`: `motherduck_provider` (decision 10) wired into `server_provider`;
      run `SLAYER_GATE_ENGINES=motherduck poetry run pytest tests/integration/test_integration_ossie_gate.py -m
      integration`; fix divergences per 4.1/4.2; verify green

## 5. CI

- [ ] 5.1 `integration-motherduck.yml`: nightly + by hand; drop commented PR/push triggers, their comment, and the
      `expensive-job-gate` job; a missing secret fails the run; `-E postgres` plus whatever the module needs; timeout =
      measured runtime + margin
- [ ] 5.2 `ossie-compliance.yml`: `motherduck` in the server matrix with `SLAYER_MOTHERDUCK_TOKEN` secret and
      `SLAYER_MOTHERDUCK_REGION`/`SLAYER_MOTHERDUCK_DATABASE` vars, failing when the token is unset
- [ ] 5.3 `.github/workflows/README.md` rows and `tests/test_ci_workflows.py` pins updated (incl. fail-without-secret);
      verify `tests/test_ci_workflows.py`
- [ ] 5.4 After push: `gh workflow run integration-motherduck.yml --ref <branch>` and `gh workflow run
      ossie-compliance.yml --ref <branch>` (vendored), both green before merge

## 6. Docs

- [ ] 6.1 `docs/database-support.md`: MotherDuck row in the Tier-1 table (live test = the suite; example "— (managed
      service)"); remove the Tier-2 MotherDuck paragraph, its list entry and "and MotherDuck" in the smoke-test line;
      one MotherDuck caveats section (behaves as DuckDB; client-side timeout; read-only transactions; per-function
      refusals); verify `tests/test_doc_examples.py` and any docs-table test
- [ ] 6.2 `docs/configuration/datasources.md` and `docs/configuration/sql-clients.md`: tier wording; grep `docs/` for
      "Tier 2" near MotherDuck

## 7. Gates

- [ ] 7.1 Local test scope per `/la:pr` (`la-affected-tests --base main` plus the live MotherDuck suite and gate), lint
      (`poetry run ruff check slayer/ tests/`), `poetry run basedpyright` ratchet, `poetry run la-arch-check`,
      `openspec validate dev-2671-motherduck-passes-the-tier-1-live-suite-and --strict`
